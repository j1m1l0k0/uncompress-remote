//! Automatic chunked HTTP(S) downloader with resume, retries and SHA-256 checks.

use std::{
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{
    Client, StatusCode, Url,
    header::{
        ACCEPT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, HeaderMap, HeaderName, HeaderValue, RANGE,
    },
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{Error, Result};

/// Smallest chunk size chosen by [`auto_chunk_size`].
pub const MIN_AUTO_CHUNK: u64 = 256 * 1024;
/// Largest chunk size chosen by [`auto_chunk_size`].
pub const MAX_AUTO_CHUNK: u64 = 64 * 1024 * 1024;
/// Auto chunking aims for this many chunks for large archives.
const TARGET_CHUNKS: u64 = 64;
/// Auto chunk sizes are rounded up to this granularity.
const ALIGN: u64 = 64 * 1024;
/// Hard cap on the number of chunks for a single archive.
const MAX_CHUNKS: usize = 1_000_000;

/// Computes a chunk size automatically from the remote archive size:
/// roughly `total / 64`, rounded up to 64 KiB, clamped to 256 KiB..64 MiB.
pub fn auto_chunk_size(total: u64) -> u64 {
    if total == 0 {
        return MIN_AUTO_CHUNK;
    }
    let raw = total.div_ceil(TARGET_CHUNKS).max(1);
    let aligned = raw.div_ceil(ALIGN) * ALIGN;
    aligned.clamp(MIN_AUTO_CHUNK, MAX_AUTO_CHUNK)
}

/// Options controlling the remote download.
#[derive(Debug, Clone)]
pub struct DownloadOptions {
    /// Directory where chunks and the assembled archive are cached.
    pub cache_dir: PathBuf,
    /// Fixed chunk size in bytes, or `None` for automatic sizing.
    pub chunk_size: Option<u64>,
    /// Maximum number of chunks downloaded in parallel.
    pub concurrency: usize,
    /// Retry attempts after a failed chunk / stream (exponential backoff).
    pub retries: u32,
    /// Connect and read-inactivity timeout.
    pub timeout: Duration,
    /// HTTP `User-Agent`.
    pub user_agent: String,
    /// Extra request headers applied to every request.
    pub headers: Vec<(String, String)>,
    /// Accept invalid TLS certificates (testing / self-signed servers only).
    pub insecure: bool,
    /// Expected SHA-256 of the whole archive (hex). With the streaming
    /// pipeline TAR/TAR.GZ are already being extracted while the digest is
    /// computed, so a mismatch is reported after those files were written.
    pub sha256: Option<String>,
    /// Suppress progress output on stderr.
    pub quiet: bool,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            cache_dir: PathBuf::from(".unrar-remote-cache"),
            chunk_size: None,
            concurrency: 4,
            retries: 5,
            timeout: Duration::from_secs(30),
            user_agent: format!("unrar-remote/{}", env!("CARGO_PKG_VERSION")),
            headers: Vec::new(),
            insecure: false,
            sha256: None,
            quiet: false,
        }
    }
}

/// Tipo de transferência concluída.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferKind {
    /// Um único arquivo compactado (RAR/TAR/TAR.GZ).
    Archive,
    /// Conjunto de arquivos soltos controlado por `control.hash`.
    Directory,
}

/// Result of a completed download.
#[derive(Debug, Clone)]
pub struct DownloadResult {
    /// Path of the assembled (contiguous) archive in the cache directory.
    pub archive_path: PathBuf,
    /// Cache directory holding the archive and chunk files.
    pub work_dir: PathBuf,
    /// Source URL.
    pub url: String,
    /// Total archive size in bytes.
    pub total_size: u64,
    /// Chunk size used (equals `total_size` for single-stream fallback).
    pub chunk_size: u64,
    /// Number of chunks in the plan.
    pub chunks: usize,
    /// Chunks reused from a previous interrupted run.
    pub reused_chunks: usize,
    /// Bytes actually transferred during this run.
    pub downloaded_bytes: u64,
    /// True when the server honored HTTP Range requests.
    pub ranges_supported: bool,
    /// SHA-256 of the assembled archive / `control.hash` (lower-case hex).
    pub sha256: String,
    /// Whether this download was an archive or a directory manifest.
    pub kind: TransferKind,
}

impl DownloadResult {
    /// Removes cached data. With `keep_archive`, only the chunk files are
    /// removed and the assembled archive stays in the cache directory.
    pub fn cleanup(&self, keep_archive: bool) -> io::Result<()> {
        if keep_archive {
            let chunks = match self.kind {
                TransferKind::Archive => self.work_dir.join("chunks"),
                TransferKind::Directory => self.work_dir.join("files"),
            };
            if chunks.exists() {
                std::fs::remove_dir_all(chunks)?;
            }
            Ok(())
        } else if self.work_dir.exists() {
            std::fs::remove_dir_all(&self.work_dir)
        } else {
            Ok(())
        }
    }
}

/// Plan announced once the remote archive size and chunking are known.
#[derive(Debug, Clone, Copy)]
pub struct DownloadPlan {
    /// Total archive size in bytes, when the server reports it.
    pub total: Option<u64>,
    /// Whether byte ranges are used (parallel chunks) or single-stream fallback.
    pub ranges_supported: bool,
    /// Chunk size in bytes (0 when unknown / single stream).
    pub chunk_size: u64,
    /// Number of chunks (1 for single stream).
    pub chunks: usize,
}

/// Optional observer for download progress and cooperative cancellation.
/// All methods may be called from multiple worker threads and must be cheap.
pub trait DownloadObserver: Send + Sync {
    /// The download plan (size / chunking) is known.
    fn on_plan(&self, _plan: &DownloadPlan) {}
    /// Bytes available so far (including resumed chunks) and total size if known.
    fn on_progress(&self, _downloaded: u64, _total: Option<u64>) {}
    /// A transient failure occurred; a retry will follow.
    fn on_retry(&self, _message: &str) {}
    /// Polled often; return `true` to abort with [`Error::Cancelled`].
    fn is_cancelled(&self) -> bool {
        false
    }
}

struct NoopObserver;
impl DownloadObserver for NoopObserver {}

/// Downloads `url` (HTTP or HTTPS) into the cache, in parallel chunks when the
/// server supports Range requests, and returns the path of the assembled archive.
pub async fn download_rar(url: &str, opts: &DownloadOptions) -> Result<DownloadResult> {
    download_rar_with_progress(url, opts, None).await
}

/// Parses the URL, validates the options and the optional expected SHA-256.
pub(crate) fn prepare_request(url: &str, opts: &DownloadOptions) -> Result<(Url, Option<String>)> {
    validate_options(opts)?;
    let parsed = Url::parse(url).map_err(|e| Error::Url(format!("{url}: {e}")))?;
    match parsed.scheme() {
        "http" | "https" => {}
        other => {
            return Err(Error::Url(format!(
                "unsupported scheme '{other}' (only http and https are allowed)"
            )));
        }
    }
    let expected_sha = match opts.sha256.as_deref() {
        Some(raw) => {
            let sha = raw.trim().to_ascii_lowercase();
            if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(Error::InvalidOption(
                    "sha256 must be exactly 64 hexadecimal characters".into(),
                ));
            }
            Some(sha)
        }
        None => None,
    };
    Ok((parsed, expected_sha))
}

/// Like [`download_rar`], reporting progress to `observer` and honoring its
/// cancellation requests.
pub async fn download_rar_with_progress(
    url: &str,
    opts: &DownloadOptions,
    observer: Option<Arc<dyn DownloadObserver>>,
) -> Result<DownloadResult> {
    let observer: Arc<dyn DownloadObserver> = observer.unwrap_or_else(|| Arc::new(NoopObserver));
    validate_options(opts)?;
    if observer.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let (parsed, expected_sha) = prepare_request(url, opts)?;

    let client = build_client(opts)?;
    let headers = build_headers(opts)?;
    let work_dir = work_dir_for(&opts.cache_dir, url);
    tokio::fs::create_dir_all(&work_dir).await?;
    let archive_path = work_dir.join(archive_filename(&parsed));

    let probe = probe_remote(&client, url, &headers, opts.timeout).await?;
    match (probe.ranges, probe.total) {
        (true, Some(total)) if total > 0 => {
            let chunk_size = opts.chunk_size.unwrap_or_else(|| auto_chunk_size(total));
            let sha = expected_sha.as_deref();
            download_chunked(
                &client,
                url,
                &headers,
                opts,
                &work_dir,
                &archive_path,
                total,
                chunk_size,
                sha,
                &observer,
            )
            .await
        }
        (_, Some(0)) => Err(Error::Protocol("remote archive is empty".into())),
        (ranges, total) => {
            if !opts.quiet {
                if total.is_none() {
                    eprintln!("server did not report a size; using single-stream download");
                } else if !ranges {
                    eprintln!(
                        "server does not support Range requests; using single-stream download"
                    );
                }
            }
            stream_fallback(
                &client,
                url,
                &headers,
                opts,
                &work_dir,
                &archive_path,
                total,
                expected_sha.as_deref(),
                &observer,
            )
            .await
        }
    }
}

pub(crate) fn validate_options(opts: &DownloadOptions) -> Result<()> {
    if opts.concurrency == 0 {
        return Err(Error::InvalidOption("concurrency must be at least 1".into()));
    }
    if opts.chunk_size == Some(0) {
        return Err(Error::InvalidOption("chunk_size must be greater than 0".into()));
    }
    if opts.timeout.is_zero() {
        return Err(Error::InvalidOption("timeout must be greater than 0".into()));
    }
    Ok(())
}

pub(crate) fn build_client(opts: &DownloadOptions) -> Result<Client> {
    Ok(Client::builder()
        .user_agent(opts.user_agent.clone())
        .connect_timeout(opts.timeout)
        .read_timeout(opts.timeout)
        .danger_accept_invalid_certs(opts.insecure)
        .build()?)
}

pub(crate) fn build_headers(opts: &DownloadOptions) -> Result<HeaderMap> {
    let mut map = HeaderMap::new();
    // Ask intermediaries not to compress: byte ranges must map 1:1 to the archive.
    map.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
    for (name, value) in &opts.headers {
        let name = HeaderName::from_bytes(name.trim().as_bytes())
            .map_err(|e| Error::InvalidOption(format!("invalid header name '{name}': {e}")))?;
        let value = HeaderValue::from_str(value.trim())
            .map_err(|e| Error::InvalidOption(format!("invalid header value: {e}")))?;
        map.append(name, value);
    }
    Ok(map)
}

pub(crate) fn work_dir_for(cache_dir: &Path, url: &str) -> PathBuf {
    let digest = hex(&Sha256::digest(url.as_bytes()));
    cache_dir.join(&digest[..16])
}

pub(crate) fn archive_filename(parsed: &Url) -> String {
    let raw = parsed
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .unwrap_or("");
    let mut name: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    while name.starts_with('.') {
        name.remove(0);
    }
    if name.is_empty() {
        name = "archive.rar".into();
    }
    if name.len() > 80 {
        name = name[name.len() - 80..].to_string();
    }
    name
}

pub(crate) struct Probe {
    pub(crate) total: Option<u64>,
    pub(crate) ranges: bool,
}

/// Probes the remote file with `Range: bytes=0-0` (safer than HEAD, which many
/// servers or signed URLs do not support).
pub(crate) async fn probe_remote(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    timeout: Duration,
) -> Result<Probe> {
    let mut probe_headers = headers.clone();
    probe_headers.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
    let resp = client
        .get(url)
        .headers(probe_headers)
        .timeout(timeout)
        .send()
        .await?;
    let status = resp.status();

    if status == StatusCode::PARTIAL_CONTENT {
        let total = resp
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range)
            .and_then(|(_, _, total)| total);
        drop(resp);
        return match total {
            Some(0) => Err(Error::Protocol("remote archive is empty".into())),
            Some(total) => Ok(Probe {
                total: Some(total),
                ranges: true,
            }),
            // Ranges are supported but the total length is unknown: streaming is
            // the only option.
            None => Ok(Probe {
                total: None,
                ranges: false,
            }),
        };
    }

    if status.is_success() {
        // Server ignored the Range header and started sending the whole body.
        let total = content_length(resp.headers());
        drop(resp);
        return Ok(Probe {
            total,
            ranges: false,
        });
    }

    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        drop(resp);
        let resp = client
            .get(url)
            .headers(headers.clone())
            .timeout(timeout)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::HttpStatus {
                status: status.as_u16(),
                url: url.to_string(),
            });
        }
        let total = content_length(resp.headers());
        drop(resp);
        return Ok(Probe {
            total,
            ranges: false,
        });
    }

    Err(Error::HttpStatus {
        status: status.as_u16(),
        url: url.to_string(),
    })
}

pub(crate) fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
}

/// Parses `Content-Range: bytes START-END/TOTAL` (`TOTAL` may be `*`).
pub(crate) fn parse_content_range(value: &str) -> Option<(u64, u64, Option<u64>)> {
    let rest = value.trim().strip_prefix("bytes ")?.trim();
    let (span, total) = rest.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    let start = start.trim().parse().ok()?;
    let end = end.trim().parse().ok()?;
    let total = match total.trim() {
        "*" => None,
        t => Some(t.parse().ok()?),
    };
    Some((start, end, total))
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Chunk {
    pub(crate) index: usize,
    /// Inclusive start offset.
    pub(crate) start: u64,
    /// Exclusive end offset.
    pub(crate) end: u64,
}

impl Chunk {
    pub(crate) fn len(&self) -> u64 {
        self.end - self.start
    }

    pub(crate) fn range_header(&self) -> String {
        format!("bytes={}-{}", self.start, self.end - 1)
    }
}

pub(crate) fn chunk_file(chunks_dir: &Path, index: usize) -> PathBuf {
    chunks_dir.join(format!("{index:08}.part"))
}

pub(crate) fn chunk_tmp(chunks_dir: &Path, index: usize) -> PathBuf {
    chunks_dir.join(format!("{index:08}.part.tmp"))
}

/// Splits a known total size into chunks, enforcing the chunk-count cap.
pub(crate) fn plan_chunks(total: u64, chunk_size: u64) -> Result<Vec<Chunk>> {
    let n_chunks = usize::try_from(total.div_ceil(chunk_size))
        .map_err(|_| Error::InvalidOption("chunk size too small".into()))?;
    if n_chunks > MAX_CHUNKS {
        return Err(Error::InvalidOption(format!(
            "chunk size {chunk_size} produces {n_chunks} chunks (max {MAX_CHUNKS}); use a larger chunk size"
        )));
    }
    Ok((0..n_chunks)
        .map(|index| {
            let start = index as u64 * chunk_size;
            let end = (start + chunk_size).min(total);
            Chunk { index, start, end }
        })
        .collect())
}

#[allow(clippy::too_many_arguments)]
async fn download_chunked(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    opts: &DownloadOptions,
    work_dir: &Path,
    archive_path: &Path,
    total: u64,
    chunk_size: u64,
    expected_sha: Option<&str>,
    observer: &Arc<dyn DownloadObserver>,
) -> Result<DownloadResult> {
    if observer.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let n_chunks = usize::try_from(total.div_ceil(chunk_size))
        .map_err(|_| Error::InvalidOption("chunk size too small".into()))?;
    if n_chunks > MAX_CHUNKS {
        return Err(Error::InvalidOption(format!(
            "chunk size {chunk_size} produces {n_chunks} chunks (max {MAX_CHUNKS}); use a larger chunk size"
        )));
    }
    let chunks: Vec<Chunk> = (0..n_chunks)
        .map(|index| {
            let start = index as u64 * chunk_size;
            let end = (start + chunk_size).min(total);
            Chunk { index, start, end }
        })
        .collect();
    let chunks_dir = work_dir.join("chunks");
    observer.on_plan(&DownloadPlan {
        total: Some(total),
        ranges_supported: true,
        chunk_size,
        chunks: n_chunks,
    });

    // Invalidate cached chunks when the download plan changed.
    let plan = format!("{url}\n{total}\n{chunk_size}\n");
    let meta_path = work_dir.join("plan.meta");
    let cached_plan = tokio::fs::read_to_string(&meta_path).await.unwrap_or_default();
    if cached_plan != plan {
        let _ = tokio::fs::remove_dir_all(&chunks_dir).await;
        let _ = tokio::fs::remove_file(archive_path).await;
        tokio::fs::create_dir_all(&chunks_dir).await?;
        tokio::fs::write(&meta_path, &plan).await?;
    } else {
        tokio::fs::create_dir_all(&chunks_dir).await?;
    }

    // Fast path: a previously assembled archive that is still valid.
    if let Ok(meta) = tokio::fs::metadata(archive_path).await {
        if meta.len() == total {
            let digest = sha256_file(archive_path).await?;
            if expected_sha.is_none_or(|want| want == digest) {
                if !opts.quiet {
                    eprintln!("reusing complete archive {}", archive_path.display());
                }
                observer.on_progress(total, Some(total));
                return Ok(DownloadResult {
                    archive_path: archive_path.to_path_buf(),
                    work_dir: work_dir.to_path_buf(),
                    url: url.to_string(),
                    total_size: total,
                    chunk_size,
                    chunks: n_chunks,
                    reused_chunks: n_chunks,
                    downloaded_bytes: 0,
                    ranges_supported: true,
                    sha256: digest,
                    kind: TransferKind::Archive,
                });
            }
            let _ = tokio::fs::remove_file(archive_path).await;
        }
    }

    // Reuse complete chunks left by an interrupted run.
    let mut pending = Vec::with_capacity(n_chunks);
    let mut reused_chunks = 0usize;
    let mut reused_bytes = 0u64;
    for chunk in &chunks {
        let final_path = chunk_file(&chunks_dir, chunk.index);
        let tmp_path = chunk_tmp(&chunks_dir, chunk.index);
        let _ = tokio::fs::remove_file(&tmp_path).await;
        match tokio::fs::metadata(&final_path).await {
            Ok(meta) if meta.len() == chunk.len() => {
                reused_chunks += 1;
                reused_bytes += chunk.len();
            }
            Ok(_) => {
                let _ = tokio::fs::remove_file(&final_path).await;
                pending.push(*chunk);
            }
            Err(_) => pending.push(*chunk),
        }
    }
    if !opts.quiet {
        if reused_chunks > 0 {
            eprintln!(
                "resuming: {reused_chunks}/{n_chunks} chunks already cached ({})",
                human_bytes(reused_bytes)
            );
        }
        eprintln!(
            "downloading {} in {n_chunks} chunk(s) of {} (up to {} parallel)",
            human_bytes(total),
            human_bytes(chunk_size),
            opts.concurrency
        );
    }

    let downloaded_bytes = Arc::new(AtomicU64::new(0));
    let completed = Arc::new(AtomicUsize::new(reused_chunks));
    let progress_bytes = Arc::new(AtomicU64::new(reused_bytes));
    observer.on_progress(reused_bytes, Some(total));
    if !pending.is_empty() {
        let tasks = pending.into_iter().map(|chunk| {
            let client = client.clone();
            let url = url.to_string();
            let headers = headers.clone();
            let chunks_dir = chunks_dir.clone();
            let downloaded_bytes = Arc::clone(&downloaded_bytes);
            let completed = Arc::clone(&completed);
            let progress_bytes = Arc::clone(&progress_bytes);
            let observer = Arc::clone(observer);
            let retries = opts.retries;
            let quiet = opts.quiet;
            async move {
                let final_path = chunk_file(&chunks_dir, chunk.index);
                let tmp_path = chunk_tmp(&chunks_dir, chunk.index);
                let mut attempt = 0u32;
                loop {
                    attempt += 1;
                    if observer.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    match fetch_chunk(
                        &client,
                        &url,
                        &headers,
                        &chunk,
                        &tmp_path,
                        observer.as_ref(),
                        &progress_bytes,
                        total,
                    )
                    .await
                    {
                        Ok(written) => {
                            tokio::fs::rename(&tmp_path, &final_path).await?;
                            downloaded_bytes.fetch_add(written, Ordering::Relaxed);
                            let done = completed.fetch_add(1, Ordering::Relaxed) + 1;
                            if !quiet {
                                eprintln!(
                                    "  chunk {done}/{n_chunks} ok (bytes {}..{}, {})",
                                    chunk.start,
                                    chunk.end - 1,
                                    human_bytes(chunk.len())
                                );
                            }
                            return Ok::<(), Error>(());
                        }
                        Err(err) => {
                            let _ = tokio::fs::remove_file(&tmp_path).await;
                            if attempt > retries || !err.is_retryable() {
                                return Err(err);
                            }
                            let delay = backoff(attempt);
                            if !quiet {
                                eprintln!(
                                    "  chunk {}/{n_chunks} attempt {attempt} failed: {err}; retrying in {} ms",
                                    chunk.index + 1,
                                    delay.as_millis()
                                );
                            }
                            observer.on_retry(&format!(
                                "chunk {}/{}: {err}",
                                chunk.index + 1,
                                n_chunks
                            ));
                            tokio::time::sleep(delay).await;
                        }
                    }
                }
            }
        });
        stream::iter(tasks)
            .buffer_unordered(opts.concurrency)
            .try_collect::<Vec<()>>()
            .await?;
    }

    assemble(archive_path, &chunks_dir, &chunks).await?;
    let digest = sha256_file(archive_path).await?;
    if let Some(want) = expected_sha {
        if want != digest {
            let _ = tokio::fs::remove_file(archive_path).await;
            let _ = tokio::fs::remove_dir_all(&chunks_dir).await;
            return Err(Error::DigestMismatch {
                expected: want.to_string(),
                actual: digest,
            });
        }
    }

    Ok(DownloadResult {
        archive_path: archive_path.to_path_buf(),
        work_dir: work_dir.to_path_buf(),
        url: url.to_string(),
        total_size: total,
        chunk_size,
        chunks: n_chunks,
        reused_chunks,
        downloaded_bytes: downloaded_bytes.load(Ordering::Relaxed),
        ranges_supported: true,
        sha256: digest,
        kind: TransferKind::Archive,
    })
}

/// Fetches one byte range into `tmp_path`; the file is renamed into place only
/// after its length has been validated, making chunk completion atomic.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn fetch_chunk(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    chunk: &Chunk,
    tmp_path: &Path,
    observer: &dyn DownloadObserver,
    progress: &AtomicU64,
    total: u64,
) -> Result<u64> {
    let mut written = 0u64;
    let outcome: Result<u64> = async {
        let mut request_headers = headers.clone();
        request_headers.insert(
            RANGE,
            HeaderValue::from_str(&chunk.range_header())
                .map_err(|e| Error::InvalidOption(format!("invalid range header: {e}")))?,
        );
        let mut resp = client.get(url).headers(request_headers).send().await?;
        let status = resp.status();
        if status != StatusCode::PARTIAL_CONTENT {
            return Err(if status.is_success() {
                Error::Protocol(format!(
                    "server ignored Range for {} (HTTP {})",
                    chunk.range_header(),
                    status.as_u16()
                ))
            } else {
                Error::HttpStatus {
                    status: status.as_u16(),
                    url: url.to_string(),
                }
            });
        }
        if let Some(cr) = resp.headers().get(CONTENT_RANGE).and_then(|v| v.to_str().ok()) {
            if let Some((start, end, _)) = parse_content_range(cr) {
                if start != chunk.start || end + 1 != chunk.end {
                    return Err(Error::Protocol(format!(
                        "Content-Range mismatch for {}: got '{cr}'",
                        chunk.range_header()
                    )));
                }
            }
        }

        let expected = chunk.len();
        let mut file = tokio::fs::File::create(tmp_path).await?;
        while let Some(bytes) = resp.chunk().await? {
            if observer.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = bytes.len() as u64;
            if written + len > expected {
                return Err(Error::Protocol(format!(
                    "chunk {} is larger than the expected {expected} bytes",
                    chunk.index
                )));
            }
            written += len;
            let done = progress.fetch_add(len, Ordering::Relaxed) + len;
            observer.on_progress(done.min(total), Some(total));
            file.write_all(&bytes).await?;
        }
        file.flush().await?;
        file.sync_all().await?;
        if written != expected {
            return Err(Error::Protocol(format!(
                "short chunk {}: got {written} of {expected} bytes",
                chunk.index
            )));
        }
        Ok(written)
    }
    .await;
    if outcome.is_err() {
        // Bytes read by a failed attempt never become visible progress.
        progress.fetch_sub(written, Ordering::Relaxed);
    }
    outcome
}

async fn assemble(archive_path: &Path, chunks_dir: &Path, chunks: &[Chunk]) -> Result<()> {
    if archive_path.exists() {
        let _ = tokio::fs::remove_file(archive_path).await;
    }
    if chunks.len() == 1 {
        tokio::fs::rename(chunk_file(chunks_dir, 0), archive_path).await?;
        return Ok(());
    }
    let mut out = tokio::fs::File::create(archive_path).await?;
    for chunk in chunks {
        let mut src = tokio::fs::File::open(chunk_file(chunks_dir, chunk.index)).await?;
        let copied = tokio::io::copy(&mut src, &mut out).await?;
        if copied != chunk.len() {
            return Err(Error::Protocol(format!(
                "cached chunk {} has {copied} bytes, expected {}",
                chunk.index,
                chunk.len()
            )));
        }
    }
    out.flush().await?;
    Ok(())
}

/// Single-stream fallback for servers without Range support or unknown size.
#[allow(clippy::too_many_arguments)]
async fn stream_fallback(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    opts: &DownloadOptions,
    work_dir: &Path,
    archive_path: &Path,
    expected_total: Option<u64>,
    expected_sha: Option<&str>,
    observer: &Arc<dyn DownloadObserver>,
) -> Result<DownloadResult> {
    observer.on_plan(&DownloadPlan {
        total: expected_total,
        ranges_supported: false,
        chunk_size: 0,
        chunks: 1,
    });
    observer.on_progress(0, expected_total);
    let tmp_path = work_dir.join("archive.download.tmp");
    let mut attempt = 0u32;
    let (written, digest) = loop {
        attempt += 1;
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let outcome: Result<(u64, String)> = async {
            let (written, digest) = stream_once(
                client,
                url,
                headers,
                opts.timeout,
                expected_total,
                &tmp_path,
                observer.as_ref(),
            )
            .await?;
            if let Some(total) = expected_total {
                if written != total {
                    return Err(Error::Protocol(format!(
                        "incomplete download: got {written} of {total} bytes"
                    )));
                }
            }
            if let Some(want) = expected_sha {
                if want != digest {
                    return Err(Error::DigestMismatch {
                        expected: want.to_string(),
                        actual: digest,
                    });
                }
            }
            Ok((written, digest))
        }
        .await;
        match outcome {
            Ok(value) => break value,
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                if attempt > opts.retries || !err.is_retryable() {
                    return Err(err);
                }
                let delay = backoff(attempt);
                if !opts.quiet {
                    eprintln!(
                        "  download attempt {attempt} failed: {err}; retrying in {} ms",
                        delay.as_millis()
                    );
                }
                observer.on_retry(&format!("download attempt {attempt}: {err}"));
                tokio::time::sleep(delay).await;
            }
        }
    };

    if archive_path.exists() {
        let _ = tokio::fs::remove_file(archive_path).await;
    }
    tokio::fs::rename(&tmp_path, archive_path).await?;

    Ok(DownloadResult {
        archive_path: archive_path.to_path_buf(),
        work_dir: work_dir.to_path_buf(),
        url: url.to_string(),
        total_size: expected_total.unwrap_or(written),
        chunk_size: written.max(1),
        chunks: 1,
        reused_chunks: 0,
        downloaded_bytes: written,
        ranges_supported: false,
        sha256: digest,
        kind: TransferKind::Archive,
    })
}

#[allow(clippy::too_many_arguments)]
async fn stream_once(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    _timeout: Duration,
    expected_total: Option<u64>,
    tmp_path: &Path,
    observer: &dyn DownloadObserver,
) -> Result<(u64, String)> {
    // Sem `.timeout()` por requisição: ele limitaria o corpo inteiro, não a
    // inatividade. `ClientBuilder::read_timeout` cuida de conexões travadas.
    let mut resp = client.get(url).headers(headers.clone()).send().await?;
    let status = resp.status();
    if !status.is_success() {
        return Err(Error::HttpStatus {
            status: status.as_u16(),
            url: url.to_string(),
        });
    }
    let header_len = content_length(resp.headers());
    let progress_total = expected_total.or(header_len);
    let mut file = tokio::fs::File::create(tmp_path).await?;
    let mut hasher = Sha256::new();
    let mut written = 0u64;
    while let Some(bytes) = resp.chunk().await? {
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }
        file.write_all(&bytes).await?;
        hasher.update(&bytes);
        written += bytes.len() as u64;
        observer.on_progress(written, progress_total);
    }
    file.flush().await?;
    file.sync_all().await?;
    if let Some(len) = header_len {
        if written != len {
            return Err(Error::Protocol(format!(
                "incomplete download: got {written} of {len} bytes"
            )));
        }
    }
    Ok((written, hex(&hasher.finalize())))
}

/// Computes the SHA-256 of a file (lower-case hex).
pub async fn sha256_file(path: &Path) -> Result<String> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let read = file.read(&mut buf).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buf[..read]);
    }
    Ok(hex(&hasher.finalize()))
}

pub(crate) fn backoff(attempt: u32) -> Duration {
    let exp = attempt.saturating_sub(1).min(5);
    let base_ms = 200u64.saturating_mul(1u64 << exp);
    let jitter = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.subsec_nanos() as u64) % 200)
        .unwrap_or(0);
    Duration::from_millis((base_ms + jitter).min(10_000))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Formats a byte count in binary units.
pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.2} {}", UNITS[unit])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_chunk_size_is_clamped_and_aligned() {
        assert_eq!(auto_chunk_size(0), MIN_AUTO_CHUNK);
        assert_eq!(auto_chunk_size(600 * 1024), MIN_AUTO_CHUNK);
        // 40 MiB / 64 = 640 KiB -> rounded up to 640 KiB (multiple of 64 KiB).
        assert_eq!(auto_chunk_size(40 * 1024 * 1024), 640 * 1024);
        assert_eq!(auto_chunk_size(100 * 1024 * 1024 * 1024), MAX_AUTO_CHUNK);
        assert_eq!(auto_chunk_size(123_456_789) % ALIGN, 0);
    }

    #[test]
    fn parses_content_range() {
        assert_eq!(
            parse_content_range("bytes 0-0/1234"),
            Some((0, 0, Some(1234)))
        );
        assert_eq!(
            parse_content_range("bytes 100-199/*"),
            Some((100, 199, None))
        );
        assert_eq!(parse_content_range("items 0-1/2"), None);
    }

    #[test]
    fn sanitizes_archive_filename() {
        let url = Url::parse("https://example.com/files/my%20archive.rar?x=1").unwrap();
        assert_eq!(archive_filename(&url), "my_20archive.rar");
        let url = Url::parse("https://example.com/").unwrap();
        assert_eq!(archive_filename(&url), "archive.rar");
    }
}
