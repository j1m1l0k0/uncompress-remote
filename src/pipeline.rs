//! Streaming "download and extract" pipeline.
//!
//! TAR and TAR.GZ archives are extracted **while they are still downloading**:
//! the downloader writes the archive sequentially into a growing file in the
//! cache directory (parallel chunks are appended in order as they complete)
//! and a blocking extractor reads that file as bytes become available, so
//! files appear in the destination in real time.
//!
//! RAR archives cannot be decoded from a partial stream (the decoder needs
//! random access to the complete archive), so they are extracted as soon as
//! the download finishes.
//!
//! [`download_and_extract`] must run on a multi-threaded Tokio runtime (the
//! CLI and the GUI both do): extraction runs on a blocking thread while the
//! download continues on the runtime.

use std::{
    fs::File,
    io::{self, BufReader, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use flate2::read::MultiGzDecoder;
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{
    Client,
    header::{HeaderMap, RANGE},
};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::{
    download::{self, Chunk, DownloadObserver, DownloadOptions, DownloadPlan, DownloadResult, TransferKind},
    error::{Error, Result},
    extract::{
        self, ArchiveFormat, ExtractObserver, ExtractOptions, ExtractReport, RAR4_MAGIC,
        RAR5_MAGIC, is_tar_header, read_up_to,
    },
    tar_extract,
};

/// Result of [`download_and_extract`].
#[derive(Debug, Clone)]
pub struct ExtractDownloadResult {
    /// Outcome of the extraction.
    pub report: ExtractReport,
    /// Download bookkeeping (chunks, sizes, SHA-256, cache location).
    pub download: DownloadResult,
    /// `true` when members were extracted in real time while the archive was
    /// still downloading (TAR / TAR.GZ). `false` for RAR and cache reuse.
    pub streaming: bool,
}

struct NoopDownloadObserver;
impl DownloadObserver for NoopDownloadObserver {}

struct NoopExtractObserver;
impl ExtractObserver for NoopExtractObserver {}

/// Downloads `url` (chunked when the server supports Range requests, single
/// stream otherwise) and extracts it in the same step.
///
/// TAR and TAR.GZ archives are extracted in real time while the download is
/// still in progress; RAR archives are extracted once the archive is complete.
/// On error or cancellation cached chunks are kept so a later call can resume.
pub async fn download_and_extract(
    url: &str,
    download_opts: &DownloadOptions,
    extract_opts: &ExtractOptions,
    download_observer: Option<Arc<dyn DownloadObserver>>,
    extract_observer: Option<Arc<dyn ExtractObserver>>,
) -> Result<ExtractDownloadResult> {
    let dl_obs: Arc<dyn DownloadObserver> =
        download_observer.unwrap_or_else(|| Arc::new(NoopDownloadObserver));
    let ex_obs: Arc<dyn ExtractObserver> =
        extract_observer.unwrap_or_else(|| Arc::new(NoopExtractObserver));
    download::validate_options(download_opts)?;
    // Primeiro tenta o protocolo privado do modo servidor (pasta + control.hash).
    // Se a URL não responder a esse handshake, segue com RAR/TAR/TAR.GZ.
    if let Some(result) = crate::remote_dir::try_download_directory(
        url,
        download_opts,
        extract_opts,
        &dl_obs,
        &ex_obs,
    )
    .await?
    {
        return Ok(result);
    }
    if dl_obs.is_cancelled() || ex_obs.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let (parsed, expected_sha) = download::prepare_request(url, download_opts)?;
    let client = download::build_client(download_opts)?;
    let headers = download::build_headers(download_opts)?;
    let work_dir = download::work_dir_for(&download_opts.cache_dir, url);
    tokio::fs::create_dir_all(&work_dir).await?;
    let archive_path = work_dir.join(download::archive_filename(&parsed));

    let probe = download::probe_remote(&client, url, &headers, download_opts.timeout).await?;
    match (probe.ranges, probe.total) {
        (true, Some(total)) if total > 0 => {
            let chunk_size = download_opts
                .chunk_size
                .unwrap_or_else(|| download::auto_chunk_size(total));
            chunked_and_extract(
                client,
                url,
                headers,
                download_opts,
                &work_dir,
                &archive_path,
                total,
                chunk_size,
                expected_sha.as_deref(),
                extract_opts,
                &dl_obs,
                &ex_obs,
            )
            .await
        }
        (_, Some(0)) => Err(Error::Protocol("remote archive is empty".into())),
        (ranges, total) => {
            if !download_opts.quiet {
                if total.is_none() {
                    eprintln!("server did not report a size; using single-stream download");
                } else if !ranges {
                    eprintln!(
                        "server does not support Range requests; using single-stream download"
                    );
                }
            }
            single_stream_and_extract(
                client,
                url,
                &headers,
                download_opts,
                &work_dir,
                &archive_path,
                total,
                expected_sha.as_deref(),
                extract_opts,
                &dl_obs,
                &ex_obs,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// Growing file shared between the downloader (producer) and the extractor
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopReason {
    /// The downloader failed (the real error is reported by the download task).
    ProducerFailed,
    /// The user cancelled the operation.
    Cancelled,
    /// The extractor failed on its own (bad archive, unsafe path, ...).
    ConsumerAborted,
}

struct GrowState {
    /// Bytes written and flushed sequentially at the start of the growing file.
    available: u64,
    /// Producer finished writing the whole archive.
    finished: bool,
    /// Chunk completion flags (chunked mode only).
    ready: Vec<bool>,
    stop: Option<StopReason>,
}

struct GrowShared {
    state: Mutex<GrowState>,
    cv: Condvar,
}

impl GrowShared {
    fn new(ready: Vec<bool>) -> Self {
        Self {
            state: Mutex::new(GrowState {
                available: 0,
                finished: false,
                ready,
                stop: None,
            }),
            cv: Condvar::new(),
        }
    }

    fn mark_ready(&self, index: usize) {
        let mut st = self.state.lock().unwrap();
        st.ready[index] = true;
        drop(st);
        self.cv.notify_all();
    }

    fn publish(&self, available: u64) {
        let mut st = self.state.lock().unwrap();
        st.available = available;
        drop(st);
        self.cv.notify_all();
    }

    fn finish(&self) {
        let mut st = self.state.lock().unwrap();
        st.finished = true;
        drop(st);
        self.cv.notify_all();
    }

    fn stop(&self, reason: StopReason) {
        let mut st = self.state.lock().unwrap();
        if st.stop.is_none() {
            st.stop = Some(reason);
        }
        drop(st);
        self.cv.notify_all();
    }

    fn is_stopped(&self) -> bool {
        self.state.lock().unwrap().stop.is_some()
    }
}

/// Reader over a file that is still being written sequentially. `read` blocks
/// until enough bytes are available (or the producer finished / stopped).
struct GrowingReader {
    file: File,
    offset: u64,
    shared: Arc<GrowShared>,
}

impl GrowingReader {
    fn open(path: &Path, shared: Arc<GrowShared>) -> io::Result<Self> {
        Ok(Self {
            file: File::open(path)?,
            offset: 0,
            shared,
        })
    }
}

impl Read for GrowingReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let st = self.shared.state.lock().unwrap();
            if self.offset < st.available {
                let want = ((st.available - self.offset) as usize).min(buf.len());
                drop(st);
                let n = self.file.read(&mut buf[..want])?;
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "archive stream file ended earlier than expected",
                    ));
                }
                self.offset += n as u64;
                return Ok(n);
            }
            if st.finished {
                return Ok(0);
            }
            if let Some(reason) = st.stop {
                return Err(io::Error::other(match reason {
                    StopReason::ProducerFailed => "download failed",
                    StopReason::Cancelled => "download cancelled",
                    StopReason::ConsumerAborted => "extraction aborted",
                }));
            }
            let (guard, _) = self
                .shared
                .cv
                .wait_timeout(st, Duration::from_millis(50))
                .unwrap_or_else(|e| e.into_inner());
            drop(guard);
        }
    }
}

/// Replays an already-read prefix (the format-detection bytes) before
/// delegating to the inner reader.
struct PrefixReader<R> {
    prefix: Vec<u8>,
    pos: usize,
    inner: R,
}

impl<R: Read> Read for PrefixReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.pos < self.prefix.len() {
            let n = (self.prefix.len() - self.pos).min(buf.len());
            buf[..n].copy_from_slice(&self.prefix[self.pos..self.pos + n]);
            self.pos += n;
            return Ok(n);
        }
        self.inner.read(buf)
    }
}

// ---------------------------------------------------------------------------
// Extractor side (runs on a blocking thread)
// ---------------------------------------------------------------------------

enum StreamOutcome {
    /// Streaming extraction completed (TAR / TAR.GZ).
    Extracted(ExtractReport),
    /// The archive is RAR: it needs the complete file, keep downloading.
    NeedsFullFile,
}

fn stream_error(err: io::Error) -> Error {
    Error::Protocol(format!("archive stream interrupted: {err}"))
}

/// Entry point for the extractor thread: consumes the growing file, detects
/// the format from its first bytes and extracts TAR/TAR.GZ on the fly.
fn run_consumer(
    path: &Path,
    shared: Arc<GrowShared>,
    options: &ExtractOptions,
    observer: &dyn ExtractObserver,
) -> Result<StreamOutcome> {
    let result = consume_stream(path, Arc::clone(&shared), options, observer);
    if result.is_err() {
        // Stop the downloader / assembler if they are still running.
        shared.stop(StopReason::ConsumerAborted);
    }
    result
}

fn consume_stream(
    path: &Path,
    shared: Arc<GrowShared>,
    options: &ExtractOptions,
    observer: &dyn ExtractObserver,
) -> Result<StreamOutcome> {
    let mut reader = GrowingReader::open(path, shared).map_err(stream_error)?;
    let mut head = [0u8; 512];
    let n = read_up_to(&mut reader, &mut head).map_err(stream_error)?;
    let head = &head[..n];

    if head.starts_with(RAR4_MAGIC) || head.starts_with(RAR5_MAGIC) {
        return Ok(StreamOutcome::NeedsFullFile);
    }

    if head.starts_with(&[0x1F, 0x8B]) {
        // Gzip: decompress far enough to validate the TAR header inside. The
        // decoder must see the whole gzip stream from byte 0, so replay the
        // detection bytes already read from the growing file.
        let raw = PrefixReader {
            prefix: head.to_vec(),
            pos: 0,
            inner: reader,
        };
        let mut decoder = MultiGzDecoder::new(BufReader::with_capacity(128 * 1024, raw));
        let mut tar_head = [0u8; 512];
        let got = read_up_to(&mut decoder, &mut tar_head).map_err(stream_error)?;
        if !is_tar_header(&tar_head[..got]) {
            return Err(Error::UnsupportedFormat(
                "gzip stream does not contain a TAR archive".into(),
            ));
        }
        let prefix = tar_head[..got].to_vec();
        let reader: Box<dyn Read> = Box::new(BufReader::with_capacity(
            128 * 1024,
            PrefixReader {
                prefix,
                pos: 0,
                inner: decoder,
            },
        ));
        observer.on_streaming(ArchiveFormat::TarGz);
        return tar_extract::extract_tar_stream(reader, options, Some(observer))
            .map(StreamOutcome::Extracted);
    }

    if is_tar_header(head) {
        let prefix = head.to_vec();
        let reader: Box<dyn Read> = Box::new(BufReader::with_capacity(
            128 * 1024,
            PrefixReader {
                prefix,
                pos: 0,
                inner: reader,
            },
        ));
        observer.on_streaming(ArchiveFormat::Tar);
        return tar_extract::extract_tar_stream(reader, options, Some(observer))
            .map(StreamOutcome::Extracted);
    }

    Err(Error::UnsupportedFormat(
        "unrecognized archive (expected RAR, TAR or TAR.GZ)".into(),
    ))
}

// ---------------------------------------------------------------------------
// Chunked mode: parallel chunk workers + in-order assembler + live extractor
// ---------------------------------------------------------------------------

/// Appends completed chunks to the growing file in order, hashing the whole
/// archive along the way. Returns the archive's SHA-256 (lower-case hex).
fn run_assembler(
    chunks_dir: PathBuf,
    chunks: Vec<Chunk>,
    partial_path: PathBuf,
    shared: Arc<GrowShared>,
) -> Result<String> {
    let file = File::create(&partial_path)?;
    let mut writer = io::BufWriter::with_capacity(256 * 1024, file);
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 128 * 1024];
    let mut available = 0u64;

    for chunk in &chunks {
        {
            let mut st = shared.state.lock().unwrap();
            loop {
                if st.stop.is_some() {
                    return Err(Error::Cancelled);
                }
                if st.ready[chunk.index] {
                    break;
                }
                st = shared
                    .cv
                    .wait_timeout(st, Duration::from_millis(50))
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }
        let mut src = File::open(download::chunk_file(&chunks_dir, chunk.index))?;
        let mut remaining = chunk.len();
        while remaining > 0 {
            let want = (buf.len() as u64).min(remaining) as usize;
            let n = src.read(&mut buf[..want])?;
            if n == 0 {
                return Err(Error::Protocol(format!(
                    "cached chunk {} is shorter than expected",
                    chunk.index
                )));
            }
            writer.write_all(&buf[..n])?;
            hasher.update(&buf[..n]);
            remaining -= n as u64;
        }
        available += chunk.len();
        writer.flush()?;
        shared.publish(available);
    }
    writer.flush()?;
    shared.finish();
    Ok(download::hex(&hasher.finalize()))
}

/// Download observer wrapper that also reports "cancelled" once the gate is
/// stopped (user cancel, download failure or an extractor abort).
struct GatedDownloadObserver {
    inner: Arc<dyn DownloadObserver>,
    shared: Arc<GrowShared>,
}

impl DownloadObserver for GatedDownloadObserver {
    fn on_plan(&self, plan: &DownloadPlan) {
        self.inner.on_plan(plan);
    }
    fn on_progress(&self, downloaded: u64, total: Option<u64>) {
        self.inner.on_progress(downloaded, total);
    }
    fn on_retry(&self, message: &str) {
        self.inner.on_retry(message);
    }
    fn is_cancelled(&self) -> bool {
        self.inner.is_cancelled() || self.shared.is_stopped()
    }
}

struct ChunkedCtx {
    client: Client,
    url: String,
    headers: HeaderMap,
    chunks_dir: PathBuf,
    chunks: Vec<Chunk>,
    total: u64,
    retries: u32,
    concurrency: usize,
    quiet: bool,
    outer: Arc<dyn DownloadObserver>,
    shared: Arc<GrowShared>,
}

/// Downloads the pending chunks in parallel (same retry/backoff policy as
/// [`download::download_rar`]) and marks each one ready for the assembler.
async fn run_chunk_workers(
    ctx: Arc<ChunkedCtx>,
    pending: Vec<Chunk>,
    progress_bytes: Arc<AtomicU64>,
) -> Result<u64> {
    let gated: Arc<dyn DownloadObserver> = Arc::new(GatedDownloadObserver {
        inner: Arc::clone(&ctx.outer),
        shared: Arc::clone(&ctx.shared),
    });
    let downloaded_bytes = Arc::new(AtomicU64::new(0));
    let n_chunks = ctx.chunks.len();

    let result: Result<u64> = async {
        if !pending.is_empty() {
            let tasks = pending.into_iter().map(|chunk| {
                let ctx = Arc::clone(&ctx);
                let gated = Arc::clone(&gated);
                let downloaded_bytes = Arc::clone(&downloaded_bytes);
                let progress_bytes = Arc::clone(&progress_bytes);
                async move {
                    let final_path = download::chunk_file(&ctx.chunks_dir, chunk.index);
                    let tmp_path = download::chunk_tmp(&ctx.chunks_dir, chunk.index);
                    let mut attempt = 0u32;
                    loop {
                        attempt += 1;
                        if gated.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        match download::fetch_chunk(
                            &ctx.client,
                            &ctx.url,
                            &ctx.headers,
                            &chunk,
                            &tmp_path,
                            gated.as_ref(),
                            &progress_bytes,
                            ctx.total,
                        )
                        .await
                        {
                            Ok(written) => {
                                tokio::fs::rename(&tmp_path, &final_path).await?;
                                downloaded_bytes.fetch_add(written, Ordering::Relaxed);
                                ctx.shared.mark_ready(chunk.index);
                                if !ctx.quiet {
                                    eprintln!(
                                        "  chunk {}/{} ok (bytes {}..{}, {})",
                                        chunk.index + 1,
                                        n_chunks,
                                        chunk.start,
                                        chunk.end - 1,
                                        download::human_bytes(chunk.len())
                                    );
                                }
                                return Ok::<(), Error>(());
                            }
                            Err(err) => {
                                let _ = tokio::fs::remove_file(&tmp_path).await;
                                if attempt > ctx.retries || !err.is_retryable() {
                                    return Err(err);
                                }
                                let delay = download::backoff(attempt);
                                if !ctx.quiet {
                                    eprintln!(
                                        "  chunk {}/{n_chunks} attempt {attempt} failed: {err}; retrying in {} ms",
                                        chunk.index + 1,
                                        delay.as_millis()
                                    );
                                }
                                ctx.outer.on_retry(&format!(
                                    "chunk {}/{}: {err}",
                                    chunk.index + 1,
                                    n_chunks
                                ));
                                if sleep_unless_cancelled(gated.as_ref(), delay).await {
                                    return Err(Error::Cancelled);
                                }
                            }
                        }
                    }
                }
            });
            stream::iter(tasks)
                .buffer_unordered(ctx.concurrency)
                .try_collect::<Vec<()>>()
                .await?;
        }
        Ok(downloaded_bytes.load(Ordering::Relaxed))
    }
    .await;

    if let Err(err) = &result {
        if !matches!(err, Error::Cancelled) {
            ctx.shared.stop(StopReason::ProducerFailed);
        } else if ctx.outer.is_cancelled() {
            ctx.shared.stop(StopReason::Cancelled);
        }
        // Cancelled without a user cancel: the extractor already stopped us.
    }
    result
}

async fn join_task<T: Send + 'static>(
    task: tokio::task::JoinHandle<Result<T>>,
    what: &str,
) -> Result<T> {
    match task.await {
        Ok(res) => res,
        Err(err) => Err(Error::Protocol(format!("{what} task failed: {err}"))),
    }
}

async fn verify_digest(
    digest: &str,
    expected: Option<&str>,
    cleanup: &[PathBuf],
) -> Result<()> {
    if let Some(want) = expected {
        if want != digest {
            for path in cleanup {
                let _ = if path.is_dir() {
                    tokio::fs::remove_dir_all(path).await
                } else {
                    tokio::fs::remove_file(path).await
                };
            }
            return Err(Error::DigestMismatch {
                expected: want.to_string(),
                actual: digest.to_string(),
            });
        }
    }
    Ok(())
}

fn download_result(
    archive_path: &Path,
    work_dir: &Path,
    url: &str,
    total_size: u64,
    chunk_size: u64,
    chunks: usize,
    reused_chunks: usize,
    downloaded_bytes: u64,
    ranges_supported: bool,
    digest: String,
) -> DownloadResult {
    DownloadResult {
        archive_path: archive_path.to_path_buf(),
        work_dir: work_dir.to_path_buf(),
        url: url.to_string(),
        total_size,
        chunk_size,
        chunks,
        reused_chunks,
        downloaded_bytes,
        ranges_supported,
        sha256: digest,
        kind: TransferKind::Archive,
    }
}

#[allow(clippy::too_many_arguments)]
async fn chunked_and_extract(
    client: Client,
    url: &str,
    headers: HeaderMap,
    opts: &DownloadOptions,
    work_dir: &Path,
    archive_path: &Path,
    total: u64,
    chunk_size: u64,
    expected_sha: Option<&str>,
    extract_opts: &ExtractOptions,
    dl_obs: &Arc<dyn DownloadObserver>,
    ex_obs: &Arc<dyn ExtractObserver>,
) -> Result<ExtractDownloadResult> {
    if dl_obs.is_cancelled() || ex_obs.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let chunks = download::plan_chunks(total, chunk_size)?;
    let n_chunks = chunks.len();
    let chunks_dir = work_dir.join("chunks");
    dl_obs.on_plan(&DownloadPlan {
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

    // Fast path: a previously assembled archive that is still valid is
    // extracted directly, without touching the network.
    if let Ok(meta) = tokio::fs::metadata(archive_path).await {
        if meta.len() == total {
            let digest = download::sha256_file(archive_path).await?;
            if expected_sha.is_none_or(|want| want == digest.as_str()) {
                if !opts.quiet {
                    eprintln!("reusing complete archive {}", archive_path.display());
                }
                dl_obs.on_progress(total, Some(total));
                let archive = archive_path.to_path_buf();
                let ex_opts = extract_opts.clone();
                let ex_obs_c = Arc::clone(ex_obs);
                let report = tokio::task::spawn_blocking(move || {
                    extract::extract_archive_with_progress(
                        &archive,
                        &ex_opts,
                        Some(ex_obs_c.as_ref()),
                    )
                })
                .await
                .map_err(|e| Error::Protocol(format!("extraction task failed: {e}")))??;
                return Ok(ExtractDownloadResult {
                    report,
                    download: download_result(
                        archive_path, work_dir, url, total, chunk_size, n_chunks, n_chunks, 0,
                        true, digest,
                    ),
                    streaming: false,
                });
            }
            let _ = tokio::fs::remove_file(archive_path).await;
        } else {
            // Stale or truncated archive from an older run: never reuse it
            // (and Windows `rename` cannot replace an existing file).
            let _ = tokio::fs::remove_file(archive_path).await;
        }
    }

    // Reuse complete chunks left by an interrupted run.
    let mut ready = vec![false; n_chunks];
    let mut pending = Vec::with_capacity(n_chunks);
    let mut reused_chunks = 0usize;
    let mut reused_bytes = 0u64;
    for chunk in &chunks {
        let final_path = download::chunk_file(&chunks_dir, chunk.index);
        let tmp_path = download::chunk_tmp(&chunks_dir, chunk.index);
        let _ = tokio::fs::remove_file(&tmp_path).await;
        match tokio::fs::metadata(&final_path).await {
            Ok(meta) if meta.len() == chunk.len() => {
                ready[chunk.index] = true;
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
                download::human_bytes(reused_bytes)
            );
        }
        eprintln!(
            "downloading and extracting {} in {n_chunks} chunk(s) of {} (up to {} parallel)",
            download::human_bytes(total),
            download::human_bytes(chunk_size),
            opts.concurrency
        );
    }

    // The growing file: chunks are appended here in order while the extractor
    // reads it. It becomes the assembled archive once the download finishes.
    let partial_path = work_dir.join("archive.partial");
    let _ = tokio::fs::remove_file(&partial_path).await;
    File::create(&partial_path)?;

    let shared = Arc::new(GrowShared::new(ready));
    let progress_bytes = Arc::new(AtomicU64::new(reused_bytes));
    dl_obs.on_progress(reused_bytes, Some(total));

    let ctx = Arc::new(ChunkedCtx {
        client,
        url: url.to_string(),
        headers,
        chunks_dir: chunks_dir.clone(),
        chunks: chunks.clone(),
        total,
        retries: opts.retries,
        concurrency: opts.concurrency,
        quiet: opts.quiet,
        outer: Arc::clone(dl_obs),
        shared: Arc::clone(&shared),
    });
    let workers_task = tokio::spawn(run_chunk_workers(ctx, pending, progress_bytes));
    let assembler_task = {
        let shared = Arc::clone(&shared);
        let chunks_dir = chunks_dir.clone();
        let partial_path = partial_path.clone();
        let chunks = chunks.clone();
        tokio::task::spawn_blocking(move || {
            let res = run_assembler(chunks_dir, chunks, partial_path, Arc::clone(&shared));
            if res.is_err() {
                // Never leave the live extractor waiting on a stalled file.
                shared.stop(StopReason::ProducerFailed);
            }
            res
        })
    };
    let consumer_task = {
        let shared = Arc::clone(&shared);
        let partial_path = partial_path.clone();
        let extract_opts = extract_opts.clone();
        let ex_obs = Arc::clone(ex_obs);
        tokio::task::spawn_blocking(move || {
            run_consumer(&partial_path, shared, &extract_opts, ex_obs.as_ref())
        })
    };

    // Wait for the extractor first: it drives live extraction and, if it
    // fails, stops the download workers through the shared gate.
    let consumer_res = join_task(consumer_task, "extractor").await;
    let downloaded_res = join_task(workers_task, "download").await;
    let digest_res = join_task(assembler_task, "assembler").await;

    let make_download = |downloaded_bytes: u64, digest: String| {
        download_result(
            archive_path,
            work_dir,
            url,
            total,
            chunk_size,
            n_chunks,
            reused_chunks,
            downloaded_bytes,
            true,
            digest,
        )
    };

    match consumer_res {
        Ok(StreamOutcome::Extracted(report)) => {
            let downloaded_bytes = downloaded_res?;
            let digest = digest_res?;
            verify_digest(&digest, expected_sha, &[partial_path.clone(), chunks_dir.clone()])
                .await?;
            tokio::fs::rename(&partial_path, archive_path).await?;
            Ok(ExtractDownloadResult {
                report,
                download: make_download(downloaded_bytes, digest),
                streaming: true,
            })
        }
        Ok(StreamOutcome::NeedsFullFile) => {
            // RAR: the complete archive is needed; extract it now.
            let downloaded_bytes = downloaded_res?;
            let digest = digest_res?;
            verify_digest(&digest, expected_sha, &[partial_path.clone(), chunks_dir.clone()])
                .await?;
            tokio::fs::rename(&partial_path, archive_path).await?;
            let archive = archive_path.to_path_buf();
            let ex_opts = extract_opts.clone();
            let ex_obs_c = Arc::clone(ex_obs);
            let report = tokio::task::spawn_blocking(move || {
                extract::extract_rar_with_progress(&archive, &ex_opts, Some(ex_obs_c.as_ref()))
            })
            .await
            .map_err(|e| Error::Protocol(format!("extraction task failed: {e}")))??;
            Ok(ExtractDownloadResult {
                report,
                download: make_download(downloaded_bytes, digest),
                streaming: false,
            })
        }
        Err(consumer_err) => {
            // `downloaded_res` / `digest_res` were awaited above, so the
            // workers and the assembler have already stopped.
            let _ = tokio::fs::remove_file(&partial_path).await;
            if dl_obs.is_cancelled() || ex_obs.is_cancelled() {
                return Err(Error::Cancelled);
            }
            // Prefer the root cause over the extractor's "stream interrupted".
            if let Err(err) = downloaded_res {
                if !matches!(err, Error::Cancelled) {
                    return Err(err);
                }
            }
            if let Err(err) = digest_res {
                if !matches!(err, Error::Cancelled) {
                    return Err(err);
                }
            }
            Err(consumer_err)
        }
    }
}

// ---------------------------------------------------------------------------
// Single-stream mode (servers without Range support or unknown size)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn single_stream_and_extract(
    client: Client,
    url: &str,
    headers: &HeaderMap,
    opts: &DownloadOptions,
    work_dir: &Path,
    archive_path: &Path,
    expected_total: Option<u64>,
    expected_sha: Option<&str>,
    extract_opts: &ExtractOptions,
    dl_obs: &Arc<dyn DownloadObserver>,
    ex_obs: &Arc<dyn ExtractObserver>,
) -> Result<ExtractDownloadResult> {
    dl_obs.on_plan(&DownloadPlan {
        total: expected_total,
        ranges_supported: false,
        chunk_size: 0,
        chunks: 1,
    });
    dl_obs.on_progress(0, expected_total);
    let tmp_path = work_dir.join("archive.download.tmp");
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        if dl_obs.is_cancelled() || ex_obs.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let _ = tokio::fs::remove_file(&tmp_path).await;
        File::create(&tmp_path)?;
        let shared = Arc::new(GrowShared::new(Vec::new()));
        let consumer_task = {
            let shared = Arc::clone(&shared);
            let tmp_path = tmp_path.clone();
            let extract_opts = extract_opts.clone();
            let ex_obs = Arc::clone(ex_obs);
            tokio::task::spawn_blocking(move || {
                run_consumer(&tmp_path, shared, &extract_opts, ex_obs.as_ref())
            })
        };
        let pump_res = pump_single_stream(
            &client,
            url,
            headers,
            opts,
            &tmp_path,
            expected_total,
            dl_obs.as_ref(),
            ex_obs.as_ref(),
            &shared,
        )
        .await;
        let consumer_res = join_task(consumer_task, "extractor").await;

        let (written, digest) = match pump_res {
            Ok(done) => done,
            Err(pump_err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                if dl_obs.is_cancelled() || ex_obs.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if shared.state.lock().unwrap().stop == Some(StopReason::ConsumerAborted) {
                    // The extractor failed on its own; report its error.
                    return match consumer_res {
                        Err(err) => Err(err),
                        Ok(_) => Err(pump_err),
                    };
                }
                if attempt > opts.retries || !pump_err.is_retryable() {
                    return Err(pump_err);
                }
                if retry_delay(attempt, &pump_err, opts, dl_obs).await {
                    return Err(Error::Cancelled);
                }
                continue;
            }
        };

        // The download completed: check length and digest, then finish. A
        // bad length/digest is retryable (the next attempt re-downloads).
        let validation = async {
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
                        actual: digest.clone(),
                    });
                }
            }
            Ok(())
        }
        .await;
        if let Err(err) = validation {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            if attempt > opts.retries || !err.is_retryable() {
                return Err(err);
            }
            if retry_delay(attempt, &err, opts, dl_obs).await {
                return Err(Error::Cancelled);
            }
            continue;
        }

        let outcome = match consumer_res {
            Ok(outcome) => outcome,
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(err);
            }
        };
        let make_download = |digest: String| {
            download_result(
                archive_path,
                work_dir,
                url,
                expected_total.unwrap_or(written),
                written.max(1),
                1,
                0,
                written,
                false,
                digest,
            )
        };
        match outcome {
            StreamOutcome::Extracted(report) => {
                if archive_path.exists() {
                    let _ = tokio::fs::remove_file(archive_path).await;
                }
                tokio::fs::rename(&tmp_path, archive_path).await?;
                return Ok(ExtractDownloadResult {
                    report,
                    download: make_download(digest),
                    streaming: true,
                });
            }
            StreamOutcome::NeedsFullFile => {
                if archive_path.exists() {
                    let _ = tokio::fs::remove_file(archive_path).await;
                }
                tokio::fs::rename(&tmp_path, archive_path).await?;
                let archive = archive_path.to_path_buf();
                let ex_opts = extract_opts.clone();
                let ex_obs_c = Arc::clone(ex_obs);
                let report = tokio::task::spawn_blocking(move || {
                    extract::extract_rar_with_progress(&archive, &ex_opts, Some(ex_obs_c.as_ref()))
                })
                .await
                .map_err(|e| Error::Protocol(format!("extraction task failed: {e}")))??;
                return Ok(ExtractDownloadResult {
                    report,
                    download: make_download(digest),
                    streaming: false,
                });
            }
        }
    }
}

async fn retry_delay(
    attempt: u32,
    err: &Error,
    opts: &DownloadOptions,
    observer: &Arc<dyn DownloadObserver>,
) -> bool {
    let delay = download::backoff(attempt);
    if !opts.quiet {
        eprintln!(
            "  download attempt {attempt} failed: {err}; retrying in {} ms",
            delay.as_millis()
        );
    }
    observer.on_retry(&format!("download attempt {attempt}: {err}"));
    sleep_unless_cancelled(observer.as_ref(), delay).await
}

/// Sleeps up to `delay`, waking early (returning `true`) when the observer is
/// cancelled so user cancellation never waits out a long backoff.
async fn sleep_unless_cancelled(observer: &dyn DownloadObserver, delay: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + delay;
    loop {
        if observer.is_cancelled() {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep((deadline - now).min(Duration::from_millis(50))).await;
    }
}

/// Streams the HTTP response into the growing file (flushing after every
/// network read so the extractor can consume it immediately) and hashes it.
#[allow(clippy::too_many_arguments)]
async fn pump_single_stream(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    _opts: &DownloadOptions,
    tmp_path: &Path,
    expected_total: Option<u64>,
    dl_obs: &dyn DownloadObserver,
    ex_obs: &dyn ExtractObserver,
    shared: &Arc<GrowShared>,
) -> Result<(u64, String)> {
    let outcome: Result<(u64, String)> = async {
        let mut request_headers = headers.clone();
        if let Some(total) = expected_total {
            // Same header set as a plain GET; the range probe is not repeated.
            let _ = total;
        }
        request_headers.remove(RANGE);
        // Sem `.timeout()` por requisição: o limite é de inatividade
        // (`read_timeout` do cliente), não do download inteiro.
        let mut resp = client.get(url).headers(request_headers).send().await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::HttpStatus {
                status: status.as_u16(),
                url: url.to_string(),
            });
        }
        let header_len = download::content_length(resp.headers());
        let progress_total = expected_total.or(header_len);
        let mut file = tokio::fs::File::create(tmp_path).await?;
        let mut hasher = Sha256::new();
        let mut written = 0u64;
        loop {
            if dl_obs.is_cancelled() || ex_obs.is_cancelled() {
                shared.stop(StopReason::Cancelled);
                return Err(Error::Cancelled);
            }
            if shared.is_stopped() {
                // The extractor aborted (or the user cancelled): stop reading.
                return Err(Error::Cancelled);
            }
            let next = match resp.chunk().await {
                Ok(Some(bytes)) => bytes,
                Ok(None) => break,
                Err(err) => return Err(Error::Http(err)),
            };
            file.write_all(&next).await?;
            file.flush().await?;
            hasher.update(&next);
            written += next.len() as u64;
            shared.publish(written);
            dl_obs.on_progress(written, progress_total);
        }
        file.flush().await?;
        if expected_total.is_none() {
            if let Some(len) = header_len {
                if written != len {
                    return Err(Error::Protocol(format!(
                        "incomplete download: got {written} of {len} bytes"
                    )));
                }
            }
        }
        Ok((written, download::hex(&hasher.finalize())))
    }
    .await;

    match &outcome {
        Ok(_) => shared.finish(),
        Err(err) => {
            if matches!(err, Error::Cancelled) {
                // No-op when the stop reason is already set.
                shared.stop(StopReason::Cancelled);
            } else {
                shared.stop(StopReason::ProducerFailed);
            }
        }
    }
    outcome
}
