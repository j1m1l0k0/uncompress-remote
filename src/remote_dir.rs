//! Cliente do protocolo privado de pastas (`control.hash`).
//!
//! Quando a URL aponta para o modo servidor, o cliente lê o manifesto,
//! lista todos os arquivos e baixa cada um **diretamente na pasta de destino**
//! (chunks paralelos gravados em offsets do próprio arquivo final), sem criar
//! temporários em `%TMP%` nem duplicar o arquivo em cache.

use std::{
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use futures_util::{StreamExt, TryStreamExt};
use reqwest::{
    Client, StatusCode, Url,
    header::{CONTENT_RANGE, HeaderMap, HeaderValue, RANGE},
};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::Mutex,
};

use crate::{
    DownloadObserver, DownloadOptions, DownloadPlan, DownloadResult, Error, ExtractObserver,
    ExtractOptions, ExtractReport, ExtractedFile, Result, TransferKind,
    control_hash::{ManifestEntry, parse_control_hash},
    download::{
        self, auto_chunk_size, build_client, build_headers, hex, plan_chunks, sha256_file,
        work_dir_for,
    },
    extract::{ensure_no_symlink_components, safe_relative},
    pipeline::ExtractDownloadResult,
    protocol::{CONTROL_HASH_NAME, encode_rel_path},
};

/// Arquivos até este tamanho são baixados em um único GET (sem overhead de chunks).
const SMALL_FILE: u64 = 256 * 1024;

/// Adapta o progresso de um arquivo para os observers da transferência inteira.
struct FileObserver<'a> {
    dl: &'a dyn DownloadObserver,
    ex: &'a dyn ExtractObserver,
    index: usize,
    base: u64,
    total: u64,
    file_size: u64,
}

impl DownloadObserver for FileObserver<'_> {
    fn on_progress(&self, done: u64, _total: Option<u64>) {
        let overall = self.base.saturating_add(done).min(self.total);
        self.ex
            .on_member_progress(self.index, done.min(self.file_size), self.file_size);
        self.ex.on_progress(overall, self.total);
    }
    fn on_retry(&self, message: &str) {
        self.dl.on_retry(message);
    }
    fn is_cancelled(&self) -> bool {
        self.dl.is_cancelled() || self.ex.is_cancelled()
    }
}

fn endpoint(base: &Url, path: &str) -> Result<Url> {
    base.join(path)
        .map_err(|e| Error::Url(format!("{path}: {e}")))
}

fn file_endpoint(base: &Url, relative: &str) -> Result<Url> {
    endpoint(base, &encode_rel_path(relative))
}

/// Tenta o handshake do modo servidor. Devolve `Ok(None)` quando a URL não é do
/// modo servidor (para que o pipeline siga com RAR/TAR normalmente).
pub async fn try_download_directory(
    url: &str,
    opts: &DownloadOptions,
    extract_opts: &ExtractOptions,
    dl_obs: &Arc<dyn DownloadObserver>,
    ex_obs: &Arc<dyn ExtractObserver>,
) -> Result<Option<ExtractDownloadResult>> {
    let base = match Url::parse(url) {
        Ok(u) if matches!(u.scheme(), "http" | "https") => u,
        _ => return Ok(None),
    };
    let client = build_client(opts)?;
    let headers = build_headers(opts)?;
    let (entries, manifest_sha, plain) =
        match fetch_manifest(&client, &base, &headers, opts, dl_obs.as_ref()).await? {
            Some(data) => data,
            None => return Ok(None),
        };

    // Apenas uma cópia do manifesto (sem chunks/assembled/temporários).
    let work_dir = work_dir_for(&opts.cache_dir, url);
    tokio::fs::create_dir_all(&work_dir).await?;
    let manifest_copy = work_dir.join(CONTROL_HASH_NAME);
    tokio::fs::write(&manifest_copy, &plain).await?;
    let manifest_hex = hex(&manifest_sha);

    let total_bytes: u64 = entries.iter().fold(0, |acc, e| acc.saturating_add(e.size));
    let total_chunks: usize = entries
        .iter()
        .map(|e| {
            let cs = opts.chunk_size.unwrap_or_else(|| auto_chunk_size(e.size));
            e.size.div_ceil(cs).max(1) as usize
        })
        .sum();

    if extract_opts.list_only {
        let report = list_report(&entries);
        return Ok(Some(ExtractDownloadResult {
            report,
            download: DownloadResult {
                archive_path: manifest_copy,
                work_dir,
                url: url.to_string(),
                total_size: total_bytes,
                chunk_size: 0,
                chunks: total_chunks,
                reused_chunks: 0,
                downloaded_bytes: 0,
                ranges_supported: true,
                sha256: manifest_hex,
                kind: TransferKind::Directory,
            },
            streaming: false,
        }));
    }

    // Ordem dos eventos importa para a GUI: DownloadPlan antes de ExtractPlan.
    dl_obs.on_plan(&DownloadPlan {
        total: Some(total_bytes),
        ranges_supported: true,
        chunk_size: 0,
        chunks: total_chunks,
    });
    dl_obs.on_progress(0, Some(total_bytes));
    ex_obs.on_plan(entries.len(), total_bytes);
    ex_obs.on_progress(0, total_bytes);

    let mut report = ExtractReport::default();
    let mut done_bytes = 0u64;
    let mut downloaded_bytes = 0u64;
    let mut ranges_supported = true;

    for (index, entry) in entries.iter().enumerate() {
        if dl_obs.is_cancelled() || ex_obs.is_cancelled() {
            return Err(Error::Cancelled);
        }
        ex_obs.on_member_start(index, &entry.path, entry.size);
        dl_obs.on_progress(done_bytes, Some(total_bytes));

        let rel = safe_relative(&entry.path)?;
        ensure_no_symlink_components(&extract_opts.output_dir, &rel)?;
        let destination = extract_opts.output_dir.join(&rel);
        let parent = destination
            .parent()
            .ok_or_else(|| Error::UnsafePath(entry.path.clone()))?;
        tokio::fs::create_dir_all(parent).await?;
        ensure_no_symlink_components(&extract_opts.output_dir, &rel)?;

        let mut force_overwrite = extract_opts.overwrite;
        if tokio::fs::symlink_metadata(&destination).await.is_ok() {
            // Só reaproveita um arquivo já presente se o SHA-256 bater com o
            // hash oficial do manifesto. Qualquer divergência (ou arquivo
            // ilegível) => remove do destino e recopia integralmente da origem.
            let matches_official = !extract_opts.overwrite
                && existing_file_matches(&destination, &entry.sha256).await;
            if matches_official {
                report.files_skipped += 1;
                done_bytes = done_bytes.saturating_add(entry.size);
                ex_obs.on_member_done(index, &entry.path, entry.size, true);
                ex_obs.on_progress(done_bytes, total_bytes);
                report.files.push(ExtractedFile {
                    name: entry.path.clone(),
                    path: Some(destination),
                    size: entry.size,
                    compressed_size: entry.size,
                    is_directory: false,
                    encrypted: false,
                    skipped: true,
                });
                continue;
            }
            // Remove a cópia divergente (inclusive somente-leitura) antes de
            // copiar novamente o arquivo da pasta de origem.
            remove_destination(&destination).await;
            force_overwrite = true;
        }

        let file_url = file_endpoint(&base, &entry.path)?;
        let observer = FileObserver {
            dl: dl_obs.as_ref(),
            ex: ex_obs.as_ref(),
            index,
            base: done_bytes,
            total: total_bytes,
            file_size: entry.size,
        };
        let network_bytes = match download_file_direct(
            &client,
            &file_url,
            &headers,
            opts,
            entry,
            &destination,
            force_overwrite,
            &observer,
            &mut ranges_supported,
        )
        .await
        {
            Ok(bytes) => bytes,
            Err(err) => {
                ex_obs.on_member_done(index, &entry.path, 0, false);
                return Err(err);
            }
        };
        downloaded_bytes = downloaded_bytes.saturating_add(network_bytes);

        done_bytes = done_bytes.saturating_add(entry.size);
        report.files_extracted += 1;
        report.bytes_written = report.bytes_written.saturating_add(entry.size);
        ex_obs.on_member_progress(index, entry.size, entry.size);
        ex_obs.on_member_done(index, &entry.path, entry.size, false);
        ex_obs.on_progress(done_bytes, total_bytes);
        dl_obs.on_progress(done_bytes, Some(total_bytes));
        report.files.push(ExtractedFile {
            name: entry.path.clone(),
            path: Some(destination),
            size: entry.size,
            compressed_size: entry.size,
            is_directory: false,
            encrypted: false,
            skipped: false,
        });
    }

    Ok(Some(ExtractDownloadResult {
        report,
        download: DownloadResult {
            archive_path: manifest_copy,
            work_dir,
            url: url.to_string(),
            total_size: total_bytes,
            chunk_size: 0,
            chunks: total_chunks,
            reused_chunks: 0,
            downloaded_bytes,
            ranges_supported,
            sha256: manifest_hex,
            kind: TransferKind::Directory,
        },
        streaming: false,
    }))
}

fn list_report(entries: &[ManifestEntry]) -> ExtractReport {
    let mut report = ExtractReport::default();
    for entry in entries {
        report.files.push(ExtractedFile {
            name: entry.path.clone(),
            path: None,
            size: entry.size,
            compressed_size: entry.size,
            is_directory: false,
            encrypted: false,
            skipped: false,
        });
    }
    report
}

/// Falha de conexão: espera o servidor voltar (até cancelamento).
fn should_wait_for_server(err: &Error) -> bool {
    err.is_retryable() && !matches!(err, Error::DigestMismatch { .. })
}

/// Espera `delay` com checagem frequente de cancelamento.
/// Devolve `true` se o usuário cancelou.
async fn sleep_cancelable(observer: &dyn DownloadObserver, delay: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + delay;
    loop {
        if observer.is_cancelled() {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        let remaining = deadline.saturating_duration_since(now);
        tokio::time::sleep(remaining.min(Duration::from_millis(50))).await;
    }
}

fn retry_backoff(attempt: u32) -> Duration {
    Duration::from_millis((200u64 << attempt.saturating_sub(1).min(4)).min(5000))
}

async fn fetch_manifest(
    client: &Client,
    base: &Url,
    headers: &HeaderMap,
    opts: &DownloadOptions,
    observer: &dyn DownloadObserver,
) -> Result<Option<(Vec<ManifestEntry>, [u8; 32], Vec<u8>)>> {
    let url = endpoint(base, &format!("/{CONTROL_HASH_NAME}"))?;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // Manifesto em texto puro: se não existir ou não for válido, a URL é
        // tratada como arquivo compactado (RAR/TAR/TAR.GZ) pelo pipeline normal.
        // Já erros de conexão/DNS fazem o cliente aguardar o servidor voltar.
        let resp = client
            .get(url.clone())
            .headers(headers.clone())
            .timeout(opts.timeout)
            .send()
            .await;
        let resp = match resp {
            Ok(resp) => resp,
            Err(err) => {
                let err = Error::Http(err);
                observer.on_retry(&format!("aguardando servidor: {err}"));
                if sleep_cancelable(observer, retry_backoff(attempt)).await {
                    return Err(Error::Cancelled);
                }
                continue;
            }
        };
        if resp.status() != StatusCode::OK {
            return Ok(None);
        }
        let plain = match resp.bytes().await {
            Ok(bytes) => bytes.to_vec(),
            Err(err) => {
                let err = Error::Http(err);
                observer.on_retry(&format!("manifesto interrompido: {err}"));
                if sleep_cancelable(observer, retry_backoff(attempt)).await {
                    return Err(Error::Cancelled);
                }
                continue;
            }
        };
        let digest: [u8; 32] = Sha256::digest(&plain).into();
        return match parse_control_hash(&plain) {
            Ok(entries) => Ok(Some((entries, digest, plain))),
            Err(_) => Ok(None),
        };
    }
}

/// Sonda rápida: indica se o servidor/proxy (ex.: Cloudflare) preserva `Range`.
async fn probe_range(client: &Client, url: &str, headers: &HeaderMap, timeout: Duration) -> bool {
    let mut probe = headers.clone();
    probe.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
    matches!(
        client.get(url).headers(probe).timeout(timeout).send().await,
        Ok(resp) if resp.status() == StatusCode::PARTIAL_CONTENT
    )
}

/// Um arquivo já presente no destino só é reaproveitado se o SHA-256 bater com
/// o manifesto. Qualquer divergência — inclusive I/O ao lê-lo — significa
/// "sobrescrever", nunca um erro que interrompa o download do restante.
async fn existing_file_matches(destination: &Path, expected_sha: &str) -> bool {
    match sha256_file(destination).await {
        Ok(digest) => digest.eq_ignore_ascii_case(expected_sha),
        Err(_) => false,
    }
}

/// Remove o arquivo do destino, limpando antes o atributo somente-leitura
/// (Windows) para que a cópia divergente possa ser substituída pela da origem.
async fn remove_destination(path: &Path) {
    if let Ok(meta) = tokio::fs::metadata(path).await {
        if meta.permissions().readonly() {
            let mut perms = meta.permissions();
            perms.set_readonly(false);
            let _ = tokio::fs::set_permissions(path, perms).await;
        }
    }
    let _ = tokio::fs::remove_file(path).await;
}

/// Número máximo de tentativas limpas quando o conteúdo baixado não bate com
/// o SHA-256 do manifesto (protege contra dados corrompidos em cache/rede sem
/// abortar o processo na primeira divergência).
const MAX_CLEAN_ATTEMPTS: u32 = 2;

/// Baixa `entry` gravando direto em `destination` (sem cache nem arquivos
/// temporários), com chunks paralelos escritos em seus offsets exatos.
/// Se o arquivo existente estiver corrompido ou o download divergir do hash,
/// sobrescreve o arquivo limpo e tenta novamente antes de falhar.
/// Devolve a quantidade de bytes transferidos pela rede nesta execução.
#[allow(clippy::too_many_arguments)]
async fn download_file_direct(
    client: &Client,
    url: &Url,
    headers: &HeaderMap,
    opts: &DownloadOptions,
    entry: &ManifestEntry,
    destination: &Path,
    overwrite: bool,
    observer: &FileObserver<'_>,
    ranges_supported: &mut bool,
) -> Result<u64> {
    let mut last_err = None;
    for attempt in 1..=MAX_CLEAN_ATTEMPTS {
        match download_file_once(
            client,
            url,
            headers,
            opts,
            entry,
            destination,
            overwrite || attempt > 1,
            observer,
            ranges_supported,
        )
        .await
        {
            Ok(bytes) => return Ok(bytes),
            Err(err)
                if attempt < MAX_CLEAN_ATTEMPTS
                    && !observer.is_cancelled()
                    && matches!(err, Error::DigestMismatch { .. } | Error::Io(_)) =>
            {
                observer.on_retry(&format!(
                    "hash/E/S divergente em '{}'; sobrescrevendo limpo (tentativa {})",
                    entry.path,
                    attempt + 1
                ));
                remove_destination(destination).await;
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| Error::Protocol("tentativas esgotadas".into())))
}

#[allow(clippy::too_many_arguments)]
async fn download_file_once(
    client: &Client,
    url: &Url,
    headers: &HeaderMap,
    opts: &DownloadOptions,
    entry: &ManifestEntry,
    destination: &Path,
    overwrite: bool,
    observer: &FileObserver<'_>,
    ranges_supported: &mut bool,
) -> Result<u64> {
    let chunk_size = opts.chunk_size.unwrap_or_else(|| auto_chunk_size(entry.size));
    let use_chunks = entry.size > SMALL_FILE
        && *ranges_supported
        && probe_range(client, url.as_str(), headers, opts.timeout).await;
    if !use_chunks && entry.size > SMALL_FILE {
        *ranges_supported = false;
    }

    let outcome: Result<u64> = async {
        // Arquivo final aberto diretamente na pasta selecionada: cada chunk
        // escreve no seu intervalo, sem cópia intermediária nem %TMP%.
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(overwrite || tokio::fs::symlink_metadata(destination).await.is_err())
            .open(destination)
            .await?;
        file.set_len(entry.size).await?;
        let file = Arc::new(Mutex::new(file));

        let progress = Arc::new(AtomicU64::new(0));
        let downloaded = Arc::new(AtomicU64::new(0));

        let result: Result<()> = async {
            if entry.size == 0 {
                observer.on_progress(0, None);
                return Ok(());
            }
            if !use_chunks {
                fetch_single_direct(
                    client,
                    url.as_str(),
                    headers,
                    entry,
                    &file,
                    observer,
                    &progress,
                    &downloaded,
                )
                .await?;
            } else {
                let chunks = plan_chunks(entry.size, chunk_size)?;
                let n_chunks = chunks.len();
                let tasks = chunks.into_iter().map(|chunk| {
                    let client = client.clone();
                    let url = url.to_string();
                    let headers = headers.clone();
                    let file = Arc::clone(&file);
                    let progress = Arc::clone(&progress);
                    let downloaded = Arc::clone(&downloaded);
                    async move {
                        let mut attempt = 0u32;
                        let mut done = 0u64;
                        loop {
                            attempt += 1;
                            if observer.is_cancelled() {
                                return Err(Error::Cancelled);
                            }
                            match fetch_range_direct(
                                &client,
                                &url,
                                &headers,
                                chunk.start + done,
                                chunk.end - 1,
                                &file,
                                observer,
                                &progress,
                                entry.size,
                            )
                            .await
                            {
                                Ok(written) if written > 0 => {
                                    done += written;
                                    if done >= chunk.len() {
                                        downloaded.fetch_add(done, Ordering::Relaxed);
                                        return Ok::<(), Error>(());
                                    }
                                }
                                Ok(_) => {
                                    return Err(Error::Protocol(format!(
                                        "resposta vazia para '{}' chunk {}/{}",
                                        entry.path,
                                        chunk.index + 1,
                                        n_chunks
                                    )));
                                }
                                Err(err) => {
                                    if !should_wait_for_server(&err) {
                                        return Err(err);
                                    }
                                    observer.on_retry(&format!(
                                        "aguardando servidor: '{}' chunk {}/{n_chunks}: {err}",
                                        entry.path,
                                        chunk.index + 1,
                                    ));
                                    if sleep_cancelable(observer, retry_backoff(attempt)).await {
                                        return Err(Error::Cancelled);
                                    }
                                }
                            }
                        }
                    }
                });
                futures_util::stream::iter(tasks)
                    .buffer_unordered(opts.concurrency.max(1))
                    .try_collect::<Vec<()>>()
                    .await?;
            }
            let mut handle = file.lock().await;
            handle.flush().await?;
            handle.sync_all().await?;
            Ok(())
        }
        .await;

        if let Err(err) = result {
            return Err(err);
        }
        let digest = match sha256_file(destination).await {
            Ok(digest) => digest,
            Err(err) => {
                remove_destination(destination).await;
                return Err(err.into());
            }
        };
        if !digest.eq_ignore_ascii_case(&entry.sha256) {
            remove_destination(destination).await;
            return Err(Error::DigestMismatch {
                expected: entry.sha256.clone(),
                actual: digest,
            });
        }
        observer.on_progress(entry.size, None);
        Ok(downloaded.load(Ordering::Relaxed))
    }
    .await;

    // Um download incompleto ou corrompido não deixa arquivo pela metade no destino.
    if outcome.is_err() {
        remove_destination(destination).await;
    }
    outcome
}

type SharedFile = Arc<Mutex<tokio::fs::File>>;

async fn fetch_single_direct(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    entry: &ManifestEntry,
    file: &SharedFile,
    observer: &FileObserver<'_>,
    progress: &AtomicU64,
    downloaded: &AtomicU64,
) -> Result<()> {
    let mut attempt = 0u32;
    let mut written = 0u64;
    loop {
        attempt += 1;
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let outcome: Result<()> = async {
            let mut resp = client.get(url).headers(headers.clone()).send().await?;
            if !resp.status().is_success() {
                return Err(Error::HttpStatus {
                    status: resp.status().as_u16(),
                    url: url.to_string(),
                });
            }
            while let Some(bytes) = resp.chunk().await? {
                if observer.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let len = bytes.len() as u64;
                if written + len > entry.size {
                    return Err(Error::Protocol(format!(
                        "arquivo '{}' maior que o declarado em control.hash",
                        entry.path
                    )));
                }
                {
                    let mut handle = file.lock().await;
                    handle.seek(std::io::SeekFrom::Start(written)).await?;
                    handle.write_all(&bytes).await?;
                }
                written += len;
                let done = progress.fetch_add(len, Ordering::Relaxed) + len;
                observer.on_progress(done.min(entry.size), Some(entry.size));
            }
            Ok(())
        }
        .await;
        match outcome {
            Ok(()) => {
                if written != entry.size {
                    return Err(Error::Protocol(format!(
                        "arquivo '{}' incompleto: {written} de {} bytes",
                        entry.path, entry.size
                    )));
                }
                downloaded.fetch_add(written, Ordering::Relaxed);
                return Ok(());
            }
            Err(err) => {
                progress.fetch_sub(written, Ordering::Relaxed);
                written = 0;
                if !should_wait_for_server(&err) {
                    return Err(err);
                }
                observer.on_retry(&format!("aguardando servidor: '{}': {err}", entry.path));
                if sleep_cancelable(observer, retry_backoff(attempt)).await {
                    return Err(Error::Cancelled);
                }
            }
        }
    }
}

async fn fetch_range_direct(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    start: u64,
    end: u64,
    file: &SharedFile,
    observer: &FileObserver<'_>,
    progress: &AtomicU64,
    total: u64,
) -> Result<u64> {
    let mut request_headers = headers.clone();
    request_headers.insert(
        RANGE,
        HeaderValue::from_str(&format!("bytes={start}-{end}"))
            .map_err(|e| Error::InvalidOption(format!("invalid range header: {e}")))?,
    );
    let mut resp = client.get(url).headers(request_headers).send().await?;
    let status = resp.status();
    if status != StatusCode::PARTIAL_CONTENT {
        return Err(if status.is_success() {
            Error::Protocol(format!(
                "server ignored Range for bytes={start}-{end} (HTTP {})",
                status.as_u16()
            ))
        } else {
            Error::HttpStatus {
                status: status.as_u16(),
                url: url.to_string(),
            }
        });
    }
    let expected = end - start + 1;
    if let Some(cr) = resp.headers().get(CONTENT_RANGE).and_then(|v| v.to_str().ok()) {
        match download::parse_content_range(cr) {
            Some((got_start, got_end, got_total))
                if got_start == start
                    && got_end == end
                    && got_total.is_none_or(|t| t == total) => {}
            _ => {
                return Err(Error::Protocol(format!(
                    "Content-Range mismatch for bytes={start}-{end}: got '{cr}'"
                )));
            }
        }
    }
    if let Some(len) = download::content_length(resp.headers()) {
        if len != expected {
            return Err(Error::Protocol(format!(
                "Content-Length mismatch for bytes={start}-{end}: expected {expected}, got {len}"
            )));
        }
    }

    let mut written = 0u64;
    let outcome: Result<()> = async {
        while let Some(bytes) = resp.chunk().await? {
            if observer.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = bytes.len() as u64;
            if written + len > expected {
                return Err(Error::Protocol(format!(
                    "chunk bytes={start}-{end} is larger than the expected {expected} bytes"
                )));
            }
            {
                let mut handle = file.lock().await;
                handle
                    .seek(std::io::SeekFrom::Start(start + written))
                    .await?;
                handle.write_all(&bytes).await?;
            }
            written += len;
            let done = progress.fetch_add(len, Ordering::Relaxed) + len;
            observer.on_progress(done.min(total), Some(total));
        }
        Ok(())
    }
    .await;
    if outcome.is_err() {
        // Bytes lidos numa tentativa falha não viram progresso visível.
        progress.fetch_sub(written, Ordering::Relaxed);
        return outcome.map(|_| 0);
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use crate::protocol::{CONTROL_HASH_NAME, decode_rel_path, encode_rel_path};

    use sha2::Digest as _;

    use super::existing_file_matches;

    #[test]
    fn plain_manifest_and_path_encoding() {
        assert_eq!(CONTROL_HASH_NAME, "control.hash");
        let path = "pasta/arquivo com espaços.bin";
        assert_eq!(decode_rel_path(&encode_rel_path(path)).unwrap(), path);
    }

    #[tokio::test]
    async fn existing_file_matches_only_exact_digest() {
        let dir = std::env::temp_dir().join(format!("urr-existing-hash-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("file.bin");
        std::fs::write(&path, b"conteudo correto").unwrap();
        let want = crate::download::hex(&sha2::Sha256::digest(b"conteudo correto"));

        assert!(existing_file_matches(&path, &want).await);
        assert!(!existing_file_matches(&path, &"0".repeat(64)).await);

        // Mesmo tamanho, conteúdo diferente: ainda assim divergente.
        let mut corrupted = b"conteudo correto".to_vec();
        corrupted[0] ^= 0x01;
        std::fs::write(&path, &corrupted).unwrap();
        assert!(!existing_file_matches(&path, &want).await);

        // Arquivo ausente ou ilegível: trata como "precisa sobrescrever".
        assert!(!existing_file_matches(&dir.join("ausente.bin"), &want).await);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
