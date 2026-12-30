//! Cliente do protocolo privado de pastas (`control.hash`).
//!
//! Quando a URL aponta para o modo servidor, o cliente lê o manifesto
//! codificado, lista todos os arquivos e baixa cada um (com `Range`, retomada
//! e verificação SHA-256), sem exigir RAR/TAR.

use std::{
    path::Path,
    time::Duration,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use futures_util::{StreamExt, TryStreamExt};
use reqwest::{
    Client, StatusCode, Url,
    header::{HeaderMap, HeaderValue, RANGE},
};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::{
    DownloadObserver, DownloadOptions, DownloadPlan, DownloadResult, Error, ExtractObserver,
    ExtractOptions, ExtractReport, ExtractedFile, Result, TransferKind,
    control_hash::{ManifestEntry, parse_control_hash},
    download::{
        self, Chunk, auto_chunk_size, build_client, build_headers, hex, plan_chunks, sha256_file,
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

/// Tenta o handshake privado. Devolve `Ok(None)` quando a URL não é do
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
    let mut reused_chunks = 0usize;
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

        if destination.exists() && !extract_opts.overwrite {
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

        let file_url = file_endpoint(&base, &entry.path)?;
        let file_work = work_dir
            .join("files")
            .join(&hex(&Sha256::digest(entry.path.as_bytes()))[..16]);
        tokio::fs::create_dir_all(&file_work).await?;

        let observer = FileObserver {
            dl: dl_obs.as_ref(),
            ex: ex_obs.as_ref(),
            index,
            base: done_bytes,
            total: total_bytes,
            file_size: entry.size,
        };
        let file_result = download_file(
            &client,
            &file_url,
            &headers,
            opts,
            entry,
            &manifest_hex,
            &file_work,
            &observer,
            &mut reused_chunks,
            &mut ranges_supported,
        )
        .await;
        let network_bytes = match file_result {
            Ok(bytes) => bytes,
            Err(err) => {
                ex_obs.on_member_done(index, &entry.path, 0, false);
                return Err(err);
            }
        };
        downloaded_bytes = downloaded_bytes.saturating_add(network_bytes);

        install_file(&file_work.join("assembled"), &destination, extract_opts.overwrite).await?;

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
            reused_chunks,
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

///falha de conexão: espera o servidor voltar (até cancelamento).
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
        tokio::time::sleep((deadline - now).min(Duration::from_millis(50))).await;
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

/// Garante que `assembled` contenha exatamente os bytes de `entry`, baixando
/// em chunks paralelos (arquivos grandes) ou em um GET único (pequenos).
/// Devolve a quantidade de bytes transferidos pela rede nesta execução.
#[allow(clippy::too_many_arguments)]
async fn download_file(
    client: &Client,
    url: &Url,
    headers: &HeaderMap,
    opts: &DownloadOptions,
    entry: &ManifestEntry,
    manifest_hex: &str,
    work_dir: &Path,
    observer: &FileObserver<'_>,
    reused_chunks: &mut usize,
    ranges_supported: &mut bool,
) -> Result<u64> {
    let chunks_dir = work_dir.join("chunks");
    let assembled = work_dir.join("assembled");
    let assembled_tmp = work_dir.join("assembled.tmp");
    let meta_path = work_dir.join("plan.meta");
    let chunk_size = opts.chunk_size.unwrap_or_else(|| auto_chunk_size(entry.size));

    let plan = format!(
        "{}\n{}\n{}\n{}\n{}\n",
        entry.path, entry.size, entry.sha256, manifest_hex, chunk_size
    );
    let cached_plan = tokio::fs::read_to_string(&meta_path).await.unwrap_or_default();
    if cached_plan != plan {
        let _ = tokio::fs::remove_dir_all(&chunks_dir).await;
        let _ = tokio::fs::remove_file(&assembled).await;
        tokio::fs::create_dir_all(&chunks_dir).await?;
        tokio::fs::write(&meta_path, &plan).await?;
    } else {
        tokio::fs::create_dir_all(&chunks_dir).await?;
    }

    if entry.size == 0 {
        tokio::fs::write(&assembled, b"").await?;
        observer.on_progress(0, None);
        return Ok(0);
    }

    // Arquivo já montado e íntegro no cache: nada a baixar.
    if tokio::fs::metadata(&assembled).await.is_ok() {
        if sha256_file(&assembled).await.ok().as_deref() == Some(&entry.sha256) {
            observer.on_progress(entry.size, None);
            return Ok(0);
        }
        let _ = tokio::fs::remove_file(&assembled).await;
    }

    let use_chunks = entry.size > SMALL_FILE
        && *ranges_supported
        && probe_range(client, url.as_str(), headers, opts.timeout).await;
    if !use_chunks && entry.size > SMALL_FILE {
        *ranges_supported = false;
    }

    let network_bytes = if !use_chunks {
        fetch_single(
            client,
            url.as_str(),
            headers,
            opts,
            entry,
            &assembled_tmp,
            observer,
        )
        .await?
    } else {
        let chunks = plan_chunks(entry.size, chunk_size)?;
        let n_chunks = chunks.len();
        let mut ready = vec![false; chunks.len()];
        let mut pending = Vec::new();
        for chunk in &chunks {
            let final_path = download::chunk_file(&chunks_dir, chunk.index);
            let tmp_path = download::chunk_tmp(&chunks_dir, chunk.index);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            match tokio::fs::metadata(&final_path).await {
                Ok(meta) if meta.len() == chunk.len() => {
                    ready[chunk.index] = true;
                    *reused_chunks += 1;
                }
                Ok(_) => {
                    let _ = tokio::fs::remove_file(&final_path).await;
                    pending.push(*chunk);
                }
                Err(_) => pending.push(*chunk),
            }
        }
        observer.on_progress(
            chunks
                .iter()
                .zip(ready.iter())
                .filter(|(_, r)| **r)
                .map(|(c, _)| c.len())
                .sum(),
            None,
        );

        let progress = Arc::new(AtomicU64::new(
            chunks
                .iter()
                .zip(ready.iter())
                .filter(|(_, r)| **r)
                .map(|(c, _)| c.len())
                .sum(),
        ));
        let downloaded = Arc::new(AtomicU64::new(0));
        if !pending.is_empty() {
            let tasks = pending.into_iter().map(|chunk| {
                let client = client.clone();
                let url = url.to_string();
                let headers = headers.clone();
                let chunks_dir = chunks_dir.clone();
                let progress = Arc::clone(&progress);
                let downloaded = Arc::clone(&downloaded);
                async move {
                    let final_path = download::chunk_file(&chunks_dir, chunk.index);
                    let tmp_path = download::chunk_tmp(&chunks_dir, chunk.index);
                    let mut attempt = 0u32;
                    loop {
                        attempt += 1;
                        if observer.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        match download::fetch_chunk(
                            &client,
                            &url,
                            &headers,
                            &chunk,
                            &tmp_path,
                            observer,
                            &progress,
                            entry.size,
                        )
                        .await
                        {
                            Ok(written) => {
                                tokio::fs::rename(&tmp_path, &final_path).await?;
                                downloaded.fetch_add(written, Ordering::Relaxed);
                                return Ok::<(), Error>(());
                            }
                            Err(err) => {
                                let _ = tokio::fs::remove_file(&tmp_path).await;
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
        let network_bytes = downloaded.load(Ordering::Relaxed);
        assemble_chunks(&assembled_tmp, &chunks_dir, &chunks).await?;
        network_bytes
    };

    // Verificação de integridade antes de promover o arquivo.
    let digest = sha256_file(&assembled_tmp).await?;
    if digest != entry.sha256 {
        let _ = tokio::fs::remove_file(&assembled_tmp).await;
        let _ = tokio::fs::remove_dir_all(&chunks_dir).await;
        return Err(Error::DigestMismatch {
            expected: entry.sha256.clone(),
            actual: digest,
        });
    }
    tokio::fs::rename(&assembled_tmp, &assembled).await?;
    observer.on_progress(entry.size, None);
    Ok(network_bytes)
}

async fn fetch_single(
    client: &Client,
    url: &str,
    headers: &HeaderMap,
    _opts: &DownloadOptions,
    entry: &ManifestEntry,
    tmp_path: &Path,
    observer: &FileObserver<'_>,
) -> Result<u64> {
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let outcome: Result<u64> = async {
            let mut resp = client.get(url).headers(headers.clone()).send().await?;
            if !resp.status().is_success() {
                return Err(Error::HttpStatus {
                    status: resp.status().as_u16(),
                    url: url.to_string(),
                });
            }
            let mut file = tokio::fs::File::create(tmp_path).await?;
            let mut hasher = Sha256::new();
            let mut written = 0u64;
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
                file.write_all(&bytes).await?;
                hasher.update(&bytes);
                written += len;
                observer.on_progress(written, None);
            }
            file.flush().await?;
            if written != entry.size {
                return Err(Error::Protocol(format!(
                    "arquivo '{}' incompleto: {written} de {} bytes",
                    entry.path, entry.size
                )));
            }
            let digest = hex(&hasher.finalize());
            if digest != entry.sha256 {
                return Err(Error::DigestMismatch {
                    expected: entry.sha256.clone(),
                    actual: digest,
                });
            }
            Ok(written)
        }
        .await;
        match outcome {
            Ok(written) => return Ok(written),
            Err(err) => {
                let _ = tokio::fs::remove_file(tmp_path).await;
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

async fn assemble_chunks(
    tmp_path: &Path,
    chunks_dir: &Path,
    chunks: &[Chunk],
) -> Result<()> {
    let mut out = tokio::fs::File::create(tmp_path).await?;
    for chunk in chunks {
        let mut src = tokio::fs::File::open(download::chunk_file(chunks_dir, chunk.index)).await?;
        let copied = tokio::io::copy(&mut src, &mut out).await?;
        if copied != chunk.len() {
            return Err(Error::Protocol(format!(
                "chunk {} incompleto no cache",
                chunk.index
            )));
        }
    }
    out.flush().await?;
    Ok(())
}

/// Copia o arquivo montado para um nome temporário aleatório no destino e faz
/// rename atômico, sem colidir com nomes de arquivos do próprio pacote.
async fn install_file(assembled: &Path, destination: &Path, overwrite: bool) -> Result<()> {
    let parent = destination
        .parent()
        .ok_or_else(|| Error::UnsafePath(destination.display().to_string()))?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = parent.join(format!(
        ".unrar-remote-dir-{}-{}-{}.tmp",
        std::process::id(),
        nonce,
        rand_u16()
    ));
    let result: Result<()> = async {
        let mut src = tokio::fs::File::open(assembled).await?;
        let mut dst = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .await?;
        tokio::io::copy(&mut src, &mut dst).await?;
        dst.flush().await?;
        dst.sync_all().await?;
        drop(dst);
        if destination.exists() {
            if !overwrite {
                return Ok(());
            }
            tokio::fs::remove_file(destination).await?;
        }
        tokio::fs::rename(&tmp, destination).await?;
        Ok(())
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    result
}

fn rand_u16() -> u16 {
    use std::sync::atomic::AtomicU16;
    static COUNTER: AtomicU16 = AtomicU16::new(0);
    COUNTER.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use crate::protocol::{CONTROL_HASH_NAME, encode_rel_path, decode_rel_path};

    #[test]
    fn plain_manifest_and_path_encoding() {
        assert_eq!(CONTROL_HASH_NAME, "control.hash");
        let path = "pasta/arquivo com espaços.bin";
        assert_eq!(decode_rel_path(&encode_rel_path(path)).unwrap(), path);
    }
}
