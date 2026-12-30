//! Servidor HTTP local simples (127.0.0.1, porta configurável; padrão 8080) para o modo "Servidor" da GUI.
//!
//! Expõe a pasta como um servidor HTTP comum:
//! - `GET /` → índice HTML dos arquivos listados em `control.hash`;
//! - `GET /control.hash` → manifesto em texto puro (`sha256  tamanho  caminho`);
//! - `GET /<caminho relativo>` → arquivo, com `Range` (`206`) e streaming.
//!
//! Não há string mágica nem cabeçalhos privados: qualquer navegador ou cliente
//! HTTP (inclusive via Cloudflare Tunnel) consegue listar e baixar os arquivos.

use std::{
    collections::HashMap,
    convert::Infallible,
    io::{self, SeekFrom},
    net::SocketAddr,
    path::Path,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody, combinators::BoxBody};
use hyper::{
    Method, Request, Response, StatusCode,
    header::{ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    net::TcpListener,
    sync::oneshot,
};

use crate::{
    Result,
    extract::{ensure_no_symlink_components, safe_relative},
    protocol::{CONTROL_HASH_NAME, decode_rel_path, encode_rel_path},
};

/// Configuração do listener HTTP.
#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// Endereço de bind (padrão: `127.0.0.1:8080`).
    pub bind: SocketAddr,
    /// Pasta cujos arquivos são servidos.
    pub folder: PathBuf,
}

impl ServerOptions {
    pub fn new(folder: PathBuf) -> Self {
        Self {
            bind: SocketAddr::from(([127, 0, 0, 1], 8080)),
            folder,
        }
    }
}

type RespBody = BoxBody<Bytes, io::Error>;

/// Uma transferência de arquivo em andamento no servidor.
#[derive(Debug, Clone)]
pub struct ActiveDownload {
    pub id: u64,
    /// Caminho relativo do arquivo solicitado.
    pub path: String,
    /// Início do intervalo atendido (0 para arquivo inteiro).
    pub start: u64,
    /// Fim inclusivo do intervalo atendido.
    pub end: u64,
    /// Bytes já enviados nesta requisição.
    pub sent: u64,
    /// Tamanho total do arquivo no disco.
    pub total: u64,
}

impl ActiveDownload {
    /// Bytes esperados nesta requisição (pode ser um sub-range de um chunk).
    pub fn expected(&self) -> u64 {
        self.end.saturating_sub(self.start) + 1
    }
}

static NEXT_DOWNLOAD_ID: AtomicU64 = AtomicU64::new(1);

/// Progresso agregado de um arquivo servido (soma de todos os seus chunks).
#[derive(Debug, Clone)]
pub struct FileTransfer {
    /// Caminho relativo do arquivo.
    pub path: String,
    /// Bytes já enviados ao cliente, somando chunks concluídos e ativos.
    pub sent: u64,
    /// Tamanho real do arquivo no disco.
    pub total: u64,
    /// Quantas requisições (chunks) estão ativas neste momento.
    pub chunks: usize,
}

#[derive(Default)]
struct FileTotals {
    sent: u64,
    total: u64,
    order: usize,
}

#[derive(Default)]
struct TrackerState {
    active: HashMap<u64, ActiveDownload>,
    files: HashMap<String, FileTotals>,
    next_order: usize,
}

/// Registra transferências ativas e o total enviado por arquivo para a GUI/CLI
/// exibirem progresso em tempo real com o tamanho real de cada arquivo.
#[derive(Clone, Default)]
pub struct ServerTracker {
    inner: Arc<Mutex<TrackerState>>,
}

impl ServerTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Lista das transferências em andamento, ordenadas por início.
    pub fn snapshot(&self) -> Vec<ActiveDownload> {
        let state = self.inner.lock().unwrap();
        let mut list: Vec<_> = state.active.values().cloned().collect();
        list.sort_by_key(|d| d.id);
        list
    }

    /// Progresso agregado por arquivo: uma entrada por arquivo, com os bytes
    /// enviados (incluindo chunks já concluídos) e o tamanho real do arquivo.
    pub fn file_progress(&self) -> Vec<FileTransfer> {
        let state = self.inner.lock().unwrap();
        let mut chunks: HashMap<&str, usize> = HashMap::new();
        for item in state.active.values() {
            *chunks.entry(item.path.as_str()).or_insert(0) += 1;
        }
        let mut list: Vec<FileTransfer> = state
            .files
            .iter()
            .filter(|(path, totals)| totals.sent > 0 || chunks.contains_key(path.as_str()))
            .map(|(path, totals)| FileTransfer {
                path: path.clone(),
                sent: totals.sent.min(totals.total),
                total: totals.total,
                chunks: chunks.get(path.as_str()).copied().unwrap_or(0),
            })
            .collect();
        // Arquivos com chunks ativos primeiro, depois na ordem em que apareceram.
        list.sort_by_key(|item| (item.chunks == 0, state.files[&item.path].order));
        list
    }

    fn begin(&self, path: String, start: u64, end: u64, total: u64) -> u64 {
        let mut state = self.inner.lock().unwrap();
        let id = NEXT_DOWNLOAD_ID.fetch_add(1, Ordering::Relaxed);
        let fresh_file = !state.active.values().any(|d| d.path == path);
        if fresh_file {
            // Nova sessão de download deste arquivo: zera o acumulado anterior.
            let order = state
                .files
                .get(&path)
                .map_or(state.next_order, |totals| totals.order);
            if state.files.get(&path).is_none() {
                state.next_order += 1;
            }
            state.files.insert(
                path.clone(),
                FileTotals {
                    sent: 0,
                    total,
                    order,
                },
            );
        } else if let Some(totals) = state.files.get_mut(&path) {
            totals.total = total;
        }
        state.active.insert(
            id,
            ActiveDownload {
                id,
                path,
                start,
                end,
                sent: 0,
                total,
            },
        );
        id
    }

    fn update(&self, id: u64, sent: u64) {
        let mut state = self.inner.lock().unwrap();
        if let Some(item) = state.active.get_mut(&id) {
            let delta = sent.saturating_sub(item.sent);
            item.sent = sent;
            if delta > 0 {
                let path = item.path.clone();
                if let Some(totals) = state.files.get_mut(&path) {
                    totals.sent = totals.sent.saturating_add(delta).min(totals.total);
                }
            }
        }
    }

    fn finish(&self, id: u64) {
        self.inner.lock().unwrap().active.remove(&id);
    }
}

struct TrackerGuard {
    tracker: ServerTracker,
    id: u64,
}

impl Drop for TrackerGuard {
    fn drop(&mut self) {
        self.tracker.finish(self.id);
    }
}

/// Sobe o servidor e bloqueia até o sinal de desligamento ou um erro fatal.
pub async fn serve(opts: ServerOptions, shutdown: oneshot::Receiver<()>) -> Result<()> {
    serve_with_tracker(opts, shutdown, ServerTracker::new()).await
}

/// Como [`serve`], mas com acompanhamento das transferências ativas.
pub async fn serve_with_tracker(
    opts: ServerOptions,
    shutdown: oneshot::Receiver<()>,
    tracker: ServerTracker,
) -> Result<()> {
    let listener = TcpListener::bind(opts.bind).await?;
    serve_on_listener_with_tracker(listener, opts.folder, shutdown, tracker).await
}

/// Variante que aceita um `TcpListener` já vinculado (útil em testes com porta efêmera).
pub async fn serve_on_listener(
    listener: TcpListener,
    folder: PathBuf,
    shutdown: oneshot::Receiver<()>,
) -> Result<()> {
    serve_on_listener_with_tracker(listener, folder, shutdown, ServerTracker::new()).await
}

/// Variante de [`serve_on_listener`] com acompanhamento de transferências.
///
/// O listener é protegido contra quedas: erros transitórios de `accept` não
/// encerram o servidor, cada conexão roda isolada (uma desconexão do cliente ou
/// do tunnel nunca afeta as demais), há limite de conexões simultâneas e
/// keep-alive TCP para detectar peers mortos. **Não há timeout total de
/// conexão**, para não interromper downloads de arquivos gigantes.
pub async fn serve_on_listener_with_tracker(
    listener: TcpListener,
    folder: PathBuf,
    mut shutdown: oneshot::Receiver<()>,
    tracker: ServerTracker,
) -> Result<()> {
    const MAX_CONNECTIONS: usize = 128;
    let permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));

    loop {
        let (stream, _) = tokio::select! {
            _ = &mut shutdown => return Ok(()),
            res = listener.accept() => match res {
                Ok(accepted) => accepted,
                Err(err) => {
                    eprintln!("aviso: accept temporariamente falhou: {err}");
                    tokio::select! {
                        _ = &mut shutdown => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    }
                    continue;
                }
            },
        };
        let permit = tokio::select! {
            _ = &mut shutdown => return Ok(()),
            p = Arc::clone(&permits).acquire_owned() => match p {
                Ok(permit) => permit,
                Err(_) => return Ok(()),
            },
        };
        let _ = stream.set_nodelay(true);
        let folder = folder.clone();
        let tracker = tracker.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let service = service_fn(move |req| {
                handle_request(req, folder.clone(), tracker.clone())
            });
            // Qualquer erro de uma conexão (cliente fechou, tunnel caiu,
            // pipe quebrado) fica contido nesta task.
            let _ = http1::Builder::new()
                .keep_alive(true)
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

/// Constrói uma resposta sem risco de pânico (headers inválidos caem para 500).
fn respond(
    builder: hyper::http::response::Builder,
    body: RespBody,
) -> Response<RespBody> {
    builder
        .body(body)
        .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR))
}

fn empty_response(status: StatusCode) -> Response<RespBody> {
    respond(
        Response::builder()
            .status(status)
            .header(CONTENT_LENGTH, "0"),
        boxed_full(Bytes::new()),
    )
}

fn boxed_full(bytes: Bytes) -> RespBody {
    Full::new(bytes)
        .map_err(|never: Infallible| match never {})
        .boxed()
}

fn boxed_file(file: tokio::fs::File, len: u64, tracker: ServerTracker, id: u64) -> RespBody {
    let guard = TrackerGuard { tracker, id };
    let stream = futures_util::stream::unfold(
        (file, len, 0u64, guard),
        move |(mut file, remaining, sent, guard)| async move {
            if remaining == 0 {
                return None;
            }
            let want = remaining.min(64 * 1024) as usize;
            let mut buf = vec![0u8; want];
            match file.read_exact(&mut buf).await {
                Ok(_) => {
                    let frame = Frame::data(Bytes::from(buf));
                    let sent = sent + want as u64;
                    guard.tracker.update(id, sent);
                    Some((Ok(frame), (file, remaining - want as u64, sent, guard)))
                }
                Err(err) => Some((Err(err), (file, 0, sent, guard))),
            }
        },
    );
    StreamBody::new(stream).boxed()
}

async fn handle_request(
    req: Request<hyper::body::Incoming>,
    folder: PathBuf,
    tracker: ServerTracker,
) -> std::result::Result<Response<RespBody>, Infallible> {
    let head_only = req.method() == Method::HEAD;
    if !head_only && req.method() != Method::GET {
        return Ok(empty_response(StatusCode::METHOD_NOT_ALLOWED));
    }
    let path = req.uri().path();
    if path == "/" || path.is_empty() {
        return Ok(head_filter(handle_index(&folder).await, head_only));
    }
    if path == format!("/{CONTROL_HASH_NAME}") {
        return Ok(head_filter(handle_manifest(&folder).await, head_only));
    }
    let rel = match decode_rel_path(path).and_then(|s| safe_relative(&s)) {
        Ok(rel) => rel,
        Err(_) => return Ok(empty_response(StatusCode::NOT_FOUND)),
    };
    if ensure_no_symlink_components(&folder, &rel).is_err() {
        return Ok(empty_response(StatusCode::NOT_FOUND));
    }
    Ok(head_filter(
        handle_file(
            &folder,
            &rel,
            req.headers().get(hyper::header::RANGE),
            if head_only { None } else { Some(&tracker) },
        )
        .await,
        head_only,
    ))
}

/// Para `HEAD`, mantém status e `Content-Length` mas envia corpo vazio.
fn head_filter(mut resp: Response<RespBody>, head_only: bool) -> Response<RespBody> {
    if head_only {
        *resp.body_mut() = boxed_full(Bytes::new());
    }
    resp
}

fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

async fn handle_index(folder: &Path) -> Response<RespBody> {
    let raw = tokio::fs::read_to_string(folder.join(CONTROL_HASH_NAME))
        .await
        .unwrap_or_default();
    let mut html = String::from(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>Arquivos</title></head><body>\n\
         <h1>Arquivos compartilhados</h1>\n\
         <p><a href=\"/control.hash\">control.hash</a> (SHA-256 / tamanho / caminho)</p>\n<ul>\n",
    );
    for line in raw.lines() {
        let Some((_, rest)) = line.split_once("  ") else { continue };
        let Some((size, path)) = rest.split_once("  ") else { continue };
        let href = encode_rel_path(path);
        html.push_str(&format!(
            "<li><a href=\"/{href}\">{}</a> ({size} bytes)</li>\n",
            escape_html(path)
        ));
    }
    html.push_str("</ul></body></html>\n");
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/html; charset=utf-8")
        .header(CONTENT_LENGTH, html.len().to_string())
        .body(boxed_full(Bytes::from(html)))
        .unwrap()
}

async fn handle_manifest(folder: &Path) -> Response<RespBody> {
    let raw = match tokio::fs::read(folder.join(CONTROL_HASH_NAME)).await {
        Ok(bytes) => bytes,
        Err(_) => return empty_response(StatusCode::NOT_FOUND),
    };
    let len = raw.len();
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(CONTENT_LENGTH, len.to_string())
        .body(boxed_full(Bytes::from(raw)))
        .unwrap()
}

fn parse_range(value: &str, total: u64) -> Option<(u64, u64)> {
    let spec = value.trim().strip_prefix("bytes=")?.split(',').next()?.trim();
    let (start_s, end_s) = spec.split_once('-')?;
    if total == 0 {
        return None;
    }
    if start_s.is_empty() {
        let suffix: u64 = end_s.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        return Some((total.saturating_sub(suffix), total - 1));
    }
    let start: u64 = start_s.parse().ok()?;
    if start >= total {
        return None;
    }
    let end = if end_s.is_empty() {
        total - 1
    } else {
        end_s.parse::<u64>().ok()?.min(total - 1)
    };
    if end < start {
        return None;
    }
    Some((start, end))
}

async fn handle_file(
    folder: &Path,
    rel: &Path,
    range: Option<&hyper::header::HeaderValue>,
    tracker: Option<&ServerTracker>,
) -> Response<RespBody> {
    let path = folder.join(rel);
    let meta = match tokio::fs::metadata(&path).await {
        Ok(meta) if meta.is_file() => meta,
        _ => return empty_response(StatusCode::NOT_FOUND),
    };
    let total = meta.len();
    let mut start = 0u64;
    let mut end = total.saturating_sub(1);
    let mut partial = false;
    if let Some(value) = range {
        let text = match value.to_str() {
            Ok(text) => text,
            Err(_) => return empty_response(StatusCode::RANGE_NOT_SATISFIABLE),
        };
        match parse_range(text, total) {
            Some((s, e)) => {
                start = s;
                end = e;
                partial = true;
            }
            None => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(CONTENT_RANGE, format!("bytes */{total}"))
                    .header(CONTENT_LENGTH, "0")
                    .body(boxed_full(Bytes::new()))
                    .unwrap();
            }
        }
    }
    let len = if total == 0 { 0 } else { end - start + 1 };
    let mut file = match tokio::fs::File::open(&path).await {
        Ok(file) => file,
        Err(_) => return empty_response(StatusCode::NOT_FOUND),
    };
    if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
        return empty_response(StatusCode::NOT_FOUND);
    }
    let mut builder = Response::builder()
        .status(if partial {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_TYPE, "application/octet-stream")
        .header(CONTENT_LENGTH, len.to_string());
    if partial {
        builder = builder.header(CONTENT_RANGE, format!("bytes {start}-{end}/{total}"));
    }
    let id = match tracker {
        Some(tracker) if len > 0 => {
            tracker.begin(rel.display().to_string().replace('\\', "/"), start, end, total)
        }
        _ => 0,
    };
    respond(
        builder,
        boxed_file(file, len, tracker.cloned().unwrap_or_default(), id),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ranges() {
        assert_eq!(parse_range("bytes=0-99", 1000), Some((0, 99)));
        assert_eq!(parse_range("bytes=500-", 1000), Some((500, 999)));
        assert_eq!(parse_range("bytes=-10", 1000), Some((990, 999)));
        assert_eq!(parse_range("bytes=9999-", 1000), None);
        assert_eq!(parse_range("bytes=10-5", 1000), None);
    }

    #[test]
    fn aggregates_chunks_into_real_file_size() {
        let tracker = ServerTracker::new();
        let total = 1_780_000_000;
        let chunk = 28_000_000;
        let id1 = tracker.begin("big.ttf".into(), 0, chunk - 1, total);
        let id2 = tracker.begin("big.ttf".into(), chunk, chunk * 2 - 1, total);
        tracker.update(id1, 9_000_000);
        tracker.update(id2, 5_000_000);

        let files = tracker.file_progress();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, "big.ttf");
        assert_eq!(files[0].chunks, 2);
        assert_eq!(files[0].sent, 14_000_000);
        assert_eq!(files[0].total, total);

        tracker.finish(id1);
        tracker.finish(id2);
        let files = tracker.file_progress();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].chunks, 0);
        assert_eq!(files[0].sent, 14_000_000);

        // Um novo download do mesmo arquivo recomeça do zero.
        let id3 = tracker.begin("big.ttf".into(), 0, chunk - 1, total);
        tracker.update(id3, 1_000_000);
        assert_eq!(tracker.file_progress()[0].sent, 1_000_000);
    }
}
