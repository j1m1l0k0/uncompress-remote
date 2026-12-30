//! Windows 95 styled GUI: paste an archive URL (.rar, .tar, .tar.gz), choose
//! the destination folder, download in automatic chunks and watch the
//! extracted files appear live (TAR/TAR.GZ are unpacked while they download).

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread,
    time::{Duration, Instant},
};

use tokio::sync::oneshot;
use unrar_remote::{
    FileTransfer, HashReport, ManifestEntry, ServerTracker, load_or_generate_control_hash,
    server::serve_on_listener_with_tracker,
};

use eframe::egui::{
    self, Align, Align2, Color32, CornerRadius, FontId, Painter, Rect, Sense, Stroke, StrokeKind,
    Ui, pos2, vec2,
};
use unrar_remote::{
    ArchiveFormat, DownloadObserver, DownloadOptions, DownloadPlan, Error, ExtractObserver,
    ExtractOptions, download::human_bytes, download_and_extract,
};

// ---------------------------------------------------------------------------
// Windows 95 palette
// ---------------------------------------------------------------------------

const FACE: Color32 = Color32::from_rgb(0xC0, 0xC0, 0xC0);
const FACE_LIGHT: Color32 = Color32::from_rgb(0xDF, 0xDF, 0xDF);
const WHITE: Color32 = Color32::from_rgb(0xFF, 0xFF, 0xFF);
const BLACK: Color32 = Color32::from_rgb(0x00, 0x00, 0x00);
const SHADOW: Color32 = Color32::from_rgb(0x80, 0x80, 0x80);
const DARK: Color32 = Color32::from_rgb(0x40, 0x40, 0x40);
const NAVY: Color32 = Color32::from_rgb(0x00, 0x00, 0x80);
const TITLE_BLUE: Color32 = Color32::from_rgb(0x10, 0x84, 0xD0);
const RADIUS: CornerRadius = CornerRadius::ZERO;

/// Logical size of the layout in egui points.
const DESIGN_W: f32 = 640.0;
const DESIGN_H: f32 = 690.0;
/// Altura da faixa de abas Win95 abaixo da barra de título.
const TAB_BAR_H: f32 = 26.0;

/// Initial window geometry, scaled so the whole 640x620 layout fits on screen
/// even at high DPI scaling (the layout itself is zoomed via egui's zoom factor).
#[derive(Debug, Clone, Copy)]
pub struct InitialLayout {
    pub zoom: f32,
    pub inner_size: [f32; 2],
    pub position: [f32; 2],
}

pub fn initial_layout() -> InitialLayout {
    let (screen_w, screen_h) = screen_logical_size().unwrap_or((1920.0, 1080.0));
    // Leave room for the taskbar and a small margin around the window.
    let usable_w = (screen_w - 24.0).max(160.0);
    let usable_h = (screen_h - 72.0).max(160.0);
    let zoom = (usable_w / DESIGN_W)
        .min(usable_h / DESIGN_H)
        .clamp(0.5, 1.0);
    let w = DESIGN_W * zoom;
    let h = DESIGN_H * zoom;
    let x = ((screen_w - w) * 0.5).max(0.0);
    let y = ((screen_h - 40.0 - h) * 0.5).max(0.0);
    InitialLayout {
        zoom,
        inner_size: [w, h],
        position: [x, y],
    }
}

/// Primary screen size in winit logical points (physical pixels / DPI scale).
#[cfg(windows)]
fn screen_logical_size() -> Option<(f32, f32)> {
    use std::ffi::c_void;

    #[link(name = "user32")]
    unsafe extern "system" {
        fn GetSystemMetrics(n_index: i32) -> i32;
        fn GetDC(hwnd: *mut c_void) -> *mut c_void;
    }
    #[link(name = "gdi32")]
    unsafe extern "system" {
        fn GetDeviceCaps(hdc: *mut c_void, index: i32) -> i32;
        fn ReleaseDC(hwnd: *mut c_void, hdc: *mut c_void) -> i32;
    }

    const SM_CXSCREEN: i32 = 0;
    const SM_CYSCREEN: i32 = 1;
    const LOGPIXELSX: i32 = 88;

    // SAFETY: plain Win32 metric queries with no pointers we own.
    unsafe {
        let (w, h) = (GetSystemMetrics(SM_CXSCREEN), GetSystemMetrics(SM_CYSCREEN));
        if w <= 0 || h <= 0 {
            return None;
        }
        let hdc = GetDC(std::ptr::null_mut());
        if hdc.is_null() {
            return None;
        }
        let dpi = GetDeviceCaps(hdc, LOGPIXELSX).max(96) as f32;
        ReleaseDC(std::ptr::null_mut(), hdc);
        let scale = dpi / 96.0;
        Some((w as f32 / scale, h as f32 / scale))
    }
}

#[cfg(not(windows))]
fn screen_logical_size() -> Option<(f32, f32)> {
    None
}

/// 32x32 pixel-art application icon (gray beveled tile with a navy "R").
pub fn app_icon() -> egui::IconData {
    const N: usize = 32;
    let mut rgba = vec![0u8; N * N * 4];
    let put = |buf: &mut [u8], x: usize, y: usize, rgb: (u8, u8, u8)| {
        let i = (y * N + x) * 4;
        buf[i] = rgb.0;
        buf[i + 1] = rgb.1;
        buf[i + 2] = rgb.2;
        buf[i + 3] = 255;
    };
    for y in 0..N {
        for x in 0..N {
            put(&mut rgba, x, y, (0xC0, 0xC0, 0xC0));
        }
    }
    for i in 0..N {
        put(&mut rgba, i, 0, (255, 255, 255));
        put(&mut rgba, 0, i, (255, 255, 255));
        put(&mut rgba, i, N - 1, (0, 0, 0));
        put(&mut rgba, N - 1, i, (0, 0, 0));
    }
    for i in 1..N - 1 {
        put(&mut rgba, i, 1, (0xDF, 0xDF, 0xDF));
        put(&mut rgba, 1, i, (0xDF, 0xDF, 0xDF));
        put(&mut rgba, i, N - 2, (0x80, 0x80, 0x80));
        put(&mut rgba, N - 2, i, (0x80, 0x80, 0x80));
    }
    // 5x7 glyph "R", scaled 3x and centered.
    const GLYPH: [&str; 7] = [
        "1111.", "1...1", "1...1", "1111.", "1.1..", "1..1.", "1...1",
    ];
    let (x0, y0, scale) = (8usize, 5usize, 3usize);
    for (row, line) in GLYPH.iter().enumerate() {
        for (col, bit) in line.bytes().enumerate() {
            if bit == b'1' {
                for dy in 0..scale {
                    for dx in 0..scale {
                        put(
                            &mut rgba,
                            x0 + col * scale + dx,
                            y0 + row * scale + dy,
                            (0x00, 0x00, 0x80),
                        );
                    }
                }
            }
        }
    }
    egui::IconData {
        rgba,
        width: N as u32,
        height: N as u32,
    }
}

// ---------------------------------------------------------------------------
// Worker events / observers
// ---------------------------------------------------------------------------

enum AppEvent {
    DownloadPlan {
        total: Option<u64>,
        chunk_size: u64,
        chunks: usize,
        ranges: bool,
    },
    Streaming {
        format: ArchiveFormat,
    },
    DownloadProgress {
        downloaded: u64,
        total: Option<u64>,
    },
    DownloadRetry(String),
    ExtractPlan {
        members: usize,
        total_bytes: u64,
    },
    MemberStart {
        index: usize,
        name: String,
        size: u64,
    },
    /// Unpacked bytes already written for one member (current-file bar).
    MemberProgress {
        index: usize,
        done: u64,
        total: u64,
    },
    /// Overall extraction bytes (used by the total bar for RAR / cached
    /// archives, where extraction only starts after the download is done).
    ExtractProgress {
        done: u64,
        total: u64,
    },
    MemberDone {
        index: usize,
        written: u64,
        skipped: bool,
    },
    DownloadDone {
        chunks: usize,
        reused: usize,
    },
    Finished {
        extracted: usize,
        skipped: usize,
        bytes: u64,
        elapsed: f64,
    },
    Failed(String),
    Cancelled {
        kept_cache: bool,
    },
}

/// Aba ativa da interface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tab {
    Download,
    Server,
}

enum ServerEvent {
    HashGenerated {
        entries: Vec<ManifestEntry>,
        skipped: usize,
        total: u64,
        regenerated: bool,
    },
    Listening(SocketAddr),
    Failed(String),
    Stopped,
}

struct ServerState {
    folder: String,
    port: String,
    entries: Vec<ManifestEntry>,
    status: String,
    hash_status: String,
    running: bool,
    busy: bool,
    tracker: ServerTracker,
    events_tx: Option<Sender<ServerEvent>>,
    rx: Option<Receiver<ServerEvent>>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl ServerState {
    fn new() -> Self {
        Self {
            folder: String::new(),
            port: "8080".into(),
            entries: Vec::new(),
            status: "Servidor parado.".into(),
            hash_status: "Nenhuma pasta selecionada.".into(),
            running: false,
            busy: false,
            tracker: ServerTracker::new(),
            events_tx: None,
            rx: None,
            shutdown: None,
        }
    }
}

struct GuiDownloadObserver {
    tx: Sender<AppEvent>,
    cancel: Arc<AtomicBool>,
}

impl DownloadObserver for GuiDownloadObserver {
    fn on_plan(&self, plan: &DownloadPlan) {
        let _ = self.tx.send(AppEvent::DownloadPlan {
            total: plan.total,
            chunk_size: plan.chunk_size,
            chunks: plan.chunks,
            ranges: plan.ranges_supported,
        });
    }

    fn on_progress(&self, downloaded: u64, total: Option<u64>) {
        let _ = self.tx.send(AppEvent::DownloadProgress { downloaded, total });
    }

    fn on_retry(&self, message: &str) {
        let _ = self.tx.send(AppEvent::DownloadRetry(message.to_owned()));
    }

    fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

struct GuiExtractObserver {
    tx: Sender<AppEvent>,
    cancel: Arc<AtomicBool>,
}

impl ExtractObserver for GuiExtractObserver {
    fn on_plan(&self, total_members: usize, total_bytes: u64) {
        let _ = self.tx.send(AppEvent::ExtractPlan {
            members: total_members,
            total_bytes,
        });
    }

    fn on_streaming(&self, format: ArchiveFormat) {
        let _ = self.tx.send(AppEvent::Streaming { format });
    }

    fn on_member_start(&self, index: usize, name: &str, size: u64) {
        let _ = self.tx.send(AppEvent::MemberStart {
            index,
            name: name.to_owned(),
            size,
        });
    }

    fn on_member_progress(&self, index: usize, bytes_done: u64, bytes_total: u64) {
        let _ = self.tx.send(AppEvent::MemberProgress {
            index,
            done: bytes_done,
            total: bytes_total,
        });
    }

    fn on_progress(&self, bytes_done: u64, bytes_total: u64) {
        let _ = self.tx.send(AppEvent::ExtractProgress {
            done: bytes_done,
            total: bytes_total,
        });
    }

    fn on_member_done(&self, index: usize, _name: &str, written: u64, skipped: bool) {
        let _ = self.tx.send(AppEvent::MemberDone {
            index,
            written,
            skipped,
        });
    }

    fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

fn send_hash_report(report: HashReport, regenerated: bool, tx: &Sender<ServerEvent>) {
    let total = report.entries.iter().map(|e| e.size).sum();
    let _ = tx.send(ServerEvent::HashGenerated {
        entries: report.entries,
        skipped: report.skipped,
        total,
        regenerated,
    });
}

/// Interpreta a porta informada na GUI (`0` escolhe uma porta livre automaticamente).
fn parse_server_port(raw: &str) -> std::result::Result<u16, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(8080);
    }
    raw.parse::<u16>()
        .map_err(|_| "Erro: informe uma porta válida (0 a 65535).".into())
}

/// Carrega (ou gera, se ausente) `control.hash` e inicia o listener HTTP em `127.0.0.1:<porta>`.
fn spawn_server_worker(
    folder: PathBuf,
    port: u16,
    refresh: bool,
    tx: Sender<ServerEvent>,
    shutdown: oneshot::Receiver<()>,
    tracker: ServerTracker,
) {
    thread::spawn(move || {
        match load_or_generate_control_hash(&folder, refresh) {
            Ok((report, regenerated)) => send_hash_report(report, regenerated, &tx),
            Err(err) => {
                let _ = tx.send(ServerEvent::Failed(format!(
                    "Não foi possível preparar control.hash:\n{err}"
                )));
                return;
            }
        }
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(err) => {
                let _ = tx.send(ServerEvent::Failed(format!(
                    "Não foi possível iniciar o runtime do servidor:\n{err}"
                )));
                return;
            }
        };
        runtime.block_on(async move {
            let bind = SocketAddr::from(([127, 0, 0, 1], port));
            let listener = match tokio::net::TcpListener::bind(bind).await {
                Ok(l) => l,
                Err(err) => {
                    let _ = tx.send(ServerEvent::Failed(format!(
                        "Não foi possível ouvir em {bind} (porta {port} ocupada?):\n{err}"
                    )));
                    return;
                }
            };
            if let Ok(addr) = listener.local_addr() {
                let _ = tx.send(ServerEvent::Listening(addr));
            }
            if let Err(err) = serve_on_listener_with_tracker(listener, folder, shutdown, tracker).await
            {
                let _ = tx.send(ServerEvent::Failed(format!("Servidor HTTP falhou:\n{err}")));
            } else {
                let _ = tx.send(ServerEvent::Stopped);
            }
        });
    });
}

/// Recalcula `control.hash` sem reiniciar o servidor (ele relê o arquivo a cada requisição).
fn spawn_hash_update(folder: PathBuf, tx: Sender<ServerEvent>) {
    thread::spawn(move || match load_or_generate_control_hash(&folder, true) {
        Ok((report, regenerated)) => send_hash_report(report, regenerated, &tx),
        Err(err) => {
            let _ = tx.send(ServerEvent::Failed(format!(
                "Não foi possível atualizar control.hash:\n{err}"
            )));
        }
    });
}

fn spawn_worker(url: String, dest: PathBuf, tx: Sender<AppEvent>, cancel: Arc<AtomicBool>) {
    thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => {
                let _ = tx.send(AppEvent::Failed(format!(
                    "Não foi possível iniciar o runtime assíncrono:\n{err}"
                )));
                return;
            }
        };
        runtime.block_on(async move {
            let started = Instant::now();
            // Todo o trabalho temporário fica dentro da pasta de destino
            // selecionada, nunca em %TMP% do Windows.
            let cache_dir = dest.join(".unrar-remote-cache");
            let opts = DownloadOptions {
                cache_dir: cache_dir.clone(),
                quiet: true,
                ..DownloadOptions::default()
            };
            let extract_opts = ExtractOptions {
                output_dir: dest,
                overwrite: false,
                ..ExtractOptions::default()
            };
            let dl_observer: Arc<dyn DownloadObserver> = Arc::new(GuiDownloadObserver {
                tx: tx.clone(),
                cancel: Arc::clone(&cancel),
            });
            let ex_observer: Arc<dyn ExtractObserver> = Arc::new(GuiExtractObserver {
                tx: tx.clone(),
                cancel: Arc::clone(&cancel),
            });

            // Download and extract in one streaming pipeline: TAR/TAR.GZ are
            // extracted while they download; RAR is extracted once complete.
            match download_and_extract(
                &url,
                &opts,
                &extract_opts,
                Some(dl_observer),
                Some(ex_observer),
            )
            .await
            {
                Ok(result) => {
                    let _ = result.download.cleanup(false);
                    // Nada de temporários deixados na pasta escolhida após concluir.
                    let _ = std::fs::remove_dir_all(&cache_dir);
                    let _ = tx.send(AppEvent::DownloadDone {
                        chunks: result.download.chunks,
                        reused: result.download.reused_chunks,
                    });
                    let _ = tx.send(AppEvent::Finished {
                        extracted: result.report.files_extracted,
                        skipped: result.report.files_skipped,
                        bytes: result.report.bytes_written,
                        elapsed: started.elapsed().as_secs_f64(),
                    });
                }
                Err(Error::Cancelled) => {
                    // Chunks downloaded so far stay cached for a later resume
                    // and files already extracted are kept.
                    let _ = tx.send(AppEvent::Cancelled { kept_cache: true });
                }
                Err(err) => {
                    // On failure the cached chunks are kept so a retry resumes.
                    let mut detail = err.to_string();
                    let mut cause = std::error::Error::source(&err);
                    while let Some(inner) = cause {
                        detail.push_str(&format!("\n  → {inner}"));
                        cause = inner.source();
                    }
                    let msg = if err.to_string().contains("unsupported scheme") {
                        format!("URL inválida (use http:// ou https://):\n{detail}")
                    } else {
                        format!("Falha no download/extração:\n{detail}")
                    };
                    let _ = tx.send(AppEvent::Failed(msg));
                }
            }
        });
    });
}

// ---------------------------------------------------------------------------
// Application state
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Idle,
    Downloading,
    Extracting,
    Done,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowState {
    Current,
    Done,
    Skipped,
}

struct FileRow {
    index: usize,
    name: String,
    size: u64,
    state: RowState,
}

struct Dialog {
    title: String,
    message: String,
}

impl Dialog {
    fn error(message: impl Into<String>) -> Self {
        Self {
            title: "Erro".into(),
            message: message.into(),
        }
    }
}

pub struct GuiApp {
    url: String,
    dest: String,
    phase: Phase,
    progress: f32,
    status: String,
    files: Vec<FileRow>,
    rx: Option<Receiver<AppEvent>>,
    cancel: Arc<AtomicBool>,
    dialog: Option<Dialog>,
    scroll_to_current: bool,
    download_total: Option<u64>,
    extract_total: u64,
    /// True once the archive is being extracted live while downloading.
    streaming: bool,
    /// Bytes downloaded so far (total bar text).
    downloaded: u64,
    /// Overall extraction bytes for non-streaming extraction (RAR/cached).
    extract_done: u64,
    /// Member currently being extracted (second progress bar).
    current_index: Option<usize>,
    current_name: String,
    current_size: u64,
    current_done: u64,
    current_skipped: bool,
    tab: Tab,
    server: ServerState,
    /// Consulta/autualização via releases do GitHub em andamento.
    update_busy: bool,
    update_rx: Option<Receiver<std::result::Result<unrar_remote::autoupdate::UpdateReport, String>>>,
}

impl GuiApp {
    pub fn new(cc: &eframe::CreationContext<'_>, layout: InitialLayout) -> Self {
        if let Ok(exe) = std::env::current_exe() {
            if let Some(dir) = exe.parent() {
                unrar_remote::autoupdate::cleanup_stale_backups(dir);
            }
        }
        install_fonts(&cc.egui_ctx);
        cc.egui_ctx.set_zoom_factor(layout.zoom);
        cc.egui_ctx.all_styles_mut(|style| {
            style.spacing.scroll = egui::style::ScrollStyle::solid();
            style.spacing.scroll.bar_width = 16.0;
            style.visuals.selection.bg_fill = NAVY;
            style.visuals.selection.stroke = Stroke::new(1.0, WHITE);
        });

        Self {
            tab: Tab::Download,
            server: ServerState::new(),
            url: String::new(),
            dest: default_destination(),
            phase: Phase::Idle,
            progress: 0.0,
            status: "Cole a URL do arquivo e clique em Extrair.".into(),
            files: Vec::new(),
            rx: None,
            cancel: Arc::new(AtomicBool::new(false)),
            dialog: None,
            scroll_to_current: false,
            download_total: None,
            extract_total: 0,
            streaming: false,
            downloaded: 0,
            extract_done: 0,
            current_index: None,
            current_name: String::new(),
            current_size: 0,
            current_done: 0,
            current_skipped: false,
            update_busy: false,
            update_rx: None,
        }
    }

    fn start_auto_update(&mut self) {
        if self.update_busy {
            return;
        }
        self.update_busy = true;
        self.status = "Verificando release mais recente no GitHub...".into();
        let (tx, rx) = mpsc::channel();
        self.update_rx = Some(rx);
        thread::spawn(move || {
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())
                .and_then(|rt| {
                    rt.block_on(unrar_remote::autoupdate::auto_update(Duration::from_secs(30)))
                        .map_err(|e| e.to_string())
                });
            let _ = tx.send(result);
        });
    }

    fn poll_auto_update(&mut self) {
        let Some(rx) = self.update_rx.as_ref() else {
            return;
        };
        match rx.try_recv() {
            Ok(Ok(report)) => {
                self.update_rx = None;
                self.update_busy = false;
                self.status = if report.is_up_to_date() {
                    format!("Já está na versão mais recente ({}).", report.current)
                } else {
                    format!(
                        "Atualizado para {}: {}",
                        report.latest,
                        report.updated.join(", ")
                    )
                };
            }
            Ok(Err(err)) => {
                self.update_rx = None;
                self.update_busy = false;
                self.status = format!("Erro ao atualizar: {err}");
            }
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => {
                self.update_rx = None;
                self.update_busy = false;
                self.status = "Erro: verificador de atualização encerrou.".into();
            }
        }
    }

    fn reset_current_file(&mut self) {
        self.current_index = None;
        self.current_name.clear();
        self.current_size = 0;
        self.current_done = 0;
        self.current_skipped = false;
    }

    /// Fraction of the total (first) progress bar.
    fn total_progress(&self) -> f32 {
        self.progress.clamp(0.0, 1.0)
    }

    /// Text shown at the right of the total bar: what the bar is measuring.
    fn total_bar_text(&self) -> String {
        let extracting = self.phase == Phase::Extracting && !self.streaming;
        if extracting && self.extract_total > 0 {
            let done = self.extract_done.min(self.extract_total);
            let pct = 100.0 * done as f64 / self.extract_total as f64;
            return format!(
                "Extraindo: {} de {} ({pct:.0}%)",
                human_bytes(done),
                human_bytes(self.extract_total)
            );
        }
        if extracting && self.extract_total == 0 {
            return "Extraindo...".into();
        }
        let verb = if self.streaming {
            "Baixando e extraindo"
        } else {
            "Baixando"
        };
        match (self.phase, self.download_total.filter(|t| *t > 0)) {
            (Phase::Done, Some(total)) => format!(
                "Concluído: {} de {} (100%)",
                human_bytes(self.downloaded.min(total)),
                human_bytes(total)
            ),
            (Phase::Done, None) => format!("Concluído: {} (100%)", human_bytes(self.downloaded)),
            (Phase::Failed, Some(total)) => {
                let done = self.downloaded.min(total);
                let pct = 100.0 * done as f64 / total as f64;
                format!(
                    "Interrompido: {} de {} ({pct:.0}%)",
                    human_bytes(done),
                    human_bytes(total)
                )
            }
            (Phase::Failed, None) => "Interrompido".into(),
            (_, Some(total)) if self.downloaded > 0 || self.progress > 0.0 => {
                let done = self.downloaded.min(total);
                let pct = 100.0 * done as f64 / total as f64;
                format!(
                    "{verb}: {} de {} ({pct:.0}%)",
                    human_bytes(done),
                    human_bytes(total)
                )
            }
            (_, Some(total)) => format!("{verb}: 0 B de {}", human_bytes(total)),
            (_, None) if self.downloaded > 0 => {
                format!("{verb}: {} recebidos", human_bytes(self.downloaded))
            }
            (Phase::Idle, None) => "Aguardando".into(),
            _ => "Iniciando...".into(),
        }
    }

    /// Fraction of the current-file (second) progress bar.
    fn file_progress(&self) -> f32 {
        if self.current_index.is_none() {
            return 0.0;
        }
        if self.phase == Phase::Done || self.current_skipped {
            return 1.0;
        }
        if self.current_size == 0 {
            return if self.current_done > 0 { 1.0 } else { 0.0 };
        }
        (self.current_done as f64 / self.current_size as f64).clamp(0.0, 1.0) as f32
    }

    /// Left label of the current-file bar (file name).
    fn file_bar_label(&self) -> String {
        if self.current_index.is_some() {
            format!("Arquivo: {}", self.current_name)
        } else {
            "Arquivo: —".into()
        }
    }

    /// Right label of the current-file bar (extracted so far vs. file size).
    fn file_bar_text(&self) -> String {
        if self.current_index.is_none() {
            return match self.phase {
                Phase::Downloading if !self.streaming => "aguardando o download...".into(),
                Phase::Downloading | Phase::Extracting => "aguardando o primeiro arquivo...".into(),
                _ => "—".into(),
            };
        }
        if self.current_skipped {
            return "ignorado (já existe)".into();
        }
        let done = self.current_done.min(self.current_size);
        if self.current_size > 0 {
            let pct = 100.0 * done as f64 / self.current_size as f64;
            return format!(
                "{} de {} ({pct:.0}%)",
                human_bytes(done),
                human_bytes(self.current_size)
            );
        }
        if self.current_done > 0 {
            format!("{} extraídos", human_bytes(self.current_done))
        } else if self.phase == Phase::Done {
            "concluído".into()
        } else {
            "0 B".into()
        }
    }

    fn is_running(&self) -> bool {
        matches!(self.phase, Phase::Downloading | Phase::Extracting)
    }

    fn start(&mut self) {
        let url = self.url.trim().to_owned();
        let dest = self.dest.trim().trim_matches('"').trim().to_owned();
        if url.is_empty() {
            self.dialog = Some(Dialog::error(
                "Cole a URL do arquivo (.rar, .tar ou .tar.gz) na caixa de endereço.",
            ));
            return;
        }
        if dest.is_empty() {
            self.dialog = Some(Dialog::error("Informe a pasta de destino."));
            return;
        }
        self.files.clear();
        self.progress = 0.0;
        self.phase = Phase::Downloading;
        self.download_total = None;
        self.downloaded = 0;
        self.extract_total = 0;
        self.extract_done = 0;
        self.streaming = false;
        self.reset_current_file();
        self.status = "Iniciando download...".into();
        self.scroll_to_current = false;
        self.dialog = None;
        self.cancel.store(false, Ordering::Relaxed);

        let (tx, rx) = mpsc::channel();
        self.rx = Some(rx);
        spawn_worker(url, PathBuf::from(dest), tx, Arc::clone(&self.cancel));
    }

    fn start_server(&mut self) {
        let folder = PathBuf::from(self.server.folder.trim().trim_matches('"').trim());
        if self.server.running || self.server.busy {
            return;
        }
        let port = match parse_server_port(&self.server.port) {
            Ok(port) => port,
            Err(message) => {
                self.server.status = message;
                return;
            }
        };
        if folder.as_os_str().is_empty() || !folder.is_dir() {
            self.server.status = "Erro: selecione uma pasta válida para compartilhar.".into();
            return;
        }
        self.server.busy = true;
        self.server.status = "Carregando control.hash e iniciando servidor...".into();
        let (tx, rx) = mpsc::channel();
        let (shutdown, shutdown_rx) = oneshot::channel();
        self.server.events_tx = Some(tx.clone());
        self.server.rx = Some(rx);
        self.server.shutdown = Some(shutdown);
        spawn_server_worker(
            folder,
            port,
            false,
            tx,
            shutdown_rx,
            self.server.tracker.clone(),
        );
    }

    fn stop_server(&mut self) {
        if let Some(tx) = self.server.shutdown.take() {
            let _ = tx.send(());
        }
        self.server.running = false;
        self.server.status = "Parando servidor...".into();
    }

    fn update_hash(&mut self) {
        let folder = PathBuf::from(self.server.folder.trim().trim_matches('"').trim());
        if self.server.busy {
            return;
        }
        if folder.as_os_str().is_empty() || !folder.is_dir() {
            self.server.status = "Erro: selecione uma pasta válida.".into();
            return;
        }
        let Some(tx) = self.server.events_tx.clone() else {
            self.start_server();
            return;
        };
        self.server.busy = true;
        self.server.status = "Atualizando control.hash...".into();
        spawn_hash_update(folder, tx);
    }

    fn drain_server_events(&mut self) {
        let Some(rx) = self.server.rx.take() else {
            return;
        };
        loop {
            match rx.try_recv() {
                Ok(event) => self.apply_server_event(event),
                Err(mpsc::TryRecvError::Empty) => {
                    self.server.rx = Some(rx);
                    return;
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.server.busy = false;
                    if self.server.running {
                        self.server.running = false;
                        self.server.status = "Servidor encerrado inesperadamente.".into();
                    }
                    self.server.events_tx = None;
                    return;
                }
            }
        }
    }

    fn apply_server_event(&mut self, event: ServerEvent) {
        match event {
            ServerEvent::HashGenerated {
                entries,
                skipped,
                total,
                regenerated,
            } => {
                let count = entries.len();
                self.server.entries = entries;
                self.server.busy = false;
                self.server.hash_status = format!(
                    "{}: {count} arquivo(s), {}{}",
                    if regenerated {
                        "control.hash gerado"
                    } else {
                        "control.hash existente mantido"
                    },
                    human_bytes(total),
                    if regenerated && skipped > 0 {
                        format!(" ({skipped} ignorado(s))")
                    } else {
                        String::new()
                    }
                );
                if !self.server.running {
                    self.server.status = "Hash pronto. Clique em Iniciar servidor.".into();
                }
            }
            ServerEvent::Listening(addr) => {
                self.server.running = true;
                self.server.busy = false;
                self.server.port = addr.port().to_string();
                self.server.status = format!("Ouvindo em http://{addr} (HTTP simples).");
            }
            ServerEvent::Failed(message) => {
                self.server.busy = false;
                self.server.running = false;
                self.server.status = "Erro no servidor.".into();
                self.dialog = Some(Dialog::error(message));
            }
            ServerEvent::Stopped => {
                self.server.running = false;
                self.server.busy = false;
                self.server.status = "Servidor parado.".into();
                self.server.shutdown = None;
                self.server.events_tx = None;
            }
        }
    }

    fn drain_events(&mut self) {
        while let Some(rx) = self.rx.take() {
            match rx.try_recv() {
                Ok(event) => {
                    self.rx = Some(rx);
                    if self.apply_event(event) {
                        self.rx = None;
                        return;
                    }
                }
                Err(mpsc::TryRecvError::Empty) => {
                    self.rx = Some(rx);
                    return;
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    if self.is_running() {
                        self.phase = Phase::Failed;
                        self.status = "Erro: o processo de fundo terminou inesperadamente.".into();
                        self.dialog = Some(Dialog::error(
                            "O processo de fundo terminou inesperadamente.",
                        ));
                    }
                    return;
                }
            }
        }
    }

    /// Returns `true` for terminal events (worker finished).
    fn apply_event(&mut self, event: AppEvent) -> bool {
        match event {
            AppEvent::DownloadPlan {
                total,
                chunk_size,
                chunks,
                ranges,
            } => {
                self.phase = Phase::Downloading;
                self.streaming = false;
                self.download_total = total;
                self.downloaded = 0;
                self.extract_total = 0;
                self.extract_done = 0;
                self.progress = 0.0;
                self.files.clear();
                self.reset_current_file();
                self.status = if chunk_size == 0 && ranges {
                    format!("Servidor de arquivos detectado: {chunks} bloco(s) de download...")
                } else if ranges {
                    format!(
                        "Baixando em {chunks} chunk(s) automáticos de {}...",
                        human_bytes(chunk_size)
                    )
                } else {
                    "Servidor sem suporte a chunks; baixando em fluxo único...".into()
                };
                false
            }
            AppEvent::DownloadProgress { downloaded, total } => {
                self.downloaded = downloaded;
                let total = total.or(self.download_total);
                if let Some(total) = total.filter(|t| *t > 0) {
                    self.download_total = Some(total);
                    let fraction = (downloaded as f64 / total as f64).clamp(0.0, 1.0);
                    // While downloading (or streaming, where download progress
                    // is the overall progress) the download drives the total bar.
                    if self.streaming || self.phase == Phase::Downloading {
                        self.progress = self.progress.max(fraction as f32);
                    }
                    self.status = if self.streaming {
                        format!(
                            "Baixando e extraindo: {} de {} ({:.0}%)",
                            human_bytes(downloaded),
                            human_bytes(total),
                            100.0 * fraction
                        )
                    } else {
                        format!(
                            "Baixando: {} de {} ({:.0}%)",
                            human_bytes(downloaded),
                            human_bytes(total),
                            100.0 * fraction
                        )
                    };
                } else if self.streaming {
                    self.status = format!(
                        "Baixando e extraindo: {} recebidos",
                        human_bytes(downloaded)
                    );
                } else {
                    self.status = format!("Baixando: {}", human_bytes(downloaded));
                }
                false
            }
            AppEvent::Streaming { format } => {
                self.phase = Phase::Extracting;
                self.streaming = true;
                self.status = format!("Extraindo {} durante o download...", format.label());
                false
            }
            AppEvent::DownloadRetry(message) => {
                self.status = format!("Falha temporária, tentando novamente... ({message})");
                false
            }
            AppEvent::ExtractPlan {
                members,
                total_bytes,
            } => {
                self.phase = Phase::Extracting;
                self.extract_total = total_bytes;
                self.extract_done = 0;
                // Non-streaming extraction only starts once the archive is
                // complete: from here the total bar tracks extraction bytes.
                if !self.streaming {
                    self.progress = if total_bytes == 0 { 1.0 } else { 0.0 };
                }
                self.status = format!(
                    "Extraindo {members} item(ns) ({}).",
                    human_bytes(total_bytes)
                );
                false
            }
            AppEvent::MemberStart { index, name, size } => {
                self.current_index = Some(index);
                self.current_name = name.clone();
                self.current_size = size;
                self.current_done = 0;
                self.current_skipped = false;
                self.files.push(FileRow {
                    index,
                    name,
                    size,
                    state: RowState::Current,
                });
                self.scroll_to_current = true;
                if let Some(row) = self.files.last() {
                    self.status = if self.streaming {
                        format!("Baixando e extraindo: {}", row.name)
                    } else {
                        format!("Extraindo: {}", row.name)
                    };
                }
                false
            }
            AppEvent::MemberProgress { index, done, total } => {
                if self.current_index == Some(index) {
                    if total > 0 {
                        self.current_size = total;
                    }
                    self.current_done = if self.current_size > 0 {
                        done.min(self.current_size)
                    } else {
                        done
                    };
                }
                false
            }
            AppEvent::ExtractProgress { done, total } => {
                let total = total.max(self.extract_total);
                if !self.streaming && total > 0 {
                    self.extract_total = total;
                    self.extract_done = done.min(total);
                    let fraction = (self.extract_done as f64 / total as f64).clamp(0.0, 1.0);
                    self.progress = fraction as f32;
                }
                false
            }
            AppEvent::MemberDone {
                index,
                written,
                skipped,
            } => {
                if let Some(row) = self
                    .files
                    .iter_mut()
                    .rev()
                    .find(|row| row.index == index && row.state == RowState::Current)
                {
                    // O tamanho final correto é o efetivamente gravado (ou
                    // ignorado), não o estimado pelo cabeçalho do arquivo.
                    row.size = written;
                    row.state = if skipped {
                        RowState::Skipped
                    } else {
                        RowState::Done
                    };
                }
                if self.current_index == Some(index) {
                    self.current_skipped = skipped;
                    self.current_size = written;
                    self.current_done = written;
                }
                false
            }
            AppEvent::DownloadDone { chunks, reused } => {
                if self.streaming || self.phase != Phase::Extracting {
                    self.progress = 1.0;
                    if let Some(total) = self.download_total {
                        self.downloaded = self.downloaded.max(total);
                    }
                }
                if self.streaming {
                    self.status = format!(
                        "Download concluído ({chunks} chunk(s), {reused} retomado(s))."
                    );
                } else if self.phase != Phase::Extracting {
                    // Non-streaming (RAR or cached archive): extraction events
                    // are emitted by the pipeline; only announce the hand-off
                    // if extraction has not started yet.
                    self.status = format!(
                        "Download concluído ({chunks} chunk(s), {reused} retomado(s)). Iniciando extração..."
                    );
                }
                false
            }
            AppEvent::Finished {
                extracted,
                skipped,
                bytes,
                elapsed,
            } => {
                self.phase = Phase::Done;
                self.progress = 1.0;
                if let Some(total) = self.download_total {
                    self.downloaded = self.downloaded.max(total);
                }
                if self.current_index.is_some() && !self.current_skipped && self.current_size > 0 {
                    self.current_done = self.current_size;
                }
                self.status = if skipped > 0 {
                    format!(
                        "Concluído: {extracted} arquivo(s) extraído(s) ({}), {skipped} ignorado(s), em {elapsed:.1}s.",
                        human_bytes(bytes)
                    )
                } else {
                    format!(
                        "Concluído: {extracted} arquivo(s) extraído(s) ({}) em {elapsed:.1}s.",
                        human_bytes(bytes)
                    )
                };
                for row in &mut self.files {
                    if row.state == RowState::Current {
                        row.state = RowState::Done;
                    }
                }
                true
            }
            AppEvent::Failed(message) => {
                self.phase = Phase::Failed;
                self.status = "Erro: a operação não foi concluída.".into();
                self.files.retain(|row| row.state != RowState::Current);
                self.reset_current_file();
                self.dialog = Some(Dialog::error(message));
                true
            }
            AppEvent::Cancelled { kept_cache } => {
                self.phase = Phase::Idle;
                self.streaming = false;
                self.cancel.store(false, Ordering::Relaxed);
                self.progress = 0.0;
                self.downloaded = 0;
                self.download_total = None;
                self.extract_total = 0;
                self.extract_done = 0;
                self.reset_current_file();
                self.status = if kept_cache {
                    "Operação cancelada. Os arquivos já extraídos foram mantidos e os chunks ficam em cache para retomada.".into()
                } else {
                    "Operação cancelada. Os arquivos já extraídos foram mantidos.".into()
                };
                self.files.retain(|row| row.state != RowState::Current);
                true
            }
        }
    }

    fn draw(&mut self, ui: &mut Ui, ctx: &egui::Context) {
        self.poll_auto_update();
        let bg = ui.max_rect();
        let p = ui.painter().clone();
        let (w, h) = (bg.width(), bg.height());
        if w < 200.0 || h < 200.0 {
            return;
        }
        let left = bg.left();
        let top = bg.top();

        // ----- Win95 title bar -----
        let title_h = 28.0;
        let title_rect = Rect::from_min_size(pos2(left, top), vec2(w, title_h));
        let steps = 48;
        for i in 0..steps {
            let t = i as f32 / (steps - 1) as f32;
            let color = lerp_color(NAVY, TITLE_BLUE, t);
            let x0 = left + w * i as f32 / steps as f32;
            let x1 = left + w * (i + 1) as f32 / steps as f32;
            p.rect_filled(
                Rect::from_min_max(pos2(x0, top), pos2(x1, top + title_h)),
                RADIUS,
                color,
            );
        }
        let icon_rect = Rect::from_min_size(pos2(left + 7.0, top + 6.0), vec2(16.0, 16.0));
        bevel_raised(&p, icon_rect);
        p.text(
            icon_rect.center(),
            Align2::CENTER_CENTER,
            "R",
            FontId::proportional(11.0),
            NAVY,
        );
        p.text(
            pos2(left + 30.0, top + title_h * 0.5),
            Align2::LEFT_CENTER,
            "Compressing Remote",
            FontId::proportional(16.0),
            WHITE,
        );

        let btn_y = top + 6.0;
        let (tb_w, tb_h) = (18.0, 16.0);
        let close_rect =
            Rect::from_min_size(pos2(left + w - 6.0 - tb_w, btn_y), vec2(tb_w, tb_h));
        let min_rect = Rect::from_min_size(
            pos2(close_rect.left() - 4.0 - tb_w, btn_y),
            vec2(tb_w, tb_h),
        );
        let max_rect = Rect::from_min_size(
            pos2(min_rect.left() - 4.0 - tb_w, btn_y),
            vec2(tb_w, tb_h),
        );
        let drag_rect =
            Rect::from_min_max(title_rect.min, pos2(max_rect.left() - 2.0, title_rect.bottom()));
        let drag_resp = ui.interact(
            drag_rect,
            ui.make_persistent_id("titlebar_drag"),
            Sense::click_and_drag(),
        );
        if drag_resp.drag_started() {
            ctx.send_viewport_cmd(egui::ViewportCommand::StartDrag);
        }
        win95_title_button(ui, &p, max_rect, false, TitleGlyph::Maximize);
        if win95_title_button(ui, &p, min_rect, true, TitleGlyph::Minimize) {
            ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(true));
        }
        if win95_title_button(ui, &p, close_rect, true, TitleGlyph::Close) {
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }

        // ----- Faixa de abas -----
        let tab_y = top + 28.0;
        let tab_w = 112.0;
        let dl_tab = Rect::from_min_size(
            pos2(left + 12.0, tab_y + 2.0),
            vec2(tab_w, TAB_BAR_H - 2.0),
        );
        let srv_tab = Rect::from_min_size(
            pos2(left + 16.0 + tab_w, tab_y + 2.0),
            vec2(tab_w, TAB_BAR_H - 2.0),
        );
        if win95_tab(ui, &p, dl_tab, "Download", self.tab == Tab::Download) {
            self.tab = Tab::Download;
        }
        if win95_tab(ui, &p, srv_tab, "Servidor", self.tab == Tab::Server) {
            self.tab = Tab::Server;
        }
        let content_top = tab_y + TAB_BAR_H;
        p.rect_filled(
            Rect::from_min_max(pos2(left, content_top), pos2(left + w, top + h)),
            RADIUS,
            FACE,
        );
        match self.tab {
            Tab::Download => self.draw_download_tab(ui, ctx, bg, content_top, h - TAB_BAR_H),
            Tab::Server => self.draw_server_tab(ui, bg, content_top, h - TAB_BAR_H),
        }
        self.draw_dialog(ui, &p, bg);
    }

    fn draw_download_tab(
        &mut self,
        ui: &mut Ui,
        _ctx: &egui::Context,
        bg: Rect,
        top: f32,
        h: f32,
    ) {
        let p = ui.painter().clone();
        let left = bg.left();
        let w = bg.width();
        let running = self.is_running();
        let gx0 = left + 12.0;
        let gx1 = left + w - 12.0;
        let ix0 = left + 22.0;
        let ix1 = left + w - 22.0;
        let modal_open = self.dialog.is_some();

        // ----- URL group -----
        let url_group = Rect::from_min_max(pos2(gx0, top + 46.0), pos2(gx1, top + 108.0));
        group_box(&p, url_group, "Endereço do arquivo (URL)");
        let url_edit = Rect::from_min_max(pos2(ix0, top + 63.0), pos2(ix1, top + 95.0));
        win95_text_edit(
            ui,
            url_edit,
            &mut self.url,
            "https://servidor.com/arquivo.rar ou .tar.gz  (cole com Ctrl+V)",
            !running,
        );

        // ----- Destination group -----
        let dest_group = Rect::from_min_max(pos2(gx0, top + 120.0), pos2(gx1, top + 180.0));
        group_box(&p, dest_group, "Pasta de destino");
        let browse_w = 96.0;
        let edit_y0 = top + 136.0;
        let edit_y1 = top + 168.0;
        let dest_edit =
            Rect::from_min_max(pos2(ix0, edit_y0), pos2(ix1 - browse_w - 8.0, edit_y1));
        win95_text_edit(
            ui,
            dest_edit,
            &mut self.dest,
            "C:\\pasta\\de\\destino",
            !running,
        );
        let browse_rect =
            Rect::from_min_max(pos2(ix1 - browse_w, edit_y0), pos2(ix1, edit_y1));
        let browse_clicked = win95_button(ui, &p, browse_rect, "Procurar...", !running, false);
        if browse_clicked && !modal_open {
            let start_dir = PathBuf::from(self.dest.trim());
            let mut dialog = rfd::FileDialog::new().set_title("Escolha a pasta de destino");
            if start_dir.is_dir() {
                dialog = dialog.set_directory(&start_dir);
            }
            if let Some(folder) = dialog.pick_folder() {
                self.dest = folder.display().to_string();
            }
        }

        // ----- Action buttons -----
        let action_w = 96.0;
        let action_h = 30.0;
        let action_y = top + 192.0;
        let update_rect = Rect::from_min_size(pos2(ix0, action_y), vec2(104.0, action_h));
        let extract_rect =
            Rect::from_min_size(pos2(ix1 - action_w, action_y), vec2(action_w, action_h));
        let cancel_rect = Rect::from_min_size(
            pos2(ix1 - 2.0 * action_w - 8.0, action_y),
            vec2(action_w, action_h),
        );
        let update_clicked = win95_button(
            ui,
            &p,
            update_rect,
            if self.update_busy { "Atualizando..." } else { "AutoUpdate" },
            !running && !modal_open && !self.update_busy,
            false,
        );
        let extract_clicked = win95_button(
            ui,
            &p,
            extract_rect,
            "Extrair",
            !running && !modal_open,
            true,
        );
        let cancel_clicked =
            win95_button(ui, &p, cancel_rect, "Cancelar", running, false);
        if update_clicked {
            self.start_auto_update();
        }
        if extract_clicked {
            self.start();
        }
        if cancel_clicked {
            self.cancel.store(true, Ordering::Relaxed);
            self.status = "Cancelando...".into();
        }

        // ----- Progress group: total bar + current-file bar -----
        let prog_group = Rect::from_min_max(pos2(gx0, top + 236.0), pos2(gx1, top + 380.0));
        group_box(&p, prog_group, "Progresso");
        let total_bar = Rect::from_min_max(pos2(ix0, top + 270.0), pos2(ix1, top + 292.0));
        draw_progress_bar_row(
            &p,
            top + 265.0,
            total_bar,
            "Total",
            &self.total_bar_text(),
            self.total_progress(),
        );
        let file_bar = Rect::from_min_max(pos2(ix0, top + 322.0), pos2(ix1, top + 344.0));
        draw_progress_bar_row(
            &p,
            top + 317.0,
            file_bar,
            &self.file_bar_label(),
            &self.file_bar_text(),
            self.file_progress(),
        );
        let status_text = truncate_text(
            &p,
            &self.status,
            FontId::proportional(13.0),
            (ix1 - ix0).max(40.0),
        );
        p.text(
            pos2(ix0, top + 353.0),
            Align2::LEFT_TOP,
            status_text,
            FontId::proportional(13.0),
            BLACK,
        );

        // ----- Files group -----
        let files_group = Rect::from_min_max(pos2(gx0, top + 396.0), pos2(gx1, top + h - 30.0));
        group_box(&p, files_group, "Arquivos sendo extraídos");
        let list_rect = Rect::from_min_max(pos2(ix0, top + 412.0), pos2(ix1, top + h - 40.0));
        bevel_sunken(&p, list_rect, WHITE);
        self.draw_file_list(ui, list_rect);

        // ----- Footer -----
        p.text(
            pos2(left + 14.0, top + h - 16.0),
            Align2::LEFT_CENTER,
            "Chunks automáticos • retomada • HTTPS (TLS) • TAR/TAR.GZ ao vivo • RAR 4/5",
            FontId::proportional(12.0),
            SHADOW,
        );
    }

    fn draw_server_tab(&mut self, ui: &mut Ui, bg: Rect, top: f32, h: f32) {
        let p = ui.painter().clone();
        let left = bg.left();
        let w = bg.width();
        let gx0 = left + 12.0;
        let gx1 = left + w - 12.0;
        let ix0 = left + 22.0;
        let ix1 = left + w - 22.0;
        let modal_open = self.dialog.is_some();

        // ----- Pasta -----
        group_box(
            &p,
            Rect::from_min_max(pos2(gx0, top + 16.0), pos2(gx1, top + 78.0)),
            "Pasta para compartilhar (com subpastas)",
        );
        let edit_y0 = top + 33.0;
        let edit_y1 = top + 65.0;
        let browse_w = 96.0;
        win95_text_edit(
            ui,
            Rect::from_min_max(pos2(ix0, edit_y0), pos2(ix1 - browse_w - 8.0, edit_y1)),
            &mut self.server.folder,
            "C:\\pasta\\com\\os\\arquivos",
            !self.server.busy && !modal_open,
        );
        if win95_button(
            ui,
            &p,
            Rect::from_min_max(pos2(ix1 - browse_w, edit_y0), pos2(ix1, edit_y1)),
            "Procurar...",
            !self.server.busy && !modal_open,
            false,
        ) {
            let start_dir = PathBuf::from(self.server.folder.trim());
            let mut dialog = rfd::FileDialog::new().set_title("Escolha a pasta para compartilhar");
            if start_dir.is_dir() {
                dialog = dialog.set_directory(&start_dir);
            }
            if let Some(folder) = dialog.pick_folder() {
                if self.server.running {
                    self.stop_server();
                }
                self.server.folder = folder.display().to_string();
                self.server.entries.clear();
                self.server.hash_status =
                    "Clique em Iniciar servidor para gerar o control.hash.".into();
            }
        }

        // ----- control.hash -----
        group_box(
            &p,
            Rect::from_min_max(pos2(gx0, top + 90.0), pos2(gx1, top + 158.0)),
            "Controle de arquivos (control.hash)",
        );
        p.text(
            pos2(ix0, top + 108.0),
            Align2::LEFT_TOP,
            truncate_text(&p, &self.server.hash_status, FontId::proportional(13.0), ix1 - ix0),
            FontId::proportional(13.0),
            BLACK,
        );
        let btn_y0 = top + 124.0;
        let btn_y1 = top + 150.0;
        let hash_clicked = win95_button(
            ui,
            &p,
            Rect::from_min_max(pos2(ix0, btn_y0), pos2(ix0 + 132.0, btn_y1)),
            "Atualizar Hash",
            !self.server.busy && !modal_open,
            false,
        );
        let toggle_clicked = win95_button(
            ui,
            &p,
            Rect::from_min_max(pos2(ix1 - 144.0, btn_y0), pos2(ix1, btn_y1)),
            if self.server.running {
                "Parar servidor"
            } else {
                "Iniciar servidor"
            },
            !self.server.busy && !modal_open,
            !self.server.running,
        );
        if hash_clicked {
            self.update_hash();
        }
        if toggle_clicked {
            if self.server.running {
                self.stop_server();
            } else {
                self.start_server();
            }
        }

        // ----- Servidor HTTP / Tunnel -----
        group_box(
            &p,
            Rect::from_min_max(pos2(gx0, top + 170.0), pos2(gx1, top + 302.0)),
            "Listener HTTP • Cloudflare Tunnel",
        );
        p.text(
            pos2(ix0, top + 186.0),
            Align2::LEFT_TOP,
            truncate_text(&p, &self.server.status, FontId::proportional(13.0), ix1 - ix0),
            FontId::proportional(13.0),
            if self.server.running { NAVY } else { BLACK },
        );
        p.text(
            pos2(ix0, top + 219.0),
            Align2::LEFT_CENTER,
            "Porta TCP (0 = automática):",
            FontId::proportional(13.0),
            BLACK,
        );
        win95_text_edit(
            ui,
            Rect::from_min_max(pos2(ix1 - 90.0, top + 206.0), pos2(ix1, top + 232.0)),
            &mut self.server.port,
            "8080",
            !self.server.busy && !self.server.running && !modal_open,
        );
        let port = if self.server.port.trim().is_empty() {
            "8080"
        } else {
            self.server.port.trim()
        };
        let mut tunnel_cmd = format!("cloudflared tunnel --url http://127.0.0.1:{port}");
        win95_text_edit(
            ui,
            Rect::from_min_max(pos2(ix0, top + 240.0), pos2(ix1 - 90.0, top + 268.0)),
            &mut tunnel_cmd,
            "",
            false,
        );
        if win95_button(
            ui,
            &p,
            Rect::from_min_max(pos2(ix1 - 84.0, top + 240.0), pos2(ix1, top + 268.0)),
            "Copiar",
            true,
            false,
        ) {
            ui.ctx().copy_text(tunnel_cmd);
            self.server.status = "Comando do Cloudflare Tunnel copiado.".into();
        }
        p.text(
            pos2(ix0, top + 274.0),
            Align2::LEFT_TOP,
            "Rode o comando acima e cole a URL https na aba Download.",
            FontId::proportional(12.0),
            DARK,
        );

        // ----- Lista de arquivos -----
        // ----- Downloads em andamento (barra de progresso por requisição) -----
        group_box(
            &p,
            Rect::from_min_max(pos2(gx0, top + 314.0), pos2(gx1, top + 454.0)),
            "Downloads em andamento",
        );
        let active_rect = Rect::from_min_max(pos2(ix0, top + 330.0), pos2(ix1, top + 438.0));
        bevel_sunken(&p, active_rect, WHITE);
        let active = self.server.tracker.file_progress();
        ui.scope_builder(egui::UiBuilder::new().max_rect(active_rect), |ui| {
            egui::ScrollArea::vertical()
                .id_salt("server_active_list")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing = vec2(0.0, 0.0);
                    if active.is_empty() {
                        let (rect, _) = ui.allocate_exact_size(
                            vec2(ui.available_width(), 22.0),
                            Sense::hover(),
                        );
                        ui.painter().text(
                            pos2(rect.left() + 8.0, rect.center().y),
                            Align2::LEFT_CENTER,
                            "Nenhum download em andamento.",
                            FontId::proportional(13.0),
                            SHADOW,
                        );
                    }
                    for item in &active {
                        let (rect, _) = ui.allocate_exact_size(
                            vec2(ui.available_width(), 36.0),
                            Sense::hover(),
                        );
                        draw_active_row(ui.painter(), rect, item);
                    }
                });
        });

        // ----- Inventário do control.hash -----
        group_box(
            &p,
            Rect::from_min_max(pos2(gx0, top + 466.0), pos2(gx1, top + h - 30.0)),
            "Arquivos no control.hash",
        );
        let list_rect = Rect::from_min_max(pos2(ix0, top + 482.0), pos2(ix1, top + h - 40.0));
        bevel_sunken(&p, list_rect, WHITE);
        let entries = &self.server.entries;
        ui.scope_builder(egui::UiBuilder::new().max_rect(list_rect), |ui| {
            egui::ScrollArea::vertical()
                .id_salt("server_file_list")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing = vec2(0.0, 0.0);
                    if entries.is_empty() {
                        let (rect, _) = ui.allocate_exact_size(
                            vec2(ui.available_width(), 22.0),
                            Sense::hover(),
                        );
                        ui.painter().text(
                            pos2(rect.left() + 8.0, rect.center().y),
                            Align2::LEFT_CENTER,
                            "Nenhum arquivo listado. Selecione a pasta e inicie o servidor.",
                            FontId::proportional(13.0),
                            SHADOW,
                        );
                    }
                    for entry in entries {
                        let (rect, _) =
                            ui.allocate_exact_size(vec2(ui.available_width(), 21.0), Sense::hover());
                        let rp = ui.painter_at(rect);
                        let font = FontId::proportional(13.0);
                        let size_text = human_bytes(entry.size);
                        let sha_text = entry.sha256.get(..12).unwrap_or("").to_owned();
                        let right_w = rp
                            .layout_no_wrap(format!("{size_text}  {sha_text}"), font.clone(), DARK)
                            .size()
                            .x
                            + 16.0;
                        let name_max = (rect.width() - right_w - 24.0).max(20.0);
                        let name = truncate_text(&rp, &entry.path, font.clone(), name_max);
                        rp.text(
                            pos2(rect.left() + 8.0, rect.center().y),
                            Align2::LEFT_CENTER,
                            name,
                            font.clone(),
                            BLACK,
                        );
                        rp.text(
                            pos2(rect.right() - 8.0, rect.center().y),
                            Align2::RIGHT_CENTER,
                            format!("{size_text}  {sha_text}"),
                            font,
                            DARK,
                        );
                    }
                });
        });

        p.text(
            pos2(left + 14.0, top + h - 16.0),
            Align2::LEFT_CENTER,
            "HTTP simples (/control.hash + arquivos) • Range/retomada • SHA-256",
            FontId::proportional(12.0),
            SHADOW,
        );
    }

    fn draw_file_list(&mut self, ui: &mut Ui, list_rect: Rect) {
        let scroll_to_row = if self.scroll_to_current {
            self.scroll_to_current = false;
            self.files
                .iter()
                .rposition(|row| row.state == RowState::Current)
        } else {
            None
        };
        let files = &self.files;
        let hint = if files.is_empty() {
            match self.phase {
                Phase::Idle | Phase::Failed => {
                    "Cole a URL de um arquivo .rar, .tar ou .tar.gz e clique em Extrair.".to_owned()
                }
                Phase::Done => "Nenhum arquivo foi extraído.".to_owned(),
                _ => "Baixando e aguardando o primeiro arquivo...".to_owned(),
            }
        } else {
            String::new()
        };

        ui.scope_builder(egui::UiBuilder::new().max_rect(list_rect), |ui| {
            egui::ScrollArea::vertical()
                .id_salt("file_list")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing = vec2(0.0, 0.0);
                    if !hint.is_empty() {
                        let (rect, _) = ui.allocate_exact_size(
                            vec2(ui.available_width(), 22.0),
                            Sense::hover(),
                        );
                        ui.painter().text(
                            pos2(rect.left() + 8.0, rect.center().y),
                            Align2::LEFT_CENTER,
                            hint,
                            FontId::proportional(14.0),
                            SHADOW,
                        );
                    }
                    for (i, row) in files.iter().enumerate() {
                        let (rect, _) = ui.allocate_exact_size(
                            vec2(ui.available_width(), 21.0),
                            Sense::hover(),
                        );
                        let row_painter = ui.painter_at(rect);
                        paint_row(&row_painter, rect, row);
                        if scroll_to_row == Some(i) {
                            ui.scroll_to_rect(rect, Some(Align::BOTTOM));
                        }
                    }
                    ui.add_space(2.0);
                });
        });
    }

    fn draw_dialog(&mut self, ui: &mut Ui, p: &Painter, bg: Rect) {
        let Some(dialog) = &self.dialog else {
            return;
        };
        let title = dialog.title.clone();
        let message = dialog.message.clone();

        // Invisible modal blocker registered after the underlying widgets.
        let _ = ui.interact(
            bg,
            ui.make_persistent_id("modal_block"),
            Sense::click(),
        );
        let box_w = 430.0_f32.min(bg.width() - 40.0);
        let message_galley =
            p.layout(message, FontId::proportional(14.0), BLACK, box_w - 40.0);
        let box_h = (62.0 + message_galley.size().y + 46.0).max(140.0);
        let rect = Rect::from_center_size(bg.center(), vec2(box_w, box_h));
        p.rect_filled(rect.translate(vec2(4.0, 4.0)), RADIUS, DARK);
        bevel_raised(p, rect);

        let inner_title = Rect::from_min_size(rect.min + vec2(3.0, 3.0), vec2(box_w - 6.0, 24.0));
        p.rect_filled(inner_title, RADIUS, NAVY);
        p.text(
            pos2(inner_title.left() + 8.0, inner_title.center().y),
            Align2::LEFT_CENTER,
            title,
            FontId::proportional(15.0),
            WHITE,
        );
        let close_rect =
            Rect::from_min_size(pos2(inner_title.right() - 22.0, inner_title.top() + 4.0), vec2(16.0, 16.0));
        let close_clicked = win95_title_button(ui, p, close_rect, true, TitleGlyph::Close);
        p.galley(pos2(rect.left() + 20.0, rect.top() + 42.0), message_galley, BLACK);

        let ok_rect = Rect::from_min_size(
            pos2(rect.center().x - 44.0, rect.bottom() - 40.0),
            vec2(88.0, 28.0),
        );
        let ok_clicked = win95_button(ui, p, ok_rect, "OK", true, true);
        if ok_clicked || close_clicked {
            self.dialog = None;
        }
    }
}

impl eframe::App for GuiApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.drain_events();
        self.drain_server_events();
        let ctx = ui.ctx().clone();
        if self.is_running()
            || (self.tab == Tab::Server && !self.server.tracker.snapshot().is_empty())
        {
            ctx.request_repaint_after(Duration::from_millis(33));
        }
        egui::CentralPanel::default()
            .frame(egui::Frame::NONE.fill(FACE))
            .show(ui, |ui| self.draw(ui, &ctx));
    }
}

fn default_destination() -> String {
    if let Some(profile) = std::env::var_os("USERPROFILE") {
        let downloads = PathBuf::from(profile).join("Downloads");
        if downloads.is_dir() {
            return downloads.display().to_string();
        }
    }
    std::env::current_dir()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|_| "C:\\".into())
}

fn install_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();
    for path in [
        "C:\\Windows\\Fonts\\micross.ttf",
        "C:\\Windows\\Fonts\\tahoma.ttf",
        "C:\\Windows\\Fonts\\segoeui.ttf",
    ] {
        if let Ok(bytes) = std::fs::read(path) {
            fonts.font_data.insert(
                "win95".to_owned(),
                Arc::new(egui::FontData::from_owned(bytes)),
            );
            fonts
                .families
                .entry(egui::FontFamily::Proportional)
                .or_default()
                .insert(0, "win95".to_owned());
            fonts
                .families
                .entry(egui::FontFamily::Monospace)
                .or_default()
                .push("win95".to_owned());
            break;
        }
    }
    ctx.set_fonts(fonts);
}

// ---------------------------------------------------------------------------
// Win95 drawing primitives
// ---------------------------------------------------------------------------

fn lerp_color(a: Color32, b: Color32, t: f32) -> Color32 {
    let mix = |x: u8, y: u8| (x as f32 + (y as f32 - x as f32) * t).round() as u8;
    Color32::from_rgb(mix(a.r(), b.r()), mix(a.g(), b.g()), mix(a.b(), b.b()))
}

fn line_h(p: &Painter, x0: f32, x1: f32, y: f32, color: Color32) {
    if x1 > x0 {
        p.rect_filled(
            Rect::from_min_size(pos2(x0, y), vec2(x1 - x0, 1.0)),
            RADIUS,
            color,
        );
    }
}

fn line_v(p: &Painter, x: f32, y0: f32, y1: f32, color: Color32) {
    if y1 > y0 {
        p.rect_filled(
            Rect::from_min_size(pos2(x, y0), vec2(1.0, y1 - y0)),
            RADIUS,
            color,
        );
    }
}

fn rect_outline(p: &Painter, r: Rect, color: Color32) {
    let (l, t, rt, b) = (r.left(), r.top(), r.right() - 1.0, r.bottom() - 1.0);
    line_h(p, l, rt + 1.0, t, color);
    line_h(p, l, rt + 1.0, b, color);
    line_v(p, l, t, b + 1.0, color);
    line_v(p, rt, t, b + 1.0, color);
}

/// Raised 3D bevel (Win95 button face).
fn bevel_raised(p: &Painter, r: Rect) {
    let (l, t, rt, b) = (r.left(), r.top(), r.right() - 1.0, r.bottom() - 1.0);
    p.rect_filled(r, RADIUS, FACE);
    // outer ring: white top/left, black bottom/right
    line_h(p, l, rt + 1.0, t, WHITE);
    line_v(p, l, t, b + 1.0, WHITE);
    line_h(p, l, rt + 1.0, b, BLACK);
    line_v(p, rt, t, b + 1.0, BLACK);
    // inner ring: light top/left, shadow bottom/right
    line_h(p, l + 1.0, rt, t + 1.0, FACE_LIGHT);
    line_v(p, l + 1.0, t + 1.0, b, FACE_LIGHT);
    line_h(p, l + 1.0, rt, b - 1.0, SHADOW);
    line_v(p, rt - 1.0, t + 1.0, b, SHADOW);
}

/// Sunken 3D bevel (text fields, list boxes, progress bar well).
fn bevel_sunken(p: &Painter, r: Rect, fill: Color32) {
    let (l, t, rt, b) = (r.left(), r.top(), r.right() - 1.0, r.bottom() - 1.0);
    p.rect_filled(r, RADIUS, fill);
    // outer ring: shadow top/left, white bottom/right
    line_h(p, l, rt + 1.0, t, SHADOW);
    line_v(p, l, t, b + 1.0, SHADOW);
    line_h(p, l, rt + 1.0, b, WHITE);
    line_v(p, rt, t, b + 1.0, WHITE);
    // inner ring: dark top/left, light bottom/right
    line_h(p, l + 1.0, rt, t + 1.0, DARK);
    line_v(p, l + 1.0, t + 1.0, b, DARK);
    line_h(p, l + 1.0, rt, b - 1.0, FACE_LIGHT);
    line_v(p, rt - 1.0, t + 1.0, b, FACE_LIGHT);
}

fn group_box(p: &Painter, rect: Rect, title: &str) {
    rect_outline(p, rect, WHITE);
    rect_outline(p, rect.shrink(1.0), SHADOW);
    let galley = p.layout_no_wrap(title.to_owned(), FontId::proportional(14.0), BLACK);
    let pos = pos2(rect.left() + 10.0, rect.top() - 8.0);
    p.rect_filled(
        Rect::from_min_size(pos - vec2(3.0, 0.0), vec2(galley.size().x + 6.0, galley.size().y)),
        RADIUS,
        FACE,
    );
    p.galley(pos, galley, BLACK);
}

fn win95_button(
    ui: &Ui,
    p: &Painter,
    rect: Rect,
    label: &str,
    enabled: bool,
    default: bool,
) -> bool {
    let id = ui.make_persistent_id((
        "win95_button",
        label,
        rect.left() as i32,
        rect.top() as i32,
    ));
    let resp = ui.interact(
        rect,
        id,
        if enabled { Sense::click() } else { Sense::hover() },
    );
    let pressed = enabled && resp.is_pointer_button_down_on();
    if default && enabled {
        p.rect_filled(rect, RADIUS, FACE);
        rect_outline(p, rect, BLACK);
        let inner = rect.shrink(1.0);
        if pressed {
            bevel_sunken(p, inner, FACE);
        } else {
            bevel_raised(p, inner);
        }
    } else if pressed {
        bevel_sunken(p, rect, FACE);
    } else {
        bevel_raised(p, rect);
    }
    let fg = if enabled { BLACK } else { SHADOW };
    let offset = if pressed { 1.0 } else { 0.0 };
    if default && enabled {
        rect_outline(p, rect.shrink(3.0), BLACK); // focus-like inner frame
    }
    p.text(
        rect.center() + vec2(offset, offset),
        Align2::CENTER_CENTER,
        label,
        FontId::proportional(15.0),
        fg,
    );
    enabled && resp.clicked()
}

fn win95_text_edit(ui: &mut Ui, rect: Rect, text: &mut String, hint: &str, enabled: bool) {
    bevel_sunken(ui.painter(), rect, if enabled { WHITE } else { FACE });
    let inner = rect.shrink2(vec2(6.0, 4.0));
    let id = ui.make_persistent_id(("win95_edit", rect.left() as i32, rect.top() as i32));
    let fg = if enabled { BLACK } else { SHADOW };
    ui.put(
        inner,
        egui::TextEdit::singleline(text)
            .id(id)
            .frame(egui::Frame::NONE)
            .margin(egui::Margin::ZERO)
            .desired_width(inner.width())
            .font(FontId::proportional(15.0))
            .text_color(fg)
            .hint_text(egui::RichText::new(hint).color(SHADOW).size(14.0))
            .interactive(enabled),
    );
}

fn win95_tab(ui: &Ui, p: &Painter, rect: Rect, label: &str, active: bool) -> bool {
    let id = ui.make_persistent_id(("win95_tab", label, rect.left() as i32));
    let resp = ui.interact(rect, id, Sense::click());
    if active {
        p.rect_filled(rect, RADIUS, FACE);
        line_h(p, rect.left(), rect.right(), rect.top(), WHITE);
        line_v(p, rect.left(), rect.top(), rect.bottom(), WHITE);
        line_h(p, rect.left(), rect.right(), rect.bottom() - 1.0, FACE);
    } else {
        bevel_raised(p, rect);
        p.rect_filled(
            Rect::from_min_size(pos2(rect.left(), rect.bottom() - 3.0), vec2(rect.width(), 3.0)),
            RADIUS,
            FACE,
        );
    }
    p.text(
        rect.center(),
        Align2::CENTER_CENTER,
        label,
        FontId::proportional(14.0),
        if active { BLACK } else { DARK },
    );
    resp.clicked()
}

#[derive(Clone, Copy)]
enum TitleGlyph {
    Minimize,
    Maximize,
    Close,
}

fn win95_title_button(ui: &Ui, p: &Painter, rect: Rect, enabled: bool, glyph: TitleGlyph) -> bool {
    let id = ui.make_persistent_id((
        "win95_title_button",
        rect.left() as i32,
        rect.top() as i32,
    ));
    let resp = ui.interact(
        rect,
        id,
        if enabled { Sense::click() } else { Sense::hover() },
    );
    let pressed = enabled && resp.is_pointer_button_down_on();
    if pressed {
        bevel_sunken(p, rect, FACE);
    } else {
        bevel_raised(p, rect);
    }
    let color = if enabled { BLACK } else { SHADOW };
    let off = if pressed { 1.0 } else { 0.0 };
    let center = rect.center() + vec2(off, off);
    match glyph {
        TitleGlyph::Minimize => {
            p.rect_filled(
                Rect::from_min_size(pos2(center.x - 4.0, center.y + 2.0), vec2(8.0, 2.0)),
                RADIUS,
                color,
            );
        }
        TitleGlyph::Maximize => {
            let r = Rect::from_min_size(pos2(center.x - 4.5, center.y - 4.5), vec2(9.0, 9.0));
            p.rect_stroke(r, RADIUS, Stroke::new(1.0, color), StrokeKind::Inside);
            p.rect_filled(
                Rect::from_min_size(pos2(r.left(), r.top()), vec2(r.width(), 2.0)),
                RADIUS,
                color,
            );
        }
        TitleGlyph::Close => {
            let stroke = Stroke::new(1.2, color);
            p.line_segment(
                [
                    pos2(center.x - 4.0, center.y - 4.0),
                    pos2(center.x + 4.0, center.y + 4.0),
                ],
                stroke,
            );
            p.line_segment(
                [
                    pos2(center.x + 4.0, center.y - 4.0),
                    pos2(center.x - 4.0, center.y + 4.0),
                ],
                stroke,
            );
        }
    }
    enabled && resp.clicked()
}

/// Draws one labelled Win95 progress bar: left label and right text (bytes and
/// percentage) above a sunken well filled with navy blocks.
fn draw_progress_bar_row(
    p: &Painter,
    label_y: f32,
    bar_rect: Rect,
    left: &str,
    right: &str,
    progress: f32,
) {
    let font = FontId::proportional(14.0);
    let right_galley = p.layout_no_wrap(right.to_owned(), font.clone(), BLACK);
    let right_w = right_galley.size().x;
    let left_max = (bar_rect.width() - right_w - 12.0).max(40.0);
    let left_text = truncate_text(p, left, font.clone(), left_max);
    p.text(
        pos2(bar_rect.left(), label_y),
        Align2::LEFT_BOTTOM,
        left_text,
        font.clone(),
        BLACK,
    );
    p.galley(
        pos2(bar_rect.right() - right_w, label_y - right_galley.size().y),
        right_galley,
        BLACK,
    );
    bevel_sunken(p, bar_rect, WHITE);
    draw_progress_blocks(p, bar_rect.shrink(3.0), progress);
}

fn draw_active_row(p: &Painter, rect: Rect, d: &FileTransfer) {
    // Uma linha por arquivo, com o tamanho real do arquivo (não o de cada chunk).
    let sent = d.sent.min(d.total);
    let fraction = if d.total > 0 {
        (sent as f64 / d.total as f64).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let label = if d.chunks > 1 {
        format!("{} ({} chunks)", d.path, d.chunks)
    } else {
        d.path.clone()
    };
    let right = format!(
        "{} de {} ({:.0}%)",
        human_bytes(sent),
        human_bytes(d.total),
        100.0 * fraction
    );
    let font = FontId::proportional(13.0);
    let right_w = p.layout_no_wrap(right.clone(), font.clone(), DARK).size().x + 12.0;
    let name_max = (rect.width() - right_w - 16.0).max(20.0);
    let name = truncate_text(p, &label, font.clone(), name_max);
    p.text(
        pos2(rect.left() + 8.0, rect.top() + 9.0),
        Align2::LEFT_CENTER,
        name,
        font.clone(),
        BLACK,
    );
    p.text(
        pos2(rect.right() - 8.0, rect.top() + 9.0),
        Align2::RIGHT_CENTER,
        right,
        font,
        DARK,
    );
    let bar = Rect::from_min_max(
        pos2(rect.left() + 4.0, rect.top() + 19.0),
        pos2(rect.right() - 4.0, rect.top() + 31.0),
    );
    bevel_sunken(p, bar, WHITE);
    draw_progress_blocks(p, bar.shrink(2.0), fraction as f32);
}

/// Win95 progress bar: navy blocks of 8px with 2px gaps.
fn draw_progress_blocks(p: &Painter, inner: Rect, progress: f32) {
    let progress = progress.clamp(0.0, 1.0);
    let filled = (progress * inner.width()).round();
    let block_w = 8.0;
    let step = 10.0;
    let mut x = 0.0;
    while x < filled {
        let w = (filled - x).min(block_w);
        p.rect_filled(
            Rect::from_min_size(
                pos2(inner.left() + x, inner.top()),
                vec2(w, inner.height()),
            ),
            RADIUS,
            NAVY,
        );
        x += step;
    }
}

fn truncate_text(p: &Painter, text: &str, font: FontId, max_width: f32) -> String {
    if max_width <= 0.0 {
        return String::new();
    }
    if p.layout_no_wrap(text.to_owned(), font.clone(), BLACK)
        .size()
        .x
        <= max_width
    {
        return text.to_owned();
    }
    let mut chars: Vec<char> = text.chars().collect();
    while !chars.is_empty() {
        chars.pop();
        let base: String = chars.iter().collect();
        let candidate = format!("{}…", base.trim_end());
        if p.layout_no_wrap(candidate.clone(), font.clone(), BLACK)
            .size()
            .x
            <= max_width
        {
            return candidate;
        }
    }
    "…".to_owned()
}

fn paint_row(p: &Painter, rect: Rect, row: &FileRow) {
    let selected = row.state == RowState::Current;
    if selected {
        p.rect_filled(rect, RADIUS, NAVY);
    }
    let fg = if selected {
        WHITE
    } else if row.state == RowState::Skipped {
        SHADOW
    } else {
        BLACK
    };
    let cy = rect.center().y;
    let icon_cx = rect.left() + 12.0;
    match row.state {
        RowState::Current => {
            p.add(egui::Shape::convex_polygon(
                vec![
                    pos2(icon_cx - 3.0, cy - 4.0),
                    pos2(icon_cx - 3.0, cy + 4.0),
                    pos2(icon_cx + 4.0, cy),
                ],
                fg,
                Stroke::NONE,
            ));
        }
        RowState::Done => {
            let stroke = Stroke::new(1.8, BLACK);
            p.line_segment(
                [pos2(icon_cx - 4.0, cy), pos2(icon_cx - 1.0, cy + 3.0)],
                stroke,
            );
            p.line_segment(
                [pos2(icon_cx - 1.0, cy + 3.0), pos2(icon_cx + 4.0, cy - 4.0)],
                stroke,
            );
        }
        RowState::Skipped => {
            p.rect_filled(
                Rect::from_min_size(pos2(icon_cx - 4.0, cy - 1.0), vec2(8.0, 2.0)),
                RADIUS,
                SHADOW,
            );
        }
    }
    let font = FontId::proportional(14.0);
    let size_text = if row.size > 0 {
        human_bytes(row.size)
    } else {
        String::new()
    };
    let size_w = if size_text.is_empty() {
        0.0
    } else {
        p.layout_no_wrap(size_text.clone(), font.clone(), fg)
            .size()
            .x
            + 10.0
    };
    let name_x = rect.left() + 24.0;
    let max_name_w = (rect.right() - 8.0 - size_w - name_x).max(20.0);
    let name = truncate_text(p, &row.name, font.clone(), max_name_w);
    p.text(pos2(name_x, cy), Align2::LEFT_CENTER, name, font.clone(), fg);
    if !size_text.is_empty() {
        p.text(
            pos2(rect.right() - 8.0, cy),
            Align2::RIGHT_CENTER,
            size_text,
            font,
            fg,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idle_app() -> GuiApp {
        GuiApp {
            tab: Tab::Download,
            server: ServerState::new(),
            url: String::new(),
            dest: String::new(),
            phase: Phase::Idle,
            progress: 0.0,
            status: String::new(),
            files: Vec::new(),
            rx: None,
            cancel: Arc::new(AtomicBool::new(false)),
            dialog: None,
            scroll_to_current: false,
            download_total: None,
            extract_total: 0,
            streaming: false,
            downloaded: 0,
            extract_done: 0,
            current_index: None,
            current_name: String::new(),
            current_size: 0,
            current_done: 0,
            current_skipped: false,
            update_busy: false,
            update_rx: None,
        }
    }

    #[test]
    fn streaming_drives_total_and_current_file_bars() {
        let mut app = idle_app();
        app.apply_event(AppEvent::DownloadPlan {
            total: Some(1000),
            chunk_size: 250,
            chunks: 4,
            ranges: true,
        });
        assert_eq!(app.total_progress(), 0.0);
        assert_eq!(app.total_bar_text(), "Baixando: 0 B de 1000 B");
        assert_eq!(app.file_bar_text(), "aguardando o download...");

        app.apply_event(AppEvent::Streaming {
            format: ArchiveFormat::Tar,
        });
        app.apply_event(AppEvent::DownloadProgress {
            downloaded: 250,
            total: Some(1000),
        });
        assert_eq!(app.total_progress(), 0.25);
        assert_eq!(
            app.total_bar_text(),
            "Baixando e extraindo: 250 B de 1000 B (25%)"
        );
        assert_eq!(app.file_bar_text(), "aguardando o primeiro arquivo...");

        // Per-file progress moves the second bar independently of the total.
        app.apply_event(AppEvent::MemberStart {
            index: 0,
            name: "docs/hello.txt".into(),
            size: 9,
        });
        app.apply_event(AppEvent::MemberProgress {
            index: 0,
            done: 4,
            total: 9,
        });
        assert_eq!(app.file_bar_label(), "Arquivo: docs/hello.txt");
        assert_eq!(app.file_bar_text(), "4 B de 9 B (44%)");
        assert!((app.file_progress() - 4.0 / 9.0).abs() < 1e-6);
        assert_eq!(app.total_progress(), 0.25, "file events must not move the total bar");

        // Stale events for another member are ignored.
        app.apply_event(AppEvent::MemberProgress {
            index: 99,
            done: 1,
            total: 1,
        });
        assert_eq!(app.file_bar_text(), "4 B de 9 B (44%)");

        app.apply_event(AppEvent::MemberDone {
            index: 0,
            written: 9,
            skipped: false,
        });
        assert_eq!(app.file_progress(), 1.0);
        assert_eq!(app.file_bar_text(), "9 B de 9 B (100%)");

        // A skipped member shows why nothing was extracted.
        app.apply_event(AppEvent::MemberStart {
            index: 1,
            name: "docs/hello.txt".into(),
            size: 9,
        });
        app.apply_event(AppEvent::MemberDone {
            index: 1,
            written: 9,
            skipped: true,
        });
        assert_eq!(app.file_bar_text(), "ignorado (já existe)");
        assert_eq!(app.files.last().unwrap().state, RowState::Skipped);

        app.apply_event(AppEvent::DownloadProgress {
            downloaded: 800,
            total: Some(1000),
        });
        assert_eq!(app.total_progress(), 0.8);
        assert_eq!(app.file_bar_text(), "ignorado (já existe)");

        app.apply_event(AppEvent::DownloadDone {
            chunks: 4,
            reused: 0,
        });
        app.apply_event(AppEvent::Finished {
            extracted: 1,
            skipped: 1,
            bytes: 9,
            elapsed: 0.5,
        });
        assert_eq!(app.phase, Phase::Done);
        assert_eq!(app.total_progress(), 1.0);
        assert_eq!(app.total_bar_text(), "Concluído: 1000 B de 1000 B (100%)");
    }

    #[test]
    fn rar_total_bar_switches_from_download_to_extraction() {
        let mut app = idle_app();
        app.apply_event(AppEvent::DownloadPlan {
            total: Some(1000),
            chunk_size: 500,
            chunks: 2,
            ranges: true,
        });
        app.apply_event(AppEvent::DownloadProgress {
            downloaded: 500,
            total: Some(1000),
        });
        assert_eq!(app.total_progress(), 0.5);
        assert_eq!(app.total_bar_text(), "Baixando: 500 B de 1000 B (50%)");
        app.apply_event(AppEvent::DownloadProgress {
            downloaded: 1000,
            total: Some(1000),
        });
        assert_eq!(app.total_progress(), 1.0);
        assert_eq!(app.total_bar_text(), "Baixando: 1000 B de 1000 B (100%)");

        // RAR can only be extracted after the download: the total bar now
        // tracks the archive-wide extraction and the second bar the member.
        app.apply_event(AppEvent::ExtractPlan {
            members: 3,
            total_bytes: 400,
        });
        assert_eq!(app.total_progress(), 0.0);
        assert_eq!(app.total_bar_text(), "Extraindo: 0 B de 400 B (0%)");
        app.apply_event(AppEvent::MemberStart {
            index: 0,
            name: "hello.txt".into(),
            size: 100,
        });
        app.apply_event(AppEvent::MemberProgress {
            index: 0,
            done: 50,
            total: 100,
        });
        assert_eq!(app.file_bar_label(), "Arquivo: hello.txt");
        assert_eq!(app.file_bar_text(), "50 B de 100 B (50%)");
        assert_eq!(app.file_progress(), 0.5);

        app.apply_event(AppEvent::ExtractProgress {
            done: 150,
            total: 400,
        });
        assert!((app.total_progress() - 0.375).abs() < 1e-6);
        assert_eq!(app.total_bar_text(), "Extraindo: 150 B de 400 B (38%)");
        assert_eq!(app.file_progress(), 0.5, "total events must not move the file bar");

        // Events that only belong to the end of the pipeline keep the bars.
        app.apply_event(AppEvent::MemberDone {
            index: 0,
            written: 100,
            skipped: false,
        });
        app.apply_event(AppEvent::DownloadDone {
            chunks: 2,
            reused: 0,
        });
        assert!((app.total_progress() - 0.375).abs() < 1e-6);
        assert_eq!(app.file_bar_text(), "100 B de 100 B (100%)");

        app.apply_event(AppEvent::Finished {
            extracted: 1,
            skipped: 0,
            bytes: 100,
            elapsed: 0.3,
        });
        assert_eq!(app.total_progress(), 1.0);
        assert_eq!(app.total_bar_text(), "Concluído: 1000 B de 1000 B (100%)");
    }

    #[test]
    fn cancel_resets_both_bars() {
        let mut app = idle_app();
        app.apply_event(AppEvent::DownloadPlan {
            total: Some(1000),
            chunk_size: 250,
            chunks: 4,
            ranges: true,
        });
        app.apply_event(AppEvent::Streaming {
            format: ArchiveFormat::Tar,
        });
        app.apply_event(AppEvent::DownloadProgress {
            downloaded: 250,
            total: Some(1000),
        });
        app.apply_event(AppEvent::MemberStart {
            index: 0,
            name: "a.bin".into(),
            size: 500,
        });
        app.apply_event(AppEvent::MemberProgress {
            index: 0,
            done: 100,
            total: 500,
        });
        app.apply_event(AppEvent::Cancelled { kept_cache: true });
        assert_eq!(app.phase, Phase::Idle);
        assert_eq!(app.total_progress(), 0.0);
        assert_eq!(app.file_progress(), 0.0);
        assert_eq!(app.total_bar_text(), "Aguardando");
        assert_eq!(app.file_bar_text(), "—");
        assert!(app.files.is_empty());
    }

    #[test]
    fn server_events_update_manifest_and_status() {
        let mut app = idle_app();
        app.server.busy = true;
        app.apply_server_event(ServerEvent::HashGenerated {
            entries: vec![ManifestEntry {
                path: "a.txt".into(),
                size: 10,
                sha256: "a".repeat(64),
            }],
            skipped: 0,
            total: 10,
            regenerated: true,
        });
        assert!(!app.server.busy);
        assert_eq!(app.server.entries.len(), 1);
        assert!(app.server.hash_status.contains("1 arquivo"));
        app.apply_server_event(ServerEvent::Listening(SocketAddr::from(([127, 0, 0, 1], 8080))));
        assert!(app.server.running);
        assert!(app.server.status.contains("8080"));
    }

    #[test]
    fn custom_port_is_parsed_and_reported_by_listening_event() {
        assert_eq!(parse_server_port(" 9090 "), Ok(9090));
        assert_eq!(parse_server_port(""), Ok(8080));
        assert_eq!(parse_server_port("0"), Ok(0));
        assert!(parse_server_port("abc").is_err());
        assert!(parse_server_port("70000").is_err());

        let mut app = idle_app();
        app.server.port = "9090".into();
        app.apply_server_event(ServerEvent::Listening(SocketAddr::from(([127, 0, 0, 1], 9090))));
        assert_eq!(app.server.port, "9090");
        assert!(app.server.status.contains("9090"));

        app.server.running = false;
        app.server.port = "abc".into();
        app.start_server();
        assert!(!app.server.busy);
        assert!(app.server.status.contains("porta válida"));
    }
}
