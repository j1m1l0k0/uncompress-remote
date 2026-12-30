use std::{
    collections::HashMap,
    io::{self, IsTerminal, Write},
    net::SocketAddr,
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use clap::Parser;
use tokio::sync::oneshot;
use unrar_remote::{
    ArchiveFormat, DownloadObserver, DownloadOptions, DownloadPlan, Error, ExtractObserver,
    ExtractOptions, FileTransfer, Result, ServerTracker, TransferKind, download::human_bytes,
    download_and_extract, load_or_generate_control_hash, server::serve_on_listener_with_tracker,
};

/// Download a RAR, TAR or TAR.GZ archive over HTTP(S) in automatic, resumable chunks and extract it safely. TAR/TAR.GZ are extracted live while downloading; RAR right after the download.
#[derive(Debug, Parser)]
#[command(name = "unrar-remote", version, about)]
struct Cli {
    /// HTTP(S) URL of the RAR, TAR, TAR.GZ archive or private directory server
    #[arg(required_unless_present_any = ["serve", "auto_update", "check_update"])]
    url: Option<String>,

    /// Directory where archive members are extracted
    #[arg(short, long, value_name = "DIR", default_value = ".")]
    output: PathBuf,

    /// Chunk size in bytes (0 = automatic: ~64 chunks, 256 KiB..64 MiB)
    #[arg(long, value_name = "BYTES", default_value_t = 0)]
    chunk_size: u64,

    /// Maximum number of chunks downloaded in parallel
    #[arg(short, long, default_value_t = 4)]
    concurrency: usize,

    /// Retry attempts per chunk/request (exponential backoff)
    #[arg(long, default_value_t = 5)]
    retries: u32,

    /// Cache directory for chunks and the assembled archive (enables resume)
    #[arg(long, value_name = "DIR", default_value = ".unrar-remote-cache")]
    cache_dir: PathBuf,

    /// Expected SHA-256 of the whole archive (hex); TAR/TAR.GZ are extracted live,
    /// so a late mismatch is reported after some files were already written
    #[arg(long, value_name = "HEX")]
    sha256: Option<String>,

    /// Password for encrypted RAR archives
    #[arg(short, long)]
    password: Option<String>,

    /// Only list archive contents, do not extract
    #[arg(short, long)]
    list: bool,

    /// Overwrite existing files instead of skipping them
    #[arg(long)]
    overwrite: bool,

    /// Keep the downloaded archive in the cache directory after success
    #[arg(long)]
    keep_archive: bool,

    /// Keep all cached files (chunks and archive) after success
    #[arg(long)]
    keep_cache: bool,

    /// Accept invalid TLS certificates (insecure; for self-signed servers/tests)
    #[arg(long)]
    insecure: bool,

    /// Connect / read-inactivity timeout in seconds
    #[arg(long, value_name = "SECS", default_value_t = 30)]
    timeout: u64,

    /// Extra HTTP request header, "Name: Value" (repeatable)
    #[arg(short = 'H', long = "header", value_name = "NAME: VALUE")]
    headers: Vec<String>,

    /// Suppress progress messages
    #[arg(short, long)]
    quiet: bool,

    /// Server mode: serve this folder on 127.0.0.1 (reuses existing control.hash)
    #[arg(long, value_name = "DIR")]
    serve: Option<PathBuf>,

    /// TCP port for --serve (0 = automatic free port)
    #[arg(long, default_value_t = 8080)]
    port: u16,

    /// Recreate control.hash even if it already exists (with --serve)
    #[arg(long)]
    update_hash: bool,

    /// Check the latest GitHub release and update the local executables
    #[arg(long)]
    auto_update: bool,

    /// Only check the latest GitHub release, without updating
    #[arg(long)]
    check_update: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            unrar_remote::autoupdate::cleanup_stale_backups(dir);
        }
    }
    let update_timeout = Duration::from_secs(cli.timeout.max(5));
    if cli.check_update {
        return match unrar_remote::autoupdate::fetch_latest_release(update_timeout).await {
            Ok(release) => {
                let current = env!("CARGO_PKG_VERSION");
                let newer = unrar_remote::autoupdate::version_is_newer(&release.tag_name, current);
                eprintln!(
                    "Versão atual: {current} | mais recente: {}",
                    release.tag_name
                );
                if newer {
                    eprintln!(
                        "Nova versão disponível: {} (use --auto-update)",
                        release.html_url.as_deref().unwrap_or(
                            unrar_remote::autoupdate::RELEASES_PAGE
                        )
                    );
                } else {
                    eprintln!("Já está na versão mais recente.");
                }
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("erro ao consultar releases: {err}");
                ExitCode::FAILURE
            }
        };
    }
    if cli.auto_update {
        return match unrar_remote::autoupdate::auto_update(update_timeout).await {
            Ok(report) if report.is_up_to_date() => {
                eprintln!("Já está na versão mais recente ({}).", report.current);
                ExitCode::SUCCESS
            }
            Ok(report) => {
                eprintln!(
                    "Atualizado de {} para {}: {}",
                    report.current,
                    report.latest,
                    report.updated.join(", ")
                );
                eprintln!("Releases: {}", report.page);
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("erro ao atualizar: {err}");
                ExitCode::FAILURE
            }
        };
    }
    if let Some(folder) = &cli.serve {
        match run_server(folder, cli.port, cli.update_hash, cli.quiet).await {
            Ok(()) => return ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("error: {err}");
                return ExitCode::FAILURE;
            }
        }
    }
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            let mut source = std::error::Error::source(&err);
            while let Some(cause) = source {
                eprintln!("  caused by: {cause}");
                source = cause.source();
            }
            ExitCode::FAILURE
        }
    }
}

async fn run_server(folder: &PathBuf, port: u16, update_hash: bool, quiet: bool) -> Result<()> {
    let (report, regenerated) = load_or_generate_control_hash(folder, update_hash)?;
    let total: u64 = report.entries.iter().map(|e| e.size).sum();
    if !quiet {
        eprintln!(
            "{}: {} file(s) ({}) in {}",
            if regenerated {
                "control.hash ready"
            } else {
                "reusing existing control.hash (use --update-hash to recreate)"
            },
            report.entries.len(),
            human_bytes(total),
            folder.display()
        );
    }
    let bind = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let addr = listener.local_addr()?;
    let tracker = ServerTracker::new();
    let (tx, rx) = oneshot::channel::<()>();
    let server = tokio::spawn(serve_on_listener_with_tracker(
        listener,
        folder.clone(),
        rx,
        tracker.clone(),
    ));
    if !quiet {
        eprintln!("listening on http://{addr} (plain HTTP file server)");
        eprintln!("expose with: cloudflared tunnel --url http://{addr}");
    }

    // Acompanha os downloads ativos dos clientes (barra + arquivos), como na GUI.
    let mut view = TermView::new(quiet);
    loop {
        let files = tracker.file_progress();
        if !quiet {
            view.draw(&server_status_lines(&files), false);
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = tokio::time::sleep(Duration::from_millis(150)) => {}
        }
    }
    view.finish();
    let transferred: u64 = tracker.file_progress().iter().map(|f| f.sent).sum();
    if !quiet {
        eprintln!("total transferido pelo servidor: {}", human_bytes(transferred));
    }
    let _ = tx.send(());
    server
        .await
        .map_err(|e| Error::Protocol(format!("server task failed: {e}")))??;
    Ok(())
}

/// Linhas do painel do servidor: barra dos downloads ativos + arquivos sendo baixados,
/// sempre com o tamanho real de cada arquivo (agregando todos os seus chunks).
fn server_status_lines(files: &[FileTransfer]) -> Vec<String> {
    let sent: u64 = files.iter().map(|f| f.sent.min(f.total)).sum();
    let total: u64 = files.iter().map(|f| f.total).sum();
    let pct = if total > 0 {
        (sent as f64 / total as f64 * 100.0).min(100.0)
    } else {
        0.0
    };
    let active = files.iter().filter(|f| f.chunks > 0).count();
    let bar = progress_bar(pct);
    let mut lines = vec![format!(
        "Servidor [{bar}] {pct:5.1}%  {active} ativo(s) - {} transferidos",
        human_bytes(sent)
    )];
    for item in files.iter().take(MAX_FILE_ROWS) {
        lines.push(format!(
            "  -> {}  ({} / {})",
            truncate_name(&item.path, MAX_NAME_CHARS),
            human_bytes(item.sent.min(item.total)),
            human_bytes(item.total)
        ));
    }
    lines
}

// ---------------------------------------------------------------------------
// Progresso no terminal: barra + arquivos sendo baixados/extraídos
// ---------------------------------------------------------------------------

const BAR_WIDTH: usize = 24;
const MAX_FILE_ROWS: usize = 5;
const MAX_NAME_CHARS: usize = 60;

fn progress_bar(pct: f64) -> String {
    let pct = pct.clamp(0.0, 100.0);
    let filled = ((pct / 100.0) * BAR_WIDTH as f64).round() as usize;
    format!("{}{}", "#".repeat(filled), "-".repeat(BAR_WIDTH - filled))
}

/// Renderiza linhas de status no stderr: redesenha no mesmo lugar em TTY e
/// imprime linhas periódicas quando a saída é redirecionada.
struct TermView {
    tty: bool,
    quiet: bool,
    drawn_lines: usize,
    last_draw: Option<Instant>,
    last_text: String,
}

impl TermView {
    fn new(quiet: bool) -> Self {
        Self {
            tty: !quiet && io::stderr().is_terminal(),
            quiet,
            drawn_lines: 0,
            last_draw: None,
            last_text: String::new(),
        }
    }

    fn erase_with(&mut self, err: &mut io::StderrLock<'_>) {
        let n = self.drawn_lines;
        if !self.tty || n == 0 {
            return;
        }
        for _ in 0..n {
            let _ = write!(err, "\r\x1b[K\n");
        }
        let _ = write!(err, "\x1b[{n}A\r");
        self.drawn_lines = 0;
    }

    fn erase(&mut self) {
        if !self.tty || self.drawn_lines == 0 {
            return;
        }
        let mut err = io::stderr().lock();
        self.erase_with(&mut err);
        let _ = err.flush();
    }

    /// Imprime uma linha acima do bloco de progresso (retry, arquivo concluído...).
    fn log(&mut self, message: &str) {
        if self.quiet {
            return;
        }
        let mut err = io::stderr().lock();
        self.erase_with(&mut err);
        let _ = writeln!(err, "{message}");
        let _ = err.flush();
    }

    fn draw(&mut self, lines: &[String], force: bool) {
        if self.quiet || lines.is_empty() {
            return;
        }
        let now = Instant::now();
        let gap = if self.tty {
            Duration::from_millis(80)
        } else {
            Duration::from_millis(200)
        };
        if !force && self.last_draw.is_some_and(|t| now.duration_since(t) < gap) {
            return;
        }
        let text = lines.join("\n");
        if !self.tty && !force && text == self.last_text {
            return;
        }
        self.last_draw = Some(now);
        self.last_text = text;
        let mut err = io::stderr().lock();
        self.erase_with(&mut err);
        if self.tty {
            for (i, line) in lines.iter().enumerate() {
                let _ = write!(err, "{line}\x1b[K");
                if i + 1 < lines.len() {
                    let _ = writeln!(err);
                }
            }
            let up = lines.len() - 1;
            if up > 0 {
                let _ = write!(err, "\x1b[{up}A");
            }
            let _ = write!(err, "\r");
            self.drawn_lines = lines.len();
        } else {
            for line in lines {
                let _ = writeln!(err, "{line}");
            }
        }
        let _ = err.flush();
    }

    fn finish(&mut self) {
        self.erase();
        self.last_draw = None;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowState {
    Active,
    Done,
    Skipped,
}

struct FileRow {
    index: usize,
    name: String,
    size: u64,
    done: u64,
    state: RowState,
}

fn truncate_name(name: &str, max: usize) -> String {
    let count = name.chars().count();
    if count <= max {
        return name.to_owned();
    }
    let prefix: String = name.chars().take(max.saturating_sub(3)).collect();
    format!("{prefix}...")
}

struct ProgressState {
    view: TermView,
    plan: Option<DownloadPlan>,
    downloaded: u64,
    download_total: Option<u64>,
    extract_total: u64,
    extract_done: u64,
    members: usize,
    streaming: bool,
    rows: HashMap<usize, FileRow>,
    order: Vec<usize>,
}

impl ProgressState {
    fn new(quiet: bool) -> Self {
        Self {
            view: TermView::new(quiet),
            plan: None,
            downloaded: 0,
            download_total: None,
            extract_total: 0,
            extract_done: 0,
            members: 0,
            streaming: false,
            rows: HashMap::new(),
            order: Vec::new(),
        }
    }

    fn bar_info(&self) -> (&'static str, u64, Option<u64>, String) {
        let download_complete =
            self.download_total.is_some_and(|t| t > 0 && self.downloaded >= t);
        if download_complete && self.extract_total > 0 {
            let done = self
                .rows
                .values()
                .filter(|r| r.state != RowState::Active)
                .count();
            return (
                "Extract",
                self.extract_done,
                Some(self.extract_total),
                format!("{done}/{} file(s)", self.members),
            );
        }
        let mut extra = match self.plan {
            Some(plan) if plan.ranges_supported && plan.chunk_size > 0 => format!(
                "{} chunk(s) @ {}",
                plan.chunks,
                human_bytes(plan.chunk_size)
            ),
            Some(plan) if plan.ranges_supported => format!("{} chunk(s)", plan.chunks),
            Some(_) => "single stream".into(),
            None => String::new(),
        };
        if self.streaming {
            extra = if extra.is_empty() {
                "live extraction".into()
            } else {
                format!("{extra}, live")
            };
        }
        ("Download", self.downloaded, self.download_total, extra)
    }

    /// Barra de progresso + até `MAX_FILE_ROWS` arquivos ativos/recentes.
    fn lines(&self) -> Vec<String> {
        let (label, done, total, extra) = self.bar_info();
        let pct = match total {
            Some(t) if t > 0 => (done as f64 / t as f64 * 100.0).min(100.0),
            _ => 0.0,
        };
        let bar = progress_bar(pct);
        let total_text = total.map_or_else(|| "?".to_string(), human_bytes);
        let extra = if extra.is_empty() {
            String::new()
        } else {
            format!("  {extra}")
        };
        let mut lines = vec![format!(
            "{label:<9}[{bar}] {pct:5.1}%  {} / {}{extra}",
            human_bytes(done),
            total_text
        )];

        let mut active: Vec<&FileRow> = self
            .rows
            .values()
            .filter(|r| r.state == RowState::Active)
            .collect();
        active.sort_by_key(|r| r.index);
        let recent: Vec<&FileRow> = self
            .order
            .iter()
            .rev()
            .filter_map(|i| self.rows.get(i))
            .filter(|r| r.state != RowState::Active)
            .collect();
        for row in active.into_iter().chain(recent).take(MAX_FILE_ROWS) {
            let mark = match row.state {
                RowState::Active => "->",
                RowState::Done => "ok",
                RowState::Skipped => "--",
            };
            let pct = if row.size > 0 {
                format!(
                    " {:4.0}%",
                    (row.done as f64 / row.size as f64 * 100.0).min(100.0)
                )
            } else {
                String::new()
            };
            lines.push(format!(
                "  {} {}{}  ({} / {})",
                mark,
                truncate_name(&row.name, MAX_NAME_CHARS),
                pct,
                human_bytes(row.done),
                human_bytes(row.size)
            ));
        }
        lines
    }
}

struct CliProgress(Mutex<ProgressState>);

impl CliProgress {
    fn new(quiet: bool) -> Self {
        Self(Mutex::new(ProgressState::new(quiet)))
    }

    fn paint(state: &mut ProgressState, force: bool) {
        let lines = state.lines();
        state.view.draw(&lines, force);
    }

    /// Mostra o estado final e libera a linha para o resumo final.
    fn finish(&self) {
        let mut state = self.0.lock().unwrap();
        if state.view.quiet {
            return;
        }
        let lines = state.lines();
        state.view.erase();
        let mut err = io::stderr().lock();
        if state.view.tty {
            for line in &lines {
                let _ = writeln!(err, "{line}");
            }
        } else {
            let _ = writeln!(err, "{}", lines[0]);
        }
        let _ = err.flush();
        state.view.finish();
    }
}

impl DownloadObserver for CliProgress {
    fn on_plan(&self, plan: &DownloadPlan) {
        let mut state = self.0.lock().unwrap();
        state.plan = Some(*plan);
        state.download_total = plan.total;
        Self::paint(&mut state, true);
    }

    fn on_progress(&self, downloaded: u64, total: Option<u64>) {
        let mut state = self.0.lock().unwrap();
        state.downloaded = downloaded;
        if total.is_some() {
            state.download_total = total;
        }
        Self::paint(&mut state, false);
    }

    fn on_retry(&self, message: &str) {
        let mut state = self.0.lock().unwrap();
        state.view.log(&format!("retry: {message}"));
        Self::paint(&mut state, true);
    }
}

impl ExtractObserver for CliProgress {
    fn on_plan(&self, total_members: usize, total_bytes: u64) {
        let mut state = self.0.lock().unwrap();
        state.members = total_members;
        state.extract_total = total_bytes;
        Self::paint(&mut state, true);
    }

    fn on_streaming(&self, _format: ArchiveFormat) {
        let mut state = self.0.lock().unwrap();
        state.streaming = true;
        Self::paint(&mut state, true);
    }

    fn on_member_start(&self, index: usize, name: &str, size: u64) {
        let mut state = self.0.lock().unwrap();
        state.rows.insert(
            index,
            FileRow {
                index,
                name: name.to_owned(),
                size,
                done: 0,
                state: RowState::Active,
            },
        );
        state.order.retain(|&i| i != index);
        state.order.push(index);
        state
            .view
            .log(&format!("  -> {} ({})", truncate_name(name, MAX_NAME_CHARS), human_bytes(size)));
        Self::paint(&mut state, false);
    }

    fn on_member_progress(&self, index: usize, bytes_done: u64, bytes_total: u64) {
        let mut state = self.0.lock().unwrap();
        if let Some(row) = state.rows.get_mut(&index) {
            row.done = bytes_done;
            if bytes_total > 0 {
                row.size = bytes_total;
            }
            row.state = RowState::Active;
        }
        Self::paint(&mut state, false);
    }

    fn on_progress(&self, bytes_done: u64, bytes_total: u64) {
        let mut state = self.0.lock().unwrap();
        state.extract_done = bytes_done;
        if bytes_total > 0 {
            state.extract_total = bytes_total;
        }
        // No modo servidor (diretório), o progresso de download de cada arquivo
        // chega pelo ExtractObserver via FileObserver; mantém a barra Download viva.
        if let Some(total) = state.download_total {
            state.downloaded = state.downloaded.max(bytes_done.min(total));
        }
        Self::paint(&mut state, false);
    }

    fn on_member_done(&self, index: usize, name: &str, written: u64, skipped: bool) {
        let mut state = self.0.lock().unwrap();
        let row_state = if skipped {
            RowState::Skipped
        } else {
            RowState::Done
        };
        // O tamanho correto do arquivo é o que foi efetivamente gravado (ou
        // ignorado), não necessariamente o tamanho declarado no cabeçalho.
        match state.rows.get_mut(&index) {
            Some(row) => {
                row.done = written;
                row.size = written;
                row.state = row_state;
            }
            None => {
                state.rows.insert(
                    index,
                    FileRow {
                        index,
                        name: name.to_owned(),
                        size: written,
                        done: written,
                        state: row_state,
                    },
                );
                state.order.push(index);
            }
        }
        let mark = if skipped { "--" } else { "ok" };
        state.view.log(&format!(
            "  {} {} ({})",
            mark,
            truncate_name(name, MAX_NAME_CHARS),
            human_bytes(written)
        ));
        Self::paint(&mut state, false);
    }
}

async fn run(cli: Cli) -> Result<()> {
    let url = cli
        .url
        .ok_or_else(|| Error::InvalidOption("URL obrigatória".into()))?;
    let mut headers = Vec::with_capacity(cli.headers.len());
    for raw in &cli.headers {
        let (name, value) = raw.split_once(':').ok_or_else(|| {
            Error::InvalidOption(format!("invalid header '{raw}': expected 'Name: Value'"))
        })?;
        headers.push((name.trim().to_string(), value.trim().to_string()));
    }

    let download_opts = DownloadOptions {
        cache_dir: cli.cache_dir.clone(),
        chunk_size: (cli.chunk_size > 0).then_some(cli.chunk_size),
        concurrency: cli.concurrency,
        retries: cli.retries,
        timeout: Duration::from_secs(cli.timeout),
        user_agent: format!("unrar-remote/{}", env!("CARGO_PKG_VERSION")),
        headers,
        insecure: cli.insecure,
        sha256: cli.sha256.clone(),
        quiet: cli.quiet,
    };

    let extract_opts = ExtractOptions {
        output_dir: cli.output.clone(),
        password: cli.password.clone(),
        overwrite: cli.overwrite,
        list_only: cli.list,
    };

    // One streaming pipeline: TAR/TAR.GZ members are written to the output
    // directory while the archive is still downloading; RAR is extracted as
    // soon as the file is complete. On error the cached chunks are kept so a
    // later run resumes where it stopped.
    let progress = Arc::new(CliProgress::new(cli.quiet));
    let result = download_and_extract(
        &url,
        &download_opts,
        &extract_opts,
        Some(progress.clone()),
        Some(progress.clone()),
    )
    .await
    .map_err(|err| {
        progress.finish();
        if !cli.quiet && !matches!(err, Error::Url(_) | Error::InvalidOption(_)) {
            eprintln!(
                "note: cached chunks in {} kept for retry",
                cli.cache_dir.display()
            );
        }
        err
    })?;
    progress.finish();
    let download = result.download;
    let report = result.report;

    if !cli.quiet {
        let label = match download.kind {
            TransferKind::Archive => "archive ready",
            TransferKind::Directory => "manifest control.hash ready",
        };
        eprintln!(
            "{label}: {} ({} bytes, {} chunk(s), {} reused, {} downloaded, sha256 {})",
            download.archive_path.display(),
            download.total_size,
            download.chunks,
            download.reused_chunks,
            human_bytes(download.downloaded_bytes),
            download.sha256
        );
        if result.streaming {
            eprintln!("extraction happened live while downloading");
        }
        if download.kind == TransferKind::Directory {
            eprintln!("files verified against control.hash (SHA-256)");
        }
    }

    if cli.list {
        for member in &report.files {
            let kind = if member.is_directory { 'd' } else { '-' };
            let enc = if member.encrypted { 'e' } else { '-' };
            println!(
                "{kind}{enc} {:>12} {:>12}  {}",
                member.size, member.compressed_size, member.name
            );
        }
    } else {
        println!(
            "extracted {} file(s) ({}), skipped {}, {} directorie(s) -> {}",
            report.files_extracted,
            human_bytes(report.bytes_written),
            report.files_skipped,
            report.directories,
            cli.output.display()
        );
    }

    if !cli.keep_cache {
        if let Err(err) = download.cleanup(cli.keep_archive) {
            eprintln!("warning: could not clean cache: {err}");
        } else if cli.keep_archive {
            println!("archive kept at {}", download.archive_path.display());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_reports_download_bar_and_active_files() {
        let progress = CliProgress::new(true);
        DownloadObserver::on_plan(
            &progress,
            &DownloadPlan {
                total: Some(1000),
                ranges_supported: true,
                chunk_size: 250,
                chunks: 4,
            },
        );
        DownloadObserver::on_progress(&progress, 500, Some(1000));
        ExtractObserver::on_member_start(&progress, 0, "dir/a.bin", 200);
        ExtractObserver::on_member_progress(&progress, 0, 100, 200);

        let state = progress.0.lock().unwrap();
        let lines = state.lines();
        assert!(lines[0].contains("Download"));
        assert!(lines[0].contains("50.0%"));
        assert!(lines[0].contains("4 chunk(s)"));
        assert_eq!(lines.len(), 2);
        assert!(lines[1].contains("-> dir/a.bin"));
        assert!(lines[1].contains("50%"));
    }

    #[test]
    fn progress_switches_to_extract_after_download() {
        let progress = CliProgress::new(true);
        DownloadObserver::on_plan(
            &progress,
            &DownloadPlan {
                total: Some(1000),
                ranges_supported: false,
                chunk_size: 0,
                chunks: 1,
            },
        );
        DownloadObserver::on_progress(&progress, 1000, Some(1000));
        ExtractObserver::on_plan(&progress, 1, 200);
        ExtractObserver::on_member_start(&progress, 0, "a.bin", 200);
        ExtractObserver::on_member_progress(&progress, 0, 100, 200);
        ExtractObserver::on_progress(&progress, 100, 200);
        ExtractObserver::on_member_done(&progress, 0, "a.bin", 200, false);
        ExtractObserver::on_progress(&progress, 200, 200);

        let state = progress.0.lock().unwrap();
        let lines = state.lines();
        assert!(lines[0].contains("Extract"));
        assert!(lines[0].contains("100.0%"));
        assert_eq!(state.rows[&0].state, RowState::Done);
        assert_eq!(truncate_name("abcdef", 4), "a...");
        assert_eq!(truncate_name("abc", 4), "abc");
    }

    #[test]
    fn server_panel_shows_real_file_sizes_aggregated_per_file() {
        // Quatro chunks ativos do mesmo arquivo devem virar uma única linha
        // com o tamanho real do arquivo, não o tamanho de cada chunk.
        let files = vec![FileTransfer {
            path: "data/ttdb/maps/ttdb_maps_3_7.ttf".into(),
            sent: 32_000_000,
            total: 1_780_000_000,
            chunks: 4,
        }];
        let lines = server_status_lines(&files);
        assert!(lines[0].contains("Servidor"));
        assert!(lines[0].contains("1 ativo(s)"));
        assert_eq!(lines.len(), 2);
        assert!(lines[1].contains("data/ttdb/maps/ttdb_maps_3_7.ttf"));
        assert!(lines[1].contains("1.66 GiB"));
        assert!(!lines[1].contains("26.69 MiB"));
    }

    #[test]
    fn directory_mode_updates_download_bar_live() {
        let progress = CliProgress::new(true);
        DownloadObserver::on_plan(
            &progress,
            &DownloadPlan {
                total: Some(1000),
                ranges_supported: true,
                chunk_size: 0,
                chunks: 4,
            },
        );
        DownloadObserver::on_progress(&progress, 0, Some(1000));
        ExtractObserver::on_plan(&progress, 1, 1000);
        ExtractObserver::on_member_start(&progress, 0, "a.bin", 1000);
        ExtractObserver::on_member_progress(&progress, 0, 400, 1000);
        ExtractObserver::on_progress(&progress, 400, 1000);

        let state = progress.0.lock().unwrap();
        assert!(state.lines()[0].contains("Download"));
        assert!(state.lines()[0].contains("40.0%"));
        assert!(state.lines()[1].contains("400 B / 1000 B"));
    }

    #[test]
    fn done_uses_actual_written_size_instead_of_header_size() {
        let progress = CliProgress::new(true);
        ExtractObserver::on_member_start(&progress, 0, "a.bin", 10_000);
        ExtractObserver::on_member_done(&progress, 0, "a.bin", 4_096, false);
        let state = progress.0.lock().unwrap();
        assert_eq!(state.rows[&0].size, 4_096);
        assert_eq!(state.rows[&0].done, 4_096);
        assert!(state.lines()[1].contains("4.00 KiB / 4.00 KiB"));
    }
}
