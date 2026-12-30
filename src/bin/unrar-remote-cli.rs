use std::{net::SocketAddr, path::PathBuf, process::ExitCode, time::Duration};

use clap::Parser;
use tokio::sync::oneshot;
use unrar_remote::{
    DownloadOptions, Error, ExtractOptions, Result, TransferKind, download::human_bytes,
    download_and_extract, load_or_generate_control_hash, serve,
};

/// Download a RAR, TAR or TAR.GZ archive over HTTP(S) in automatic, resumable chunks and extract it safely. TAR/TAR.GZ are extracted live while downloading; RAR right after the download.
#[derive(Debug, Parser)]
#[command(name = "unrar-remote", version, about)]
struct Cli {
    /// HTTP(S) URL of the RAR, TAR, TAR.GZ archive or private directory server
    #[arg(required_unless_present = "serve")]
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

    /// Port for --serve
    #[arg(long, default_value_t = 8080)]
    port: u16,

    /// Recreate control.hash even if it already exists (with --serve)
    #[arg(long)]
    update_hash: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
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
    // Falha cedo se a porta estiver ocupada; `serve` faz o bind efetivo.
    drop(tokio::net::TcpListener::bind(bind).await?);
    let (tx, rx) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(unrar_remote::ServerOptions { bind, folder: folder.clone() }, rx));
    if !quiet {
        eprintln!("listening on http://{bind} (plain HTTP file server)");
        eprintln!("expose with: cloudflared tunnel --url http://127.0.0.1:{port}");
    }
    let _ = tokio::signal::ctrl_c().await;
    let _ = tx.send(());
    server
        .await
        .map_err(|e| Error::Protocol(format!("server task failed: {e}")))??;
    Ok(())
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
    let result = download_and_extract(&url, &download_opts, &extract_opts, None, None)
        .await
        .map_err(|err| {
            if !cli.quiet && !matches!(err, Error::Url(_) | Error::InvalidOption(_)) {
                eprintln!(
                    "note: cached chunks in {} kept for retry",
                    cli.cache_dir.display()
                );
            }
            err
        })?;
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
