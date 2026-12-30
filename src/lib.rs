//! `unrar-remote` — download RAR, TAR and TAR.GZ archives over HTTP(S) in
//! automatic, resumable chunks and extract them safely, or share a folder of
//! arbitrary files via the private `control.hash` server protocol.
//!
//! TAR and TAR.GZ archives are extracted **while they download** (streaming
//! single-pass extraction in [`download_and_extract`]). RAR archives need
//! random access to the complete file and are decoded with the pure-Rust
//! `unrar-rs` decoder as soon as the download finishes.

pub mod autoupdate;
pub mod control_hash;
pub mod download;
mod error;
pub mod extract;
mod pipeline;
pub mod protocol;
pub mod remote_dir;
pub mod server;
mod tar_extract;

pub use control_hash::{
    HashReport, ManifestEntry, generate_control_hash, load_or_generate_control_hash,
    parse_control_hash,
};
pub use download::{
    DownloadObserver, DownloadOptions, DownloadPlan, DownloadResult, TransferKind, auto_chunk_size,
    download_rar, download_rar_with_progress,
};
pub use error::{Error, Result};
pub use extract::{
    ArchiveFormat, ExtractObserver, ExtractOptions, ExtractReport, ExtractedFile,
    detect_archive_format, extract_archive, extract_archive_with_progress, extract_rar,
    extract_rar_with_progress,
};
pub use pipeline::{ExtractDownloadResult, download_and_extract};
pub use server::{
    ActiveDownload, FileTransfer, ServerOptions, ServerTracker, serve, serve_on_listener,
    serve_with_tracker,
};
