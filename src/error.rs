use std::path::PathBuf;

use thiserror::Error;

/// Errors produced by the downloader and the extractor.
#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid URL: {0}")]
    Url(String),

    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("server returned HTTP {status} for {url}")]
    HttpStatus { status: u16, url: String },

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("RAR error: {0}")]
    Rar(#[from] unrar_rs::RarError),

    #[error("SHA-256 mismatch: expected {expected}, got {actual}")]
    DigestMismatch { expected: String, actual: String },

    #[error("unsafe archive member path: {0}")]
    UnsafePath(String),

    #[error("invalid option: {0}")]
    InvalidOption(String),

    #[error("output path already exists (use --overwrite): {}", .0.display())]
    AlreadyExists(PathBuf),

    #[error("operation cancelled")]
    Cancelled,

    #[error("unsupported archive format: {0}")]
    UnsupportedFormat(String),

    #[error("auto-update failed: {0}")]
    Update(String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// Whether retrying the failed operation might succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Http(e) => e.is_timeout() || e.is_connect() || e.is_body() || e.is_request(),
            Error::HttpStatus { status, .. } => {
                matches!(*status, 408 | 425 | 429 | 500..=599)
            }
            Error::Protocol(_) | Error::DigestMismatch { .. } => true,
            _ => false,
        }
    }
}
