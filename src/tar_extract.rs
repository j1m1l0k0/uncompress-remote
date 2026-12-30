//! Safe extraction of TAR and TAR.GZ archives, from a local file or from a
//! live byte stream (used while the archive is still downloading).
//!
//! Only regular files and directories are materialized. Symbolic links, hard
//! links, device nodes and FIFOs are skipped (reported as skipped), member
//! paths are validated so nothing can escape the output directory, and writes
//! never go through existing symlinks.

use std::{
    fs::{self, File},
    io::{self, BufReader, BufWriter, Read, Write},
    path::Path,
};

use flate2::read::MultiGzDecoder;
use tar::{Archive, EntryType};

use crate::{
    Error, Result,
    extract::{
        ArchiveFormat, ExtractObserver, ExtractOptions, ExtractReport, ExtractedFile,
        ensure_no_symlink_components, safe_relative,
    },
};

struct NoopObserver;
impl ExtractObserver for NoopObserver {}

/// Opens the archive as a stream of TAR bytes (decompressing gzip on the fly).
fn open_reader(path: &Path, format: ArchiveFormat) -> Result<Box<dyn Read>> {
    let file = File::open(path)?;
    match format {
        ArchiveFormat::Tar => Ok(Box::new(BufReader::with_capacity(128 * 1024, file))),
        ArchiveFormat::TarGz => {
            let gz = MultiGzDecoder::new(BufReader::with_capacity(128 * 1024, file));
            Ok(Box::new(BufReader::with_capacity(128 * 1024, gz)))
        }
        ArchiveFormat::Rar => unreachable!("RAR archives are handled by extract_rar"),
    }
}

fn tar_error(err: io::Error) -> Error {
    Error::Protocol(format!("invalid TAR archive: {err}"))
}

fn is_regular(ty: EntryType) -> bool {
    matches!(ty, EntryType::Regular | EntryType::Continuous)
}

/// Normalizes a raw TAR member name for validation and display: backslashes
/// become path separators (matching Windows semantics everywhere), UTF-8 is
/// made lossy and trailing slashes of directory entries are dropped.
fn member_name(raw: &[u8]) -> String {
    let mut name = String::from_utf8_lossy(raw).replace('\\', "/");
    while name.len() > 1 && name.ends_with('/') {
        name.pop();
    }
    name
}

/// First pass over the headers to learn the member count and total unpacked
/// size, so extraction can report overall progress. File data is skipped.
fn scan_plan(path: &Path, format: ArchiveFormat) -> Result<(usize, u64)> {
    let reader = open_reader(path, format)?;
    let mut archive = Archive::new(reader);
    let mut count = 0usize;
    let mut total = 0u64;
    for entry in archive.entries().map_err(tar_error)? {
        let entry = entry.map_err(tar_error)?;
        count += 1;
        if is_regular(entry.header().entry_type()) {
            total = total.saturating_add(entry.size());
        }
    }
    Ok((count, total))
}

/// Extracts (or lists) a TAR / TAR.GZ archive file according to `options`.
/// A quick header scan provides member and byte totals for progress.
pub(crate) fn extract_tar_with_progress(
    archive_path: &Path,
    options: &ExtractOptions,
    format: ArchiveFormat,
    observer: Option<&dyn ExtractObserver>,
) -> Result<ExtractReport> {
    let noop = NoopObserver;
    let observer: &dyn ExtractObserver = observer.unwrap_or(&noop);

    let total_bytes = if options.list_only {
        0
    } else {
        let (members, total) = scan_plan(archive_path, format)?;
        observer.on_plan(members, total);
        observer.on_progress(0, total);
        total
    };

    let reader = open_reader(archive_path, format)?;
    extract_tar_entries(reader, options, Some(total_bytes), observer)
}

/// Single-pass extraction straight from a live TAR / TAR.GZ byte stream, so
/// members are written while the archive is still being received. There is no
/// header pre-scan, so byte totals are unknown; member events are still sent.
pub(crate) fn extract_tar_stream(
    reader: Box<dyn Read>,
    options: &ExtractOptions,
    observer: Option<&dyn ExtractObserver>,
) -> Result<ExtractReport> {
    let noop = NoopObserver;
    let observer: &dyn ExtractObserver = observer.unwrap_or(&noop);
    extract_tar_entries(reader, options, None, observer)
}

fn extract_tar_entries(
    reader: Box<dyn Read>,
    options: &ExtractOptions,
    total_bytes: Option<u64>,
    observer: &dyn ExtractObserver,
) -> Result<ExtractReport> {
    let mut report = ExtractReport::default();
    let mut done_bytes = 0u64;
    if !options.list_only {
        fs::create_dir_all(&options.output_dir)?;
    }

    let mut archive = Archive::new(reader);
    let entries = archive.entries().map_err(tar_error)?;

    for (index, entry) in entries.enumerate() {
        let mut entry = entry.map_err(tar_error)?;
        let name = member_name(&entry.path_bytes());
        let ty = entry.header().entry_type();
        let is_dir = ty.is_dir();
        let is_file = is_regular(ty);
        let size = if is_file { entry.size() } else { 0 };

        if options.list_only {
            report.files.push(ExtractedFile {
                name,
                path: None,
                size,
                compressed_size: size,
                is_directory: is_dir,
                encrypted: false,
                skipped: false,
            });
            continue;
        }
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }

        // Validate the path of every entry, including those we skip.
        let rel = match safe_relative(&name) {
            Ok(rel) => rel,
            // Entrada de diretório raiz (`./`) comum em TARs criados com `tar -cf x.tar .`.
            Err(_) if is_dir && (name.trim().is_empty() || name == ".") => continue,
            Err(err) => return Err(err),
        };
        ensure_no_symlink_components(&options.output_dir, &rel)?;
        let destination = options.output_dir.join(rel);

        // Symlinks, hard links, devices and FIFOs are never created.
        if !is_file && !is_dir {
            observer.on_member_start(index, &name, 0);
            observer.on_member_done(index, &name, 0, true);
            if let Some(total) = total_bytes {
                observer.on_progress(done_bytes, total.max(done_bytes));
            }
            report.files_skipped += 1;
            report.files.push(ExtractedFile {
                name,
                path: None,
                size: 0,
                compressed_size: 0,
                is_directory: false,
                encrypted: false,
                skipped: true,
            });
            continue;
        }

        if is_dir {
            observer.on_member_start(index, &name, 0);
            fs::create_dir_all(&destination)?;
            report.directories += 1;
            observer.on_member_done(index, &name, 0, false);
            if let Some(total) = total_bytes {
                observer.on_progress(done_bytes, total.max(done_bytes));
            }
            report.files.push(ExtractedFile {
                name,
                path: Some(destination),
                size: 0,
                compressed_size: 0,
                is_directory: true,
                encrypted: false,
                skipped: false,
            });
            continue;
        }

        observer.on_member_start(index, &name, size);

        if destination.exists() && !options.overwrite {
            // Leave the existing file untouched; the next iteration skips data.
            report.files_skipped += 1;
            done_bytes = done_bytes.saturating_add(size);
            observer.on_member_done(index, &name, size, true);
            if let Some(total) = total_bytes {
                observer.on_progress(done_bytes, total.max(done_bytes));
            }
            report.files.push(ExtractedFile {
                name,
                path: Some(destination),
                size,
                compressed_size: size,
                is_directory: false,
                encrypted: false,
                skipped: true,
            });
            continue;
        }

        let parent = destination
            .parent()
            .ok_or_else(|| Error::UnsafePath(name.clone()))?;
        fs::create_dir_all(parent)?;
        let tmp_path = parent.join(format!(".unrar-remote-tar-{index}.tmp"));
        let total = total_bytes.map(|t| t.max(done_bytes.saturating_add(size)));
        let written = match copy_entry(
            index, &mut entry, &tmp_path, observer, done_bytes, total, size, &name,
        ) {
            Ok(written) => written,
            Err(err) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(err);
            }
        };
        if observer.is_cancelled() {
            let _ = fs::remove_file(&tmp_path);
            return Err(Error::Cancelled);
        }

        if destination.exists() {
            if let Err(err) = fs::remove_file(&destination) {
                let _ = fs::remove_file(&tmp_path);
                return Err(err.into());
            }
        }
        if let Err(err) = fs::rename(&tmp_path, &destination) {
            let _ = fs::remove_file(&tmp_path);
            return Err(err.into());
        }

        done_bytes = done_bytes.saturating_add(size.max(written));
        observer.on_member_done(index, &name, written, false);
        if let Some(total) = total_bytes {
            observer.on_progress(done_bytes, total.max(done_bytes));
        }
        report.files_extracted += 1;
        report.bytes_written += written;
        report.files.push(ExtractedFile {
            name,
            path: Some(destination),
            size,
            compressed_size: size,
            is_directory: false,
            encrypted: false,
            skipped: false,
        });
    }

    Ok(report)
}

/// Copies one regular member into a temp file. Per-file progress is always
/// reported (even for live streams without a global total); overall byte
/// progress is reported when the archive total is known.
#[allow(clippy::too_many_arguments)]
fn copy_entry(
    index: usize,
    entry: &mut tar::Entry<'_, Box<dyn Read>>,
    tmp_path: &Path,
    observer: &dyn ExtractObserver,
    base: u64,
    total: Option<u64>,
    expected: u64,
    name: &str,
) -> Result<u64> {
    let file = File::create(tmp_path)?;
    let mut writer = BufWriter::with_capacity(128 * 1024, file);
    let mut buf = [0u8; 64 * 1024];
    let mut written = 0u64;
    loop {
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let n = entry.read(&mut buf)?;
        if n == 0 {
            break;
        }
        writer.write_all(&buf[..n])?;
        written += n as u64;
        observer.on_member_progress(index, written, expected);
        if let Some(total) = total {
            let done = base.saturating_add(written).min(total);
            observer.on_progress(done, total);
        }
    }
    writer.flush()?;
    if written != expected {
        return Err(Error::Protocol(format!(
            "short TAR member '{name}': got {written} of {expected} bytes"
        )));
    }
    Ok(written)
}
