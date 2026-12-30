//! Safe extraction: RAR (via `unrar-rs`), TAR and TAR.GZ, plus content-based
//! format detection and the shared path-safety helpers.

use std::{
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
};

use flate2::read::MultiGzDecoder;
use unrar_rs::{MemberInfo, ProgressHandler, RarArchive, RarError, sanitize_path};

use crate::{Error, Result};

/// Optional observer for extraction progress and cooperative cancellation.
/// Methods can be called from worker threads and must be cheap.
pub trait ExtractObserver: Send + Sync {
    /// Called once after the archive headers were read.
    fn on_plan(&self, _total_members: usize, _total_bytes: u64) {}
    /// Called when TAR/TAR.GZ members are extracted in real time while the
    /// archive is still downloading (no [`on_plan`](Self::on_plan) follows).
    fn on_streaming(&self, _format: ArchiveFormat) {}
    /// Called when work on a member starts (extraction or skip).
    fn on_member_start(&self, _index: usize, _name: &str, _size: u64) {}
    /// Unpacked bytes already produced for member `index` (per-file progress),
    /// together with the member's total unpacked size. Called for extracted
    /// regular files, including live TAR/TAR.GZ streaming.
    fn on_member_progress(&self, _index: usize, _bytes_done: u64, _bytes_total: u64) {}
    /// Overall extraction progress in bytes (includes skipped members).
    fn on_progress(&self, _bytes_done: u64, _bytes_total: u64) {}
    /// Called when a member finished; `written` is its unpacked size.
    fn on_member_done(&self, _index: usize, _name: &str, _written: u64, _skipped: bool) {}
    /// Polled between and during members; `true` aborts with [`Error::Cancelled`].
    fn is_cancelled(&self) -> bool {
        false
    }
}

struct NoopObserver;
impl ExtractObserver for NoopObserver {}

/// Bridges `unrar-rs` per-member progress into overall byte progress and
/// per-file progress.
struct MemberProgress<'a> {
    observer: &'a dyn ExtractObserver,
    index: usize,
    member_size: u64,
    base: u64,
    total: u64,
}

impl ProgressHandler for MemberProgress<'_> {
    fn on_member_start(&self, _member: &MemberInfo) {}

    fn on_member_progress(&self, _member: &MemberInfo, bytes_written: u64) {
        self.observer
            .on_member_progress(self.index, bytes_written, self.member_size);
        let done = self.base.saturating_add(bytes_written).min(self.total);
        self.observer.on_progress(done, self.total);
    }

    fn on_member_complete(&self, _member: &MemberInfo, _result: &std::result::Result<(), RarError>) {
    }
}

/// Archive container formats understood by the extractor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveFormat {
    /// RAR 4 or RAR 5 archive.
    Rar,
    /// Uncompressed POSIX/GNU TAR archive.
    Tar,
    /// Gzip-compressed TAR archive (`.tar.gz` / `.tgz`).
    TarGz,
}

impl ArchiveFormat {
    /// Human-readable format name.
    pub fn label(self) -> &'static str {
        match self {
            Self::Rar => "RAR",
            Self::Tar => "TAR",
            Self::TarGz => "TAR.GZ",
        }
    }
}

pub(crate) const RAR4_MAGIC: &[u8] = b"Rar!\x1a\x07\x00";
pub(crate) const RAR5_MAGIC: &[u8] = b"Rar!\x1a\x07\x01\x00";

/// Detects the archive format from the file contents (magic bytes), not from
/// the file name.
pub fn detect_archive_format(path: &Path) -> Result<ArchiveFormat> {
    let mut file = File::open(path)?;
    let mut block = [0u8; 512];
    let n = read_up_to(&mut file, &mut block)?;
    if block[..n].starts_with(RAR5_MAGIC) || block[..n].starts_with(RAR4_MAGIC) {
        return Ok(ArchiveFormat::Rar);
    }
    if block[..n].starts_with(&[0x1F, 0x8B]) {
        file.seek(SeekFrom::Start(0))?;
        let mut decoder = MultiGzDecoder::new(BufReader::new(file));
        let mut head = [0u8; 512];
        let got = read_up_to(&mut decoder, &mut head)
            .map_err(|e| Error::UnsupportedFormat(format!("invalid gzip stream: {e}")))?;
        if is_tar_header(&head[..got]) {
            return Ok(ArchiveFormat::TarGz);
        }
        return Err(Error::UnsupportedFormat(
            "gzip stream does not contain a TAR archive".into(),
        ));
    }
    if is_tar_header(&block[..n]) {
        return Ok(ArchiveFormat::Tar);
    }
    Err(Error::UnsupportedFormat(
        "unrecognized archive (expected RAR, TAR or TAR.GZ)".into(),
    ))
}

/// Reads until `buf` is full or EOF; returns the number of bytes read.
pub(crate) fn read_up_to(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

/// Validates a 512-byte TAR header: an all-zero block (end-of-archive marker)
/// or a header whose octal checksum matches the block (unsigned or signed sum).
pub(crate) fn is_tar_header(block: &[u8]) -> bool {
    if block.len() < 512 {
        return false;
    }
    if block.iter().all(|&b| b == 0) {
        return true;
    }
    let field = &block[148..156];
    let text: String = field
        .iter()
        .take_while(|&&b| b != 0)
        .map(|&b| b as char)
        .collect();
    let Ok(stored) = u32::from_str_radix(text.trim(), 8) else {
        return false;
    };
    let unsigned: u32 = block[..148]
        .iter()
        .chain(&block[156..512])
        .map(|&b| u32::from(b))
        .sum::<u32>()
        + 8 * 32;
    if stored == unsigned {
        return true;
    }
    let signed: i64 = block[..148]
        .iter()
        .chain(&block[156..512])
        .map(|&b| i64::from(b as i8))
        .sum::<i64>()
        + 8 * 32;
    i64::from(stored) == signed
}

/// Options controlling extraction / listing.
#[derive(Debug, Clone)]
pub struct ExtractOptions {
    /// Directory where members are written.
    pub output_dir: PathBuf,
    /// Password for encrypted archives.
    pub password: Option<String>,
    /// Overwrite existing files instead of skipping them.
    pub overwrite: bool,
    /// Only list archive members; write nothing.
    pub list_only: bool,
}

impl Default for ExtractOptions {
    fn default() -> Self {
        Self {
            output_dir: PathBuf::from("."),
            password: None,
            overwrite: false,
            list_only: false,
        }
    }
}

/// Metadata about one archive member.
#[derive(Debug, Clone)]
pub struct ExtractedFile {
    /// Sanitized member name inside the archive.
    pub name: String,
    /// Destination path (only when extracting, and `None` for skipped dirs).
    pub path: Option<PathBuf>,
    /// Unpacked size in bytes.
    pub size: u64,
    /// Compressed size in bytes.
    pub compressed_size: u64,
    pub is_directory: bool,
    pub encrypted: bool,
    /// True when an existing destination file was left untouched.
    pub skipped: bool,
}

/// Summary of an extraction or listing run.
#[derive(Debug, Default, Clone)]
pub struct ExtractReport {
    pub files: Vec<ExtractedFile>,
    pub files_extracted: usize,
    pub files_skipped: usize,
    pub directories: usize,
    pub bytes_written: u64,
}

/// Lists (and unless `list_only`, extracts) all members of any supported
/// archive (RAR, TAR or TAR.GZ, auto-detected from the file contents).
pub fn extract_archive(archive_path: &Path, options: &ExtractOptions) -> Result<ExtractReport> {
    extract_archive_with_progress(archive_path, options, None)
}

/// Like [`extract_archive`], reporting progress to `observer` and honoring its
/// cancellation requests.
pub fn extract_archive_with_progress(
    archive_path: &Path,
    options: &ExtractOptions,
    observer: Option<&dyn ExtractObserver>,
) -> Result<ExtractReport> {
    match detect_archive_format(archive_path)? {
        ArchiveFormat::Rar => extract_rar_with_progress(archive_path, options, observer),
        format @ (ArchiveFormat::Tar | ArchiveFormat::TarGz) => {
            crate::tar_extract::extract_tar_with_progress(archive_path, options, format, observer)
        }
    }
}

/// Lists (and unless `list_only`, extracts) all members of the RAR archive at
/// `archive_path`. Members are written as regular files inside
/// `options.output_dir`; paths are sanitized and validated so a hostile archive
/// cannot escape the output directory, and existing symlinks are never followed.
pub fn extract_rar(archive_path: &Path, options: &ExtractOptions) -> Result<ExtractReport> {
    extract_rar_with_progress(archive_path, options, None)
}

/// Like [`extract_rar`], reporting progress to `observer` and honoring its
/// cancellation requests.
pub fn extract_rar_with_progress(
    archive_path: &Path,
    options: &ExtractOptions,
    observer: Option<&dyn ExtractObserver>,
) -> Result<ExtractReport> {
    let noop = NoopObserver;
    let observer: &dyn ExtractObserver = observer.unwrap_or(&noop);
    let file = File::open(archive_path)?;
    let mut archive = match options.password.as_deref() {
        Some(password) => RarArchive::open_with_password(file, password)?,
        None => RarArchive::open(file)?,
    };
    archive.set_verify(true);

    let len = archive.len();
    let mut total_bytes = 0u64;
    for index in 0..len {
        if let Some(info) = archive.member_info(index) {
            if !info.is_directory {
                total_bytes += info.unpacked_size.unwrap_or(0);
            }
        }
    }
    if !options.list_only {
        observer.on_plan(len, total_bytes);
        observer.on_progress(0, total_bytes);
    }

    let mut report = ExtractReport::default();
    let mut done_bytes = 0u64;
    if !options.list_only {
        fs::create_dir_all(&options.output_dir)?;
    }

    for index in 0..len {
        let info = archive.member_info(index).ok_or_else(|| {
            Error::Protocol(format!("archive member index {index} out of range"))
        })?;
        let size = info.unpacked_size.unwrap_or(0);

        if options.list_only {
            report.files.push(ExtractedFile {
                name: info.name,
                path: None,
                size,
                compressed_size: info.compressed_size,
                is_directory: info.is_directory,
                encrypted: info.is_encrypted,
                skipped: false,
            });
            continue;
        }
        if observer.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let rel = match safe_relative(&sanitize_path(&info.name)) {
            Ok(rel) => rel,
            Err(err) if info.is_directory && info.name.trim().is_empty() => {
                // Empty directory entry name: nothing to create.
                let _ = err;
                continue;
            }
            Err(err) => return Err(err),
        };
        ensure_no_symlink_components(&options.output_dir, &rel)?;
        let destination = options.output_dir.join(rel);

        if info.is_directory {
            observer.on_member_start(index, &info.name, size);
            fs::create_dir_all(&destination)?;
            report.directories += 1;
            observer.on_member_done(index, &info.name, 0, false);
            report.files.push(ExtractedFile {
                name: info.name,
                path: Some(destination),
                size,
                compressed_size: info.compressed_size,
                is_directory: true,
                encrypted: info.is_encrypted,
                skipped: false,
            });
            continue;
        }

        observer.on_member_start(index, &info.name, size);

        if destination.exists() && !options.overwrite {
            archive.by_index(index)?.skip()?;
            report.files_skipped += 1;
            done_bytes += size;
            let total = total_bytes.max(done_bytes);
            observer.on_member_done(index, &info.name, size, true);
            observer.on_progress(done_bytes, total);
            report.files.push(ExtractedFile {
                name: info.name,
                path: Some(destination),
                size,
                compressed_size: info.compressed_size,
                is_directory: false,
                encrypted: info.is_encrypted,
                skipped: true,
            });
            continue;
        }

        let parent = destination
            .parent()
            .ok_or_else(|| Error::UnsafePath(info.name.clone()))?;
        fs::create_dir_all(parent)?;

        // Decode into a sibling temp file, then rename: the destination is
        // replaced atomically and never left half-written on decode failure.
        let tmp_path = parent.join(format!(".unrar-remote-{index}.tmp"));
        let progress = MemberProgress {
            observer,
            index,
            member_size: size,
            base: done_bytes,
            total: total_bytes.max(done_bytes + size),
        };
        let written = {
            let file = File::create(&tmp_path)?;
            let mut writer = BufWriter::with_capacity(128 * 1024, file);
            let entry = archive.by_index(index)?.with_progress(&progress);
            match entry.copy_to(&mut writer) {
                Ok(written) => {
                    writer.flush()?;
                    written
                }
                Err(err) => {
                    drop(writer);
                    let _ = fs::remove_file(&tmp_path);
                    return Err(err.into());
                }
            }
        };
        if observer.is_cancelled() {
            let _ = fs::remove_file(&tmp_path);
            return Err(Error::Cancelled);
        }

        if destination.exists() {
            fs::remove_file(&destination)?;
        }
        fs::rename(&tmp_path, &destination)?;

        done_bytes += if size == 0 { written } else { size };
        let total = total_bytes.max(done_bytes);
        observer.on_member_done(index, &info.name, written, false);
        observer.on_progress(done_bytes, total);
        report.files_extracted += 1;
        report.bytes_written += written;
        report.files.push(ExtractedFile {
            name: info.name,
            path: Some(destination),
            size,
            compressed_size: info.compressed_size,
            is_directory: false,
            encrypted: info.is_encrypted,
            skipped: false,
        });
    }

    Ok(report)
}

/// Validates that a member name is a plain relative path made only of normal
/// components: no `..`, no root, no Windows drive prefix, non-empty, and (on
/// Windows) no `:` that could address an alternate data stream.
pub(crate) fn safe_relative(name: &str) -> Result<PathBuf> {
    if name.starts_with('/') || name.starts_with('\\') {
        return Err(Error::UnsafePath(name.to_string()));
    }
    let mut out = PathBuf::new();
    for component in Path::new(name).components() {
        match component {
            Component::Normal(part) => {
                #[cfg(windows)]
                if part.to_string_lossy().contains(':') {
                    return Err(Error::UnsafePath(name.to_string()));
                }
                out.push(part);
            }
            Component::CurDir => {}
            _ => return Err(Error::UnsafePath(name.to_string())),
        }
    }
    if out.as_os_str().is_empty() {
        return Err(Error::UnsafePath(name.to_string()));
    }
    Ok(out)
}

/// Rejects writing if any existing component between `root` (exclusive) and
/// `relative` (inclusive) is a symlink, so archive contents can never be
/// redirected through a link planted in the destination tree.
pub(crate) fn ensure_no_symlink_components(root: &Path, relative: &Path) -> Result<()> {
    let mut current = root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(Error::UnsafePath(format!(
                    "refusing to write through symlink {}",
                    current.display()
                )));
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_relative_accepts_plain_paths() {
        assert_eq!(safe_relative("a/b.txt").unwrap(), PathBuf::from("a/b.txt"));
        assert_eq!(safe_relative("./a.txt").unwrap(), PathBuf::from("a.txt"));
    }

    #[test]
    fn safe_relative_rejects_traversal_and_absolute() {
        for bad in ["../evil", "a/../../evil", "/etc/passwd", "", ".", "C:/evil"] {
            assert!(safe_relative(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn safe_relative_rejects_drive_relative_and_ads() {
        for bad in ["C:evil", "ok.txt:stream", "dir/data.bin:hidden"] {
            assert!(safe_relative(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn ensure_no_symlink_components_refuses_planted_links() {
        let root = std::env::temp_dir().join(format!(
            "unrar-remote-symlink-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("real")).unwrap();
        fs::write(root.join("target.txt"), b"data").unwrap();

        #[cfg(unix)]
        let linked = std::os::unix::fs::symlink("../target.txt", root.join("real/link.txt"));
        #[cfg(windows)]
        let linked = std::os::windows::fs::symlink_file(
            root.join("target.txt"),
            root.join("real/link.txt"),
        );
        let linked = match linked {
            Ok(()) => true,
            Err(_) => false, // Symlink creation needs privileges on some systems.
        };
        if linked {
            assert!(ensure_no_symlink_components(&root, Path::new("real/link.txt")).is_err());
            assert!(ensure_no_symlink_components(&root, Path::new("real/new.txt")).is_ok());
        }
        let _ = fs::remove_dir_all(&root);
    }
}
