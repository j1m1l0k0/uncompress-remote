//! Geração e leitura do `control.hash`: inventário de todos os arquivos de uma
//! pasta (SHA-256 + tamanho + caminho relativo).

use std::{
    collections::HashSet,
    fs::{self, File},
    io::{BufWriter, Read, Write},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use sha2::{Digest, Sha256};

use crate::{Error, Result, extract::safe_relative, protocol::CONTROL_HASH_NAME};

/// Um arquivo listado no `control.hash`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestEntry {
    /// Caminho relativo normalizado (sempre com `/` como separador).
    pub path: String,
    /// Tamanho em bytes.
    pub size: u64,
    /// SHA-256 em minúsculas (64 caracteres hexadecimais).
    pub sha256: String,
}

/// Resultado da geração do `control.hash`.
#[derive(Debug, Clone)]
pub struct HashReport {
    pub entries: Vec<ManifestEntry>,
    /// Arquivos/diretórios ignorados (links, nomes inseguros, etc.).
    pub skipped: usize,
    /// Conteúdo exato gravado em `control.hash`.
    pub bytes: Vec<u8>,
    /// SHA-256 do próprio `control.hash`.
    pub sha256: [u8; 32],
}

/// Carrega o `control.hash` existente sem alterá-lo; só recria quando `refresh`
/// é `true` (botão "Atualizar Hash" / `--update-hash`).
/// Devolve `(relatório, recriado)`.
pub fn load_or_generate_control_hash(root: &Path, refresh: bool) -> Result<(HashReport, bool)> {
    let path = root.join(CONTROL_HASH_NAME);
    if !refresh && path.exists() {
        let bytes = fs::read(&path)?;
        let entries = parse_control_hash(&bytes).map_err(|err| {
            Error::Protocol(format!(
                "control.hash existente é inválido ({err}); use Atualizar Hash / --update-hash para recriar"
            ))
        })?;
        let sha256: [u8; 32] = Sha256::digest(&bytes).into();
        return Ok((
            HashReport {
                entries,
                skipped: 0,
                bytes,
                sha256,
            },
            false,
        ));
    }
    Ok((generate_control_hash(root)?, true))
}

/// Varre `root` recursivamente, calcula o SHA-256 de cada arquivo e grava
/// `control.hash` de forma atômica na raiz da pasta.
pub fn generate_control_hash(root: &Path) -> Result<HashReport> {
    if !root.is_dir() {
        return Err(Error::InvalidOption(format!(
            "pasta não encontrada: {}",
            root.display()
        )));
    }
    let mut entries = Vec::new();
    let mut skipped = 0usize;
    walk(root, root, &mut entries, &mut skipped)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));

    let mut text = String::new();
    for entry in &entries {
        text.push_str(&entry.sha256);
        text.push_str("  ");
        text.push_str(&entry.size.to_string());
        text.push_str("  ");
        text.push_str(&entry.path);
        text.push('\n');
    }
    let bytes = text.into_bytes();
    let sha256: [u8; 32] = Sha256::digest(&bytes).into();
    write_atomic(&root.join(CONTROL_HASH_NAME), &bytes)?;
    Ok(HashReport {
        entries,
        skipped,
        bytes,
        sha256,
    })
}

fn walk(root: &Path, dir: &Path, entries: &mut Vec<ManifestEntry>, skipped: &mut usize) -> Result<()> {
    let list = fs::read_dir(dir)?;
    for item in list {
        let item = item?;
        let name = item.file_name();
        let name = name.to_string_lossy();
        if dir == root
            && (name.eq_ignore_ascii_case(CONTROL_HASH_NAME)
                || name.starts_with(".control.hash.tmp-")
                || name.starts_with(".unrar-remote-"))
        {
            continue;
        }
        let path = item.path();
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(err) => {
                eprintln!("aviso: não foi possível ler {}: {err}", path.display());
                *skipped += 1;
                continue;
            }
        };
        if meta.file_type().is_symlink() {
            *skipped += 1;
            continue;
        }
        if meta.is_dir() {
            walk(root, &path, entries, skipped)?;
            continue;
        }
        if !meta.is_file() {
            *skipped += 1;
            continue;
        }
        let rel = path.strip_prefix(root).unwrap_or(&path);
        let rel = rel.to_string_lossy().replace('\\', "/");
        if rel.contains(['\n', '\r']) || safe_relative(&rel).is_err() {
            *skipped += 1;
            continue;
        }
        let digest = sha256_file(&path)?;
        entries.push(ManifestEntry {
            path: rel,
            size: meta.len(),
            sha256: digest,
        });
    }
    Ok(())
}

fn sha256_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(crate::download::hex(&hasher.finalize()))
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp: PathBuf = path.with_file_name(format!(
        ".control.hash.tmp-{}-{}",
        std::process::id(),
        nonce
    ));
    {
        let mut writer = BufWriter::with_capacity(128 * 1024, File::create(&tmp)?);
        writer.write_all(bytes)?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
    }
    if path.exists() {
        fs::remove_file(path)?;
    }
    match fs::rename(&tmp, path) {
        Ok(()) => Ok(()),
        Err(err) => {
            let _ = fs::remove_file(&tmp);
            Err(err.into())
        }
    }
}

/// Faz o parse do `control.hash` recebido pelo cliente.
pub fn parse_control_hash(plain: &[u8]) -> Result<Vec<ManifestEntry>> {
    let text = std::str::from_utf8(plain)
        .map_err(|_| Error::Protocol("control.hash não é UTF-8 válido".into()))?;
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for line in text.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let (sha, rest) = line
            .split_once("  ")
            .ok_or_else(|| Error::Protocol("linha inválida em control.hash".into()))?;
        let (size, path) = rest
            .split_once("  ")
            .ok_or_else(|| Error::Protocol("linha inválida em control.hash".into()))?;
        if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Protocol("SHA-256 inválido em control.hash".into()));
        }
        let size: u64 = size
            .parse()
            .map_err(|_| Error::Protocol("tamanho inválido em control.hash".into()))?;
        if safe_relative(path).is_err() {
            return Err(Error::UnsafePath(path.to_string()));
        }
        if !seen.insert(path.to_string()) {
            return Err(Error::Protocol(format!(
                "arquivo duplicado em control.hash: {path}"
            )));
        }
        entries.push(ManifestEntry {
            path: path.to_string(),
            size,
            sha256: sha.to_ascii_lowercase(),
        });
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_and_parses_manifest() {
        let root = std::env::temp_dir().join(format!("urr-hash-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("sub")).unwrap();
        fs::write(root.join("a.txt"), b"abc").unwrap();
        fs::write(root.join("sub/b.bin"), b"12345").unwrap();
        let report = generate_control_hash(&root).unwrap();
        assert_eq!(report.entries.len(), 2);
        assert_eq!(report.entries[0].path, "a.txt");
        assert_eq!(report.entries[0].size, 3);
        assert_eq!(report.entries[1].path, "sub/b.bin");
        assert_eq!(report.entries[1].size, 5);
        assert_eq!(
            report.sha256.as_slice(),
            Sha256::digest(&report.bytes).as_slice()
        );
        let parsed = parse_control_hash(&report.bytes).unwrap();
        assert_eq!(parsed, report.entries);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn rejects_traversal_and_duplicates() {
        let sha = "a".repeat(64);
        let bad = format!("{sha}  1  ../evil\n");
        assert!(parse_control_hash(bad.as_bytes()).is_err());
        let dup = format!("{sha}  1  a.txt\n{sha}  2  a.txt\n");
        assert!(parse_control_hash(dup.as_bytes()).is_err());
    }
}
