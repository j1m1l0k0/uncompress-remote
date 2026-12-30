//! Atualização automática consultando a release mais recente na API do GitHub.
//!
//! O binário verifica `releases/latest`, compara com a versão compilada e,
//! quando há versão mais nova, baixa os executáveis correspondentes aos arquivos
//! presentes na pasta do próprio executável (`unrar-remote.exe`,
//! `unrar-remote-cli.exe`) e os substitui de forma atômica.
//!
//! O arquivo de staging fica sempre ao lado do executável — nunca em `%TMP%` —
//! e é verificado por tamanho, SHA-256 (quando fornecido pela API) e cabeçalho PE.

use std::{path::{Path, PathBuf}, time::Duration};

use reqwest::{Client, header::{ACCEPT, HeaderMap, HeaderValue}};
use serde::Deserialize;
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncWriteExt;

use crate::{Error, Result, download::hex};

/// API pública da última release do repositório.
pub const LATEST_RELEASE_API: &str =
    "https://api.github.com/repos/j1m1l0k0/uncompress-remote/releases/latest";
/// Página de releases, usada como link fallback.
pub const RELEASES_PAGE: &str = "https://github.com/j1m1l0k0/uncompress-remote/releases";

/// Executáveis distribuídos nas releases do projeto.
const MANAGED_EXES: &[&str] = &["unrar-remote.exe", "unrar-remote-cli.exe"];

#[derive(Debug, Clone, Deserialize)]
pub struct ReleaseAsset {
    pub name: String,
    pub browser_download_url: String,
    #[serde(default)]
    pub size: u64,
    /// Formato da API do GitHub: `sha256:<hex>` (quando disponível).
    #[serde(default)]
    pub digest: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReleaseInfo {
    pub tag_name: String,
    #[serde(default)]
    pub html_url: Option<String>,
    #[serde(default)]
    pub assets: Vec<ReleaseAsset>,
}

/// Resultado de uma verificação/atualização.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateReport {
    pub current: String,
    pub latest: String,
    pub page: String,
    /// Nomes dos executáveis efetivamente substituídos (vazio = já atualizado).
    pub updated: Vec<String>,
}

impl UpdateReport {
    pub fn is_up_to_date(&self) -> bool {
        self.updated.is_empty()
    }
}

fn api_client(timeout: Duration) -> Result<Client> {
    Ok(Client::builder()
        .user_agent(format!("unrar-remote/{}", env!("CARGO_PKG_VERSION")))
        .connect_timeout(timeout)
        .read_timeout(timeout)
        .build()?)
}

/// Consulta a release mais recente pela API do GitHub.
pub async fn fetch_latest_release(timeout: Duration) -> Result<ReleaseInfo> {
    let client = api_client(timeout)?;
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/vnd.github+json"));
    headers.insert("X-GitHub-Api-Version", HeaderValue::from_static("2022-11-28"));

    let resp = client
        .get(LATEST_RELEASE_API)
        .headers(headers)
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(Error::Update(format!(
            "GitHub API retornou HTTP {}",
            resp.status().as_u16()
        )));
    }
    let body = resp.bytes().await?;
    let info: ReleaseInfo = serde_json::from_slice(&body)
        .map_err(|e| Error::Update(format!("resposta inválida da API: {e}")))?;
    if info.tag_name.trim().is_empty() {
        return Err(Error::Update("release sem tag_name".into()));
    }
    Ok(info)
}

/// Compara versões semânticas com prefixo `v` opcional; pre-releases são
/// consideradas mais antigas que a release final de mesma versão.
pub fn version_is_newer(latest: &str, current: &str) -> bool {
    fn parse(raw: &str) -> Option<(Vec<u64>, bool)> {
        let trimmed = raw.trim().trim_start_matches(['v', 'V']);
        let (core, pre) = match trimmed.split_once('-') {
            Some((c, _)) => (c, true),
            None => (trimmed, false),
        };
        let mut nums = Vec::new();
        for part in core.split('.') {
            nums.push(part.parse::<u64>().ok()?);
        }
        (!nums.is_empty()).then_some((nums, pre))
    }

    match (parse(latest), parse(current)) {
        (Some((l, lpre)), Some((c, cpre))) => {
            for i in 0..l.len().max(c.len()) {
                let lv = l.get(i).copied().unwrap_or(0);
                let cv = c.get(i).copied().unwrap_or(0);
                if lv != cv {
                    return lv > cv;
                }
            }
            !lpre && cpre
        }
        _ => false,
    }
}

/// Verifica a release mais recente e, se for mais nova, substitui os
/// executáveis presentes na pasta do binário em execução.
pub async fn auto_update(timeout: Duration) -> Result<UpdateReport> {
    let release = fetch_latest_release(timeout).await?;
    let current = env!("CARGO_PKG_VERSION").to_string();
    let latest = release.tag_name.clone();
    let page = release
        .html_url
        .clone()
        .unwrap_or_else(|| RELEASES_PAGE.to_string());
    let mut report = UpdateReport {
        current,
        latest,
        page,
        updated: Vec::new(),
    };
    if !version_is_newer(&report.latest, &report.current) {
        return Ok(report);
    }

    let exe = std::env::current_exe()?;
    let dir = exe.parent().ok_or_else(|| Error::Update("diretório do executável desconhecido".into()))?;
    cleanup_stale_backups(dir);

    let mut targets: Vec<&str> = MANAGED_EXES
        .iter()
        .copied()
        .filter(|name| dir.join(name).is_file())
        .collect();
    let current_name = exe.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if !current_name.is_empty() && !targets.contains(&current_name) {
        targets.push(current_name);
    }

    let client = api_client(timeout)?;
    for name in targets {
        let Some(asset) = release
            .assets
            .iter()
            .find(|a| a.name.eq_ignore_ascii_case(name))
        else {
            continue;
        };
        let dest = dir.join(name);
        let staging = staging_path(&dest);
        let backup = backup_path(&dest);
        let _ = tokio::fs::remove_file(&staging).await;
        let _ = tokio::fs::remove_file(&backup).await;
        download_asset(&client, asset, &staging, timeout).await?;
        replace_executable(&dest, &staging, &backup)?;
        report.updated.push(name.to_string());
    }
    Ok(report)
}

/// Remove resíduos de uma atualização interrompida (`.exe.old` / `.exe.new`).
pub fn cleanup_stale_backups(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.ends_with(".exe.old") || name.ends_with(".exe.new") {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn staging_path(dest: &Path) -> PathBuf {
    PathBuf::from(format!("{}.new", dest.display()))
}

fn backup_path(dest: &Path) -> PathBuf {
    PathBuf::from(format!("{}.old", dest.display()))
}

/// Baixa um asset para `staging` validando tamanho, SHA-256 ( quando presente )
/// e assinatura `MZ` de executável PE do Windows.
async fn download_asset(
    client: &Client,
    asset: &ReleaseAsset,
    staging: &Path,
    timeout: Duration,
) -> Result<()> {
    let mut resp = client
        .get(&asset.browser_download_url)
        .timeout(timeout)
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(Error::Update(format!(
            "download de {} retornou HTTP {}",
            asset.name,
            resp.status().as_u16()
        )));
    }

    let mut file = tokio::fs::File::create(staging).await?;
    let mut hasher = Sha256::new();
    let mut written = 0u64;
    let mut head = [0u8; 2];
    let mut result: Result<()> = async {
        while let Some(chunk) = resp.chunk().await? {
            let len = chunk.len() as u64;
            if asset.size > 0 && written + len > asset.size {
                return Err(Error::Update(format!(
                    "{} maior que o tamanho anunciado",
                    asset.name
                )));
            }
            if written < 2 {
                let n = ((2 - written) as usize).min(chunk.len());
                head[written as usize..written as usize + n].copy_from_slice(&chunk[..n]);
            }
            file.write_all(&chunk).await?;
            hasher.update(&chunk);
            written += len;
        }
        Ok(())
    }
    .await;
    if result.is_ok() {
        result = file.flush().await.map_err(Into::into);
    }
    if result.is_ok() {
        result = file.sync_all().await.map_err(Into::into);
    }
    drop(file);

    if let Err(err) = result {
        let _ = tokio::fs::remove_file(staging).await;
        return Err(err);
    }

    let digest = hex(&hasher.finalize());
    let size_ok = asset.size == 0 || written == asset.size;
    let digest_ok = match asset.digest.as_deref() {
        Some(expected) => expected
            .strip_prefix("sha256:")
            .is_some_and(|want| want.eq_ignore_ascii_case(&digest)),
        None => true,
    };
    if !size_ok || !digest_ok || head != *b"MZ" {
        let _ = tokio::fs::remove_file(staging).await;
        return Err(Error::Update(format!(
            "integridade de {} falhou (tamanho/hash/PE)",
            asset.name
        )));
    }
    Ok(())
}

/// No Windows o executável em execução não pode ser sobrescrito, mas pode ser
/// renomeado: move o atual para `.old`, coloca o novo no lugar e tenta remover o
/// backup (se ainda estiver em uso, a limpeza ocorre no próximo iniciar).
fn replace_executable(dest: &Path, staging: &Path, backup: &Path) -> Result<()> {
    std::fs::rename(dest, backup)?;
    if let Err(err) = std::fs::rename(staging, dest) {
        let _ = std::fs::rename(backup, dest);
        let _ = std::fs::remove_file(staging);
        return Err(err.into());
    }
    let _ = std::fs::remove_file(backup);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_release_versions() {
        assert!(version_is_newer("v0.2.0", "0.1.0"));
        assert!(version_is_newer("0.1.1", "v0.1.0"));
        assert!(version_is_newer("v1.0.0-rc1", "0.9.9"));
        assert!(version_is_newer("v0.2.0", "0.2.0-rc1"));
        assert!(!version_is_newer("v0.1.0", "0.1.0"));
        assert!(!version_is_newer("v0.1.0", "0.2.0"));
        assert!(!version_is_newer("invalid", "0.1.0"));
    }

    #[test]
    fn removes_only_stale_update_files() {
        let dir = std::env::temp_dir().join(format!("urr-autoupdate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("unrar-remote.exe.old"), b"old").unwrap();
        std::fs::write(dir.join("unrar-remote-cli.exe.new"), b"new").unwrap();
        std::fs::write(dir.join("unrar-remote.exe"), b"keep").unwrap();

        cleanup_stale_backups(&dir);
        assert!(!dir.join("unrar-remote.exe.old").exists());
        assert!(!dir.join("unrar-remote-cli.exe.new").exists());
        assert!(dir.join("unrar-remote.exe").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
