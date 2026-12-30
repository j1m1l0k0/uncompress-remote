//! Convenções do servidor HTTP simples de pastas (`control.hash`).
//!
//! Sem cabeçalhos secretos nem codificação: o manifesto é servido em texto
//! puro em `/control.hash` e os arquivos ficam em `/<caminho relativo>`.

use reqwest::Url;

use crate::Result;

/// Nome do manifesto gravado na raiz da pasta compartilhada.
pub const CONTROL_HASH_NAME: &str = "control.hash";

/// Codifica um caminho relativo para uso em URL (percent-encoding de segmentos).
pub(crate) fn encode_rel_path(relative: &str) -> String {
    let mut out = String::with_capacity(relative.len());
    for byte in relative.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push_str(&format!("{byte:02X}"));
        }
    }
    out
}

/// Decodifica percent-encoding (`%XX`) de um segmento de URL.
fn percent_decode(segment: &str) -> Result<String> {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(crate::Error::Protocol("escape de URL incompleto".into()));
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                .ok()
                .and_then(|s| u8::from_str_radix(s, 16).ok())
                .ok_or_else(|| crate::Error::Protocol("escape de URL inválido".into()))?;
            out.push(hex);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| crate::Error::Protocol("caminho UTF-8 inválido".into()))
}

/// Decodifica o path de uma requisição HTTP em caminho relativo normalizado.
pub(crate) fn decode_rel_path(path: &str) -> Result<String> {
    let parsed = Url::parse(&format!("http://localhost/{}", path.trim_start_matches('/')))
        .map_err(|_| crate::Error::Protocol("caminho de requisição inválido".into()))?;
    let mut segments = Vec::new();
    for seg in parsed.path_segments().into_iter().flatten() {
        if !seg.is_empty() {
            segments.push(percent_decode(seg)?);
        }
    }
    Ok(segments.join("/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_roundtrip() {
        let path = "pasta/subpasta/arquivo grande.bin";
        let encoded = encode_rel_path(path);
        assert_eq!(decode_rel_path(&encoded).unwrap(), path);
    }
}
