//! Learning what a URL actually offers before downloading a single byte.

use std::net::IpAddr;

use url::Url;

use crate::http::{Client, Response};
use crate::{Error, Result};

/// What the server told us about the resource.
#[derive(Clone, Debug)]
pub struct Probe {
    /// The URL as requested (redirects are followed per request later).
    pub url: Url,
    /// Where the request ended up.
    pub final_url: Url,
    pub size: Option<u64>,
    /// `true` when the server answered a `Range: bytes=0-0` request with 206.
    pub resumable: bool,
    pub content_type: Option<String>,
    pub file_name: String,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    /// Addresses the host resolves to, for diagnostics.
    pub addrs: Vec<IpAddr>,
}

/// Asks for the first byte only: enough for the size, the range support and the validators.
pub async fn probe(client: &Client, raw_url: &str) -> Result<Probe> {
    let url = Url::parse(raw_url)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(Error::Protocol(format!("unsupported scheme {}", url.scheme())));
    }

    let resp = client.get(&url, Some((0, 0))).await?;
    let status = resp.status;
    let resumable = status == 206;
    if !(200..300).contains(&status) && status != 416 {
        return Err(Error::Status(status));
    }

    // 206: total size is in Content-Range. 200: the server ignored the range and sent everything,
    // so the file is not segmentable and the size is whatever Content-Length says.
    let size = resp.total_size();
    let content_type = resp.header("content-type").map(str::to_string);
    let etag = resp.header("etag").map(str::to_string);
    let last_modified = resp.header("last-modified").map(str::to_string);
    let disposition = resp.header("content-disposition").map(str::to_string);
    let final_url = resp.final_url.clone();
    // The probe body is at most one byte; nothing to drain.

    let file_name = disposition
        .as_deref()
        .and_then(file_name_from_disposition)
        .or_else(|| file_name_from_url(&final_url))
        .unwrap_or_else(|| "download.bin".to_string());

    let addrs = client
        .resolve(url.host_str().unwrap_or_default(), url.port_or_known_default().unwrap_or(80))
        .await
        .unwrap_or_default();

    Ok(Probe { url, final_url, size, resumable, content_type, file_name, etag, last_modified, addrs })
}

/// `filename*=UTF-8''x` wins over `filename=x`.
fn file_name_from_disposition(value: &str) -> Option<String> {
    let lower = value.to_ascii_lowercase();
    if let Some(idx) = lower.find("filename*=") {
        let rest = &value[idx + "filename*=".len()..];
        let rest = rest.split(';').next().unwrap_or(rest).trim();
        if let Some((_, v)) = rest.split_once("''") {
            return Some(percent_decode(v));
        }
    }
    if let Some(idx) = lower.find("filename=") {
        let rest = &value[idx + "filename=".len()..];
        let rest = rest.split(';').next().unwrap_or(rest).trim();
        return Some(rest.trim_matches('"').to_string());
    }
    None
}

fn file_name_from_url(url: &Url) -> Option<String> {
    let last = url.path_segments()?.filter(|s| !s.is_empty()).last()?;
    Some(percent_decode(last))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = &s[i + 1..i + 3];
            if let Ok(b) = u8::from_str_radix(hex, 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

/// Keeps the file name from escaping the output directory or upsetting the file system.
pub fn sanitize_file_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| if c.is_control() || "/\\:*?\"<>|".contains(c) { '_' } else { c })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.').to_string();
    if trimmed.is_empty() || trimmed.len() > 200 {
        "download.bin".to_string()
    } else {
        trimmed
    }
}

/// Reads and discards a probe response body (some servers send one even for a 0-0 range).
pub async fn drain(resp: &mut Response) {
    let mut buf = [0u8; 4096];
    for _ in 0..4 {
        match resp.body.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(_) => continue,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disposition_names() {
        assert_eq!(
            file_name_from_disposition("attachment; filename=\"a b.zip\"").as_deref(),
            Some("a b.zip")
        );
        assert_eq!(
            file_name_from_disposition("attachment; filename*=UTF-8''%C3%A9t%C3%A9.iso").as_deref(),
            Some("été.iso")
        );
    }

    #[test]
    fn sanitizes() {
        assert_eq!(sanitize_file_name("../../etc/passwd"), "_.._etc_passwd");
        assert_eq!(sanitize_file_name(".."), "download.bin");
    }
}
