//! The sidecar file that makes a download resumable.
//!
//! It records only what has been forced to disk, and it is written *after* the fsync, so a resume
//! never trusts bytes that a power cut could have swallowed.

use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

const VERSION: u32 = 1;

/// One contiguous span the engine already has on disk.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Span {
    pub start: u64,
    pub end: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedState {
    pub version: u32,
    pub url: String,
    pub final_url: String,
    pub size: u64,
    pub resumable: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub file_name: String,
    pub spans: Vec<Span>,
}

impl SavedState {
    pub fn new(url: &str, final_url: &str, size: u64) -> Self {
        Self {
            version: VERSION,
            url: url.to_string(),
            final_url: final_url.to_string(),
            size,
            resumable: true,
            etag: None,
            last_modified: None,
            file_name: String::new(),
            spans: Vec::new(),
        }
    }

    /// Merges touching spans so the resume table stays small after many splits.
    pub fn normalize(&mut self) {
        self.spans.sort_by_key(|s| s.start);
        let mut merged: Vec<Span> = Vec::with_capacity(self.spans.len());
        for span in self.spans.drain(..) {
            match merged.last_mut() {
                Some(last) if span.start <= last.end => last.end = last.end.max(span.end),
                _ => merged.push(span),
            }
        }
        self.spans = merged;
    }

    pub fn covered(&self) -> u64 {
        self.spans.iter().map(|s| s.end.saturating_sub(s.start)).sum()
    }
}

/// `<output>.dlx.json`, next to the partial file so a moved file keeps its state.
pub fn sidecar_path(output: &Path) -> PathBuf {
    let mut name = output.file_name().map(|s| s.to_os_string()).unwrap_or_default();
    name.push(".dlx.json");
    output.with_file_name(name)
}

pub fn load(output: &Path) -> Option<SavedState> {
    let raw = std::fs::read(sidecar_path(output)).ok()?;
    let state: SavedState = serde_json::from_slice(&raw).ok()?;
    if state.version != VERSION {
        return None;
    }
    Some(state)
}

/// Writes through a temporary file, so a crash never leaves a half-written sidecar behind.
pub fn save(output: &Path, state: &SavedState) -> io::Result<()> {
    let path = sidecar_path(output);
    let tmp = path.with_extension("json.tmp");
    let data = serde_json::to_vec_pretty(state).map_err(io::Error::other)?;
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

pub fn remove(output: &Path) {
    let _ = std::fs::remove_file(sidecar_path(output));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merging_spans() {
        let mut s = SavedState::new("u", "f", 100);
        s.spans = vec![
            Span { start: 50, end: 60 },
            Span { start: 0, end: 50 },
            Span { start: 60, end: 70 },
            Span { start: 90, end: 100 },
        ];
        s.normalize();
        assert_eq!(s.spans.len(), 2);
        assert_eq!(s.covered(), 80);
    }
}
