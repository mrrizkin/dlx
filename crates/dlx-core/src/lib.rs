//! `dlx-core` — a segmented, adaptive HTTP download engine.
//!
//! The design in one paragraph: probe the URL for size and range support, split the file into
//! segments, give each free segment to a connection, write positionally from a single batched writer
//! thread, and let a supervisor loop adjust the number of connections (AIMD), split the largest
//! remaining segment, and hedge the slow ones. Everything is resumable from a sidecar that only
//! records fsynced bytes.

pub mod engine;
pub mod error;
pub mod http;
pub mod probe;
pub mod speed;
pub mod state;
pub mod writer;

pub use engine::{part_path, Handle, Options, Report, SegView, Snapshot, State};
pub use error::{Error, Result};
pub use http::ClientConfig;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use tokio::sync::watch;
use tokio::task::JoinHandle;

/// A running download: control handle, progress receiver and the supervisor's join handle.
pub struct Download {
    pub handle: Handle,
    pub progress: watch::Receiver<Arc<Snapshot>>,
    pub task: JoinHandle<Result<(Report, State)>>,
}

/// Starts a download on the current runtime.
pub fn start(opts: Options) -> Download {
    let (tx, _rx) = watch::channel(false);
    let progress = watch::channel(Arc::new(Snapshot {
        state: State::Probing,
        url: opts.url.clone(),
        file: opts.output.as_ref().map(|p| p.display().to_string()).unwrap_or_default(),
        total: None,
        written: 0,
        speed: 0.0,
        eta: None,
        active: 0,
        target: opts.connections,
        alive: 0,
        hedges_active: 0,
        retries: 0,
        attempts: 0,
        segments: Vec::new(),
    }));

    let handle = Handle {
        cancel: tx,
        max_connections: Arc::new(AtomicUsize::new(opts.max_connections.max(1))),
        target: Arc::new(AtomicUsize::new(opts.connections.max(1))),
        hedges: Arc::new(AtomicUsize::new(opts.hedges)),
    };

    let h = handle.clone();
    let task = tokio::spawn(async move { engine::run(opts, progress.0, h).await });

    Download { handle, progress: progress.1, task }
}
