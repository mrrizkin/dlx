//! Error types for the download engine.

use std::io;

/// Everything the engine can fail with.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io: {0}")]
    Io(#[from] io::Error),

    #[error("invalid url: {0}")]
    Url(#[from] url::ParseError),

    #[error("connection failed: {0}")]
    Connect(String),

    #[error("tls: {0}")]
    Tls(String),

    #[error("proxy: {0}")]
    Proxy(String),

    #[error("protocol: {0}")]
    Protocol(String),

    #[error("server answered {0}")]
    Status(u16),

    #[error("server does not support range requests, cannot segment")]
    NoRange,

    #[error("no usable file name for the output")]
    NoFileName,

    #[error("saved state is unusable: {0}")]
    State(String),

    #[error("cancelled")]
    Cancelled,
}

pub type Result<T> = std::result::Result<T, Error>;
