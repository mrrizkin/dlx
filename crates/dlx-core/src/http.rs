//! A deliberately small HTTP/1.1 client.
//!
//! The engine needs control that general purpose clients hide: the receive buffer of the socket
//! (set before `connect`, so the window scale factor is negotiated with it), a receiver that reads
//! straight into the engine's buffers, and the exact range of every request. Multi-connection
//! downloading also has to *avoid* HTTP/2: multiplexed streams share one TCP connection and one
//! congestion window, which is the opposite of what a segmented download wants.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use socket2::{Domain, Socket, Type};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use url::Url;

use crate::{Error, Result};

const MAX_HEAD: usize = 64 * 1024;

/// Connection-level tracing, off unless `DLX_TRACE` is set.
macro_rules! trace {
    ($($t:tt)*) => {
        if std::env::var_os("DLX_TRACE").is_some() {
            eprintln!("[http] {}", format!($($t)*));
        }
    };
}

/// Tunables shared by every connection a client opens.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub user_agent: String,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    /// `SO_RCVBUF` requested before `connect`. `None` leaves the kernel's autotuning alone.
    pub rcvbuf: Option<usize>,
    pub max_redirects: usize,
    /// Sent with every request: auth, cookies, referer. `Host`, `Range` and `Connection` are ours.
    pub extra_headers: Vec<(String, String)>,
    /// Stagger between connection attempts to different addresses (RFC 8305 style).
    pub happy_eyeballs_step: Duration,
    /// Carry requests on one connection instead of opening one per request. Off only for comparison.
    pub keep_alive: bool,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            user_agent: concat!("dlx/", env!("CARGO_PKG_VERSION")).to_string(),
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_secs(20),
            rcvbuf: None,
            max_redirects: 10,
            extra_headers: Vec::new(),
            happy_eyeballs_step: Duration::from_millis(250),
            keep_alive: true,
        }
    }
}

/// Anything the request/response layer can talk to: plain TCP or TLS over TCP.
trait AsyncStream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> AsyncStream for T {}

/// A response head plus a body reader that already sits past the head.
pub struct Response {
    pub status: u16,
    pub final_url: Url,
    pub headers: HashMap<String, String>,
    pub body: Body,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(|s| s.as_str())
    }

    /// Takes the connection back, if this response left it in a state that can carry another
    /// request. Callers keep it and skip the next connect + handshake entirely.
    pub fn into_conn(self) -> Option<Conn> {
        let Response { body, .. } = self;
        let Body { conn, pending, pending_pos, remaining, reusable, .. } = body;
        // Nothing left unread, nothing extra buffered (a server that overruns Content-Length would
        // otherwise have its surplus read as the next response's status line), and the server did
        // not ask us to close.
        if !reusable || remaining != Some(0) || pending_pos != pending.len() {
            return None;
        }
        conn
    }

    /// Total size of the resource, from `Content-Range` (206) or `Content-Length` (200).
    pub fn total_size(&self) -> Option<u64> {
        if let Some(cr) = self.header("content-range") {
            if let Some((_, total)) = cr.rsplit_once('/') {
                if let Ok(n) = total.trim().parse::<u64>() {
                    return Some(n);
                }
            }
        }
        self.body.content_length()
    }
}

/// The response body, read incrementally. Never buffers the whole body.
pub struct Body {
    /// Owned so the connection survives the body: see `Response::into_conn`.
    conn: Option<Conn>,
    /// Whether the response left the connection usable once the body is fully read.
    reusable: bool,
    /// Bytes that arrived together with the head and have not been handed out yet.
    pending: Vec<u8>,
    pending_pos: usize,
    remaining: Option<u64>,
    read_timeout: Duration,
}

impl Body {
    pub fn content_length(&self) -> Option<u64> {
        self.remaining
    }

    /// Reads up to `buf.len()` bytes. `Ok(0)` means the body ended.
    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pending_pos < self.pending.len() {
            let n = (self.pending.len() - self.pending_pos).min(buf.len());
            let n = match self.remaining {
                Some(r) => n.min(r as usize),
                None => n,
            };
            buf[..n].copy_from_slice(&self.pending[self.pending_pos..self.pending_pos + n]);
            self.pending_pos += n;
            if let Some(r) = self.remaining.as_mut() {
                *r -= n as u64;
            }
            return Ok(n);
        }
        let want = match self.remaining {
            Some(0) => return Ok(0),
            Some(r) => buf.len().min(r as usize),
            None => buf.len(),
        };
        if want == 0 {
            return Ok(0);
        }
        let Some(conn) = self.conn.as_mut() else {
            return Ok(0);
        };
        let n = match tokio::time::timeout(self.read_timeout, conn.io.read(&mut buf[..want])).await {
            Ok(res) => res?,
            Err(_) => {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "read timeout"));
            }
        };
        if let Some(r) = self.remaining.as_mut() {
            *r -= n as u64;
        }
        Ok(n)
    }
}

/// One open HTTP/1.1 connection that carries several requests, the way XDM reuses a chunk's
/// connection for the next chunk. A segment boundary then costs a request, not a TCP+TLS setup.
pub struct Conn {
    io: Box<dyn AsyncStream>,
    host: String,
    port: u16,
    tls: bool,
    read_timeout: Duration,
    served: u32,
}

impl Conn {
    pub fn served(&self) -> u32 {
        self.served
    }

    /// Sends one request on this connection and reads its head. The connection is consumed: it comes
    /// back through `Response::into_conn` only if the body was read to the end.
    pub async fn get(mut self, url: &Url, range: Option<(u64, u64)>, cfg: &ClientConfig) -> Result<Response> {
        let host = url.host_str().ok_or_else(|| Error::Protocol("url has no host".into()))?;
        let port = url.port_or_known_default().unwrap_or(if self.tls { 443 } else { 80 });
        if !host.eq_ignore_ascii_case(&self.host) || port != self.port {
            return Err(Error::Protocol(format!("connection is for {}:{}, not {host}:{port}", self.host, self.port)));
        }

        let mut path = url.path().to_string();
        if path.is_empty() {
            path.push('/');
        }
        if let Some(q) = url.query() {
            path.push('?');
            path.push_str(q);
        }

        let mut req = String::with_capacity(512);
        req.push_str(&format!("GET {path} HTTP/1.1\r\n"));
        req.push_str(&format!("Host: {}\r\n", self.host));
        req.push_str(&format!("User-Agent: {}\r\n", cfg.user_agent));
        req.push_str("Accept: */*\r\n");
        req.push_str("Accept-Encoding: identity\r\n");
        // We keep it: that is the whole point of this type. The server may still answer `close`.
        let keep = if cfg.keep_alive { "keep-alive" } else { "close" };
        req.push_str(&format!("Connection: {keep}\r\n"));
        if let Some((start, end)) = range {
            req.push_str(&format!("Range: bytes={start}-{end}\r\n"));
        }
        for (name, value) in &cfg.extra_headers {
            match name.to_ascii_lowercase().as_str() {
                // We own these: letting them be overridden would corrupt the transfer.
                "host" | "range" | "connection" | "content-length" | "accept-encoding" => continue,
                _ => req.push_str(&format!("{name}: {value}\r\n")),
            }
        }
        req.push_str("\r\n");

        trace!("request {path} on connection #{}", self.served + 1);
        self.io.write_all(req.as_bytes()).await?;
        self.io.flush().await?;
        self.served += 1;

        // Read the head, then hand the rest (usually the first body bytes) to the Body.
        let mut buf = Vec::with_capacity(16 * 1024);
        let head_end = loop {
            let mut chunk = [0u8; 16 * 1024];
            let n = tokio::time::timeout(self.read_timeout, self.io.read(&mut chunk))
                .await
                .map_err(|_| Error::Protocol("timeout while reading response head".into()))??;
            if n == 0 {
                return Err(Error::Protocol("connection closed before response head".into()));
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = find_head_end(&buf) {
                break pos;
            }
            if buf.len() > MAX_HEAD {
                return Err(Error::Protocol("response head too large".into()));
            }
        };

        trace!("head read: {} bytes", buf.len());
        let mut hdrs = [httparse::EMPTY_HEADER; 96];
        let mut parsed = httparse::Response::new(&mut hdrs);
        let consumed = match parsed.parse(&buf)? {
            httparse::Status::Complete(n) => n,
            httparse::Status::Partial => return Err(Error::Protocol("incomplete response head".into())),
        };
        debug_assert!(consumed <= head_end + 4);

        let status = parsed.code.ok_or_else(|| Error::Protocol("missing status".into()))?;
        let mut headers = HashMap::with_capacity(parsed.headers.len());
        for h in parsed.headers.iter() {
            headers.insert(h.name.to_ascii_lowercase(), String::from_utf8_lossy(h.value).trim().to_string());
        }

        let chunked = headers.get("transfer-encoding").map(|v| v.contains("chunked")).unwrap_or(false);
        let remaining = if chunked {
            None
        } else {
            headers.get("content-length").and_then(|v| v.parse::<u64>().ok())
        };
        let closed = headers
            .get("connection")
            .map(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case("close")))
            .unwrap_or(false);
        // A 204/304 style response without Content-Length cannot be framed; nor can chunked.
        let reusable = !chunked && !closed && cfg.keep_alive && remaining.is_some();

        Ok(Response {
            status,
            final_url: url.clone(),
            headers,
            body: Body {
                conn: Some(self),
                reusable,
                pending: buf[consumed..].to_vec(),
                pending_pos: 0,
                remaining,
                read_timeout: cfg.read_timeout,
            },
        })
    }
}

/// A reusable client: holds the TLS configuration and the socket tunables.
pub struct Client {
    tls: TlsConnector,
    cfg: ClientConfig,
    /// Requests that were carried on an existing connection instead of a new one.
    reused: Arc<AtomicU64>,
}

impl Client {
    pub fn new(cfg: ClientConfig) -> Result<Self> {
        // The ring provider must be installed once per process before any TLS config is built.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let mut tls_config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        // One config, shared by every connection this process makes: rustls then resumes TLS
        // sessions across segments and across downloads, so a new segment costs one round trip
        // instead of a full handshake. (XDM carries a process-wide session cache for the same reason.)
        tls_config.resumption = rustls::client::Resumption::in_memory_sessions(512);
        Ok(Self { tls: TlsConnector::from(Arc::new(tls_config)), cfg, reused: Arc::new(AtomicU64::new(0)) })
    }

    pub fn config(&self) -> &ClientConfig {
        &self.cfg
    }

    /// How many requests avoided a TCP+TLS setup by reusing a connection.
    pub fn reused(&self) -> u64 {
        self.reused.load(Ordering::Relaxed)
    }

    /// Addresses of `host` that actually accept a TCP connection right now, so fan-out never pins a
    /// segment to a dead (typically IPv6-on-an-IPv4-only-network) address.
    pub async fn reachable(&self, host: &str, port: u16, timeout: Duration) -> Vec<IpAddr> {
        let addrs = match self.resolve(host, port).await {
            Ok(a) => a,
            Err(_) => return Vec::new(),
        };
        let mut set = tokio::task::JoinSet::new();
        for ip in distinct(&addrs) {
            set.spawn(async move {
                let ok = tokio::time::timeout(timeout, TcpStream::connect((ip, port)))
                    .await
                    .map(|r| r.is_ok())
                    .unwrap_or(false);
                (ip, ok)
            });
        }
        let mut out = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok((ip, true)) = joined {
                out.push(ip);
            }
        }
        out
    }

    /// Resolves every address of the host, in the order the resolver returned them.
    pub async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>> {
        let addrs = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| Error::Connect(format!("resolve {host}: {e}")))?;
        Ok(addrs.map(|a| a.ip()).collect())
    }

    /// GETs `url`, following redirects. `range` is inclusive on both ends.
    pub async fn get(&self, url: &Url, range: Option<(u64, u64)>) -> Result<Response> {
        self.get_via(url, range, None).await
    }

    /// Like `get_via`, but hands a connection in and takes it back: the caller's next request for
    /// another segment reuses it instead of paying for TCP and TLS again. Redirects are handled here
    /// because following one means the connection may have to move to another host.
    pub async fn get_reusing(
        &self,
        url: &Url,
        range: Option<(u64, u64)>,
        addr: Option<IpAddr>,
        slot: &mut Option<Conn>,
    ) -> Result<Response> {
        let mut current = url.clone();
        for _ in 0..=self.cfg.max_redirects {
            let resp = self.request_any(&current, range, addr, slot).await?;
            if !matches!(resp.status, 301 | 302 | 303 | 307 | 308) {
                return Ok(resp);
            }
            let Some(loc) = resp.header("location").map(str::to_string) else {
                return Ok(resp);
            };
            current = current.join(&loc)?;
        }
        Err(Error::Protocol("too many redirects".into()))
    }

    /// One request: on the caller's connection if it is still there, otherwise on a fresh one.
    async fn request_any(
        &self,
        url: &Url,
        range: Option<(u64, u64)>,
        addr: Option<IpAddr>,
        slot: &mut Option<Conn>,
    ) -> Result<Response> {
        if !self.cfg.keep_alive {
            *slot = None;
        }
        if let Some(reused) = slot.take() {
            let served = reused.served();
            match reused.get(url, range, &self.cfg).await {
                Ok(resp) => {
                    trace!("reused a connection that had served {served} request(s)");
                    self.reused.fetch_add(1, Ordering::Relaxed);
                    return Ok(resp);
                }
                // Servers close idle connections without warning: that is a stale socket, not a
                // failed download, so open a new one and say nothing to the caller.
                Err(e) => trace!("reused connection failed ({e}), opening a new one"),
            }
        }
        let fresh = self.open(url, addr).await?;
        fresh.get(url, range, &self.cfg).await
    }

    /// Same, but pinned to one address: the Host header and TLS SNI still use the URL's host, so a
    /// CDN's several edge addresses can be used in parallel (`--fan-out`).
    pub async fn get_via(&self, url: &Url, range: Option<(u64, u64)>, addr: Option<IpAddr>) -> Result<Response> {
        let mut slot = None;
        self.get_reusing(url, range, addr, &mut slot).await
    }

    /// Opens a connection for `url`, ready to carry requests. Reuse it with `Conn::get`.
    pub async fn open(&self, url: &Url, addr: Option<IpAddr>) -> Result<Conn> {
        let host = url.host_str().ok_or_else(|| Error::Protocol("url has no host".into()))?.to_string();
        let tls = url.scheme() == "https";
        let port = url.port_or_known_default().unwrap_or(if tls { 443 } else { 80 });

        trace!("connecting {host}:{port} tls={tls}");
        let tcp = self.connect(&host, port, addr).await?;
        trace!("tcp up, tls handshake");
        let io: Box<dyn AsyncStream> = if tls {
            let name = rustls::pki_types::ServerName::try_from(host.clone())
                .map_err(|e| Error::Tls(format!("{e}")))?;
            let tls_stream = self
                .tls
                .connect(name, tcp)
                .await
                .map_err(|e| Error::Tls(format!("{host}: {e}")))?;
            Box::new(tls_stream)
        } else {
            Box::new(tcp)
        };
        Ok(Conn { io, host, port, tls, read_timeout: self.cfg.read_timeout, served: 0 })
    }

    /// Connects to the first address that answers, without waiting out a dead one.
    async fn connect(&self, host: &str, port: u16, pinned: Option<IpAddr>) -> Result<TcpStream> {
        if let Some(ip) = pinned {
            let addr = SocketAddr::new(ip, port);
            match connect_one(addr, self.cfg.rcvbuf, self.cfg.connect_timeout).await {
                Ok(stream) => return Ok(stream),
                // A CDN edge can go away mid-download; fall back to whatever answers instead of
                // failing the segment just because its pinned address died.
                Err(e) => trace!("pinned {ip} failed ({e}), falling back to resolution"),
            }
        }
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| Error::Connect(format!("resolve {host}: {e}")))?
            .collect();
        if addrs.is_empty() {
            return Err(Error::Connect(format!("no address for {host}")));
        }

        let rcvbuf = self.cfg.rcvbuf;
        let timeout = self.cfg.connect_timeout;
        let mut set = tokio::task::JoinSet::new();
        for (i, addr) in addrs.iter().copied().take(8).enumerate() {
            let step = self.cfg.happy_eyeballs_step;
            set.spawn(async move {
                if i > 0 {
                    tokio::time::sleep(step * i as u32).await;
                }
                connect_one(addr, rcvbuf, timeout).await.map_err(|e| (addr, e))
            });
        }

        let mut last: Option<(SocketAddr, io::Error)> = None;
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok(Ok(stream)) => {
                    set.abort_all();
                    return Ok(stream);
                }
                Ok(Err(e)) => last = Some(e),
                Err(_) => {}
            }
        }
        Err(Error::Connect(match last {
            Some((addr, e)) => format!("{host}: {addr}: {e}"),
            None => format!("{host}: no connection"),
        }))
    }
}

/// One blocking `connect`, so the socket options are in place before the handshake starts.
async fn connect_one(addr: SocketAddr, rcvbuf: Option<usize>, timeout: Duration) -> io::Result<TcpStream> {
    tokio::task::spawn_blocking(move || {
        let domain = if addr.is_ipv4() { Domain::IPV4 } else { Domain::IPV6 };
        let socket = Socket::new(domain, Type::STREAM, None)?;
        socket.set_nodelay(true)?;
        socket.set_keepalive(true)?;
        if let Some(bytes) = rcvbuf {
            // Best effort: the kernel clamps to net.core.rmem_max.
            let _ = socket.set_recv_buffer_size(bytes);
        }
        socket.set_nonblocking(false)?;
        socket.connect_timeout(&addr.into(), timeout)?;
        let std_stream: std::net::TcpStream = socket.into();
        std_stream.set_nonblocking(true)?;
        TcpStream::from_std(std_stream)
    })
    .await
    .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?
}

/// Unique addresses, preserving order.
pub fn distinct(addrs: &[IpAddr]) -> Vec<IpAddr> {
    let mut out: Vec<IpAddr> = Vec::with_capacity(addrs.len());
    for a in addrs {
        if !out.contains(a) {
            out.push(*a);
        }
    }
    out
}

fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

impl From<httparse::Error> for Error {
    fn from(e: httparse::Error) -> Self {
        Error::Protocol(format!("bad response head: {e}"))
    }
}

/// Reads the whole (small) body into memory, for probes and manifests.
pub async fn read_all(body: &mut Body, limit: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let n = body.read(&mut buf).await?;
        if n == 0 {
            return Ok(out);
        }
        if out.len() + n > limit {
            return Err(Error::Protocol(format!("body larger than {limit} bytes")));
        }
        out.extend_from_slice(&buf[..n]);
    }
}
