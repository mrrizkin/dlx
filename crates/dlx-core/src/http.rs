//! A deliberately small HTTP/1.1 client.
//!
//! The engine needs control that general purpose clients hide: the receive buffer of the socket
//! (set before `connect`, so the window scale factor is negotiated with it), a receiver that reads
//! straight into the engine's buffers, and the exact range of every request. Multi-connection
//! downloading also has to *avoid* HTTP/2: multiplexed streams share one TCP connection and one
//! congestion window, which is the opposite of what a segmented download wants.

use std::collections::HashMap;
use std::fmt::Write as _;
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
        if crate::trace_enabled() {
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
    /// Send every connection through an HTTP proxy.
    pub proxy: Option<Proxy>,
}

/// An HTTP proxy, as in `http://user:pass@proxy:3128`.
///
/// TLS targets are reached with `CONNECT`, which turns the proxy connection into a byte pipe and
/// leaves the end-to-end TLS session intact. Plain `http://` targets are sent as absolute-form
/// requests instead, which is what proxies expect and what saves the tunnel round trip.
#[derive(Clone, Debug)]
pub struct Proxy {
    pub host: String,
    pub port: u16,
    /// Ready-made `Proxy-Authorization` value, when the URL carried credentials.
    pub auth: Option<String>,
}

impl Proxy {
    pub fn parse(raw: &str) -> Result<Self> {
        let raw = raw.trim();
        let with_scheme;
        let raw = if raw.contains("://") {
            raw
        } else {
            with_scheme = format!("http://{raw}");
            &with_scheme
        };
        let url = Url::parse(raw)?;
        if url.scheme() != "http" {
            return Err(Error::Proxy(format!(
                "only http:// proxies are supported, not {}:// (a CONNECT tunnel needs one)",
                url.scheme()
            )));
        }
        let host = url
            .host_str()
            .ok_or_else(|| Error::Proxy("proxy url has no host".into()))?
            .to_string();
        let port = url.port_or_known_default().unwrap_or(80);
        let auth = match (url.username(), url.password()) {
            ("", _) => None,
            (user, Some(pass)) => Some(format!("Basic {}", base64(format!("{user}:{pass}").as_bytes()))),
            (user, None) => Some(format!("Basic {}", base64(format!("{user}:").as_bytes()))),
        };
        Ok(Self { host, port, auth })
    }

    fn origin(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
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
            proxy: None,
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
        let mut body = self.body;
        // Nothing left unread, nothing extra buffered (a server that overruns Content-Length would
        // otherwise have its surplus read as the next response's status line), and the server did
        // not ask us to close.
        if !body.reusable || body.remaining != Some(0) || body.pending_pos != body.pending.len() {
            return None;
        }
        let mut conn = body.conn.take()?;
        // The head buffer goes back with the connection, so the next request allocates nothing.
        conn.head = std::mem::take(&mut body.pending);
        Some(conn)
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
    /// Requests to this connection's socket go to a proxy and must be absolute-form.
    proxied: bool,
    read_timeout: Duration,
    served: u32,
    /// Reused read buffer for response heads.
    head: Vec<u8>,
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

        // A proxy that is not tunnelling expects the whole URL as the request target.
        let target = if self.proxied {
            url.as_str().to_string()
        } else {
            let mut path = url.path().to_string();
            if path.is_empty() {
                path.push('/');
            }
            if let Some(q) = url.query() {
                path.push('?');
                path.push_str(q);
            }
            path
        };

        // `write!` into one String: `format!` per header line would be six allocations per request.
        let mut req = String::with_capacity(512);
        let _ = write!(req, "GET {target} HTTP/1.1\r\nHost: {}\r\n", self.host);
        let _ = write!(req, "User-Agent: {}\r\n", cfg.user_agent);
        req.push_str("Accept: */*\r\nAccept-Encoding: identity\r\n");
        // We keep it: that is the whole point of this type. The server may still answer `close`.
        req.push_str(if cfg.keep_alive { "Connection: keep-alive\r\n" } else { "Connection: close\r\n" });
        if let Some((start, end)) = range {
            let _ = write!(req, "Range: bytes={start}-{end}\r\n");
        }
        for (name, value) in &cfg.extra_headers {
            // We own these: letting them be overridden would corrupt the transfer.
            const RESERVED: [&str; 5] = ["host", "range", "connection", "content-length", "accept-encoding"];
            if RESERVED.iter().any(|h| name.eq_ignore_ascii_case(h)) {
                continue;
            }
            let _ = write!(req, "{name}: {value}\r\n");
        }
        req.push_str("\r\n");

        trace!("request {target} on connection #{}", self.served + 1);
        self.io.write_all(req.as_bytes()).await?;
        self.io.flush().await?;
        self.served += 1;

        // Read the head, then hand the rest (usually the first body bytes) to the Body. The buffer
        // is the connection's own, returned by the previous response, so this allocates nothing.
        let mut buf = std::mem::take(&mut self.head);
        buf.clear();
        let head_end = loop {
            let start = buf.len();
            buf.resize(start + 16 * 1024, 0);
            let n = tokio::time::timeout(self.read_timeout, self.io.read(&mut buf[start..]))
                .await
                .map_err(|_| Error::Protocol("timeout while reading response head".into()))??;
            buf.truncate(start + n);
            if n == 0 {
                return Err(Error::Protocol("connection closed before response head".into()));
            }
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
        // We ask for `Accept-Encoding: identity` and a byte range, so this should never happen; when
        // it does, the body is framed by chunk headers we do not decode. Refusing is the only safe
        // answer: writing the framed body to disk would corrupt the file without telling anyone, and
        // that is worse than failing.
        if chunked {
            return Err(Error::Protocol(
                "server used Transfer-Encoding: chunked, which this downloader cannot frame".into(),
            ));
        }
        let remaining = headers.get("content-length").and_then(|v| v.parse::<u64>().ok());
        let closed = headers
            .get("connection")
            .map(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case("close")))
            .unwrap_or(false);
        // A 204/304 style response without Content-Length cannot be framed either.
        let reusable = !closed && cfg.keep_alive && remaining.is_some();

        Ok(Response {
            status,
            final_url: url.clone(),
            headers,
            body: Body {
                conn: Some(self),
                reusable,
                // Not `buf[consumed..].to_vec()`: the bytes after the head are already in place, so
                // the body starts reading at an offset instead of copying them out.
                pending: buf,
                pending_pos: consumed,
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

        let (dial_host, dial_port) = match &self.cfg.proxy {
            Some(p) => (p.host.clone(), p.port),
            None => (host.clone(), port),
        };
        trace!("connecting {dial_host}:{dial_port} tls={tls}");
        // A pinned address belongs to the origin; it means nothing for a proxy connection.
        let pinned = if self.cfg.proxy.is_some() { None } else { addr };
        let tcp = self.connect(&dial_host, dial_port, pinned).await?;
        let mut io: Box<dyn AsyncStream> = Box::new(tcp);
        let proxied = self.cfg.proxy.is_some();
        if let Some(proxy) = &self.cfg.proxy {
            if tls {
                // End-to-end TLS survives a CONNECT tunnel; a plain-HTTP target is sent as an
                // absolute-form request instead, so it needs no tunnel at all.
                io = tunnel(io, proxy, &host, port, self.cfg.read_timeout).await?;
            }
            trace!("proxying via {}", proxy.origin());
        }
        let io: Box<dyn AsyncStream> = if tls {
            let name = rustls::pki_types::ServerName::try_from(host.clone())
                .map_err(|e| Error::Tls(format!("{e}")))?;
            let tls_stream = self
                .tls
                .connect(name, io)
                .await
                .map_err(|e| Error::Tls(format!("{host}: {e}")))?;
            Box::new(tls_stream)
        } else {
            io
        };
        Ok(Conn { io, host, port, tls, proxied, read_timeout: self.cfg.read_timeout, served: 0, head: Vec::new() })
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

/// `CONNECT host:port` through the proxy and, on 200, keep using the stream as a raw pipe.
async fn tunnel(
    mut io: Box<dyn AsyncStream>,
    proxy: &Proxy,
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<Box<dyn AsyncStream>> {
    let origin = format!("{host}:{port}");
    let mut req = String::with_capacity(160);
    let _ = write!(req, "CONNECT {origin} HTTP/1.1\r\nHost: {origin}\r\n");
    if let Some(auth) = &proxy.auth {
        let _ = write!(req, "Proxy-Authorization: {auth}\r\n");
    }
    req.push_str("\r\n");
    io.write_all(req.as_bytes()).await?;
    io.flush().await?;

    // Nothing else can be in flight on a fresh tunnel, so whatever follows the head is ours.
    let mut buf = Vec::with_capacity(1024);
    loop {
        let start = buf.len();
        buf.resize(start + 1024, 0);
        let n = tokio::time::timeout(timeout, io.read(&mut buf[start..]))
            .await
            .map_err(|_| Error::Proxy("timeout answering CONNECT".into()))??;
        buf.truncate(start + n);
        if n == 0 {
            return Err(Error::Proxy("proxy closed the connection during CONNECT".into()));
        }
        if find_head_end(&buf).is_some() {
            break;
        }
        if buf.len() > MAX_HEAD {
            return Err(Error::Proxy("CONNECT response head too large".into()));
        }
    }

    let mut hdrs = [httparse::EMPTY_HEADER; 32];
    let mut parsed = httparse::Response::new(&mut hdrs);
    let status = match parsed.parse(&buf) {
        Ok(httparse::Status::Complete(_)) => parsed.code.unwrap_or(0),
        _ => return Err(Error::Proxy("bad CONNECT response".into())),
    };
    let reason = parsed.reason.unwrap_or("").trim().to_string();
    match status {
        200..=299 => Ok(io),
        407 => Err(Error::Proxy("proxy requires authentication (407); put user:pass in the proxy url".into())),
        other => Err(Error::Proxy(format!("CONNECT {origin} answered {other} {reason}"))),
    }
}

/// Minimal base64, for `Proxy-Authorization: Basic`. Avoids a dependency for 20 lines.
fn base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(TABLE[(n >> 18) as usize & 63] as char);
        out.push(TABLE[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { TABLE[(n >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[n as usize & 63] as char } else { '=' });
    }
    out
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
    .map_err(io::Error::other)?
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
