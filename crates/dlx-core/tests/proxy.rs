//! Downloads through an HTTP proxy, tested against a real forwarding proxy on a loopback port.
//!
//! Two shapes matter and both are exercised: plain `http://` targets travel as absolute-form
//! requests over the proxy connection, and `https://` targets are reached through `CONNECT`, which
//! must carry the tunnel request (and its credentials) before any TLS starts.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dlx_core::http::{Client, ClientConfig, Proxy};
use dlx_core::{start, Options};
use url::Url;

#[derive(Default)]
struct Log {
    /// `CONNECT host:port` lines seen, with any proxy authorization, as one string.
    connects: Mutex<Vec<String>>,
    /// Request lines seen on the proxy (absolute-form for plain http).
    requests: Mutex<Vec<String>>,
    /// Answer 407 to everything.
    deny: bool,
}

/// A forwarding HTTP proxy: absolute-form requests are rewritten to origin-form and piped to the
/// origin; `CONNECT` is acknowledged and the socket is then used as a raw pipe.
fn proxy(log: Arc<Log>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let log = log.clone();
            std::thread::spawn(move || {
                let _ = serve_proxy(stream, &log);
            });
        }
    });
    addr
}

fn read_head(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(p) = out.windows(4).position(|w| w == b"\r\n\r\n") {
            out.truncate(p + 4);
            return Some(out);
        }
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return None,
            Ok(n) => out.extend_from_slice(&tmp[..n]),
        }
    }
}

fn serve_proxy(mut down: TcpStream, log: &Log) -> std::io::Result<()> {
    down.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut upstream: Option<TcpStream> = None;
    loop {
        let Some(head) = read_head(&mut down) else { return Ok(()) };
        let text = String::from_utf8_lossy(&head).to_string();
        let start = text.lines().next().unwrap_or_default().to_string();

        if start.starts_with("CONNECT ") {
            let mut record = start.clone();
            if let Some(auth) = text.lines().find(|l| l.to_ascii_lowercase().starts_with("proxy-authorization:")) {
                record.push_str(" | ");
                record.push_str(auth.trim());
            }
            log.connects.lock().unwrap().push(record);
            if log.deny {
                down.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")?;
                return Ok(());
            }
            down.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")?;
            // The test client will now speak TLS; nothing else to proxy for it.
            return Ok(());
        }

        log.requests.lock().unwrap().push(start.clone());
        if log.deny {
            down.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")?;
            return Ok(());
        }

        // `GET http://host:port/path HTTP/1.1` -> `GET /path HTTP/1.1`, and connect to the origin.
        let mut parts = start.split(' ');
        let _method = parts.next().unwrap_or_default();
        let url = parts.next().unwrap_or_default();
        let version = parts.next().unwrap_or("HTTP/1.1");
        let parsed = Url::parse(url).map_err(std::io::Error::other)?;
        let host = parsed.host_str().unwrap_or_default().to_string();
        let port = parsed.port_or_known_default().unwrap_or(80);
        if upstream.is_none() {
            upstream = Some(TcpStream::connect((host.as_str(), port))?);
        }
        let up = upstream.as_mut().unwrap();

        let mut path = parsed.path().to_string();
        if let Some(q) = parsed.query() {
            path.push('?');
            path.push_str(q);
        }
        let mut rewritten = format!("GET {path} {version}\r\n");
        for line in text.lines().skip(1) {
            if line.is_empty() {
                continue;
            }
            // A proxy must not forward hop-by-hop headers; absolute-form is already gone.
            if line.to_ascii_lowercase().starts_with("proxy-") {
                continue;
            }
            rewritten.push_str(line);
            rewritten.push_str("\r\n");
        }
        rewritten.push_str("\r\n");
        up.write_all(rewritten.as_bytes())?;

        // One response back: head, then exactly Content-Length bytes.
        let Some(resp_head) = read_head(up) else { return Ok(()) };
        down.write_all(&resp_head)?;
        let resp = String::from_utf8_lossy(&resp_head).to_ascii_lowercase();
        let len: u64 = resp
            .lines()
            .find_map(|l| l.strip_prefix("content-length:"))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0);
        let mut left = len;
        let mut buf = vec![0u8; 64 * 1024];
        while left > 0 {
            let want = (left as usize).min(buf.len());
            let n = up.read(&mut buf[..want])?;
            if n == 0 {
                return Ok(());
            }
            down.write_all(&buf[..n])?;
            left -= n as u64;
        }
    }
}

/// A range-capable origin, so the proxy has something real to forward to.
fn origin(size: u64) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            std::thread::spawn(move || {
                let mut leftover: Vec<u8> = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let head = loop {
                        if let Some(p) = leftover.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = leftover[..p].to_vec();
                            leftover.drain(..p + 4);
                            break head;
                        }
                        match stream.read(&mut tmp) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => leftover.extend_from_slice(&tmp[..n]),
                        }
                    };
                    let text = String::from_utf8_lossy(&head).to_ascii_lowercase();
                    let range = text.split("range: bytes=").nth(1).and_then(|r| {
                        let (a, b) = r.lines().next()?.split_once('-')?;
                        Some((a.trim().parse::<u64>().ok()?, b.trim().parse::<u64>().ok()?))
                    });
                    let (start, end, status) = match range {
                        Some((a, b)) => (a, b.min(size - 1), "206 Partial Content"),
                        None => (0, size - 1, "200 OK"),
                    };
                    let len = end + 1 - start;
                    let head = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {len}\r\nContent-Range: bytes {start}-{end}/{size}\r\n\
                         Accept-Ranges: bytes\r\nETag: \"t\"\r\nConnection: keep-alive\r\n\r\n"
                    );
                    if stream.write_all(head.as_bytes()).is_err() {
                        return;
                    }
                    let chunk: Vec<u8> = (start..=end).map(|i| (i % 251) as u8).collect();
                    if stream.write_all(&chunk).is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[test]
fn plain_http_travels_as_absolute_form() {
    let size = 1 << 20;
    let origin = origin(size);
    let log = Arc::new(Log::default());
    let proxy_addr = proxy(log.clone());
    let dir = std::env::temp_dir().join(format!("dlx-proxy-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("via-proxy.bin");

    let rt = tokio::runtime::Runtime::new().unwrap();
    let report = rt.block_on(async {
        let opts = Options {
            url: format!("http://{origin}/file.bin"),
            output: Some(out.clone()),
            connections: 2,
            max_connections: 4,
            proxy: Some(format!("http://{proxy_addr}")),
            force: true,
            ..Options::default()
        };
        start(opts).task.await.unwrap().unwrap().0
    });
    assert_eq!(report.bytes, size);

    let data = std::fs::read(&out).unwrap();
    assert_eq!(data.len() as u64, size);
    for (i, b) in data.iter().enumerate() {
        assert_eq!(*b, (i as u64 % 251) as u8, "byte {i} differs");
    }

    let requests = log.requests.lock().unwrap();
    assert!(!requests.is_empty(), "the proxy saw no requests");
    for line in requests.iter() {
        assert!(line.starts_with("GET http://"), "not absolute-form: {line}");
        assert!(line.contains("/file.bin"), "wrong path: {line}");
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn https_uses_connect_with_credentials() {
    let log = Arc::new(Log::default());
    let proxy_addr = proxy(log.clone());
    let rt = tokio::runtime::Runtime::new().unwrap();

    let err = rt.block_on(async {
        let mut cfg = ClientConfig::default();
        cfg.proxy = Some(Proxy::parse(&format!("http://u:p@{proxy_addr}")).unwrap());
        let client = Client::new(cfg).unwrap();
        // The proxy acknowledges the tunnel and then closes, so TLS cannot complete: the point is
        // that the tunnel was requested with the right target and credentials before any TLS.
        let url = Url::parse("https://example.test/whatever").unwrap();
        client.get(&url, Some((0, 0))).await.err().unwrap()
    });

    let connects = log.connects.lock().unwrap();
    assert_eq!(connects.len(), 1, "{connects:?}");
    assert!(connects[0].starts_with("CONNECT example.test:443"), "{connects:?}");
    assert!(connects[0].contains("Basic dTpw"), "missing credentials: {connects:?}");
    // base64("u:p") == "dTpw"
    assert!(matches!(err, dlx_core::Error::Tls(_) | dlx_core::Error::Protocol(_)), "unexpected: {err:?}");
}

#[test]
fn proxy_407_is_reported_as_a_proxy_error() {
    let log = Arc::new(Log { deny: true, ..Default::default() });
    let proxy_addr = proxy(log.clone());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let err = rt.block_on(async {
        let mut cfg = ClientConfig::default();
        cfg.proxy = Some(Proxy::parse(&format!("http://{proxy_addr}")).unwrap());
        let client = Client::new(cfg).unwrap();
        let url = Url::parse("https://example.test/x").unwrap();
        client.get(&url, None).await.err().unwrap()
    });
    let text = err.to_string();
    assert!(text.contains("407"), "{text}");
    assert!(text.contains("proxy"), "{text}");
}

#[test]
fn proxy_urls_parse() {
    let p = Proxy::parse("http://user:pw@proxy.local:3128").unwrap();
    assert_eq!(p.host, "proxy.local");
    assert_eq!(p.port, 3128);
    assert_eq!(p.auth.as_deref(), Some("Basic dXNlcjpwdw=="));

    // No scheme means http, no credentials means no header, no port means 80.
    let p = Proxy::parse("10.0.0.5").unwrap();
    assert_eq!((p.host.as_str(), p.port, p.auth.is_none()), ("10.0.0.5", 80, true));

    // A CONNECT tunnel is an HTTP thing; anything else would silently not work.
    assert!(Proxy::parse("socks5://10.0.0.5:1080").is_err());
}
