//! Connection reuse, tested where it lives: several requests on one socket, and what happens when
//! the server lies about keeping it open.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dlx_core::http::{Client, ClientConfig, Conn};
use url::Url;

#[derive(Clone, Copy, Default)]
struct Mini {
    /// Hang up after this many responses on a connection.
    close_after: Option<usize>,
    /// Send `Connection: keep-alive` and then hang up anyway, as an idle-timeout load balancer does.
    lie: bool,
}

/// A tiny HTTP server that answers every range with one byte, and records the byte offset of every
/// request it served so a test can tell a real second request from a replayed first one.
fn serve(cfg: Mini, body: u8) -> (SocketAddr, Arc<AtomicUsize>, Arc<Mutex<Vec<u64>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().unwrap();
    let conns = Arc::new(AtomicUsize::new(0));
    let starts = Arc::new(Mutex::new(Vec::new()));
    let counter = conns.clone();
    let log = starts.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            counter.fetch_add(1, Ordering::Relaxed);
            let log = log.clone();
            std::thread::spawn(move || handle(stream, cfg, body, &log));
        }
    });
    (addr, conns, starts)
}

fn handle(mut stream: TcpStream, cfg: Mini, body: u8, log: &Mutex<Vec<u64>>) {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut served = 0usize;
    loop {
        let head_end = loop {
            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break p + 4;
            }
            match stream.read(&mut tmp) {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
        buf.drain(..head_end);
        let start = head
            .split("range: bytes=")
            .nth(1)
            .and_then(|r| r.split('-').next())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        log.lock().unwrap().push(start);
        served += 1;

        let close = cfg.close_after.map(|n| served >= n).unwrap_or(false);
        let header = if close && !cfg.lie { "close" } else { "keep-alive" };
        let resp = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{start}/64\r\n\
             Content-Length: 1\r\nConnection: {header}\r\n\r\n"
        );
        if stream.write_all(resp.as_bytes()).is_err() || stream.write_all(&[body]).is_err() {
            return;
        }
        let _ = stream.flush();
        if close {
            return;
        }
    }
}

fn url_for(addr: SocketAddr) -> Url {
    Url::parse(&format!("http://{addr}/file")).expect("url")
}

async fn read_byte(resp: &mut dlx_core::http::Response) -> u8 {
    let mut byte = [0u8; 1];
    assert_eq!(resp.body.read(&mut byte).await.expect("read"), 1);
    byte[0]
}

#[tokio::test]
async fn one_connection_carries_many_requests() {
    let (addr, conns, starts) = serve(Mini::default(), 7);
    let url = url_for(addr);
    let client = Client::new(ClientConfig::default()).expect("client");
    let cfg = ClientConfig::default();

    let mut conn = Some(client.open(&url, None).await.expect("open"));
    for start in [0u64, 10, 20] {
        let mut resp = conn
            .take()
            .expect("the previous response left the connection usable")
            .get(&url, Some((start, start)), &cfg)
            .await
            .expect("request");
        assert_eq!(resp.status, 206);
        assert_eq!(read_byte(&mut resp).await, 7);
        resp.headers.clear();
        conn = resp.into_conn();
    }
    assert_eq!(*starts.lock().unwrap(), vec![0, 10, 20]);
    assert_eq!(conn.as_ref().expect("still open").served(), 3);
    drop(conn);
    assert_eq!(conns.load(Ordering::Relaxed), 1, "three requests, one socket");
}

#[tokio::test]
async fn a_server_that_wants_to_close_is_respected() {
    let (addr, conns, _) = serve(Mini { close_after: Some(1), lie: false }, 9);
    let url = url_for(addr);
    let client = Client::new(ClientConfig::default()).expect("client");
    let cfg = ClientConfig::default();

    let conn = client.open(&url, None).await.expect("open");
    let mut resp = conn.get(&url, Some((0, 0)), &cfg).await.expect("request");
    assert_eq!(read_byte(&mut resp).await, 9);
    assert!(resp.into_conn().is_none(), "`Connection: close` must not be reused");

    let resp = client.get(&url, Some((1, 1))).await.expect("second request");
    assert_eq!(resp.status, 206);
    assert!(resp.into_conn().is_none());
    assert_eq!(conns.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn a_stale_connection_is_replaced_not_reported() {
    // The server says keep-alive and then hangs up: exactly what a load balancer's idle timeout
    // looks like. The next request on that socket fails, and that must never reach the caller.
    let (addr, conns, starts) = serve(Mini { close_after: Some(1), lie: true }, 3);
    let url = url_for(addr);
    let client = Client::new(ClientConfig::default()).expect("client");

    let mut slot: Option<Conn> = None;
    let mut resp = client.get_reusing(&url, Some((0, 0)), None, &mut slot).await.expect("first");
    assert_eq!(read_byte(&mut resp).await, 3);
    slot = resp.into_conn();
    assert!(slot.is_some(), "the server claimed keep-alive, so the client keeps it");
    // Let the server's side finish closing before we write to it again.
    std::thread::sleep(Duration::from_millis(50));

    let mut resp = client
        .get_reusing(&url, Some((5, 5)), None, &mut slot)
        .await
        .expect("a stale connection must be retried on a fresh one");
    assert_eq!(resp.status, 206);
    assert_eq!(read_byte(&mut resp).await, 3);
    assert_eq!(*starts.lock().unwrap(), vec![0, 5]);
    assert_eq!(conns.load(Ordering::Relaxed), 2);
}
