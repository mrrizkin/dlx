//! A range-capable HTTP/1.1 origin, for measuring the client rather than the network.
//!
//! Loopback has no bandwidth limit worth speaking of, so a download from here is bound by dlx's own
//! CPU: it is the only way to see what a per-chunk allocation actually costs. The payload is held in
//! memory and shared, and every connection gets its own task, so the server is never the bottleneck.
//!
//! ```text
//! cargo run -p dlx-core --release --example serve -- 1024 8080
//! /usr/bin/time -v ./target/release/dlx -x 8 --force -o /tmp/big.bin http://127.0.0.1:8080/big.bin
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let mib: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(512);
    let port: u16 = args.next().and_then(|s| s.parse().ok()).unwrap_or(8080);

    let payload = Arc::new(vec![0xABu8; mib << 20]);
    let total = payload.len() as u64;
    let bytes = Arc::new(AtomicU64::new(0));
    let requests = Arc::new(AtomicU64::new(0));
    let listener = TcpListener::bind(("127.0.0.1", port)).await.expect("bind");
    eprintln!("serving {mib} MiB on http://127.0.0.1:{port}/big.bin");

    tokio::spawn({
        let (bytes, requests) = (bytes.clone(), requests.clone());
        let started = Instant::now();
        async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                let b = bytes.load(Ordering::Relaxed);
                let rate = b as f64 / started.elapsed().as_secs_f64() / 1e6;
                eprintln!("{rate:.1} MB/s, {} requests", requests.load(Ordering::Relaxed));
            }
        }
    });

    loop {
        let Ok((stream, _)) = listener.accept().await else { continue };
        let ctx = (payload.clone(), total, bytes.clone(), requests.clone());
        tokio::spawn(async move {
            let _ = handle(stream, ctx).await;
        });
    }
}

type Ctx = (Arc<Vec<u8>>, u64, Arc<AtomicU64>, Arc<AtomicU64>);

async fn handle(mut stream: TcpStream, (payload, total, bytes, requests): Ctx) -> std::io::Result<()> {
    let _ = stream.set_nodelay(true);
    let mut scratch = vec![0u8; 8192];
    loop {
        let mut head = Vec::with_capacity(1024);
        loop {
            let n = stream.read(&mut scratch).await?;
            if n == 0 {
                return Ok(());
            }
            head.extend_from_slice(&scratch[..n]);
            if head.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&head).to_string();
        let range = head
            .lines()
            .find_map(|l| l.strip_prefix("Range: bytes=").or_else(|| l.strip_prefix("range: bytes=")))
            .and_then(|v| {
                let (a, b) = v.split_once('-')?;
                Some((a.parse::<u64>().ok()?, b.parse::<u64>().ok()?))
            });
        let (start, end, status) = match range {
            Some((a, b)) => (a.min(total - 1), b.min(total - 1), "206 Partial Content"),
            None => (0, total - 1, "200 OK"),
        };
        let len = end + 1 - start;
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {len}\r\nContent-Range: bytes {start}-{end}/{total}\r\n\
             Accept-Ranges: bytes\r\nETag: \"fixed\"\r\nConnection: keep-alive\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(&payload[start as usize..end as usize + 1]).await?;
        bytes.fetch_add(len, Ordering::Relaxed);
        requests.fetch_add(1, Ordering::Relaxed);
    }
}
