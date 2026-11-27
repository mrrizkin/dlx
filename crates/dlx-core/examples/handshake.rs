//! What a reused connection saves, measured on the real path.
//!
//! ```text
//! cargo run -p dlx-core --release --example handshake -- <url> [requests]
//! ```
//!
//! Runs the same one-byte range request twice: once on a fresh connection each time, once on one
//! connection kept open. The difference per request is the TCP + TLS setup a segment boundary would
//! otherwise cost.

use std::time::Instant;

use dlx_core::http::{read_all, Client, ClientConfig};
use url::Url;

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let url = Url::parse(&args.next().expect("usage: handshake <url> [requests]")).expect("url");
    let n: u64 = args.next().and_then(|v| v.parse().ok()).unwrap_or(20);

    let mut cfg = ClientConfig::default();
    cfg.keep_alive = false;
    let fresh = Client::new(cfg).expect("client");
    let keep = Client::new(ClientConfig::default()).expect("client");

    let started = Instant::now();
    for i in 0..n {
        let mut resp = fresh.get(&url, Some((i, i))).await.expect("fresh request");
        let _ = read_all(&mut resp.body, 1).await;
    }
    let fresh_elapsed = started.elapsed();

    let started = Instant::now();
    let mut slot = None;
    for i in 0..n {
        let mut resp = keep.get_reusing(&url, Some((i, i)), None, &mut slot).await.expect("reused request");
        let _ = read_all(&mut resp.body, 1).await;
        slot = resp.into_conn();
    }
    let keep_elapsed = started.elapsed();

    let per = |d: std::time::Duration| d.as_secs_f64() / n as f64 * 1000.0;
    println!("{n} requests to {url}");
    println!("  fresh connection each time: {:?} total, {:.1} ms/request", fresh_elapsed, per(fresh_elapsed));
    println!("  one reused connection:      {:?} total, {:.1} ms/request", keep_elapsed, per(keep_elapsed));
    println!(
        "  reused requests: {}/{n}, saved {:.1} ms per request",
        keep.reused(),
        per(fresh_elapsed) - per(keep_elapsed)
    );
}
