//! End-to-end tests against a local HTTP server.
//!
//! Each test drives the real engine over TCP, so the things that actually break in a download manager
//! are covered: range framing, retries, redirects, rate limiting, resume, and overwrite protection.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use dlx_core::{start, Options, State};

/// Deterministic payload: any misplaced byte shows up in the assertion.
fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i.wrapping_mul(31).wrapping_add(7) % 251) as u8).collect()
}

#[derive(Default)]
struct Behaviour {
    /// Requests with a range wider than one byte answer 429 until this counter hits zero.
    rate_limit: AtomicUsize,
    /// Ignore `Range` entirely and always answer 200 with the whole body.
    ignore_range: bool,
    /// Drop the connection halfway through the first wide range response.
    close_early: AtomicBool,
    /// Require this exact `Authorization` header.
    auth: Option<String>,
    /// Delay between 64 KiB body chunks, to make pausing mid-download deterministic.
    chunk_delay: Option<Duration>,
    /// Serve a range starting at this offset very slowly (models one bad connection).
    slow_from_start: Option<(u64, Duration)>,
    /// Drop the connection with no response at all for the first N wide range requests.
    drop_first: AtomicUsize,
    /// Answer 404 to wide range requests while the probe (a 1-byte range) still succeeds.
    gone: bool,
    /// Keep the connection open for further requests instead of answering `Connection: close`.
    keep_alive: bool,
    /// Lie about the size: the file is really half as long, and wide ranges past that get a 416.
    short: bool,
    /// Answer with `Transfer-Encoding: chunked` and no `Content-Length`.
    chunked: bool,
    /// Accepted TCP connections, and requests read on them.
    connections: AtomicUsize,
    requests: AtomicUsize,
}

struct Server {
    addr: SocketAddr,
    data: Arc<Vec<u8>>,
    behaviour: Arc<Behaviour>,
}

impl Server {
    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }
}

fn serve(data: Vec<u8>, behaviour: Behaviour) -> Server {
    let data = Arc::new(data);
    let behaviour = Arc::new(behaviour);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().unwrap();
    let d = data.clone();
    let listen_behaviour = behaviour.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let d = d.clone();
            let b = listen_behaviour.clone();
            std::thread::spawn(move || handle(stream, &d, &b));
        }
    });
    Server { addr, data, behaviour }
}

fn handle(mut stream: TcpStream, data: &[u8], b: &Behaviour) {
    b.connections.fetch_add(1, Ordering::Relaxed);
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        // One request head, possibly after bytes of an earlier one (or of a body we over-read).
        let head_end = loop {
            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break p + 4;
            }
            match stream.read(&mut tmp) {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
            if buf.len() > 64 * 1024 {
                return;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
        buf.drain(..head_end);
        b.requests.fetch_add(1, Ordering::Relaxed);

        let mut lines = head.split("\r\n");
        let mut parts = lines.next().unwrap_or("").split_whitespace();
        let _method = parts.next();
        let path = parts.next().unwrap_or("/").to_string();
        let mut headers: HashMap<String, String> = HashMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        // The client keeps its connection only if we say so and it did not ask to close.
        let keep = b.keep_alive
            && !headers
                .get("connection")
                .map(|v| v.to_ascii_lowercase().contains("close"))
                .unwrap_or(false);

        if path == "/redir" {
            return respond(&mut stream, 302, &[("Location", "/file".to_string())], &[], None);
        }
        if path == "/missing" {
            return respond(&mut stream, 404, &[], &[], None);
        }
        if let Some(expected) = &b.auth {
            if headers.get("authorization") != Some(expected) {
                return respond(&mut stream, 401, &[], b"unauthorized", None);
            }
        }

        let total = data.len() as u64;
        let range = headers.get("range").and_then(|r| parse_range(r));
        let is_probe = matches!(range, Some((a, z)) if a == z);
        let chunky = matches!(range, Some((a, z)) if z > a);
        let _ = is_probe;

        if chunky && b.gone {
            return respond(&mut stream, 404, &[], b"gone", None);
        }
        if chunky && b.drop_first.load(Ordering::Relaxed) > 0 {
            // No status line, no body: exactly what a reset connection looks like to the client.
            b.drop_first.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        if chunky && b.rate_limit.load(Ordering::Relaxed) > 0 {
            b.rate_limit.fetch_sub(1, Ordering::Relaxed);
            return respond(&mut stream, 429, &[("Retry-After", "1".to_string())], b"", None);
        }

        if b.chunked {
            let _ = stream.write_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n16\r\nchunk framing!!!\r\n0\r\n\r\n",
            );
            return;
        }
        if b.ignore_range || range.is_none() {
            // A server that ignores ranges, or a plain GET.
            let hdrs = [
                ("Content-Length", total.to_string()),
                ("Content-Type", "application/octet-stream".to_string()),
            ];
            respond_ka(&mut stream, 200, &hdrs, data, b.chunk_delay, keep);
            if !keep {
                return;
            }
            continue;
        }

        let (first, last) = range.unwrap();
        // `short` models a server that advertises the full size but refuses to serve beyond the
        // halfway mark -- whether the range starts there or merely reaches into it, so that the
        // test does not depend on how many segments pre-splitting happened to create.
        if (b.short && chunky && (first >= total / 2 || last >= total / 2)) || first >= total {
            return respond(&mut stream, 416, &[("Content-Range", format!("bytes */{total}"))], b"", None);
        }
        let last = last.min(total - 1);
        let body = &data[first as usize..=last as usize];
        let delay = match b.slow_from_start {
            Some((offset, d)) if first == offset => Some(d),
            _ => b.chunk_delay,
        };
        let hdrs = [
            ("Content-Range", format!("bytes {first}-{last}/{total}")),
            ("Content-Length", body.len().to_string()),
            ("Content-Type", "application/octet-stream".to_string()),
        ];

        if chunky && b.close_early.swap(false, Ordering::Relaxed) {
            // Head, then half the body, then hang up: the engine must notice and retry the segment.
            let head = format!(
                "HTTP/1.1 206 Partial Content\r\n{}\r\n",
                hdrs.iter().map(|(k, v)| format!("{k}: {v}\r\n")).collect::<String>()
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&body[..body.len() / 2]);
            let _ = stream.flush();
            return;
        }
        respond_ka(&mut stream, 206, &hdrs, body, delay, keep);
        if !keep {
            return;
        }
    }
}

/// A response that ends the connection, as every irregular answer here does.
fn respond(stream: &mut TcpStream, code: u16, headers: &[(&str, String)], body: &[u8], chunk_delay: Option<Duration>) {
    respond_ka(stream, code, headers, body, chunk_delay, false);
}

fn respond_ka(
    stream: &mut TcpStream,
    code: u16,
    headers: &[(&str, String)],
    body: &[u8],
    chunk_delay: Option<Duration>,
    keep_alive: bool,
) {
    let reason = match code {
        200 => "OK",
        206 => "Partial Content",
        302 => "Found",
        401 => "Unauthorized",
        404 => "Not Found",
        416 => "Range Not Satisfiable",
        429 => "Too Many Requests",
        _ => "Status",
    };
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let mut head = format!("HTTP/1.1 {code} {reason}\r\nConnection: {conn}\r\n");
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    match chunk_delay {
        None => {
            let _ = stream.write_all(body);
        }
        Some(delay) => {
            for chunk in body.chunks(64 * 1024) {
                if stream.write_all(chunk).is_err() {
                    return;
                }
                std::thread::sleep(delay);
            }
        }
    }
    let _ = stream.flush();
}

fn parse_range(value: &str) -> Option<(u64, u64)> {
    let rest = value.strip_prefix("bytes=")?;
    let (a, b) = rest.split_once('-')?;
    let a: u64 = a.trim().parse().ok()?;
    let b: u64 = if b.trim().is_empty() { u64::MAX } else { b.trim().parse().ok()? };
    Some((a, b))
}

fn temp_out(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dlx-it-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir.join("out.bin")
}

fn options(url: String, out: PathBuf, connections: usize) -> Options {
    Options {
        url,
        output: Some(out),
        connections,
        max_connections: connections,
        adaptive: false,
        hedges: 0,
        ..Options::default()
    }
}

async fn run(opts: Options) -> (Result<(dlx_core::Report, State), String>, PathBuf) {
    let out = opts.output.clone().unwrap();
    let dl = start(opts);
    let res = dl.task.await.expect("engine task");
    (res.map_err(|e| e.to_string()), out)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ranged_download_matches_source() {
    let data = payload(3 << 20);
    let server = serve(data.clone(), Behaviour::default());
    let out = temp_out("ranged");
    let (res, out) = run(options(server.url("/file"), out.clone(), 4)).await;
    let (report, state) = res.expect("download");
    assert_eq!(state, State::Completed);
    assert_eq!(report.bytes, data.len() as u64);
    assert_eq!(std::fs::read(&out).expect("read"), data);
    assert!(!dlx_core::part_path(&out).exists(), "part file must be renamed");
    assert!(!out.with_file_name("out.bin.dlx.json").exists(), "sidecar must be removed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_connection_still_works() {
    let data = payload(512 << 10);
    let server = serve(data.clone(), Behaviour::default());
    let out = temp_out("single");
    let (res, out) = run(options(server.url("/file"), out.clone(), 1)).await;
    assert_eq!(res.expect("download").1, State::Completed);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_without_range_support() {
    let data = payload(400 << 10);
    let server = serve(data.clone(), Behaviour { ignore_range: true, ..Default::default() });
    let out = temp_out("norange");
    let (res, out) = run(options(server.url("/file"), out.clone(), 4)).await;
    let (report, state) = res.expect("download");
    assert_eq!(state, State::Completed);
    assert_eq!(report.bytes, data.len() as u64);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retries_after_rate_limit() {
    let data = payload(1 << 20);
    let server = serve(
        data.clone(),
        Behaviour { rate_limit: AtomicUsize::new(2), ..Default::default() },
    );
    let out = temp_out("ratelimit");
    let (res, out) = run(options(server.url("/file"), out.clone(), 3)).await;
    let (report, state) = res.expect("download");
    assert_eq!(state, State::Completed);
    assert!(report.retries >= 1, "the 429 must have been retried");
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn early_close_is_retried() {
    let data = payload(2 << 20);
    let server = serve(
        data.clone(),
        Behaviour { close_early: AtomicBool::new(true), ..Default::default() },
    );
    let out = temp_out("closeearly");
    let (res, out) = run(options(server.url("/file"), out.clone(), 2)).await;
    let (report, state) = res.expect("download");
    assert_eq!(state, State::Completed);
    assert!(report.retries >= 1, "a dropped connection must be retried");
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redirect_is_followed() {
    let data = payload(256 << 10);
    let server = serve(data.clone(), Behaviour::default());
    let out = temp_out("redirect");
    let (res, out) = run(options(server.url("/redir"), out.clone(), 2)).await;
    assert_eq!(res.expect("download").1, State::Completed);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auth_header_is_forwarded() {
    let data = payload(300 << 10);
    let server = serve(
        data.clone(),
        Behaviour { auth: Some("Bearer s3cret".into()), ..Default::default() },
    );
    let out = temp_out("auth");

    let mut unauthorised = options(server.url("/file"), out.clone(), 2);
    let (res, _) = run(unauthorised.clone()).await;
    assert!(res.is_err(), "without the header the server answers 401");

    unauthorised.headers = vec![("Authorization".into(), "Bearer s3cret".into())];
    let (res, out) = run(unauthorised).await;
    assert_eq!(res.expect("authorised download").1, State::Completed);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pinned_address_path_works() {
    // --fan-out connects to an address directly; with one address it must still work.
    let data = payload(600 << 10);
    let server = serve(data.clone(), Behaviour::default());
    let out = temp_out("fanout");
    let mut opts = options(server.url("/file"), out.clone(), 3);
    opts.fan_out = true;
    let (res, out) = run(opts).await;
    assert_eq!(res.expect("fan-out download").1, State::Completed);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuses_to_clobber_and_force_wins() {
    let data = payload(64 << 10);
    let server = serve(data.clone(), Behaviour::default());
    let out = temp_out("clobber");
    std::fs::write(&out, b"do not lose me").unwrap();

    let (res, _) = run(options(server.url("/file"), out.clone(), 1)).await;
    let err = res.expect_err("must refuse");
    assert!(err.contains("already exists"), "unexpected error: {err}");
    assert_eq!(std::fs::read(&out).unwrap(), b"do not lose me");

    let mut forced = options(server.url("/file"), out.clone(), 2);
    forced.force = true;
    let (res, out) = run(forced).await;
    assert_eq!(res.expect("forced download").1, State::Completed);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_then_resume() {
    let data = payload(2 << 20);
    let server = serve(
        data.clone(),
        Behaviour { chunk_delay: Some(Duration::from_millis(15)), ..Default::default() },
    );
    let out = temp_out("resume");

    let dl = start(options(server.url("/file"), out.clone(), 2));
    let handle = dl.handle.clone();
    let mut rx = dl.progress.clone();
    // Pause once something is on disk, so the resume has real spans to work with.
    let pauser = tokio::spawn(async move {
        while rx.changed().await.is_ok() {
            if rx.borrow().written > 200 * 1024 {
                handle.pause();
                return;
            }
        }
    });
    let (report, state) = dl.task.await.expect("pause").expect("pause is not an error");
    pauser.abort();
    assert_eq!(state, State::Paused, "expected a pause");
    assert!(report.bytes > 0, "something must have been saved");
    assert!(out.with_file_name("out.bin.dlx.json").exists(), "sidecar must exist");

    // Same command again: it must pick up where it stopped.
    let (res, out) = run(options(server.url("/file"), out.clone(), 2)).await;
    let (report, state) = res.expect("resume");
    assert_eq!(state, State::Completed);
    assert!(report.resumed_from > 0, "resume must reuse bytes from the first run");
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hedges_a_lone_slow_segment() {
    // 32 MiB, pre-split into 8 spans of 4 MiB (4 per connection). The span at 4 MiB is served at
    // ~1 MB/s, so by the first epoch it is clearly the slow one, with megabytes still to go.
    let data = payload(32 << 20);
    let server = serve(
        data.clone(),
        Behaviour {
            slow_from_start: Some((4 << 20, Duration::from_millis(64))),
            ..Default::default()
        },
    );
    let out = temp_out("hedge");
    let mut opts = options(server.url("/file"), out.clone(), 2);
    opts.hedges = 1;
    opts.hedge_min_remaining = 512 << 10;
    opts.hedge_max_bytes = 512 << 10;

    let (res, out) = run(opts).await;
    let (report, state) = res.expect("download");
    assert_eq!(state, State::Completed);
    assert!(report.hedges >= 1, "a lone slow segment must be hedged, got {}", report.hedges);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transient_drop_is_retried_not_dropped() {
    let data = payload(1 << 20);
    let server = serve(
        data.clone(),
        Behaviour { drop_first: AtomicUsize::new(3), ..Default::default() },
    );
    let out = temp_out("dropfirst");
    let (res, out) = run(options(server.url("/file"), out.clone(), 3)).await;
    let (report, state) = res.expect("download");
    assert_eq!(state, State::Completed);
    assert!(report.retries >= 1);
    assert_eq!(std::fs::read(&out).expect("read"), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanent_404_fails_fast_instead_of_retrying() {
    let data = payload(1 << 20);
    let server = serve(data, Behaviour { gone: true, ..Default::default() });
    let out = temp_out("gone");
    let started = std::time::Instant::now();
    let (res, _) = run(options(server.url("/file"), out, 2)).await;
    let err = res.expect_err("404 on the segments must fail the download");
    assert!(err.contains("404"), "unexpected error: {err}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "a 404 must not be retried with backoff, took {:?}",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_resource_is_an_error() {
    let server = serve(payload(1024), Behaviour::default());
    let out = temp_out("missing");
    let (res, _) = run(options(server.url("/missing"), out, 1)).await;
    let err = res.expect_err("404 must fail the download");
    assert!(err.contains("404"), "unexpected error: {err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunked_responses_are_refused_instead_of_written_raw() {
    // No Content-Length and `Transfer-Encoding: chunked` means the body is framed with chunk
    // headers. Copying those bytes into the file would corrupt it *silently*, which is worse than
    // refusing the download, so this must be an error and not a "successful" file.
    let server = serve(payload(4096), Behaviour { chunked: true, ..Default::default() });
    let out = temp_out("chunked");
    let (res, _) = run(options(server.url("/file"), out, 1)).await;
    let err = res.expect_err("a chunked response must be refused");
    assert!(err.contains("chunked"), "unexpected error: {err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsatisfiable_range_fails_instead_of_spinning() {
    // The server advertises the full size but refuses to serve past the halfway mark, so any range
    // that reaches into the second half gets a 416. A 416 must not be treated as "this segment is
    // done": `remaining` stays > 0, the span is claimed again, and the download spins forever.
    let data = payload(4 << 20);
    let server = serve(data, Behaviour { short: true, ..Default::default() });
    let out = temp_out("short");
    let started = std::time::Instant::now();
    let (res, _) = run(options(server.url("/file"), out, 2)).await;
    let err = res.expect_err("an unsatisfiable range must fail the download");
    assert!(err.contains("416") || err.contains("range"), "unexpected error: {err}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "a 416 must not be retried forever, took {:?}",
        started.elapsed()
    );
}
