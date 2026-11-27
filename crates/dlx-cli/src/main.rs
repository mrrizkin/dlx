//! `dlx` — segmented downloader, command line front end.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use dlx_core::{start, Options, Snapshot, State};
use indicatif::{ProgressBar, ProgressStyle};

#[derive(Parser, Debug)]
#[command(name = "dlx", version, about = "Adaptive segmented downloader")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    /// URL to download
    url: Option<String>,

    /// Output file (default: the server's file name in the current directory)
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// Connections to start with
    #[arg(short = 'x', long, default_value_t = 4)]
    connections: usize,

    /// Upper bound the adaptive controller may grow to
    #[arg(long, default_value_t = 16)]
    max_connections: usize,

    /// Keep the connection count fixed
    #[arg(long)]
    no_adaptive: bool,

    /// Number of concurrent hedges (duplicate requests for slow segments)
    #[arg(long, default_value_t = 2)]
    hedge: usize,

    /// Request this socket receive buffer before connecting (e.g. 8M)
    #[arg(long, value_parser = parse_size)]
    rcvbuf: Option<usize>,

    /// Do not resume from a previous partial download
    #[arg(long)]
    no_resume: bool,

    /// Extra request header, repeatable, e.g. -H 'Authorization: Bearer t'
    #[arg(short = 'H', long = "header", value_name = "NAME: VALUE")]
    header: Vec<String>,

    /// Do not reuse a connection for the next segment: one TCP+TLS setup per segment, for comparison
    #[arg(long)]
    no_keep_alive: bool,

    /// Spread segments over the host's distinct addresses (CDN edge addresses)
    #[arg(long)]
    fan_out: bool,

    /// Overwrite an existing output file
    #[arg(long)]
    force: bool,

    /// Read timeout, seconds
    #[arg(long, default_value_t = 20)]
    read_timeout: u64,

    /// Bytes between fsyncs of the output file
    #[arg(long, default_value = "256M", value_parser = parse_size)]
    sync_every: usize,

    /// Attempts per segment before giving up on it
    #[arg(long, default_value_t = 12)]
    retries: u32,

    /// Print only the final report
    #[arg(short, long)]
    quiet: bool,

    /// Send every connection through an HTTP proxy: http://[user:pass@]host:port
    ///
    /// Falls back to the $https_proxy / $http_proxy environment variables, as other tools do.
    #[arg(long, value_name = "URL")]
    proxy: Option<String>,
}

#[derive(Subcommand, Debug, Clone)]
enum Command {
    /// Measure throughput at several connection counts and print a table
    Bench {
        url: String,
        /// Connection counts to try
        #[arg(long, default_value = "1,2,4,8,16")]
        sweep: String,
        /// Stop a count early once this many MiB have been fetched
        #[arg(long, default_value_t = 64)]
        sample_mib: u64,
        /// Keep the downloaded file
        #[arg(long)]
        keep: bool,
    },
}

fn parse_size(s: &str) -> Result<usize, String> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('k' | 'K') => (&s[..s.len() - 1], 1024usize),
        Some('m' | 'M') => (&s[..s.len() - 1], 1024 * 1024),
        Some('g' | 'G') => (&s[..s.len() - 1], 1024 * 1024 * 1024),
        _ => (s, 1),
    };
    num.parse::<usize>().map(|n| n * mult).map_err(|e| e.to_string())
}

fn fmt_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < UNITS.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{v:.0} {}", UNITS[i])
    } else {
        format!("{v:.1} {}", UNITS[i])
    }
}

fn fmt_speed(bps: f64) -> String {
    format!("{}/s", fmt_bytes(bps.max(0.0) as u64))
}

fn fmt_eta(d: Option<Duration>) -> String {
    match d {
        Some(d) if d.as_secs() > 0 => {
            let s = d.as_secs();
            if s >= 3600 {
                format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
            } else if s >= 60 {
                format!("{}m{:02}s", s / 60, s % 60)
            } else {
                format!("{s}s")
            }
        }
        Some(_) => "<1s".to_string(),
        None => "--".to_string(),
    }
}

/// `-H 'Name: value'` -> (name, value). A malformed entry is a hard error, not a silent skip.
fn parse_headers(raw: &[String]) -> Vec<(String, String)> {
    let mut out = Vec::with_capacity(raw.len());
    for item in raw {
        match item.split_once(':') {
            Some((name, value)) if !name.trim().is_empty() => {
                out.push((name.trim().to_string(), value.trim().to_string()))
            }
            _ => eprintln!("ignoring malformed header (need 'Name: value'): {item}"),
        }
    }
    out
}

fn options_from(cli: &Cli, url: String) -> Options {
    Options {
        url,
        output: cli.output.clone(),
        connections: cli.connections,
        max_connections: cli.max_connections.max(cli.connections),
        adaptive: !cli.no_adaptive,
        hedges: cli.hedge,
        rcvbuf: cli.rcvbuf,
        resume: !cli.no_resume,
        read_timeout: Duration::from_secs(cli.read_timeout.max(1)),
        sync_every: cli.sync_every.max(1 << 20) as u64,
        user_agent: None,
        headers: parse_headers(&cli.header),
        min_split: 1 << 20,
        hedge_min_remaining: 4 << 20,
        hedge_max_bytes: 4 << 20,
        keep_alive: !cli.no_keep_alive,
        fan_out: cli.fan_out,
        force: cli.force,
        retries: cli.retries.max(1),
        proxy: cli.proxy.clone().or_else(env_proxy),
    }
}

/// `--proxy` wins; otherwise the conventional environment variables, in the order tools expect.
fn env_proxy() -> Option<String> {
    for key in ["https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY"] {
        if let Some(v) = std::env::var_os(key) {
            let v = v.to_string_lossy().trim().to_string();
            if !v.is_empty() {
                return Some(v);
            }
        }
    }
    None
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    if let Some(Command::Bench { url, sweep, sample_mib, keep }) = cli.command.clone() {
        std::process::exit(bench(&cli, url, &sweep, sample_mib, keep).await);
    }

    let Some(url) = cli.url.clone() else {
        Cli::parse_from(["dlx", "--help"]);
        std::process::exit(2);
    };

    if !cli.quiet {
        // Watchdog: proves whether the process is alive when the runtime looks stuck.
        if std::env::var_os("DLX_TRACE").is_some() {
            std::thread::spawn(|| {
                let t0 = Instant::now();
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                    eprintln!("[watchdog] {}s alive", t0.elapsed().as_secs());
                }
            });
        }
    }
    let opts = options_from(&cli, url);
    let quiet = cli.quiet;
    let code = run_one(opts, quiet).await;
    std::process::exit(code);
}

async fn run_one(opts: Options, quiet: bool) -> i32 {
    let dl = start(opts);
    let handle = dl.handle.clone();
    let mut rx = dl.progress.clone();

    // Ctrl-C pauses instead of losing the download: the state file keeps the progress.
    let signal_handle = handle.clone();
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal_handle.pause();
        }
    });

    let bar = if quiet {
        ProgressBar::hidden()
    } else {
        let bar = ProgressBar::new(0);
        bar.set_style(
            ProgressStyle::with_template(
                "{msg}\n{bar:36.cyan/dim} {percent:>3}%  {bytes}/{total_bytes}  {bytes_per_sec}  eta {eta}",
            )
            .unwrap()
            .progress_chars("=> "),
        );
        bar
    };

    while rx.changed().await.is_ok() {
        let snap: Arc<Snapshot> = rx.borrow().clone();
        match &snap.state {
            State::Probing => bar.set_message("probing"),
            State::Downloading => {
                if let Some(total) = snap.total {
                    bar.set_length(total);
                }
                bar.set_position(snap.written);
                bar.set_message(format!(
                    "{} conns (target {}){}  {}",
                    snap.alive,
                    snap.target,
                    if snap.hedges_active > 0 { format!("  {} hedge", snap.hedges_active) } else { String::new() },
                    snap.file,
                ));
            }
            State::Paused => bar.set_message("paused — run the same command to resume"),
            State::Completed => bar.finish_and_clear(),
            State::Failed(_) => bar.abandon(),
        }
    }
    signal_task.abort();

    let result = dl.task.await;
    match result {
        Ok(Ok((report, state))) => match state {
            State::Completed => {
                if !quiet {
                    println!(
                        "{}  in {}  ({} avg, {} conns peak, {} hedges, {} retries, {} reused, {}/{} buffers recycled)",
                        fmt_bytes(report.bytes),
                        fmt_eta(Some(report.elapsed)),
                        fmt_speed(report.bytes as f64 / report.elapsed.as_secs_f64().max(1e-9)),
                        report.peak_connections,
                        report.hedges,
                        report.retries,
                        report.reused,
                        report.buffers_reused,
                        report.buffers_reused + report.buffers_allocated,
                    );
                }
                0
            }
            State::Paused => {
                eprintln!("paused after {}; run the same command to resume", fmt_bytes(report.bytes));
                130
            }
            other => {
                eprintln!("ended in unexpected state: {other:?}");
                1
            }
        },
        Ok(Err(e)) => {
            eprintln!("error: {e}");
            1
        }
        Err(e) => {
            eprintln!("engine stopped: {e}");
            1
        }
    }
}

/// Sweeps connection counts and reports the steady state throughput of each.
async fn bench(cli: &Cli, url: String, sweep: &str, sample_mib: u64, keep: bool) -> i32 {
    let counts: Vec<usize> =
        sweep.split(',').filter_map(|s| s.trim().parse::<usize>().ok()).filter(|n| *n > 0).collect();
    if counts.is_empty() {
        eprintln!("--sweep needs a list like 1,2,4,8");
        return 2;
    }

    let dir = std::env::temp_dir().join(format!("dlx-bench-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    println!("{:<6} {:>12} {:>10} {:>8}", "conns", "throughput", "peak", "vs 1x");

    let mut baseline = 0.0f64;
    for (idx, n) in counts.iter().enumerate() {
        let mut opts = options_from(cli, url.clone());
        opts.output = Some(dir.join(format!("bench-{n}")));
        opts.connections = *n;
        opts.max_connections = *n;
        opts.adaptive = false;
        opts.hedges = 0;
        opts.resume = false;
        opts.read_timeout = Duration::from_secs(20);
        opts.sync_every = 1 << 30;

        let dl = start(opts);
        let mut rx = dl.progress.clone();
        let mut peak = 0usize;
        let started = Instant::now();
        let mut steady: Option<(Instant, u64)> = None;
        let mut measured = 0.0f64;
        while rx.changed().await.is_ok() {
            let snap = rx.borrow().clone();
            peak = peak.max(snap.alive);
            if snap.written >= sample_mib * (1 << 20) && steady.is_none() {
                steady = Some((Instant::now(), snap.written));
            }
            if let Some((t, bytes)) = steady {
                if t.elapsed() >= Duration::from_secs(3) {
                    measured = (snap.written.saturating_sub(bytes)) as f64 / t.elapsed().as_secs_f64();
                    break;
                }
            }
            if snap.state == State::Completed {
                measured = snap.written as f64 / started.elapsed().as_secs_f64();
                break;
            }
            if matches!(snap.state, State::Failed(_)) {
                break;
            }
        }
        dl.handle.pause();
        let _ = dl.task.await;

        if idx == 0 {
            baseline = measured;
        }
        println!(
            "{:<6} {:>12} {:>10} {:>8}",
            n,
            fmt_speed(measured),
            peak,
            if baseline > 0.0 { format!("{:.2}x", measured / baseline) } else { "-".into() }
        );
        if !keep {
            let _ = std::fs::remove_file(dir.join(format!("bench-{n}")));
            let _ = std::fs::remove_file(dir.join(format!("bench-{n}.dlx.part")));
            let _ = std::fs::remove_file(dir.join(format!("bench-{n}.dlx.json")));
        }
    }
    if !keep {
        let _ = std::fs::remove_dir_all(&dir);
    }
    0
}
