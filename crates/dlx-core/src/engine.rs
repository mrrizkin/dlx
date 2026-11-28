//! The engine: one download, N adaptive connections, one writer, resumable.
//!
//! Shape of the thing:
//!
//! * a **segment table** is the only shared state that changes shape; it is behind one short lock,
//! * each **worker** claims one free segment, streams it with a single range request, and returns,
//! * a **supervisor** loop owns the clock: it spawns/retires workers (AIMD on measured throughput),
//!   splits the largest remaining segment, hedges slow ones, saves resume state and publishes
//!   snapshots for the UIs,
//! * a **writer** thread turns the connections' output into batched positional writes.
//!
//! Splitting is suffix-only (the tail half of the largest remaining span becomes a new segment),
//! which is what makes it safe to shrink a segment under a reader that is already streaming it: the
//! reader just stops earlier than its response would have ended.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::task::JoinSet;
use url::Url;

use crate::http::{Client, ClientConfig, Conn};
use crate::probe::Probe;
use crate::speed::{Rate, SpeedMeter};
use crate::state::{self, SavedState, Span};
use crate::writer::{self, BufPool, Writer};
use crate::{probe, Error, Result};

/// A segment shorter than this is not worth another connection's setup cost.
pub const MIN_SPLIT: u64 = 1 << 20;
/// Never hedge a segment with less than this left: it is about to finish anyway.
pub const HEDGE_MIN_REMAINING: u64 = 4 << 20;
/// How much of a slow segment's tail a hedge fetches.
pub const HEDGE_MAX_BYTES: u64 = 4 << 20;
/// Segments per connection created up front: a queue for each worker to work through.
pub const PRESPLIT: usize = 4;
/// Below this much left, split far finer than usual: the endgame is where a download loses its tail.
pub const ENDGAME_BYTES: u64 = 8 << 20;
/// The endgame floor. XDM needs a `TailRacer` under 256 KiB because 256 KiB is *their* minimum split;
/// we can simply split that small, so no duplicate request is needed.
pub const ENDGAME_MIN_SPLIT: u64 = 128 << 10;
/// Read buffer per connection.
pub const READ_BUF: usize = 256 * 1024;
/// Sentinel for "no hedge has this segment's tail": offsets are never this large.
const NO_HEDGE: u64 = u64::MAX;

const SNAPSHOT_EVERY: Duration = Duration::from_millis(200);
const EPOCH: Duration = Duration::from_secs(2);
const SAVE_EVERY: Duration = Duration::from_secs(5);
const RATE_WINDOW: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    Probing,
    Downloading,
    Paused,
    Completed,
    Failed(String),
}

impl State {
    pub fn is_running(&self) -> bool {
        matches!(self, State::Probing | State::Downloading)
    }
}

/// One segment as the UIs see it.
#[derive(Clone, Debug)]
pub struct SegView {
    pub id: u32,
    pub start: u64,
    pub end: u64,
    pub done: u64,
    pub rate: f64,
    pub hedged: bool,
    /// A connection is reading this span right now.
    pub busy: bool,
}

/// Everything a UI needs, published ~5x per second.
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub state: State,
    pub url: String,
    pub file: String,
    pub total: Option<u64>,
    pub written: u64,
    pub speed: f64,
    pub eta: Option<Duration>,
    pub active: usize,
    pub target: usize,
    pub alive: usize,
    pub hedges_active: usize,
    pub retries: u64,
    pub attempts: u64,
    pub segments: Vec<SegView>,
}

#[derive(Clone, Debug)]
pub struct Report {
    pub bytes: u64,
    pub elapsed: Duration,
    pub peak_connections: usize,
    pub hedges: u64,
    pub retries: u64,
    pub attempts: u64,
    /// Requests that reused a connection instead of paying for a new one.
    pub reused: u64,
    /// Chunk buffers taken from the recycler without allocating.
    pub buffers_reused: u64,
    /// Chunk buffers that had to be allocated (the pool was empty).
    pub buffers_allocated: u64,
    pub statuses: Vec<(u16, u64)>,
    pub resumed_from: u64,
}

#[derive(Clone, Debug)]
pub struct Options {
    pub url: String,
    /// Final output path. Defaults to the server's file name in the current directory.
    pub output: Option<std::path::PathBuf>,
    /// Connections to start with.
    pub connections: usize,
    /// Upper bound the adaptive controller may grow to.
    pub max_connections: usize,
    pub adaptive: bool,
    /// Maximum number of concurrent hedges.
    pub hedges: usize,
    /// `SO_RCVBUF` to request before connect.
    pub rcvbuf: Option<usize>,
    pub resume: bool,
    pub read_timeout: Duration,
    /// Bytes between fsyncs of the output file.
    pub sync_every: u64,
    pub user_agent: Option<String>,
    /// Extra request headers: `Authorization`, `Cookie`, `Referer`, ...
    pub headers: Vec<(String, String)>,
    /// Smallest span worth its own connection.
    pub min_split: u64,
    /// Never hedge a segment with less than this left.
    pub hedge_min_remaining: u64,
    /// How much of a slow segment's tail a hedge fetches.
    pub hedge_max_bytes: u64,
    /// Carry segments on a reused connection instead of one connection per request.
    pub keep_alive: bool,
    /// Spread segments over the distinct addresses the host resolves to (CDN edge addresses).
    pub fan_out: bool,
    /// Overwrite an existing output file instead of refusing.
    pub force: bool,
    /// Attempts per segment before it is given up on. Each retry backs off further.
    pub retries: u32,
    /// Proxy URL for every connection: `http://[user:pass@]host:port`.
    pub proxy: Option<String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            url: String::new(),
            output: None,
            connections: 4,
            max_connections: 16,
            adaptive: true,
            hedges: 2,
            rcvbuf: None,
            resume: true,
            read_timeout: Duration::from_secs(20),
            sync_every: 256 << 20,
            user_agent: None,
            headers: Vec::new(),
            min_split: MIN_SPLIT,
            hedge_min_remaining: HEDGE_MIN_REMAINING,
            hedge_max_bytes: HEDGE_MAX_BYTES,
            keep_alive: true,
            fan_out: false,
            force: false,
            retries: 12,
            proxy: None,
        }
    }
}

/// Control surface handed to the UIs.
#[derive(Clone)]
pub struct Handle {
    pub(crate) cancel: watch::Sender<bool>,
    /// Live adjustable, so a TUI can push the connection ceiling up or down mid-download.
    pub max_connections: Arc<AtomicUsize>,
    /// What the engine is aiming for right now; AIMD moves it, and so can a UI.
    pub target: Arc<AtomicUsize>,
    pub hedges: Arc<AtomicUsize>,
}

impl Handle {
    pub fn pause(&self) {
        let _ = self.cancel.send(true);
    }

    /// Moves the ceiling, and the target with it: pressing `+` in a UI should add connections now,
    /// not wait for AIMD to decide.
    pub fn set_max_connections(&self, n: usize) {
        let n = n.clamp(1, 256);
        self.max_connections.store(n, Ordering::Relaxed);
        self.target.store(n, Ordering::Relaxed);
    }

    pub fn set_hedges(&self, n: usize) {
        self.hedges.store(n.min(8), Ordering::Relaxed);
    }
}

struct Seg {
    id: u32,
    start: u64,
    /// Exclusive end. Shrinks when this segment's suffix is split off.
    end: AtomicU64,
    /// Contiguous bytes from `start` already handed to the writer.
    done: AtomicU64,
    /// `NO_HEDGE` until a hedge has the suffix `[offset, end)` on disk. An atomic, not a mutex: it
    /// is read once per 256 KiB chunk in the read loop, where a lock contended with the supervisor
    /// and the hedger would cost more than the chunk itself.
    hedge_start: AtomicU64,
    busy: AtomicBool,
    finished: AtomicBool,
    hedged: AtomicBool,
    rate: Rate,
    retries: AtomicU32,
    /// Milliseconds since the download started before which this segment must not be re-claimed.
    ready_at: AtomicU64,
}

impl Seg {
    fn new(id: u32, start: u64, end: u64) -> Self {
        Self {
            id,
            start,
            end: AtomicU64::new(end),
            done: AtomicU64::new(0),
            hedge_start: AtomicU64::new(NO_HEDGE),
            busy: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            hedged: AtomicBool::new(false),
            rate: Rate::new(),
            retries: AtomicU32::new(0),
            ready_at: AtomicU64::new(0),
        }
    }

    fn end(&self) -> u64 {
        self.end.load(Ordering::Relaxed)
    }

    fn hedge_start(&self) -> Option<u64> {
        match self.hedge_start.load(Ordering::Relaxed) {
            NO_HEDGE => None,
            offset => Some(offset),
        }
    }

    fn set_hedge_start(&self, offset: u64) {
        self.hedge_start.store(offset, Ordering::Relaxed);
    }

    /// Where this segment currently has to be read up to (a finished hedge shortens it).
    fn eff_end(&self) -> u64 {
        self.hedge_start().unwrap_or_else(|| self.end())
    }

    fn done(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }

    fn frontier(&self) -> u64 {
        // A hedge can write past this reader's position, and a split can pull `end` back under it:
        // bytes beyond the span were not this segment's work, so never report them as progress.
        (self.start + self.done()).min(self.end())
    }

    fn remaining(&self) -> u64 {
        self.eff_end().saturating_sub(self.frontier())
    }

    fn rate(&self) -> f64 {
        self.rate.get()
    }
}

#[derive(Default)]
struct Stats {
    attempts: AtomicU64,
    retries: AtomicU64,
    hedges: AtomicU64,
    statuses: Mutex<std::collections::HashMap<u16, u64>>,
    last_error: Mutex<Option<String>>,
}

impl Stats {
    fn note_status(&self, code: u16) {
        *self.statuses.lock().unwrap().entry(code).or_insert(0) += 1;
    }

    fn note_error(&self, err: String) {
        *self.last_error.lock().unwrap() = Some(err);
    }

    fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }

    fn statuses(&self) -> Vec<(u16, u64)> {
        let mut v: Vec<(u16, u64)> = self.statuses.lock().unwrap().iter().map(|(k, v)| (*k, *v)).collect();
        v.sort();
        v
    }
}

pub(crate) struct Shared {
    segs: Mutex<Vec<Arc<Seg>>>,
    total: Option<u64>,
    resumable: bool,
    target: Arc<AtomicUsize>,
    alive: AtomicUsize,
    active: AtomicUsize,
    hedges_active: AtomicUsize,
    fetched: AtomicU64,
    meter: Mutex<SpeedMeter>,
    last_speed: AtomicU64,
    stats: Stats,
    next_id: AtomicU32,
    /// Distinct addresses for fan-out, empty when disabled or unresolvable.
    addrs: Vec<std::net::IpAddr>,
    /// Best per-segment rate ever observed (f64 bits): the yardstick a slow segment is compared with.
    best_rate: AtomicU64,
    /// Set when the server answered 429/503: AIMD must not grow this epoch, it must back off.
    throttled: AtomicBool,
    throttle_until: Mutex<Option<Instant>>,
    cancel: watch::Receiver<bool>,
    start: Instant,
    min_split: u64,
    hedge_min_remaining: u64,
    hedge_max_bytes: u64,
    max_connections: Arc<AtomicUsize>,
    max_hedges: Arc<AtomicUsize>,
    /// Attempts a single segment gets before it is declared failed.
    max_retries: u32,
}

impl Shared {
    fn cancelled(&self) -> bool {
        *self.cancel.borrow()
    }

    fn all_finished(&self) -> bool {
        if !self.resumable {
            return self.segs.lock().unwrap().iter().all(|s| s.finished.load(Ordering::Relaxed));
        }
        self.segs.lock().unwrap().iter().all(|s| s.remaining() == 0 || s.finished.load(Ordering::Relaxed))
    }

    /// Remembers the best rate seen, so a slow segment can be judged without needing a live peer.
    fn note_rate(&self, rate: f64) {
        if rate <= 0.0 {
            return;
        }
        let bits = rate.to_bits();
        let mut current = self.best_rate.load(Ordering::Relaxed);
        while rate > f64::from_bits(current) {
            match self.best_rate.compare_exchange_weak(current, bits, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    fn now_ms(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }

    fn remaining_total(&self) -> u64 {
        self.segs.lock().unwrap().iter().map(|s| s.remaining()).sum()
    }

    /// Failed spans first (XDM does the same: `retryFailedChunk` runs before any new split), then the
    /// largest remaining span. Spans in their backoff window are skipped, not blocked on.
    fn claim(&self) -> Option<Arc<Seg>> {
        let now = self.now_ms();
        let segs = self.segs.lock().unwrap();
        let best = segs
            .iter()
            .filter(|s| !s.busy.load(Ordering::Relaxed) && !s.finished.load(Ordering::Relaxed))
            .filter(|s| s.remaining() > 0 && s.ready_at.load(Ordering::Relaxed) <= now)
            .max_by_key(|s| (s.retries.load(Ordering::Relaxed) > 0, s.remaining()))?;
        best.busy.store(true, Ordering::Relaxed);
        Some(best.clone())
    }

    /// Bytes on disk, derived from the same span list the resume state is written from.
    ///
    /// Deriving it instead of summing per-segment counters is deliberate: counters can count a byte
    /// twice (a hedge racing a split, a reader writing into a tail region before the hedge landed)
    /// and the sum then exceeds the file size, which once made a report look larger than the file.
    /// Spans cannot: `gaps` over merged spans yields exactly what is missing.
    fn covered(&self) -> u64 {
        let mut spans = self.spans();
        spans.sort_by_key(|s| s.start);
        match self.total {
            Some(total) => {
                let missing: u64 = gaps(&spans, total).iter().map(|(a, b)| b - a).sum();
                total.saturating_sub(missing)
            }
            None => spans.iter().map(|s| s.end.saturating_sub(s.start)).sum(),
        }
    }

    fn spans(&self) -> Vec<Span> {
        let mut spans = Vec::new();
        for seg in self.segs.lock().unwrap().iter() {
            let frontier = seg.frontier();
            if frontier > seg.start {
                spans.push(Span { start: seg.start, end: frontier });
            }
            if let Some(h) = seg.hedge_start() {
                spans.push(Span { start: h, end: seg.end() });
            }
        }
        spans
    }

    fn add_seg(&self, start: u64, end: u64) -> Arc<Seg> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let seg = Arc::new(Seg::new(id, start, end));
        self.segs.lock().unwrap().push(seg.clone());
        seg
    }
}

/// Splits the largest remaining suffix off. Returns true when the table grew.
fn split_largest(sh: &Shared) -> bool {
    if !sh.resumable || sh.total.is_none() {
        return false;
    }
    let floor = effective_min_split(sh.min_split, sh.remaining_total());
    let segs = sh.segs.lock().unwrap();
    let victim = segs
        .iter()
        .filter(|s| !s.hedged.load(Ordering::Relaxed) && s.hedge_start().is_none())
        .filter(|s| s.remaining() >= floor * 2)
        .max_by_key(|s| s.remaining());
    let Some(victim) = victim else { return false };

    let rem = victim.remaining();
    let new_start = victim.frontier() + rem / 2;
    let old_end = victim.end();
    if new_start <= victim.frontier() || new_start >= old_end {
        return false;
    }
    victim.end.store(new_start, Ordering::Relaxed);
    drop(segs);
    sh.add_seg(new_start, old_end);
    true
}

/// Supervisor loop. Returns when done, paused or failed.
/// Engine-level tracing, off unless `DLX_TRACE` is set.
macro_rules! trace {
    ($($t:tt)*) => {
        if crate::trace_enabled() {
            eprintln!("[dlx] {}", format!($($t)*));
        }
    };
}

pub async fn run(
    opts: Options,
    progress: watch::Sender<Arc<Snapshot>>,
    handle: Handle,
) -> Result<(Report, State)> {
    let started = Instant::now();
    let mut cfg = ClientConfig::default();
    cfg.read_timeout = opts.read_timeout;
    cfg.rcvbuf = opts.rcvbuf;
    if let Some(ua) = &opts.user_agent {
        cfg.user_agent = ua.clone();
    }
    cfg.extra_headers = opts.headers.clone();
    cfg.keep_alive = opts.keep_alive;
    cfg.proxy = match &opts.proxy {
        Some(url) => Some(crate::http::Proxy::parse(url)?),
        None => None,
    };
    let client = Arc::new(Client::new(cfg)?);

    emit(&progress, Snapshot {
        state: State::Probing,
        url: opts.url.clone(),
        file: String::new(),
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
    });

    trace!("probing {}", opts.url);
    let probe = probe::probe(&client, &opts.url).await?;
    trace!("probe done: size={:?} ranges={} type={:?}", probe.size, probe.resumable, probe.content_type);
    let output = match opts.output.clone() {
        Some(p) => p,
        None => std::env::current_dir()?.join(probe::sanitize_file_name(&probe.file_name)),
    };

    // Odd sizes: without range support there is exactly one stream, and no adaptive anything.
    let resumable = probe.resumable && probe.size.is_some();
    let total = probe.size;
    let start_conns = if resumable { opts.connections.clamp(1, 256) } else { 1 };
    let cancel = handle.cancel.subscribe();

    // Resume: the sidecar only ever describes bytes that were fsynced.
    let mut resumed_from = 0u64;
    #[allow(unused_assignments)]
    let mut segs: Vec<(u64, u64)> = Vec::new();
    let resumed = if opts.resume { try_resume(&output, &probe, resumable) } else { None };
    // Overwrite protection: only a genuine resume may touch a file that already has its final name.
    if resumed.is_none() && !opts.force && output.exists() {
        return Err(Error::Protocol(format!("{} already exists (pass --force)", output.display())));
    }
    match (&resumed, total) {
        (Some(saved), Some(size)) => {
            resumed_from = saved.covered();
            segs = gaps(&saved.spans, size);
            if segs.is_empty() {
                // Everything is already on disk.
                finish_file(&output)?;
                let report = Report {
                    bytes: resumed_from,
                    elapsed: started.elapsed(),
                    peak_connections: 0,
                    hedges: 0,
                    retries: 0,
                    attempts: 0,
                    reused: 0,
                    buffers_reused: 0,
                    buffers_allocated: 0,
                    statuses: Vec::new(),
                    resumed_from,
                };
                emit_done(&progress, &output, size, resumed_from, &report);
                return Ok((report, State::Completed));
            }
        }
        _ => match total {
            Some(size) => segs = vec![(0, size)],
            None => segs = vec![(0, u64::MAX)],
        },
    }
    // Split up front: waiting for the first epochs would leave most connections idle.
    //
    // More segments than connections on purpose. These are a queue, not more parallelism: a worker
    // that finishes one takes the next, and with keep-alive it does so on the connection it already
    // has. XDM starts exactly `maxChunk` chunks and lets the rest wait; queuing a few per connection
    // is what turns one TCP+TLS setup into four segments' worth of work.
    if resumable {
        if let Some(size) = total {
            let usable = (size / MIN_SPLIT).max(1) as usize;
            let parts = (start_conns * PRESPLIT).min(usable).max(1);
            let mut next = Vec::with_capacity(parts);
            for (a, b) in segs {
                let n = parts.min(((b - a) / MIN_SPLIT).max(1) as usize);
                for i in 0..n {
                    let sa = a + (b - a) * i as u64 / n as u64;
                    let sb = a + (b - a) * (i as u64 + 1) / n as u64;
                    next.push((sa, sb));
                }
            }
            segs = next;
        }
    }

    let part = part_path(&output);
    let size_hint = if resumable { total } else { None };
    if !resumable {
        // Nothing is resumable: start from a clean part file so an old one cannot mix in.
        let _ = std::fs::remove_file(&part);
    }
    // One pool for every connection and the writer thread: a chunk's buffer comes back instead of
    // being allocated and freed again. Sized so the queue plus the workers can all hold one.
    const QUEUE_LEN: usize = 64;
    let pool = Arc::new(BufPool::new(READ_BUF, QUEUE_LEN + 64));
    let writer = Arc::new(Writer::spawn(&part, size_hint, QUEUE_LEN, opts.sync_every, pool.clone())?);
    if resumed_from > 0 {
        writer.written.store(resumed_from, Ordering::Relaxed);
        writer.queued.store(resumed_from, Ordering::Relaxed);
        writer.synced.store(resumed_from, Ordering::Relaxed);
    }

    // Only reachable addresses are worth pinning segments to.
    // Fan-out pins segments to the host's distinct addresses; through a proxy every connection goes
    // to the proxy anyway, so the pins would only misdirect them.
    let fan_out_addrs = if opts.fan_out && opts.proxy.is_none() {
        let host = probe.url.host_str().unwrap_or_default().to_string();
        let port = probe.url.port_or_known_default().unwrap_or(443);
        let addrs = client.reachable(&host, port, Duration::from_secs(2)).await;
        if addrs.len() > 1 {
            trace!("fan-out over {} addresses", addrs.len());
        } else {
            trace!("fan-out useless: {} reachable address(es)", addrs.len());
        }
        if addrs.len() > 1 { addrs } else { Vec::new() }
    } else {
        Vec::new()
    };

    handle.target.store(start_conns, Ordering::Relaxed);
    let sh = Arc::new(Shared {
        segs: Mutex::new(Vec::new()),
        total,
        resumable,
        target: handle.target.clone(),
        alive: AtomicUsize::new(0),
        active: AtomicUsize::new(0),
        hedges_active: AtomicUsize::new(0),
        fetched: AtomicU64::new(0),
        meter: Mutex::new(SpeedMeter::new(Duration::from_secs(2))),
        last_speed: AtomicU64::new(0),
        stats: Stats::default(),
        next_id: AtomicU32::new(0),
        addrs: fan_out_addrs,
        best_rate: AtomicU64::new(0),
        throttled: AtomicBool::new(false),
        throttle_until: Mutex::new(None),
        cancel: cancel.clone(),
        start: started,
        min_split: opts.min_split.max(1),
        hedge_min_remaining: opts.hedge_min_remaining,
        hedge_max_bytes: opts.hedge_max_bytes.max(1),
        max_connections: handle.max_connections.clone(),
        max_hedges: handle.hedges.clone(),
        max_retries: opts.retries.max(1),
    });
    for (start, end) in segs {
        sh.add_seg(start, end);
    }

    let url = probe.url.clone();
    let mut workers: JoinSet<()> = JoinSet::new();
    let mut hedge_set: JoinSet<()> = JoinSet::new();

    trace!("writer ready, {} segments, target {}", sh.segs.lock().unwrap().len(), start_conns);
    let mut snap = tokio::time::interval(SNAPSHOT_EVERY);
    snap.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut epoch = tokio::time::interval(EPOCH);
    epoch.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut save = writer::every(SAVE_EVERY);
    let mut cancel_rx = cancel;

    let mut last_speed = 0.0;
    let mut aimd_state = Aimd::default();
    // A ceiling below the start count would strand workers: keep the target inside it.
    sh.target.fetch_min(sh.max_connections.load(Ordering::Relaxed).max(1), Ordering::Relaxed);
    let mut peak = 0usize;
    let mut paused = false;
    let mut failure: Option<String> = None;

    loop {
                // Keep the worker population at the target.
        let target = sh.target.load(Ordering::Relaxed).max(1);
        while sh.alive.load(Ordering::Relaxed) < target && !sh.cancelled() {
            spawn_worker(&mut workers, &sh, &client, &writer, &url);
        }

        tokio::select! {
            _ = snap.tick() => {
                let health = writer.error();
                if let Some(e) = &health {
                    failure = Some(format!("disk: {e}"));
                }
                publish(&progress, &sh, &writer, &output, start_conns).await;
                if health.is_some() {
                    break;
                }
            }
            _ = epoch.tick() => {
                let fetched = sh.fetched.load(Ordering::Relaxed);
                let speed = {
                    let mut meter = sh.meter.lock().unwrap();
                    meter.push(Instant::now(), fetched);
                    meter.speed()
                };
                if sh.resumable && opts.adaptive && !sh.cancelled() {
                    aimd(&sh, speed, last_speed, &mut aimd_state, opts.max_connections);
                }
                last_speed = speed;
                let alive = sh.alive.load(Ordering::Relaxed);
                peak = peak.max(alive);
                // Grow the table when there is a connection to spare, then hedge what is slow.
                let target = sh.target.load(Ordering::Relaxed);
                let mut guard = 0;
                while open_segments(&sh) < target && guard < 32 {
                    if !split_largest(&sh) {
                        break;
                    }
                    guard += 1;
                }
                if opts.hedges > 0 && sh.max_hedges.load(Ordering::Relaxed) > 0 {
                    hedge_slow(&sh, &client, &writer, &url, &mut hedge_set).await;
                }
            }
            _ = save.tick() => {
                if sh.resumable {
                    let _ = save_state(&sh, &writer, &output).await;
                }
            }
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    paused = true;
                }
            }
            joined = workers.join_next(), if !workers.is_empty() => {
                if let Some(Err(e)) = joined {
                    sh.stats.note_error(format!("worker: {e}"));
                }
            }
            joined = hedge_set.join_next(), if !hedge_set.is_empty() => {
                let _ = joined;
            }
        }

                if failure.is_none() && !paused {
            if let Some(e) = sh.stats.last_error() {
                // A worker stopped with a hard error; only fatal once nothing is left to try.
                if sh.all_finished() && sh.covered() < total.unwrap_or(u64::MAX) {
                    failure = Some(e);
                }
            }
        }

        if failure.is_some() || paused || sh.all_finished() {
            break;
        }
    }

    // Wind down: stop workers, flush everything, then write the final state. Workers notice the
    // cancel between reads, so this normally takes milliseconds; the timeout is the safety net.
    let _ = handle.cancel.send(true);
    if tokio::time::timeout(Duration::from_secs(3), workers.shutdown()).await.is_err() {
        workers.abort_all();
    }
    hedge_set.abort_all();

    let mut report = Report {
        bytes: sh.covered(),
        elapsed: started.elapsed(),
        peak_connections: peak.max(sh.alive.load(Ordering::Relaxed)),
        hedges: sh.stats.hedges.load(Ordering::Relaxed),
        retries: sh.stats.retries.load(Ordering::Relaxed),
        attempts: sh.stats.attempts.load(Ordering::Relaxed),
        reused: client.reused(),
        buffers_reused: pool.stats().0,
        buffers_allocated: pool.stats().1,
        statuses: {
            sh.stats.statuses()
        },
        resumed_from,
    };

    if let Some(err) = failure {
        let _ = writer.sync().await;
        if sh.resumable {
            let _ = save_state(&sh, &writer, &output).await;
        }
        let _ = writer.close().await;
        emit(&progress, Snapshot {
            state: State::Failed(err.clone()),
            url: opts.url.clone(),
            file: output.display().to_string(),
            total,
            written: sh.covered(),
            speed: 0.0,
            eta: None,
            active: 0,
            target: sh.target.load(Ordering::Relaxed),
            alive: 0,
            hedges_active: 0,
            retries: report.retries,
            attempts: report.attempts,
            segments: seg_views(&sh),
        });
        return Err(Error::Protocol(err));
    }

    if paused {
        let _ = writer.sync().await;
        if sh.resumable {
            let _ = save_state(&sh, &writer, &output).await;
        }
        // What is on disk, not what was written: a hedge may have written some bytes twice.
        let written = sh.covered();
        let _ = writer.close().await;
        report.bytes = written;
        emit(&progress, Snapshot {
            state: State::Paused,
            url: opts.url.clone(),
            file: output.display().to_string(),
            total,
            written,
            speed: 0.0,
            eta: None,
            active: 0,
            target: sh.target.load(Ordering::Relaxed),
            alive: 0,
            hedges_active: 0,
            retries: report.retries,
            attempts: report.attempts,
            segments: seg_views(&sh),
        });
        return Ok((report, State::Paused));
    }

    // Done: everything on disk, synced, then one atomic rename.
    writer.sync().await?;
    let written = sh.covered();
    writer.close().await?;
    if let Some(size) = total {
        let actual = std::fs::metadata(&part)?.len();
        if actual < size {
            return Err(Error::Protocol(format!("file is {actual} bytes, expected {size}")));
        }
    }
    finish_part(&output)?;
    state::remove(&output);
    report.bytes = written;
    emit_done(&progress, &output, total.unwrap_or(written), written, &report);
    Ok((report, State::Completed))
}

fn spawn_worker(
    set: &mut JoinSet<()>,
    sh: &Arc<Shared>,
    client: &Arc<Client>,
    writer: &Arc<Writer>,
    url: &Url,
) {
    sh.alive.fetch_add(1, Ordering::Relaxed);
    let sh = sh.clone();
    let client = client.clone();
    let writer = writer.clone();
    let url = url.clone();
    set.spawn(async move { worker(sh, client, writer, url).await });
}

async fn worker(sh: Arc<Shared>, client: Arc<Client>, writer: Arc<Writer>, url: Url) {
    // One connection per worker, carried across claims: a finished chunk hands its connection to the
    // next one instead of paying for a fresh TCP+TLS setup (XDM's "full reuse of finished connections").
    let mut conn: Option<Conn> = None;
    loop {
        if sh.cancelled() {
            break;
        }
        // Retire when AIMD has decided there are too many of us.
        if sh.alive.load(Ordering::Relaxed) > sh.target.load(Ordering::Relaxed).max(1) {
            break;
        }
        let Some(seg) = sh.claim() else {
            if sh.all_finished() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
            continue;
        };

        sh.active.fetch_add(1, Ordering::Relaxed);
        let before = seg.done();
        let claimed_at = Instant::now();
        let outcome = stream_segment(&sh, &client, &writer, &seg, &url, &mut conn).await;
        sh.active.fetch_sub(1, Ordering::Relaxed);
        // A short-lived segment may never reach the EWMA's sampling window, and then it would look
        // infinitely slow to the hedger. Feed it the average it actually achieved instead.
        {
            let elapsed = claimed_at.elapsed().as_secs_f64();
            let moved = seg.done().saturating_sub(before) as f64;
            if elapsed > 0.002 && moved > 0.0 {
                let sample = moved / elapsed;
                seg.rate.note(sample);
                sh.note_rate(sample);
            }
        }
        seg.busy.store(false, Ordering::Relaxed);

        match outcome {
            Outcome::Done => {
                if seg.remaining() == 0 {
                    seg.finished.store(true, Ordering::Relaxed);
                }
                // The last measured rate is kept: a lone slow segment is hedged by comparing it with
                // what the other segments achieved, finished or not.
            }
            Outcome::Retry { why, after } => {
                let n = seg.retries.fetch_add(1, Ordering::Relaxed) + 1;
                sh.stats.retries.fetch_add(1, Ordering::Relaxed);
                // A temporary failure parks the span in a backoff window instead of retiring it: the
                // bytes are still needed, and `split_largest` keeps the rest of the file moving.
                if n > sh.max_retries {
                    sh.stats.note_error(why);
                    seg.finished.store(true, Ordering::Relaxed);
                    continue;
                }
                // Jittered exponential backoff; `Retry-After` wins when the server sent one. The
                // *span* is parked, not the worker: `claim` skips it until `ready_at`, and this
                // worker picks up the next segment in the meantime. Sleeping here would leave a
                // connection's slot idle for up to 15 s while other segments went unclaimed.
                let step = (n - 1).min(6);
                let backoff = Duration::from_millis(400 * (1 << step) + (n as u64 * 137 % 300));
                let wait = after.map(|d| d.max(backoff)).unwrap_or(backoff).min(Duration::from_secs(15));
                seg.ready_at.store(sh.now_ms() + wait.as_millis() as u64, Ordering::Relaxed);
            }
            Outcome::Failed(why) => {
                sh.stats.note_error(why);
                seg.finished.store(true, Ordering::Relaxed);
            }
        }
    }
    sh.alive.fetch_sub(1, Ordering::Relaxed);
}

enum Outcome {
    Done,
    /// Retry this segment, possibly after the server asked us to wait.
    Retry { why: String, after: Option<Duration> },
    Failed(String),
}

async fn stream_segment(
    sh: &Shared,
    client: &Client,
    writer: &Writer,
    seg: &Seg,
    url: &Url,
    conn: &mut Option<Conn>,
) -> Outcome {
    // Borrowed from the writer's pool and handed straight to the writer, which gives it back: a
    // 256 KiB allocation per chunk is the single most expensive thing this loop could do.
    let pool = writer.pool();
    let mut buf = pool.take();
    let from = seg.frontier();
    let end = seg.eff_end();
    if from >= end {
        return Outcome::Done;
    }

    let range = if sh.resumable { Some((from, end - 1)) } else { None };
    let pinned = if sh.addrs.is_empty() {
        None
    } else {
        // One edge address per segment, so the total is the sum of N caps, not one cap shared.
        Some(sh.addrs[(seg.id as usize) % sh.addrs.len()])
    };
    let mut cancel = sh.cancel.clone();
    // A pause must not wait for the network: the in-flight request is dropped with it.
    let Some(request) = (tokio::select! {
        r = client.get_reusing(url, range, pinned, conn) => Some(r),
        _ = cancel.changed() => None,
    }) else {
        return Outcome::Done;
    };
    let mut resp = match request {
        Ok(r) => r,
        Err(e) => {
            if let Error::Status(code) = &e {
                sh.stats.note_status(*code);
            }
            return Outcome::Retry { why: format!("connect: {e}"), after: None };
        }
    };
    sh.stats.attempts.fetch_add(1, Ordering::Relaxed);
    sh.stats.note_status(resp.status);

    if resp.status == 416 {
        // Not "done": `remaining` is still > 0, so the span would be claimed again and the same 416
        // answered again - a spin on one connection with no progress and no error. A 416 here means
        // our idea of the file (or of what is already on disk) is wrong, not that we are finished.
        return Outcome::Failed(format!(
            "server answered 416 for bytes {from}-{}: the file changed or the resume state is stale",
            end.saturating_sub(1)
        ));
    }
    if matches!(resp.status, 429 | 503) {
        // A rate limit is a signal about the *connection count*, not about this segment: back off
        // the target and honour the server's own delay instead of hammering it.
        let after = resp.header("retry-after").and_then(parse_retry_after);
        let target = sh.target.load(Ordering::Relaxed);
        sh.target.store((target * 3 / 4).max(1), Ordering::Relaxed);
        sh.throttled.store(true, Ordering::Relaxed);
        if let Some(d) = after {
            *sh.throttle_until.lock().unwrap() = Some(Instant::now() + d);
        }
        return Outcome::Retry { why: format!("rate limited ({})", resp.status), after };
    }
    if resp.status != 206 && resp.status != 200 {
        // 4xx (other than the rate limits above) will not change on a retry: fail the segment now.
        let why = format!("server answered {}", resp.status);
        return match resp.status {
            400 | 401 | 403 | 404 | 405 | 410 | 451 => Outcome::Failed(why),
            _ => Outcome::Retry { why, after: None },
        };
    }
    if sh.resumable && resp.status == 200 {
        // The server ignored the range: writing this at our offset would corrupt the file.
        return Outcome::Failed("server ignored the Range header".to_string());
    }

    let mut last_rate = Instant::now();
    let mut bytes_since = 0u64;
    let outcome = 'body: loop {
        if sh.cancelled() {
            break 'body Outcome::Done;
        }
        // The supervisor may have split this segment or a hedge may have taken its tail.
        let limit = seg.eff_end().saturating_sub(seg.frontier());
        if limit == 0 {
            break 'body Outcome::Done;
        }
        let want = (limit as usize).min(buf.len());
        let n = match tokio::select! {
            r = resp.body.read(&mut buf[..want]) => r,
            _ = cancel.changed() => break 'body Outcome::Done,
        } {
            Ok(n) => n,
            Err(e) => {
                break 'body Outcome::Retry { why: format!("read: {e}"), after: None };
            }
        };
        if n == 0 {
            if sh.resumable && seg.remaining() > 0 {
                break 'body Outcome::Retry { why: "connection closed early".to_string(), after: None };
            }
            seg.finished.store(true, Ordering::Relaxed);
            break 'body Outcome::Done;
        }

        let offset = seg.frontier();
        // Identical bytes may also arrive from a hedge; positional writes make that harmless.
        let chunk = std::mem::take(&mut buf);
        if let Err(e) = writer.write(offset, chunk, n).await {
            break 'body Outcome::Failed(format!("disk: {e}"));
        }
        buf = pool.take();
        seg.done.fetch_add(n as u64, Ordering::Relaxed);
        sh.fetched.fetch_add(n as u64, Ordering::Relaxed);

        bytes_since += n as u64;
        let elapsed = last_rate.elapsed();
        if elapsed >= RATE_WINDOW {
            let sample = bytes_since as f64 / elapsed.as_secs_f64();
            seg.rate.note(sample);
            last_rate = Instant::now();
            bytes_since = 0;
        }
    };
    pool.give(buf);

    // Hand the connection to the next claim, but only when this response ended cleanly. Anything
    // else (a cancel, an early close, a bad status) leaves it in an unknown state.
    if matches!(outcome, Outcome::Done) {
        *conn = resp.into_conn();
    }
    outcome
}

/// Additive increase, multiplicative decrease, driven by measured aggregate throughput.
///
/// One epoch is not evidence: throughput wobbles for reasons that have nothing to do with the
/// connection count (a CDN edge changing, a Wi-Fi hiccup, the tail of the file). So an increase needs
/// two improving epochs in a row and a decrease needs two clearly worse ones, which keeps the
/// controller from flapping while still reacting within a few seconds.
fn aimd(sh: &Shared, speed: f64, last_speed: f64, history: &mut Aimd, max: usize) {
    let max = max.max(1).min(sh.max_connections.load(Ordering::Relaxed).max(1));
    let target = sh.target.load(Ordering::Relaxed);
    let active = sh.active.load(Ordering::Relaxed);

    if sh.throttled.swap(false, Ordering::Relaxed) {
        // The server told us to slow down. Trust it over our own measurement.
        sh.target.store((target * 3 / 4).max(1), Ordering::Relaxed);
        history.up = 0;
        history.down = 0;
        return;
    }
    if last_speed <= 0.0 || speed <= 0.0 {
        return;
    }
    let gain = speed / last_speed;
    history.up = if gain > 1.03 { history.up + 1 } else { 0 };
    history.down = if gain < 0.85 { history.down + 1 } else { 0 };

    if history.up >= 2 && target < max && active >= target {
        sh.target.store((target + 1).min(max), Ordering::Relaxed);
        history.up = 0;
    } else if history.down >= 2 && target > 1 {
        sh.target.store((target * 3 / 4).max(1), Ordering::Relaxed);
        history.down = 0;
    }
}

#[derive(Default)]
struct Aimd {
    up: u8,
    down: u8,
}

/// Gives a slow segment's tail a second, independent request.
async fn hedge_slow(
    sh: &Arc<Shared>,
    client: &Arc<Client>,
    writer: &Arc<Writer>,
    url: &Url,
    set: &mut JoinSet<()>,
) {
    let budget = sh.max_hedges.load(Ordering::Relaxed);
    if budget == 0 || sh.hedges_active.load(Ordering::Relaxed) >= budget {
        return;
    }
    trace!("hedge: checking, budget {budget}");
    // The yardstick is the best rate any segment ever achieved, not just the live ones: in the
    // endgame the slow segment is alone, and that is exactly when a second request pays off.
    let best = f64::from_bits(sh.best_rate.load(Ordering::Relaxed));
    if best <= 0.0 {
        return;
    }
    let victim = {
        let segs = sh.segs.lock().unwrap();
        segs.iter()
            .filter(|s| s.busy.load(Ordering::Relaxed))
            .filter(|s| !s.hedged.load(Ordering::Relaxed) && s.hedge_start().is_none())
            .filter(|s| s.remaining() >= sh.hedge_min_remaining)
            .filter(|s| s.rate() * 2.0 < best)
            .min_by(|a, b| a.rate().partial_cmp(&b.rate()).unwrap_or(std::cmp::Ordering::Equal))
            .cloned()
    };
    let Some(victim) = victim else { return };
    trace!("hedge: segment {} at {:.0} B/s vs best {:.0} B/s", victim.id, victim.rate(), best);
    victim.hedged.store(true, Ordering::Relaxed);
    sh.stats.hedges.fetch_add(1, Ordering::Relaxed);
    sh.hedges_active.fetch_add(1, Ordering::Relaxed);

    let sh2 = sh.clone();
    let client2 = client.clone();
    let writer2 = writer.clone();
    let url2 = url.clone();
    set.spawn(async move {
        let end = victim.end();
        let eff = victim.eff_end();
        let bytes = sh2.hedge_max_bytes.min(eff.saturating_sub(victim.frontier()) / 2).max(1);
        let start = eff.saturating_sub(bytes);
        if start < victim.frontier() {
            sh2.hedges_active.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        let ok = async {
            let mut resp = client2.get(&url2, Some((start, end - 1))).await.ok()?;
            if resp.status != 206 {
                return None;
            }
            let mut buf = writer2.pool().take();
            let mut pos = start;
            while pos < end {
                if *sh2.cancel.borrow() {
                    return None;
                }
                let want = ((end - pos) as usize).min(buf.len());
                let n = resp.body.read(&mut buf[..want]).await.ok()?;
                if n == 0 {
                    return None;
                }
                let chunk = std::mem::take(&mut buf);
                writer2.write(pos, chunk, n).await.ok()?;
                buf = writer2.pool().take();
                pos += n as u64;
            }
            Some(())
        }
        .await;
        if ok.is_some() {
            // The tail is on disk now; the segment's reader stops at this boundary. `done` is left
            // alone: it moves the reader, and the bytes before `start` are not all there yet.
            victim.set_hedge_start(start);
            victim.rate.reset();
        } else {
            victim.hedged.store(false, Ordering::Relaxed);
        }
        sh2.hedges_active.fetch_sub(1, Ordering::Relaxed);
    });
}

/// Minimum split size, shrinking in the endgame. Pure, so the rule can be tested without a download.
fn effective_min_split(min_split: u64, remaining_total: u64) -> u64 {
    if remaining_total < ENDGAME_BYTES {
        min_split.min(ENDGAME_MIN_SPLIT)
    } else {
        min_split
    }
}

/// Segments that still have bytes to fetch (busy or not).
fn open_segments(sh: &Shared) -> usize {
    sh.segs
        .lock()
        .unwrap()
        .iter()
        .filter(|s| !s.finished.load(Ordering::Relaxed) && s.remaining() > 0)
        .count()
}

/// `Retry-After` is either delta-seconds or an HTTP date; we only act on the numeric form.
fn parse_retry_after(value: &str) -> Option<Duration> {
    let secs: u64 = value.trim().parse().ok()?;
    Some(Duration::from_secs(secs.min(300)))
}

fn seg_views(sh: &Shared) -> Vec<SegView> {
    let guard = sh.segs.lock().unwrap();
    let mut views: Vec<SegView> = guard
        .iter()
        .map(|s| SegView {
            id: s.id,
            start: s.start,
            end: s.eff_end(),
            // Progress within the segment as the UIs draw it: frontier, not the raw counter.
            done: (s.frontier() - s.start).min(s.end() - s.start),
            rate: s.rate(),
            hedged: s.hedge_start().is_some(),
            busy: s.busy.load(Ordering::Relaxed),
        })
        .collect();
    drop(guard);
    // The views are created in split order, so raw ordering would show whatever was carved off
    // first. The first screenful belongs to the work in progress: busy segments first, largest
    // remaining first within each group. (Both UIs draw only the first N rows.)
    views.sort_by(|a, b| {
        let remaining = |v: &SegView| v.end.saturating_sub(v.start).saturating_sub(v.done);
        b.busy.cmp(&a.busy).then_with(|| remaining(b).cmp(&remaining(a))).then(a.id.cmp(&b.id))
    });
    views
}

async fn publish(
    progress: &watch::Sender<Arc<Snapshot>>,
    sh: &Arc<Shared>,
    writer: &Arc<Writer>,
    output: &std::path::Path,
    _start_conns: usize,
) {
        let written = writer.written.load(Ordering::Relaxed);
    let fetched = sh.fetched.load(Ordering::Relaxed);
        let speed = match sh.meter.try_lock() {
        Ok(mut meter) => {
            meter.push(Instant::now(), fetched);
            let s = meter.speed();
            sh.last_speed.store(s.to_bits(), Ordering::Relaxed);
            s
        }
        Err(std::sync::TryLockError::WouldBlock) => f64::from_bits(sh.last_speed.load(Ordering::Relaxed)),
        Err(std::sync::TryLockError::Poisoned(_)) => 0.0,
    };

        let snap = Snapshot {
        state: State::Downloading,
        url: String::new(),
        file: output.display().to_string(),
        total: sh.total,
        written,
        speed,
        eta: match (sh.total, speed) {
            (Some(total), s) if s > 1.0 && total > written => Some(Duration::from_secs_f64((total - written) as f64 / s)),
            _ => None,
        },
        active: sh.active.load(Ordering::Relaxed),
        target: sh.target.load(Ordering::Relaxed),
        alive: sh.alive.load(Ordering::Relaxed),
        hedges_active: sh.hedges_active.load(Ordering::Relaxed),
        retries: sh.stats.retries.load(Ordering::Relaxed),
        attempts: sh.stats.attempts.load(Ordering::Relaxed),
        segments: seg_views(sh),
    };
    trace!(
        "written={} speed={:.2}MB/s active={} alive={} target={} segs={}",
        written,
        speed / 1e6,
        snap.active,
        snap.alive,
        snap.target,
        snap.segments.len()
    );
    emit(progress, snap);
}

fn emit(progress: &watch::Sender<Arc<Snapshot>>, snap: Snapshot) {
    let _ = progress.send(Arc::new(snap));
}

fn emit_done(
    progress: &watch::Sender<Arc<Snapshot>>,
    output: &std::path::Path,
    total: u64,
    written: u64,
    report: &Report,
) {
    let _ = total;
    emit(progress, Snapshot {
        state: State::Completed,
        url: String::new(),
        file: output.display().to_string(),
        total: Some(written),
        written,
        speed: report.bytes as f64 / report.elapsed.as_secs_f64().max(1e-9),
        eta: Some(Duration::ZERO),
        active: 0,
        target: 0,
        alive: 0,
        hedges_active: 0,
        retries: report.retries,
        attempts: report.attempts,
        segments: Vec::new(),
    });
}

async fn save_state(sh: &Shared, writer: &Writer, output: &std::path::Path) -> Result<()> {
    let Some(size) = sh.total else { return Ok(()) };
    // Force first: the sidecar must never claim bytes that are not on stable storage.
    writer.sync().await?;
    let mut saved = SavedState::new("", "", size);
    saved.resumable = sh.resumable;
    saved.spans = sh.spans();
    saved.normalize();
    state::save(output, &saved)?;
    Ok(())
}

/// Loads a sidecar, but only when it still describes the same resource.
fn try_resume(output: &std::path::Path, probe: &Probe, resumable: bool) -> Option<SavedState> {
    if !resumable {
        return None;
    }
    let saved = state::load(output)?;
    let size = probe.size?;
    if saved.size != size || saved.spans.is_empty() {
        return None;
    }
    if let (Some(a), Some(b)) = (&saved.etag, &probe.etag) {
        if a != b {
            return None;
        }
    }
    if let (Some(a), Some(b)) = (&saved.last_modified, &probe.last_modified) {
        if a != b {
            return None;
        }
    }
    let part = part_path(output);
    if std::fs::metadata(&part).ok()?.len() < size {
        return None;
    }
    Some(saved)
}

fn gaps(spans: &[Span], size: u64) -> Vec<(u64, u64)> {
    let mut gaps = Vec::new();
    let mut pos = 0u64;
    for span in spans {
        if span.start > pos {
            gaps.push((pos, span.start.min(size)));
        }
        pos = pos.max(span.end);
    }
    if pos < size {
        gaps.push((pos, size));
    }
    gaps.retain(|(a, b)| b > a);
    gaps
}

/// Downloads go to `<name>.dlx.part`; only a complete file gets the real name.
pub fn part_path(output: &std::path::Path) -> std::path::PathBuf {
    let mut name = output.file_name().map(|s| s.to_os_string()).unwrap_or_default();
    name.push(".dlx.part");
    output.with_file_name(name)
}

fn finish_part(output: &std::path::Path) -> Result<()> {
    let part = part_path(output);
    if output.exists() {
        std::fs::remove_file(output)?;
    }
    std::fs::rename(&part, output)?;
    Ok(())
}

fn finish_file(output: &std::path::Path) -> Result<()> {
    let part = part_path(output);
    if part.exists() {
        if output.exists() {
            std::fs::remove_file(output)?;
        }
        std::fs::rename(&part, output)?;
    }
    state::remove(output);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endgame_splits_finer() {
        // Mid-file: the configured floor.
        assert_eq!(effective_min_split(MIN_SPLIT, 100 << 20), MIN_SPLIT);
        // The threshold itself is not the endgame yet.
        assert_eq!(effective_min_split(MIN_SPLIT, ENDGAME_BYTES), MIN_SPLIT);
        // Just below it: shrink to 128 KiB, but never grow a smaller user setting.
        assert_eq!(effective_min_split(MIN_SPLIT, ENDGAME_BYTES - 1), ENDGAME_MIN_SPLIT);
        assert_eq!(effective_min_split(MIN_SPLIT, 1 << 20), ENDGAME_MIN_SPLIT);
        assert_eq!(effective_min_split(64 << 10, 1 << 20), 64 << 10);
    }

    #[test]
    fn gap_math() {
        let spans = vec![Span { start: 0, end: 10 }, Span { start: 30, end: 40 }];
        assert_eq!(gaps(&spans, 50), vec![(10, 30), (40, 50)]);
        let full = vec![Span { start: 0, end: 50 }];
        assert!(gaps(&full, 50).is_empty());
    }
}
