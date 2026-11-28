//! `dlx-gui` — a GPUI window for one download.
//!
//! Threading model: the engine runs on its own Tokio runtime on a background thread (GPUI keeps the
//! UI thread), the newest `Snapshot` is mirrored into a plain `Mutex<Arc<Snapshot>>`, and the view
//! polls that mirror on GPUI's background executor. No lock is ever held while rendering.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::Parser;
use dlx_core::{start, Handle, Options, Snapshot, State};
use gpui::prelude::*;
use gpui::{div, px, rgb, size, App, Application, Bounds, Context, SharedString, Window, WindowBounds, WindowOptions};

const W: f32 = 940.0;
const H: f32 = 620.0;
const BAR_W: f32 = 880.0;

#[derive(Parser, Debug, Clone)]
#[command(name = "dlx-gui", version, about = "GPUI front end for the dlx download engine")]
struct Cli {
    /// Optional so that launching from the desktop entry (which passes no URL) opens a window that
    /// says so, instead of exiting before anything is drawn.
    url: Option<String>,
    #[arg(short, long)]
    output: Option<PathBuf>,
    #[arg(short = 'x', long, default_value_t = 4)]
    connections: usize,
    #[arg(long, default_value_t = 16)]
    max_connections: usize,
    #[arg(long, default_value_t = 2)]
    hedge: usize,
    /// Extra request header, repeatable, e.g. -H 'Authorization: Bearer t'
    #[arg(short = 'H', long = "header", value_name = "NAME: VALUE")]
    header: Vec<String>,
    /// HTTP proxy: http://[user:pass@]host:port (default: $https_proxy / $http_proxy)
    #[arg(long, value_name = "URL")]
    proxy: Option<String>,
    /// Start over instead of resuming from the sidecar
    #[arg(long)]
    no_resume: bool,
    /// Attempts per segment before giving up on it
    #[arg(long, default_value_t = 12)]
    retries: u32,
}

/// The runtime plus the control handle; replaced as a whole when the download is restarted.
struct Engine {
    current: Arc<Mutex<Arc<Snapshot>>>,
    handle: Handle,
    _rt: tokio::runtime::Runtime,
}

fn spawn_engine(cli: &Cli, connections: usize, max_connections: usize) -> Engine {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let url = cli.url.clone().unwrap_or_default();
    let opts = Options {
        url: url.clone(),
        output: cli.output.clone(),
        connections: connections.max(1),
        max_connections: max_connections.max(connections).max(1),
        adaptive: true,
        hedges: cli.hedge,
        rcvbuf: None,
        resume: !cli.no_resume,
        read_timeout: Duration::from_secs(20),
        sync_every: 256 << 20,
        user_agent: None,
        headers: cli
            .header
            .iter()
            .filter_map(|h| h.split_once(':'))
            .map(|(n, v)| (n.trim().to_string(), v.trim().to_string()))
            .collect(),
        min_split: 1 << 20,
        hedge_min_remaining: 4 << 20,
        hedge_max_bytes: 4 << 20,
        keep_alive: true,
        fan_out: false,
        force: true,
        retries: cli.retries.max(1),
        proxy: cli.proxy.clone().or_else(|| {
            ["https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY"]
                .iter()
                .find_map(|k| std::env::var(k).ok().filter(|v| !v.trim().is_empty()))
        }),
    };

    let dl = {
        let _guard = rt.enter();
        start(opts)
    };
    if url.trim().is_empty() {
        // Nothing to download: stop the engine immediately and show why, rather than leaving the
        // window on "probing" forever (the probe never runs without a URL).
        dl.handle.pause();
        let snap = Arc::new(Snapshot {
            state: State::Failed("no URL: run dlx-gui <URL>, or use dlx / dlx-tui in a terminal".into()),
            url: String::new(),
            file: String::new(),
            total: None,
            written: 0,
            speed: 0.0,
            eta: None,
            active: 0,
            target: 0,
            alive: 0,
            hedges_active: 0,
            retries: 0,
            attempts: 0,
            segments: Vec::new(),
        });
        return Engine { current: Arc::new(Mutex::new(snap)), handle: dl.handle, _rt: rt };
    }
    let current = Arc::new(Mutex::new(dl.progress.borrow().clone()));
    let mirror = current.clone();
    let mut rx = dl.progress.clone();
    rt.spawn(async move {
        while rx.changed().await.is_ok() {
            *mirror.lock().unwrap() = rx.borrow().clone();
        }
    });
    // The engine's own task must keep running even if the UI drops its receiver clone.
    std::mem::forget(dl.progress);
    Engine { current, handle: dl.handle, _rt: rt }
}

fn fmt_bytes(n: u64) -> String {
    const U: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < U.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{v:.0} {}", U[i])
    } else {
        format!("{v:.1} {}", U[i])
    }
}

fn fmt_speed(bps: f64) -> String {
    format!("{}/s", fmt_bytes(bps.max(0.0) as u64))
}

fn fmt_eta(d: Option<Duration>) -> String {
    match d {
        Some(d) => {
            let s = d.as_secs();
            if s >= 3600 {
                format!("{}h {:02}m", s / 3600, (s % 3600) / 60)
            } else if s >= 60 {
                format!("{}m {:02}s", s / 60, s % 60)
            } else {
                format!("{s}s")
            }
        }
        None => "--".into(),
    }
}

fn state_color(state: &State) -> u32 {
    match state {
        State::Probing => 0xf0c674,
        State::Downloading => 0x4fc3f7,
        State::Paused => 0xf0c674,
        State::Completed => 0x7ed321,
        State::Failed(_) => 0xe05252,
    }
}

struct DlxApp {
    snap: Arc<Snapshot>,
    engine: Arc<Mutex<Engine>>,
    cli: Cli,
    max_conns: usize,
}

impl DlxApp {
    fn new(cx: &mut Context<Self>, cli: Cli) -> Self {
        let engine = Arc::new(Mutex::new(spawn_engine(&cli, cli.connections, cli.max_connections)));
        let snap = engine.lock().unwrap().current.lock().unwrap().clone();
        let max_conns = cli.max_connections;

        // 8 fps is plenty for a progress view, and it keeps the UI thread idle otherwise.
        cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_millis(125)).await;
                let updated = this
                    .update(cx, |this, cx| {
                        let next = this.engine.lock().unwrap().current.lock().unwrap().clone();
                        let changed = next.written != this.snap.written
                            || next.state != this.snap.state
                            || next.segments.len() != this.snap.segments.len()
                            || next.active != this.snap.active;
                        this.snap = next;
                        if changed {
                            cx.notify();
                        }
                    })
                    .is_ok();
                if !updated {
                    return;
                }
            }
        })
        .detach();

        Self { snap, engine, cli, max_conns }
    }

    fn pause(&mut self) {
        self.engine.lock().unwrap().handle.pause();
    }

    fn resume(&mut self) {
        let mut engine = self.engine.lock().unwrap();
        if matches!(engine.current.lock().unwrap().state, State::Paused | State::Failed(_)) {
            *engine = spawn_engine(&self.cli, self.max_conns, self.max_conns);
        }
    }

    fn bump(&mut self, delta: i64) {
        let next = (self.max_conns as i64 + delta).clamp(1, 64) as usize;
        self.max_conns = next;
        self.engine.lock().unwrap().handle.set_max_connections(next);
    }
}

fn button(id: &'static str, label: impl Into<SharedString>) -> gpui::Stateful<gpui::Div> {
    div()
        .id(id)
        .flex()
        .items_center()
        .justify_center()
        .h(px(30.0))
        .px_4()
        .rounded_md()
        .bg(rgb(0x2d333b))
        .text_color(rgb(0xe6edf3))
        .text_sm()
        .child(label.into())
}

impl Render for DlxApp {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let s = &self.snap;
        let total = s.total.unwrap_or(0);
        let ratio = if total > 0 { (s.written as f32 / total as f32).clamp(0.0, 1.0) } else { 0.0 };
        let accent = state_color(&s.state);
        let state_text = match &s.state {
            State::Probing => "probing".to_string(),
            State::Downloading => "downloading".to_string(),
            State::Paused => "paused".to_string(),
            State::Completed => "completed".to_string(),
            State::Failed(e) => format!("failed: {e}"),
        };
        let running = s.state.is_running();

        let seg_rows = s
            .segments
            .iter()
            .take(14)
            .map(|seg| {
                let len = seg.end.saturating_sub(seg.start).max(1);
                let r = (seg.done as f32 / len as f32).clamp(0.0, 1.0);
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_3()
                    .h(px(22.0))
                    .text_sm()
                    .text_color(rgb(0x9aa4b2))
                    .child(div().w(px(34.0)).child(format!("#{}", seg.id)))
                    .child(div().w(px(170.0)).child(format!("{} – {}", fmt_bytes(seg.start), fmt_bytes(seg.end))))
                    .child(
                        div().w(px(300.0)).h(px(8.0)).rounded_full().bg(rgb(0x21262d)).child(
                            div()
                                .h(px(8.0))
                                .w(px(300.0 * r.max(0.002)))
                                .rounded_full()
                                .bg(if seg.hedged { rgb(0xc678dd) } else { rgb(0x4fc3f7) }),
                        ),
                    )
                    .child(div().w(px(48.0)).child(format!("{:>3.0}%", r * 100.0)))
                    .child(div().w(px(90.0)).child(fmt_speed(seg.rate)))
                    .child(div().w(px(70.0)).child(if seg.hedged {
                        "hedged".to_string()
                    } else if seg.done >= len {
                        "done".to_string()
                    } else if seg.busy {
                        "reading".to_string()
                    } else {
                        "idle".to_string()
                    }))
            })
            .collect::<Vec<_>>();

        div()
            .flex()
            .flex_col()
            .size_full()
            .bg(rgb(0x0d1117))
            .text_color(rgb(0xe6edf3))
            .p_6()
            .gap_4()
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_3()
                    .child(
                        div()
                            .px_2()
                            .py_1()
                            .rounded_md()
                            .bg(rgb(0x1f6feb))
                            .text_color(rgb(0xffffff))
                            .child("dlx"),
                    )
                    .child(div().text_lg().child(s.file.clone().if_empty(self.cli.url.as_deref().unwrap_or(""))))
                    .child(
                        div()
                            .px_2()
                            .rounded_full()
                            .bg(rgb(0x161b22))
                            .text_color(rgb(accent))
                            .text_sm()
                            .child(state_text),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_3()
                    .text_sm()
                    .text_color(rgb(0x9aa4b2))
                    .child(format!(
                        "{} / {}   {}   eta {}",
                        fmt_bytes(s.written),
                        if total > 0 { fmt_bytes(total) } else { "?".into() },
                        fmt_speed(s.speed),
                        fmt_eta(s.eta)
                    )),
            )
            .child(
                div()
                    .h(px(18.0))
                    .w(px(BAR_W))
                    .rounded_full()
                    .bg(rgb(0x21262d))
                    .child(div().h(px(18.0)).w(px(BAR_W * ratio)).rounded_full().bg(rgb(accent))),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .gap_6()
                    .text_sm()
                    .text_color(rgb(0x9aa4b2))
                    .child(format!("{} active / {} spawned / {} target", s.active, s.alive, s.target))
                    .child(format!("{} segments", s.segments.len()))
                    .child(format!("{} hedges", s.hedges_active))
                    .child(format!("{} attempts", s.attempts))
                    .child(format!("{} retries", s.retries))
                    .child(format!("ceiling {}", self.max_conns)),
            )
            .child(div().flex().flex_col().gap_1().children(seg_rows))
            .child(
                div()
                    .flex()
                    .flex_row()
                    .gap_2()
                    .child(
                        button("minus", "-")
                            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _window, _cx| this.bump(-1))),
                    )
                    .child(
                        button("plus", "+")
                            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _window, _cx| this.bump(1))),
                    )
                    .child(
                        button("pause", if running { "pause" } else { "resume" })
                            .on_click(cx.listener(|this, _: &gpui::ClickEvent, _window, _cx| {
                                // Ask the snapshot, not the render: the state may have moved on.
                                if this.snap.state.is_running() {
                                    this.pause();
                                } else {
                                    this.resume();
                                }
                            })),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(rgb(0x586069))
                            .flex()
                            .items_center()
                            .child(format!("adaptive: {} of {} allowed", self.snap.target, self.max_conns)),
                    ),
            )
    }
}

trait IfEmpty {
    fn if_empty(self, fallback: &str) -> String;
}

impl IfEmpty for String {
    fn if_empty(self, fallback: &str) -> String {
        if self.is_empty() {
            fallback.to_string()
        } else {
            self
        }
    }
}

fn main() {
    let cli = Cli::parse();
    Application::new().run(move |cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(W), px(H)), cx);
        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                ..Default::default()
            },
            |_, cx| cx.new(|cx| DlxApp::new(cx, cli.clone())),
        )
        .expect("open window");
        cx.activate(true);
    });
}
