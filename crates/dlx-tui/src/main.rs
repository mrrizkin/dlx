//! `dlx-tui` — a full screen dashboard for one download.
//!
//! The engine publishes a `Snapshot` five times a second; this front end only reads it. All the
//! control it needs is the `Handle`: pause, and push the connection ceiling up or down while the
//! download is running (which is what makes AIMD observable instead of magic).

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen};
use dlx_core::{start, Download, Options, SegView, Snapshot, State};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Gauge, Paragraph, Row, Table};
use ratatui::{Frame, Terminal};

#[derive(Parser, Debug)]
#[command(name = "dlx-tui", version, about = "Full screen dlx downloader")]
struct Cli {
    url: String,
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

/// `-H 'Name: value'` -> (name, value), the same rule the CLI uses.
fn parse_headers(raw: &[String]) -> Vec<(String, String)> {
    raw.iter()
        .filter_map(|item| item.split_once(':'))
        .map(|(name, value)| (name.trim().to_string(), value.trim().to_string()))
        .collect()
}

fn options(cli: &Cli) -> Options {
    Options {
        url: cli.url.clone(),
        output: cli.output.clone(),
        connections: cli.connections,
        max_connections: cli.max_connections.max(cli.connections),
        adaptive: true,
        hedges: cli.hedge,
        rcvbuf: None,
        resume: !cli.no_resume,
        read_timeout: Duration::from_secs(20),
        sync_every: 256 << 20,
        user_agent: None,
        headers: parse_headers(&cli.header),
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
    }
}

struct App {
    snap: Arc<Snapshot>,
    url: String,
    log: Vec<String>,
    quit: bool,
}

impl App {
    fn push(&mut self, msg: impl Into<String>) {
        self.log.push(msg.into());
        if self.log.len() > 4 {
            self.log.remove(0);
        }
    }

    fn running(&self) -> bool {
        self.snap.state.is_running()
    }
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
        None => "--".to_string(),
    }
}

fn bar(ratio: f64, width: usize) -> String {
    let filled = ((ratio.clamp(0.0, 1.0)) * width as f64).round() as usize;
    let mut s = String::with_capacity(width);
    for i in 0..width {
        s.push(if i < filled { '█' } else { '░' });
    }
    s
}

fn seg_rows(segs: &[SegView]) -> Vec<Row<'static>> {
    segs.iter()
        .map(|s| {
            let len = s.end.saturating_sub(s.start).max(1);
            let ratio = s.done as f64 / len as f64;
            let state = if s.hedged {
                Span::styled("hedged", Style::default().fg(Color::Magenta))
            } else if s.done >= len {
                Span::styled("done", Style::default().fg(Color::Green))
            } else if s.busy {
                Span::styled("reading", Style::default().fg(Color::Cyan))
            } else {
                Span::styled("idle", Style::default().fg(Color::DarkGray))
            };
            Row::new(vec![
                Cell::from(format!("#{}", s.id)),
                Cell::from(format!("{} – {}", fmt_bytes(s.start), fmt_bytes(s.end))),
                Cell::from(Span::styled(bar(ratio, 18), Style::default().fg(Color::Cyan))),
                Cell::from(format!("{:>3.0}%", ratio * 100.0)),
                Cell::from(fmt_speed(s.rate)),
                Cell::from(state),
            ])
        })
        .collect()
}

fn ui(f: &mut Frame, app: &App) {
    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Length(5),
            Constraint::Min(6),
            Constraint::Length(3),
        ])
        .split(f.area());

    header(f, outer[0], app);
    progress(f, outer[1], app);
    stats(f, outer[2], app);
    segments(f, outer[3], app);
    footer(f, outer[4], app);
}

fn header(f: &mut Frame, area: Rect, app: &App) {
    let state = match &app.snap.state {
        State::Probing => Span::styled("probing", Style::default().fg(Color::Yellow)),
        State::Downloading => Span::styled("downloading", Style::default().fg(Color::Cyan)),
        State::Paused => Span::styled("paused", Style::default().fg(Color::Yellow)),
        State::Completed => Span::styled("completed", Style::default().fg(Color::Green)),
        State::Failed(e) => Span::styled(format!("failed: {e}"), Style::default().fg(Color::Red)),
    };
    let text = vec![
        Line::from(vec![
            Span::styled(" dlx ", Style::default().fg(Color::Black).bg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(" "),
            state,
            Span::raw("  "),
            Span::styled(app.snap.file.clone(), Style::default().add_modifier(Modifier::BOLD)),
        ]),
        Line::from(Span::styled(format!(" {}", app.url), Style::default().fg(Color::DarkGray))),
    ];
    f.render_widget(Paragraph::new(text).block(Block::default().borders(Borders::ALL)), area);
}

fn progress(f: &mut Frame, area: Rect, app: &App) {
    let total = app.snap.total;
    let ratio = match total {
        Some(t) if t > 0 => app.snap.written as f64 / t as f64,
        _ => 0.0,
    };
    let label = match total {
        Some(t) => format!(
            "{:>5.1}%  {} / {}   {}   eta {}",
            ratio * 100.0,
            fmt_bytes(app.snap.written),
            fmt_bytes(t),
            fmt_speed(app.snap.speed),
            fmt_eta(app.snap.eta)
        ),
        None => format!("{}   {}", fmt_bytes(app.snap.written), fmt_speed(app.snap.speed)),
    };
    let gauge = Gauge::default()
        .block(Block::default().borders(Borders::ALL).title(" progress "))
        .gauge_style(Style::default().fg(if app.snap.state == State::Paused { Color::Yellow } else { Color::Cyan }))
        .ratio(ratio.clamp(0.0, 1.0))
        .label(label);
    f.render_widget(gauge, area);
}

fn stats(f: &mut Frame, area: Rect, app: &App) {
    let s = &app.snap;
    let lines = vec![
        Line::from(vec![
            Span::styled(" connections ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{} active / {} spawned / {} target", s.active, s.alive, s.target), Style::default().fg(Color::White)),
            Span::styled("   hedges ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{} (+{})", s.hedges_active, 0), Style::default().fg(Color::Magenta)),
        ]),
        Line::from(vec![
            Span::styled(" segments ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{}", s.segments.len()), Style::default().fg(Color::White)),
            Span::styled("   attempts ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{}", s.attempts), Style::default().fg(Color::White)),
            Span::styled("   retries ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{}", s.retries), Style::default().fg(Color::White)),
        ]),
    ];
    f.render_widget(Paragraph::new(lines).block(Block::default().borders(Borders::ALL).title(" engine ")), area);
}

fn segments(f: &mut Frame, area: Rect, app: &App) {
    let header = Row::new(vec!["seg", "range", "progress", "%", "rate", "state"])
        .style(Style::default().add_modifier(Modifier::BOLD).fg(Color::Gray));
    let widths = [
        Constraint::Length(5),
        Constraint::Length(24),
        Constraint::Length(20),
        Constraint::Length(4),
        Constraint::Length(11),
        Constraint::Min(8),
    ];
    let table = Table::new(seg_rows(&app.snap.segments), widths)
        .header(header)
        .block(Block::default().borders(Borders::ALL).title(" segments "))
        .column_spacing(1);
    f.render_widget(table, area);
}

fn footer(f: &mut Frame, area: Rect, app: &App) {
    let mut hints = vec![
        Span::styled(" p", Style::default().fg(Color::Cyan)),
        Span::raw(" pause/resume  "),
        Span::styled("+/-", Style::default().fg(Color::Cyan)),
        Span::raw(" connections  "),
        Span::styled("q", Style::default().fg(Color::Cyan)),
        Span::raw(" quit"),
    ];
    if let Some(last) = app.log.last() {
        hints.push(Span::raw("   "));
        hints.push(Span::styled(last.clone(), Style::default().fg(Color::Yellow)));
    }
    f.render_widget(
        Paragraph::new(Line::from(hints)).block(Block::default().borders(Borders::ALL).title(" keys ")),
        area,
    );
}

struct TerminalGuard {
    terminal: Terminal<CrosstermBackend<std::io::Stdout>>,
}

impl TerminalGuard {
    fn new() -> io::Result<Self> {
        enable_raw_mode()?;
        let mut out = io::stdout();
        execute!(out, EnterAlternateScreen)?;
        let terminal = Terminal::new(CrosstermBackend::new(out))?;
        Ok(Self { terminal })
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

fn spawn_engine(opts: Options, handle_connections: Option<usize>) -> Download {
    let its = opts.max_connections;
    let dl = start(opts);
    if let Some(c) = handle_connections {
        dl.handle.set_max_connections(c.min(its));
    }
    dl
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let cli = Cli::parse();
    let mut guard = TerminalGuard::new()?;

    let mut dl = spawn_engine(options(&cli), None);
    let mut max_conns = cli.max_connections;
    let mut app = App {
        snap: dl.progress.borrow().clone(),
        url: cli.url.clone(),
        log: vec!["started".into()],
        quit: false,
    };

    // Keys arrive on a plain thread: crossterm's poll is blocking, the UI loop is not.
    let (key_tx, mut key_rx) = tokio::sync::mpsc::unbounded_channel::<KeyEvent>();
    std::thread::spawn(move || loop {
        match event::poll(Duration::from_millis(200)) {
            Ok(true) => {
                if let Ok(Event::Key(k)) = event::read() {
                    if key_tx.send(k).is_err() {
                        return;
                    }
                }
            }
            Ok(false) => continue,
            Err(_) => return,
        }
    });

    loop {
        if dl.progress.has_changed().unwrap_or(false) {
            app.snap = dl.progress.borrow_and_update().clone();
        }
        guard.terminal.draw(|f| ui(f, &app))?;

        if app.quit {
            break;
        }
        // The engine ends the download and drops its sender; nothing left to draw.
        let finished = matches!(app.snap.state, State::Completed | State::Failed(_));

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(120)) => {}
            Some(key) = key_rx.recv() => {
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => {
                        if app.running() {
                            dl.handle.pause();
                            app.push("pausing, progress is saved");
                        }
                        app.quit = true;
                    }
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        if app.running() {
                            dl.handle.pause();
                        }
                        app.quit = true;
                    }
                    KeyCode::Char('p') | KeyCode::Char(' ') => {
                        match app.snap.state {
                            State::Paused | State::Failed(_) => {
                                let mut opts = options(&cli);
                                opts.connections = max_conns.min(app.snap.target.max(1)).max(1);
                                dl = spawn_engine(opts, Some(max_conns));
                                app.push("resumed");
                            }
                            State::Downloading | State::Probing => {
                                dl.handle.pause();
                                app.push("pausing, progress is saved");
                            }
                            State::Completed => {}
                        }
                    }
                    KeyCode::Char('+') | KeyCode::Char('=') => {
                        max_conns = (max_conns + 1).min(64);
                        dl.handle.set_max_connections(max_conns);
                        app.push(format!("connection ceiling {max_conns}"));
                    }
                    KeyCode::Char('-') | KeyCode::Char('_') => {
                        max_conns = max_conns.saturating_sub(1).max(1);
                        dl.handle.set_max_connections(max_conns);
                        app.push(format!("connection ceiling {max_conns}"));
                    }
                    _ => {}
                }
            }
        }

        if finished && !app.running() {
            app.snap = dl.progress.borrow().clone();
            guard.terminal.draw(|f| ui(f, &app))?;
            // Give the final frame a moment, then leave on the next tick.
            tokio::time::sleep(Duration::from_millis(400)).await;
            break;
        }
    }

    dl.handle.pause();
    let _ = dl.task.await;
    drop(guard);
    Ok(())
}
