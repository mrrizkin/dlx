# dlx

[![ci](https://github.com/mrrizkin/dlx/actions/workflows/ci.yml/badge.svg)](https://github.com/mrrizkin/dlx/actions/workflows/ci.yml)
[![release](https://img.shields.io/github/v/release/mrrizkin/dlx?include_prereleases)](https://github.com/mrrizkin/dlx/releases)

A segmented, adaptive HTTP downloader: one **CLI**, one **TUI**, one **GPUI** window — all on top of
the same engine.

```
dlx https://example.com/file.iso            # CLI, progress bar, resumable
dlx-tui https://example.com/file.iso        # full screen dashboard
dlx-gui https://example.com/file.iso        # native window (GPUI)
dlx bench https://example.com/file.iso      # throughput vs connection count
```

## Why another downloader?

A single TCP connection rarely uses a fast line. Slow start, a congestion window that halves on one
lost packet, server-side per-connection bandwidth caps, and distance all leave bandwidth on the
table. Splitting a file into ranges and fetching them in parallel fixes that — which is what XDM and
IDM have done for years.

`dlx` does the same thing, plus a few things they do not:

| | XDM 9 | IDM | **dlx** |
|---|---|---|---|
| Dynamic segmentation (split the largest remaining span) | yes | yes, in-half rule | yes |
| Connection count | fixed setting | fixed setting | **AIMD on measured throughput** |
| Slow-segment handling | tail racing (<256 KiB) | reassignment | **hedging: duplicate request for a slow segment's tail, any size** |
| Splits before the first byte | ramps up | ramps up | **pre-split to the target count** |
| Receive buffer (`SO_RCVBUF`) | default | default | **set before `connect` (window scale sized to it)** |
| HTTP/2 | disabled (HTTP/1.1 forced) | n/a | disabled, on purpose (same reason) |
| Write path | positional writes, fsync every 8 MB | per-part files, assembled at the end | **single writer thread, batched `pwritev`, fsync every 256 MiB** |
| Progress publish path | lock per 64 KiB per chunk | n/a | **lock-free counters; the UI never blocks the engine** |
| Resume source of truth | synced state | saved positions | **sidecar written only after `fsync`** |
| Rate limits (`429`/`Retry-After`) | ignored | ignored | **honoured, and the connection count backs off** |
| CDN edge addresses | one | one | **`--fan-out`: one segment per reachable address** |
| Endgame | tail racing below 256 KiB | last segment runs alone | **split floor drops to 128 KiB under the last 8 MiB** |
| Failed spans | retried before new splits | reassigned | **retried first, parked in a backoff window instead of dropped** |
| TLS sessions | process-wide cache | n/a | **one shared config, 512-session resumption cache** |
| Connection reuse | connection kept for the next chunk | n/a | **same, plus 4 queued segments per connection so one setup serves four** |
| Read buffers | allocated per chunk | allocated per part | **recycled through a pool: 4 100 of 4 200 chunks allocate nothing** |
| HTTP proxy | no | system proxy | **`--proxy`, `CONNECT` for TLS, absolute-form for plain HTTP** |

## Measured

`cdn.kernel.org`, 134 MiB tarball, same host, same minute (`dlx bench --sweep 1,2,4,8,12`):

```
conns    throughput       peak    vs 1x
1        12.3 MiB/s          1    1.00x
2        22.1 MiB/s          2    1.80x
4        22.8 MiB/s          4    1.85x
8        26.3 MiB/s          8    2.14x
12       28.6 MiB/s         12    2.33x
```

That is the whole point: this host caps a single stream at ~12 MiB/s, and no amount of client-side
tuning beats it on one connection. Whether *your* host behaves like this is measurable in one command
(`dlx bench`); if the curve is flat from 1 connection, the bottleneck is not per-connection and no
downloader will help.

## Install

```bash
# Arch
just arch && sudo pacman -U dist/dlx-*.pkg.tar.zst

# Debian / Ubuntu
just deb  && sudo apt install ./dist/dlx_*.deb

# Fedora / RHEL (needs rpm-build)
just rpm  && sudo dnf install dist/dlx-*.rpm

# Flatpak (needs flatpak-builder and the 24.08 runtime + Rust SDK extension)
just flatpak && flatpak install --user dist/dlx.flatpak

# AppImage: one file, no install step
just appimage && ./dist/dlx-*-x86_64.AppImage
```

Every format installs the same three binaries (`dlx`, `dlx-tui`, `dlx-gui`), the man pages, the
desktop entry and the AppStream metadata; the layout is defined once in `packaging/stage.sh`. What
was built and exercised on this machine, versus what CI builds, is spelled out in
[`packaging/README.md`](packaging/README.md).

## Build

```bash
cargo build --release --workspace   # all three front ends
cargo build --release               # default members: engine, CLI, TUI (no GPUI toolchain)
./target/release/dlx --help
./target/release/dlx-tui --help
./target/release/dlx-gui --help     # Linux: needs wayland/x11 + Vulkan or GL
cargo test
```

The GPUI front end pulls `xattr 0.2.3` through `zed-async-tar`, whose Linux arm uses a `libc`
constant that current `libc` no longer defines. `vendor/xattr` is a one-line local patch (`ENOATTR`
→ `ENODATA` on Linux/Android), referenced from the workspace `[patch.crates-io]`.

## CLI

```
dlx <URL> [-o FILE] [-x CONNECTIONS] [--max-connections N] [--hedge N] [--rcvbuf 8M]
          [-H 'Name: value']... [--proxy http://user:pass@host:port] [--no-keep-alive]
          [--fan-out] [--force] [--retries N] [--no-adaptive] [--no-resume]
          [--read-timeout SECS] [--sync-every 256M] [-q]
dlx bench <URL> [--sweep 1,2,4,8,16] [--sample-mib 64] [--keep]
```

- `Ctrl-C` pauses and saves; running the same command again resumes from the sidecar. A pause is
  immediate: in-flight requests are dropped, not waited out.
- `--rcvbuf 8M` sets `SO_RCVBUF` before `connect` (best effort; the kernel clamps to
  `net.core.rmem_max`). Worth trying on high bandwidth × high RTT links.
- `-H 'Authorization: Bearer ...'` (repeatable) sends extra headers: auth, cookies, referer.
- `--no-keep-alive` opens a fresh connection for every segment, for comparing the reuse path
  against what it replaces.
- `--fan-out` spreads segments over the host's distinct addresses that actually accept a TCP
  connection, so a CDN's per-connection cap is paid per edge, not once.
- `--force` overwrites an existing output file. Without it, an existing file is a hard error
  (a paused download still resumes, because it resumes into its own `.dlx.part`).
- `--proxy` sends everything through an HTTP proxy (`$https_proxy`/`$http_proxy` are used when the
  flag is absent). TLS targets go through `CONNECT` with the end-to-end session intact; plain `http://`
  targets are sent as absolute-form requests, so they need no tunnel. Credentials in the URL become
  `Proxy-Authorization: Basic`; a `407` is reported as a proxy error, not a download failure.
  Fan-out is skipped when a proxy is in use — every connection goes to the proxy anyway.
- `--retries N` sets how many attempts a single segment gets before it is given up on (default 12,
  each retry backing off further).
- `--no-adaptive` pins the connection count, which is what you want when benchmarking.
- A `429`/`503` with `Retry-After` is honoured and cuts the connection target, instead of being
  retried harder.

## TUI

Full screen dashboard: overall gauge, live engine counters (active/spawned/target, hedges,
attempts), one row per segment with its own bar and measured rate.

| key | action |
|---|---|
| `p` / `space` | pause (state is saved) / resume |
| `+` / `-` | raise/lower the connection ceiling while running |
| `q` / `Esc` | quit (pauses first) |

## GUI

GPUI window with the same information: progress, per-segment bars, speed, ETA, and buttons for
pause/resume and the connection ceiling. The engine runs on its own Tokio runtime; the view polls a
mirrored snapshot 8 times a second, so no lock is ever held while rendering.

## How it works

```
probe ──► segment table ──► N workers (one range request each)
                              │
                              ▼
                     writer thread: batched pwritev, fallocate, rare fsync
                              │
                              ▼
                     snapshot (5/s) ──► CLI / TUI / GUI
```

The supervisor loop owns the clock:

1. **AIMD** — every 2 s, compare aggregate throughput with the last epoch: +3% and the ceiling has
   room → one more connection; −10% → drop to ¾ of the target.
2. **Split** — while open segments < target, split the largest remaining span in half (suffix rule, so
   a reader that is already streaming simply stops earlier).
3. **Hedge** — a busy segment whose EWMA is under half the median gets a second request for a 4 MiB
   tail; the first copy to arrive wins, the other stream is abandoned. Both write identical bytes at
   identical offsets, so overlap is harmless.
4. **Save** — every 5 s: `fsync`, then write the sidecar. A crash can therefore never make the
   sidecar claim bytes that are not on stable storage.

Details and the reasoning behind each choice: [`docs/design.md`](docs/design.md).
Where the CPU actually goes, and what was measured before being changed:
[`docs/audit.md`](docs/audit.md).

## Platform

**Linux only** (developed and tested on Linux/x11). It relies on `pwritev`, `posix_fallocate` and
`/proc`-friendly assumptions; macOS would mostly work but is untested, Windows would need an
IOCP/Registered-I/O backend instead of `pwritev`. Being Linux-only is deliberate: it leaves
`io_uring`, `kTLS` and `splice` on the table without cross-platform compromises.

## Tests

```bash
cargo test                       # 10 unit + 16 end-to-end + 3 reuse + 4 proxy tests
cargo test -p dlx-core --test engine   # the end-to-end set alone
cargo test -p dlx-core --test keepalive # reuse, and what a lying server does to it
cargo test -p dlx-core --test proxy    # absolute-form, CONNECT + credentials, 407
cargo run -p dlx-core --release --example handshake -- <url> 24  # per-request cost, fresh vs reused
cargo run -p dlx-core --release --example serve -- 1024 8080     # local origin, for CPU measurement
```

The end-to-end suite runs a real local HTTP server thread and drives the real engine over TCP:
ranged download byte-exactness, single connection, server without range support, `429` retry,
dropped connection mid-segment, redirect, forwarded `Authorization`, pinned-address fan-out path,
overwrite protection, pause-then-resume, hedging of a lone slow segment, transient-drop retry,
and fast fail on a permanent 404. Also two framing guards: a `Transfer-Encoding: chunked` response is
refused instead of being written to disk with its chunk headers in it, and a `416` fails the download
instead of re-claiming the same span forever. The proxy suite runs a real forwarding proxy: a
plain-HTTP download through it (checking the requests arrive in absolute form), a `CONNECT` with
credentials, and a `407`.

## Dependencies

Renovate watches the three kinds of dependency this repo has: cargo crates (including the 68
transitive ones gpui drags in), the GitHub Actions used by CI (pinned to commit SHAs, not tags), and
the runner images. Its [dependency dashboard](https://github.com/mrrizkin/dlx/issues) is the place to
see and approve the deferred ones.

* **Vulnerabilities are not scheduled.** GitHub advisories and OSV both feed it; a vulnerable crate
  opens a PR immediately, outside every window, and never automerges on its own.
* **Patch and minor bumps are grouped** (`cargo patch updates`, `cargo minor updates`) so a quiet
  week is one review. `rangeStrategy: update-lockfile` means Cargo.lock moves and `Cargo.toml` keeps
  its ranges, except where a range is too narrow to hold the fix.
* **Majors need approval** on the dashboard, and gpui's tree (`gpui`, `blade-*`, `zed-*`) moves as one
  branch because a partial bump fails at link time rather than at compile time.
* `vendor/xattr` is excluded: it is a local one-line patch for the Linux `ENOATTR`/`ENODATA` breakage.

PRs are gated by the seven CI jobs (`master` requires all of them and an up-to-date branch), so an
automerged digest bump still has to pass the same build, test and packaging run as anything else.

## Status

Working: HTTP/1.1 ranged downloads, resume, connection reuse, buffer recycling, AIMD with
rate-limit backoff, hedging (by rate, not by tail size), endgame fine splitting, failed-span retry
priority with backoff, fan-out, extra headers, HTTP proxy (`CONNECT` and absolute-form), pause/resume,
CLI/TUI/GUI, benchmark sweep, 33 tests.

Two Dependabot advisories are accepted, both in `dlx-gui`'s dependency chain and both without a
fix in a version `gpui` allows: `grid 0.18` (an integer overflow in `Grid::expand_rows`, reachable
only through gpui's own layout cache, which this program never drives) and `lru 0.12` (`IterMut`
Stacked-Borrows violation, an iterator we do not reach). They will be taken when `gpui` raises those
requirements; the CLI and TUI do not link either crate.

Not yet: `io_uring` write path (batched `pwritev` is within a few percent at gigabit speed, and the
measurement in [`docs/audit.md`](docs/audit.md) says the remaining cost is the kernel's two copies,
not our syscalls), `kTLS` + `splice`, HLS/DASH, chunked-transfer decoding (refused today, not
decoded), browser integration, checksum verification, multi-file queue.

Only download what you are allowed to download.
