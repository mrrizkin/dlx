# dlx design notes

Every decision here exists because of a measured problem, not a preference. They are written down so
the next change can argue with the reason, not just the code.

## 1. Nothing in this program makes the network faster

A download's ceiling is set by the bottleneck link, the server's per-connection policy, and the
path's loss/latency. `dlx` cannot raise any of those. What it can do is stop *wasting* the ceiling:

- TCP slow start: parallel connections overlap their ramp-up instead of serializing it.
- Congestion loss: with N connections, one bad stream costs 1/N of throughput, not all of it.
- Server-side fair sharing per connection: N connections get N shares.
- Head-of-line stalls: a slow segment is hedged, not waited on.

The corollary matters for expectations: on a host that already gives a full-speed single stream,
`dlx` will be within a few percent of `curl`. Run `dlx bench` before believing anything.

## 2. Why HTTP/1.1 and N connections instead of HTTP/2

HTTP/2 multiplexes all streams over one TCP connection: one congestion window, one flow-control
window, and TCP head-of-line blocking under loss. That is exactly the shape a segmented download
tries to escape. XDM forces HTTP/1.1 for the same reason. `dlx` does too (`Client::get_once`), and
pays for it with one TLS handshake per connection — amortized over a whole segment.

HTTP/3 is the interesting exception (independent loss recovery per stream), but it needs a QUIC
stack and per-stream flow control tuning; it is a later project, not a flag.

## 3. Range requests, one per segment, reusing the connection

Each worker issues **one** `GET` with `Range: bytes=start+done..end-1` and streams it to completion.
Windowed re-requests (1 MiB per request) would give finer-grained work stealing but cost a round trip
per window: at 20 MiB/s that is several requests per second per connection, and each one restarts
slow start.

Splitting is **suffix-only**: to split a segment, its `end` moves back and a new segment covers the
tail. A reader that is already streaming keeps its original response but stops at the new boundary,
so no response ever has to be revised behind a live connection. The bytes the server still sends past
the boundary are discarded — a few hundred KiB per split, which is cheaper than a re-request.

## 4. One writer thread, batched positional writes

Network tasks never touch the file system directly. They hand `(offset, bytes)` to a single writer
thread through a bounded channel (64 × 256 KiB ≈ 16 MiB of slack), which:

- drains the queue and writes contiguous runs with a single `pwritev` (up to 32 iovecs = 8 MiB per
  syscall), falling back to `write_all_at` for out-of-order arrivals;
- preallocates the file with `posix_fallocate`, so extents are contiguous and no allocation stall
  lands in the write path;
- `fsync`s every 256 MiB and on pause/close, never every few MiB.

Why not let each connection write? Because a slow `write` blocks that connection's `read`, the kernel
receive buffer fills, and the stream is throttled — a disk stall becomes a network stall. Why not
`io_uring` yet? At gigabit speed the write path costs a few percent of one core; batching already
removes most of the syscall cost. `io_uring` pays off at ≥5 Gbit/s or with many concurrent downloads,
which is a measurement to make, not a rewrite to assume. (XDM's own comments report that an
`AsynchronousFileChannel` cost them +47% CPU versus a shared `FileChannel`.)

`pwritev` needs the offsets, and out-of-order segments are normal here, so the writer respects file
position rather than append order. That also makes hedged duplicate writes harmless: both copies
write identical bytes at identical offsets.

## 5. Adaptive connections (AIMD), not a fixed number

A fixed 8 is wrong for half the internet: some hosts cap per connection (8 wins big), others cap per
IP (8 connections get the same total, or a 429). `dlx` starts at the requested count, pre-splits to
it, then every 2 seconds:

- throughput up ≥3% and target < ceiling → `target += 1`;
- throughput down ≥10% → `target = max(1, target * 3/4)`.

Workers retire by themselves when there are more of them than the target; the supervisor spawns more
when there are fewer. The TUI's `+`/`-` move the ceiling live, so the controller's behaviour is
observable instead of magic.

## 6. Hedging instead of tail racing

XDM races only tails below 256 KiB (too small to split). `dlx` hedges any segment whose EWMA rate is
under half the median of the busy segments, up to a 4 MiB tail, with a budget of concurrent hedges.
The hedge writes to the same offsets; the segment's reader stops at the hedge boundary once it is in,
and the response is abandoned. Cost: a few MiB of extra traffic per slow segment. Gain: the tail of
the rate distribution stops setting the completion time.

Resume treats the two as separate spans (frontier, and the hedged suffix), so a crash between them
only costs re-fetching the gap.

## 7. Resume is only as good as the fsync

The sidecar (`<output>.dlx.json`) is written **after** `writer.sync()` returns, so every span it lists
is on stable storage. On load, spans are merged, validated against the probe (size, and ETag or
Last-Modified when both sides have one), and the gaps become the new segment table. A part file that
is missing or shorter than the expected size means start over, never "resume into a different file".

Downloads write to `<output>.dlx.part` and are renamed on completion, so a half-finished file never
appears under the final name.

## 8. Locks: never in the progress path

The first version locked a `Mutex<Stats>` to publish a snapshot; under load, workers contending on
that same lock stalled the supervisor, and the whole download froze with data sitting unread in the
kernel's receive buffers. Everything a UI reads is now either an `AtomicU64` or an `Arc<Snapshot>`
published through a `watch` channel, and the speed meter is only ever `try_lock`ed (falling back to
the last value). Lesson: in a download engine, any lock that both the I/O tasks and the display path
touch is a stall waiting for a slow disk or a slow reader.

## 9. Socket options are not cosmetic

`SO_RCVBUF` must be set before `connect`, because the window scale factor is negotiated in the SYN.
That is why the connect path builds the socket with `socket2` in a blocking helper (`spawn_blocking`)
rather than using `TcpStream::connect`: with a 32 MiB receive buffer and autotuning disabled
(`net.ipv4.tcp_moderate_rcvbuf=0`), a 10 Gbit/s × 200 ms path stops being window-limited from the
first packet. On a LAN it changes nothing, which is why it stays opt-in (`--rcvbuf`).

Happy Eyeballs (`fastFallback` equivalent) is implemented as staggered `connect`s, so a dead IPv6
address costs 250 ms instead of a connection timeout.

## 10. Rate limits are a signal about the connection count

A `429`/`503` is not a transient segment failure: it means "you are asking for too much, from this
IP". Retrying harder is exactly wrong. `dlx` therefore treats it as control input: cut the target to
¾, refuse to grow this epoch, and wait the server's own `Retry-After` (capped at 300 s) instead of
the usual jittered backoff. A throttle epoch overrides AIMD's own measurement, because the server
knows about limits the client cannot see.

## 11. Fan-out must be verified, not assumed

`--fan-out` pins one segment per address from the host's A/AAAA set, keeping the `Host` header and TLS
SNI untouched. The first version pinned whatever DNS returned — and immediately died on a v4-only
network, because the CDN's first two records were IPv6. Addresses are now filtered by a 2 s TCP
connect before use, fan-out is disabled when fewer than two survive, and a pinned connect that fails
mid-download falls back to normal resolution instead of failing the segment.

## 12. What we took from XDM (amati, tiru, modifikasi)

Read in XDM 9's source (`xdm-core/.../web/http/`), then either copied, changed, or rejected:

| XDM | here | verdict |
|---|---|---|
| `HttpDownloader.kt` forces `Protocol.HTTP_1_1` | `Client::get_once` never offers h2 | **tiru** — multiplexing shares one cwnd, which is what we are escaping |
| single `FileChannel` + positional writes, `AsynchronousFileChannel` measured at +47% CPU | one writer thread, `pwritev` batches, `posix_fallocate` | **tiru + modifikasi** — same reasoning, but batched syscalls and hand-rolled positioning |
| `splitChuck()`: suffix half of the largest chunk, `if (rem < MIN_SPLIT_BYTES) return` | `split_largest()`: suffix half of the largest remaining span | **tiru** |
| `MIN_SPLIT_BYTES = 256 KiB` | `MIN_SPLIT = 1 MiB` mid-file, **128 KiB in the endgame** | **modifikasi** — see below |
| `TailRacer`: a chunk under 256 KiB is fetched by a second thread into memory, committed only if still needed | hedge: the slow segment's tail goes to a second request, written positionally | **modifikasi** — no commit step needed because both copies write identical bytes; and we hedge by rate, not by size |
| `startTailRacers()` when nothing is big enough to split | not needed: we split down to 128 KiB, which is cheaper than a duplicate request | **modifikasi** |
| `retryFailedChunk(rc)` runs *before* every new split | `claim()` prefers spans with `retries > 0`; a temporary failure parks the span in a backoff window instead of retiring it | **tiru** |
| `takeOverChunk` lets a finished chunk reclaim an adjacent failure | a worker immediately claims the next span; failures are re-claimable by anyone after their window | **tiru** (simpler mechanism) |
| 256 KiB read buffer per chunk | `READ_BUF = 256 KiB` | **tiru** |
| `SharedTls.kt` process-wide session cache | one `ClientConfig` for the whole process, `Resumption::in_memory_sessions(512)` | **tiru** |
| fsync every 8 MiB (`FLUSH_EVERY`) | fsync every 256 MiB | **modifikasi** — their cadence targets FAT32 preallocation; our sidecar only records fsynced bytes, so a crash costs at most one sync interval |
| fixed `maxSegments` (default 8) | AIMD on measured throughput, 429-aware | **modifikasi** — a fixed number is wrong for half the internet |
| one connection per chunk, reusing the finished connection for the next chunk | a worker keeps its `Conn` across claims; `Response::into_conn` hands it back only when the body was read to the last byte and the server did not say `close` | **tiru** — this was the one place XDM was ahead. Measured on cdn.kernel.org: a one-byte range request costs 66.5 ms on a fresh connection and 19.0 ms on a reused one, so each skipped handshake is worth ~47 ms |
| 256 KiB `ByteArrayOutputStream`/`ByteBuffer` per chunk, allocated per read | one pooled buffer per chunk, handed to the writer with an explicit length and returned | **modifikasi** — see `docs/audit.md`; the allocation was two thirds of our user-space CPU |
| `HttpDownloader` has no proxy path (relies on a JVM-wide proxy selector) | `--proxy`: `CONNECT` for TLS, absolute-form for plain HTTP, `Proxy-Authorization` from the URL | **modifikasi** |
| `startChunks()` starts exactly `maxChunk` chunks and lets the rest wait as `Ready` | pre-split into `connections × 4` segments, which are a queue rather than more parallelism | **modifikasi** — without a queue each worker uses its connection once and the reuse code never runs; with it, a 134 MiB download goes from ~0 to 24 reused requests, and 5-run medians went from 21.4 to 23.6 MiB/s (+10%, noisy CDN) |

The endgame is the interesting one. XDM cannot split below 256 KiB, so its last few hundred
kilobytes are raced by a second thread fetching into memory. We *can* split that small, so
`effective_min_split` drops the floor to 128 KiB once less than 8 MiB remains, and the last megabytes
are simply divided among the idle connections. Same goal, one mechanism fewer, no duplicate traffic.

### The accounting bug that came with it

`Report.bytes` used to be `writer.written` and progress used a sum of per-segment `done` counters.
Both count *writes*, and a hedge writes bytes another reader may also have written, so a hedged
download could report more bytes than the file had (137.7 MiB for a 133.6 MiB file, md5 still
correct — the file was fine, the number was not). Worse, the same counters fed the "all segments
finished but bytes are missing" failure check, where an over-count could hide a hole.

Everything that answers "what is on disk" is now derived from one place: `spans()` (segment
frontiers plus hedged tails) merged through `gaps()`, the same function the resume sidecar is built
from. `covered()` = total − missing. Counters are only ever used to move a reader forward, and
`frontier()` is clamped at the segment's end so a reader that wrote past a hedge boundary cannot
inflate it.

## 13. Where the next wins are

1. `kTLS` + `splice`: the only remaining structural win. The audit measured 1.94 s of *system* time
   per GiB on loopback — two kernel copies, of which `splice` from a kTLS socket removes one. It is
   also the change that deletes the read loop and the writer channel along with it, at the cost of a
   pipe, kernel cipher negotiation, and Linux-only support (already true).
2. `io_uring`: **behind #1, not instead of it.** 128 `pwritev` calls per GiB is not a bottleneck, and
   fewer syscalls for a copy that should not exist is not the win. Revisit only when a 10 Gbit/s link
   is available to measure on.
3. Pre-open the next segment's connection while the current one is streaming: with keep-alive the
   setup cost is paid once per connection, but the *first* request on each still waits for a
   TCP+TLS handshake before any bytes flow.
4. HLS/DASH: the same scheduler over a segment list instead of byte ranges.
5. HTTP/2 for servers that cap *streams* rather than connections (rare, and it needs its own
   experiment: h2 multiplexing shares one congestion window, which is why we avoid it by default).

## 14. Audit results in one line

Recycling the read buffers and removing the two mutexes from the read loop took user-space CPU per
GiB from 0.39 s to 0.03 s and page faults from 44 000 to 8 400; everything else that looked like a
candidate was measured and left alone. Full detail, including what remains and why:
[`audit.md`](audit.md).
