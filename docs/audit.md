# Audit: where the CPU actually goes

An audit of the engine's hot paths for copies, allocations and locks, done by measuring instead of
guessing. Everything here is reproducible with the two tools described at the end.

The short version: **user-space CPU per GiB fell by 93%**, minor page faults by 81%, and total CPU by
~8%. Nothing else was worth touching, and the numbers say why.

## Method

Loopback has no bandwidth worth speaking of, so a download from a local origin is bound by *our* CPU.
`cargo run -p dlx-core --release --example serve -- 1024 8099` serves a 1 GiB payload from memory with
range support and keep-alive; the client downloads it at ~1.35 GiB/s. `getrusage(RUSAGE_CHILDREN)`
around the child process gives user time, system time, page faults and context switches.

```
$ python3 measure.py ./target/release/dlx -x 8 -o /tmp/big.bin http://127.0.0.1:8099/big.bin
```

Both binaries in the table below are the same commit's tests, built with `--release`.

| per 1 GiB, 8 connections | before | after |
|---|---|---|
| user CPU | 0.39 s | **0.03 s** |
| system CPU | 1.73 s | 1.94 s |
| total CPU | 2.12 s | **1.96 s** |
| minor faults | ~44 000 | **~8 400** |
| buffers taken from the pool | — | 4 115 / 4 245 (**97%**) |
| wall time | 0.75 s | 0.77 s |

The system time did not fall (it slightly rose, within noise): the same pages are still copied twice
by the kernel, and once the copies stop competing for the allocator they are simply accounted
differently. Wall time is unchanged because the loopback transfer is bound by those two kernel
copies, not by anything in user space. At the 25 MiB/s the real internet gives us, 2 s of CPU per
GiB becomes 0.15 s, and the entire subject stops mattering — but the changes are right on principle,
and they are what would let a 10 Gbit/s line be saturated.

## Fixed

Ordered by measured cost, worst first.

### 1. A 256 KiB allocation per chunk (the whole 0.36 s of user time)

```rust
writer.write(offset, buf[..n].to_vec()).await   // one alloc + one 256 KiB memcpy, per chunk
```

At 1.35 GiB/s that is 5 500 allocations and 5 500 copies per second. Worse than the copy: 256 KiB is
above glibc's `mmap` threshold, so each one is a fresh mapping, page faults on first touch, and an
`munmap` — which is exactly the 44 000 minor faults per GiB in the "before" column.

Now a `BufPool` (in `writer.rs`) owns the read buffers. A connection takes one, fills it, and hands it
to the writer *with a length* instead of slicing and copying; the writer writes `data[..len]` and puts
the buffer back. The pool is sized `queue_len + 64` so that every buffer in flight can be recycled;
`take`/`give` use `try_lock` and fall back to allocating rather than ever stalling a connection.

Two consequences worth keeping in mind:

* The buffer is *not* zeroed when it comes back, so `len` is the only thing that decides what is
  written. The writer must never use `data.len()` again — that would write a stale tail.
* The pool must hold at least as many buffers as can be in flight, or the surplus is freed instead of
  recycled. That is what the `recycles_buffers` unit test pins down.

### 2. Two mutexes in the read loop

`Seg::eff_end()` locked a `Mutex<Option<u64>>` and `Seg::rate()` a `Mutex<Ewma>`. The first is read
**once per 256 KiB chunk** — 5 500 times a second — and it is written by the supervisor and the
hedger, precisely while the reader is streaming. Replaced with `AtomicU64` (`NO_HEDGE` sentinel) and
a lock-free EWMA (`speed::Rate`: compare-exchange on the value's bits, `0.0` meaning "never
measured", which is why a zero sample is never recorded).

Bonus: `spans()`, `covered()` and `seg_views()` no longer take a lock per segment, so the whole
progress path is one lock for the table instead of `1 + 2n`.

### 3. The writer locked a mutex to check for an error, per write

`Writer::check()` cloned an `Option<String>` behind a `Mutex` on every single chunk. Now an
`AtomicBool` is checked first (relaxed load), and the mutex is only touched after a failure.

### 4. `sync_now` copied the entire batch

The `Sync`-while-batching path did `batch.to_vec()` — up to 8 MiB of `Vec<u8>` cloned — and then had
its own copy of the write logic. It now reuses `write_batch` and hands the containers over, so there
is one write path and no copy.

### 5. Per-batch allocations in the writer

`write_batch` allocated the `iovec` array and moved the item vector out with `mem::take` on every
batch. Both now live in the writer thread's stack frame and are reused; the empty container is moved
back afterwards.

### 6. Response heads: three allocations and two copies per request

Per request, `Conn::get` allocated a 16 KiB `Vec`, copied the first body bytes out with
`buf[consumed..].to_vec()`, built the request with one `format!` per header line, and lowercased
every extra header's name into a fresh `String`.

Now the head buffer belongs to the `Conn` and comes back through `Response::into_conn` (`Body` holds
it with an offset instead of copying), the request is one `String` written with `write!`, and header
names are compared with `eq_ignore_ascii_case`. Zero allocations per request after the first.

### 7. `trace!` re-read the environment on every call

`std::env::var_os` walks `environ` on each invocation, and the macro sits in the read path's error
handling and in the supervisor. Cached in a `OnceLock`. (Consequence: tracing cannot be toggled
inside a running process, which nobody wants.)

### 8. A retry slept *in the worker*, not on the span (a throughput bug, not a CPU one)

`Outcome::Retry` used to park the worker in `sleep(wait)` for up to 15 s, while `claim()` also skipped
the span through `ready_at`. So a rate-limited server could leave several connections asleep while
other segments were ready to be fetched. The span is now parked and the worker immediately claims the
next one — one mechanism instead of two, and no idle connection slots.

### 9. `Options.retries` was documented but never read

The engine hardcoded 12 attempts. The field was a lie; either wire it or delete it. It is wired now
(`--retries`, default 12 = the old hardcoded value), so the behaviour is unchanged and the knob is
real.

### 10. Two framing holes found while asking "is anything left?"

Neither was a performance issue; both were correctness issues on the error path, which is where an
audit usually finds the real bugs.

* **`Transfer-Encoding: chunked` was written to disk verbatim.** Nothing decoded the chunk framing,
  so a server that ignored `Accept-Encoding: identity` and our `Range` header would produce a file
  containing `16\r\nchunk framing!!!\r\n0\r\n\r\n` — silently, with the download reported as
  successful. It is now refused with a clear error. Decoding it properly is a feature, not a fix;
  refusing is the honest minimum.
* **A `416` was treated as "segment finished".** `remaining` stayed above zero, so the span was
  claimed again immediately, answered `416` again, and the worker spun on one connection forever —
  no progress, no error, no timeout. Reproduced by a test server that advertises a size it does not
  have: before the fix the test was still spinning after 60 s. A `416` means our view of the file is
  wrong (it changed, or the sidecar is stale), so it now fails the download with that message.

### 11. Small lies and dead weight

* `probe::drain` was public API that nothing called (and could not be called: the probe's response is
  dropped with its connection).
* `sh2.fetched.fetch_add(0, …)` — an atomic read-modify-write that existed only to keep a variable
  used.
* `seg_views` computed `s.done().min(s.remaining() + s.done())`, which is `min(x, y + x)` and
  therefore always `x`; the UI now reports the actual frontier.
* `--fan-out` with `--proxy` would have pinned the *origin's* IPs onto connections to the *proxy*.
  Fan-out is now skipped when a proxy is configured, and `Client::open` ignores a pinned address for
  proxy connections.

## Left alone, deliberately

Everything below was checked, and rejected with a reason — because "could be one allocation fewer"
is not the same as "worth changing".

| candidate | cost | verdict |
|---|---|---|
| `Response.headers: HashMap<String, String>` (~15 `String`s per response) | ~32 responses per download *regardless of size* — that is what connection reuse bought us | not hot: ~500 allocations per GiB, i.e. 0.05% of the work. A `Vec<(Box<str>, Box<str>)>` + linear scan would be smaller and probably faster; it is also a public field, so it is not worth breaking for nothing |
| `tokio::time::timeout` per body read (a timer registration per 256 KiB) | ~5 500/s at loopback speed, ~500/s at 1 Gbit/s, inside the 0.03 s we still spend | not hot; removing it would mean hand-rolling deadline handling for a few milliseconds per GiB |
| `Response::final_url: Url` cloned per response | one allocation per request | not hot |
| `Snapshot` + `SegView` allocation per publish | 5/s, off the read path by design | not hot |
| `Stats::statuses` mutex per request | one per request, not per chunk | not hot |
| replacing `tokio::sync::mpsc` with a lock-free ring | ~3 500 futex wakeups/s at 1.35 GiB/s → ~250/s at 1 Gbit/s | not hot, and back pressure is a feature |
| `io_uring` for the writer | 128 `pwritev` calls per GiB (32-iovec batches) | the syscall count is not the bottleneck; see below |
| `Body` reading into a fixed 16 KiB stack array for heads | one memset per request | not hot |

## What the remaining CPU is

After the fixes, per GiB on loopback: **0.03 s user, 1.94 s system**. The system time is the kernel
doing two copies (socket → user, user → tmpfs), allocating 262 144 page-cache pages, and the
`posix_fallocate` of the output file. Nothing in user space can remove those; the only structural win
left is **kTLS + `splice`**, which lets the ciphertext be spliced from the socket buffer into the file
without ever entering user space, deleting one of the two copies and the whole read/write loop with
it. That is why it sits at #2 in `docs/design.md` §13 and why `io_uring` sits behind it: fewer
syscalls for a copy we should not be making at all is not the win.

## Reproducing

```bash
cargo run -p dlx-core --release --example serve -- 1024 8099 &
python3 - <<'EOF'
import resource, subprocess, time
before = resource.getrusage(resource.RUSAGE_CHILDREN)
subprocess.run(["./target/release/dlx","-x","8","--force","-o","/tmp/big.bin",
                "http://127.0.0.1:8099/big.bin"], capture_output=True)
r = resource.getrusage(resource.RUSAGE_CHILDREN)
for k in ("ru_utime","ru_stime","ru_minflt","ru_nvcsw","ru_nivcsw"):
    print(k, round(getattr(r,k) - getattr(before,k), 3))
EOF
```

The client prints the pool's own accounting on the summary line:
`4 115/4 245 buffers recycled` — recycled over demanded. If that ratio ever drops on a real network,
the pool is too small for the connection count.
