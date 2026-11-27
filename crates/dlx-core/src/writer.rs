//! One writer thread per download, writing with positional `pwritev` batches.
//!
//! Why a dedicated thread instead of "read then write" inside each connection: a slow `write` would
//! stop that connection from reading, and the kernel receive buffer would fill, throttling the
//! stream. Here connections only ever enqueue; the disk is one serialized, batched consumer, which
//! is also what makes `pwritev` worthwhile (one syscall per handful of contiguous 256 KiB buffers
//! instead of one per buffer).

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use crate::error::{Error, Result};

/// Batches larger than this are not worth it: `pwritev` takes at most `IOV_MAX` (1024) iovecs, and
/// 32 x 256 KiB is already 8 MiB of dirty pages per syscall.
const MAX_BATCH: usize = 32;

enum Msg {
    Data { offset: u64, data: Vec<u8> },
    Sync { ack: oneshot::Sender<io::Result<()>> },
    Close { ack: oneshot::Sender<io::Result<()>> },
}

/// Handle to the writer thread.
pub struct Writer {
    tx: mpsc::Sender<Msg>,
    /// Bytes handed to the writer (enqueued), monotonic.
    pub queued: Arc<AtomicU64>,
    /// Bytes the writer has written (through the page cache), monotonic.
    pub written: Arc<AtomicU64>,
    /// Bytes known to be on stable storage (after fsync), monotonic.
    pub synced: Arc<AtomicU64>,
    error: Arc<Mutex<Option<String>>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    pub path: PathBuf,
}

impl Writer {
    /// Opens `path` for random-access writing and preallocates it when the size is known.
    ///
    /// `sync_every` is deliberately large (default 256 MiB): fsync per 8 MiB, as some download
    /// managers do, costs a lot on slow disks and buys nothing that the sidecar cannot provide.
    pub fn spawn(path: &Path, size: Option<u64>, queue_len: usize, sync_every: u64) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        if let Some(size) = size {
            if file.metadata()?.len() != size {
                // Preallocate: contiguous extents, no allocation stalls in the write path.
                if posix_fallocate(&file, size).is_err() {
                    file.set_len(size)?;
                }
            }
        }
        let (tx, mut rx) = mpsc::channel::<Msg>(queue_len.max(8));
        let queued = Arc::new(AtomicU64::new(0));
        let written = Arc::new(AtomicU64::new(0));
        let synced = Arc::new(AtomicU64::new(0));
        let error = Arc::new(Mutex::new(None));

        let w = written.clone();
        let q = queued.clone();
        let s = synced.clone();
        let err = error.clone();

        let thread = std::thread::Builder::new()
            .name("dlx-writer".into())
            .spawn(move || {
                let mut last_sync = 0u64;
                let mut batch: Vec<(u64, Vec<u8>)> = Vec::with_capacity(MAX_BATCH);
                let fail = |e: io::Error, err: &Arc<Mutex<Option<String>>>| {
                    *err.lock().unwrap() = Some(e.to_string());
                };

                loop {
                    // Block for the first message, then take whatever else is already queued: this is
                    // the batching that turns N syscalls into one.
                    let Some(first) = rx.blocking_recv() else { return };
                    match first {
                        Msg::Data { offset, data } => {
                            batch.push((offset, data));
                            while batch.len() < MAX_BATCH {
                                match rx.try_recv() {
                                    Ok(Msg::Data { offset, data }) => batch.push((offset, data)),
                                    Ok(Msg::Sync { ack }) => {
                                        let _ = ack.send(sync_now(&batch, &file, &w));
                                        batch.clear();
                                    }
                                    Ok(Msg::Close { ack }) => {
                                        let _ = ack.send(sync_now(&batch, &file, &w));
                                        let _ = file.sync_all();
                                        s.store(w.load(Ordering::Relaxed), Ordering::Relaxed);
                                        return;
                                    }
                                    Err(_) => break,
                                }
                            }
                            if let Err(e) = write_batch(&file, &mut batch, &w) {
                                fail(e, &err);
                                return;
                            }
                            let total = w.load(Ordering::Relaxed);
                            if total - last_sync >= sync_every {
                                if let Err(e) = file.sync_data() {
                                    fail(e, &err);
                                    return;
                                }
                                last_sync = total;
                                s.store(total, Ordering::Relaxed);
                            }
                        }
                        Msg::Sync { ack } => {
                            let res = (|| {
                                if !batch.is_empty() {
                                    write_batch(&file, &mut batch, &w)?;
                                }
                                file.sync_data()?;
                                s.store(w.load(Ordering::Relaxed), Ordering::Relaxed);
                                Ok(())
                            })();
                            let ok = res.is_ok();
                            let _ = ack.send(res);
                            if !ok {
                                return;
                            }
                            last_sync = w.load(Ordering::Relaxed);
                        }
                        Msg::Close { ack } => {
                            let res = (|| {
                                if !batch.is_empty() {
                                    write_batch(&file, &mut batch, &w)?;
                                }
                                file.sync_data()?;
                                s.store(w.load(Ordering::Relaxed), Ordering::Relaxed);
                                Ok::<(), io::Error>(())
                            })();
                            let _ = ack.send(res);
                            return;
                        }
                    }
                }
            })
            .map_err(io::Error::other)?;

        // The counters are shared with the engine; keeping the senders alive here is enough.
        let _ = &q;
        Ok(Self { tx, queued, written, synced, error, thread: Mutex::new(Some(thread)), path: path.to_path_buf() })
    }

    /// Enqueues a buffer for the given file offset. Awaits when the queue is full (back pressure).
    pub async fn write(&self, offset: u64, data: Vec<u8>) -> Result<()> {
        self.check()?;
        self.queued.fetch_add(data.len() as u64, Ordering::Relaxed);
        self.tx
            .send(Msg::Data { offset, data })
            .await
            .map_err(|_| Error::Io(io::Error::other("writer thread stopped")))?;
        self.check()
    }

    /// Forces everything to stable storage and returns once it is there.
    pub async fn sync(&self) -> Result<()> {
        self.check()?;
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Msg::Sync { ack: tx }).await.is_err() {
            return Err(Error::Io(io::Error::other("writer thread stopped")));
        }
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(Error::Io(e)),
            Err(_) => Err(Error::Io(io::Error::other("writer thread stopped"))),
        }
    }

    /// Flushes, syncs and stops the thread.
    pub async fn close(&self) -> Result<()> {
        let Some(thread) = self.thread.lock().unwrap().take() else { return Ok(()) };
        let (tx, rx) = oneshot::channel();
        let res = match self.tx.send(Msg::Close { ack: tx }).await {
            Ok(()) => match rx.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(Error::Io(e)),
                Err(_) => Err(Error::Io(io::Error::other("writer thread stopped"))),
            },
            Err(_) => Err(Error::Io(io::Error::other("writer thread stopped"))),
        };
        // Joining is blocking; keep it off the async runtime threads.
        let _ = tokio::task::spawn_blocking(move || thread.join()).await;
        res
    }

    /// The first disk error, if any.
    pub fn error(&self) -> Option<String> {
        self.error.lock().unwrap().clone()
    }

    fn check(&self) -> Result<()> {
        match self.error() {
            Some(e) => Err(Error::Io(io::Error::other(e))),
            None => Ok(()),
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.lock().unwrap().take() {
            // Best effort: the engine normally closes explicitly before dropping.
            let _ = self.tx.try_send(Msg::Close { ack: { let (tx, _rx) = oneshot::channel(); tx } });
            let _ = thread.join();
        }
    }
}

fn sync_now(batch: &[(u64, Vec<u8>)], file: &File, written: &Arc<AtomicU64>) -> io::Result<()> {
    let mut tmp = batch.to_vec();
    write_batch(file, &mut tmp, written)?;
    file.sync_data()
}

/// Writes the batch, grouping runs of contiguous offsets into single `pwritev` calls.
fn write_batch(file: &File, batch: &mut Vec<(u64, Vec<u8>)>, written: &Arc<AtomicU64>) -> io::Result<()> {
    let fd = file.as_raw_fd();
    let items = std::mem::take(batch);
    let mut total = 0u64;

    // Arrival order is almost always contiguous per segment, so runs are found without sorting.
    let mut i = 0;
    let mut iov: Vec<libc::iovec> = Vec::with_capacity(MAX_BATCH);
    while i < items.len() {
        let base = items[i].0;
        iov.clear();
        let mut end = base;
        let mut j = i;
        while j < items.len() && items[j].0 == end && iov.len() < MAX_BATCH {
            let (offset, data) = &items[j];
            iov.push(libc::iovec { iov_base: data.as_ptr() as *mut libc::c_void, iov_len: data.len() });
            end = offset + data.len() as u64;
            j += 1;
        }
        if j == i {
            // Out of order and not contiguous with the previous item: write it on its own.
            let (offset, data) = &items[i];
            file.write_all_at(data, *offset)?;
            total += data.len() as u64;
            i += 1;
            continue;
        }
        let mut off = base as libc::off_t;
        let mut written_now = 0usize;
        while written_now < iov.len() {
            let n = unsafe { libc::pwritev(fd, iov[written_now..].as_ptr(), (iov.len() - written_now) as i32, off) };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                written.fetch_add(total, Ordering::Relaxed);
                return Err(err);
            }
            if n == 0 {
                written.fetch_add(total, Ordering::Relaxed);
                return Err(io::Error::new(io::ErrorKind::WriteZero, "pwritev wrote 0"));
            }
            let n = n as usize;
            total += n as u64;
            off += n as libc::off_t;
            // A short write may end inside an iovec; advance past the fully written ones.
            let mut left = n;
            let mut idx = written_now;
            while idx < iov.len() && left >= iov[idx].iov_len {
                left -= iov[idx].iov_len;
                idx += 1;
            }
            written_now = idx;
            if left > 0 && written_now < iov.len() {
                iov[written_now].iov_base = unsafe { (iov[written_now].iov_base as *mut u8).add(left) } as *mut libc::c_void;
                iov[written_now].iov_len -= left;
            }
        }
        i = j;
    }
    written.fetch_add(total, Ordering::Relaxed);
    Ok(())
}

fn posix_fallocate(file: &File, size: u64) -> io::Result<()> {
    let rc = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, size as libc::off_t) };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc));
    }
    Ok(())
}

/// Small helper for the engine's periodic sync timer.
pub fn every(period: Duration) -> tokio::time::Interval {
    let mut i = tokio::time::interval(period);
    i.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    i
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn writes_out_of_order_and_contiguous() {
        let dir = std::env::temp_dir().join(format!("dlx-writer-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("out.bin");
        let mut w = Writer::spawn(&path, Some(1024 * 1024), 64, 1 << 20).unwrap();

        w.write(512, vec![b'b'; 512]).await.unwrap();
        w.write(0, vec![b'a'; 512]).await.unwrap();
        // Two contiguous buffers in one batch.
        w.write(1024, vec![b'c'; 1024]).await.unwrap();
        w.write(2048, vec![b'd'; 1024]).await.unwrap();
        w.sync().await.unwrap();
        w.close().await.unwrap();

        let data = std::fs::read(&path).unwrap();
        assert_eq!(data.len(), 1024 * 1024);
        assert_eq!(&data[0..512], &[b'a'; 512][..]);
        assert_eq!(&data[512..1024], &[b'b'; 512][..]);
        assert_eq!(&data[1024..2048], &[b'c'; 1024][..]);
        assert_eq!(&data[2048..3072], &[b'd'; 1024][..]);
        std::fs::remove_dir_all(&dir).ok();
    }
}
