//! Throughput measurement: a per-segment EWMA and a windowed global meter.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Exponentially weighted moving average of bytes per second, in one atomic.
///
/// Used by the hedger to decide whether one segment is being served more slowly than the others:
/// comparing EWMAs of equal age is fair, comparing raw byte counts is not.
///
/// Only the segment's own reader writes the value and only the supervisor reads it, so the update is
/// a plain read-modify-write with a compare-exchange retry rather than a mutex: the hedger runs while
/// the reader is in its hot loop, and a lock there is a lock in the read path. `0.0` doubles as
/// "never measured", which is why a sample of zero is never recorded.
#[derive(Debug, Default)]
pub struct Rate(AtomicU64);

impl Rate {
    pub const ALPHA: f64 = 0.35;

    pub fn new() -> Self {
        Self(AtomicU64::new(0.0f64.to_bits()))
    }

    /// Feeds a new instantaneous rate (bytes/sec).
    pub fn note(&self, sample: f64) {
        if !sample.is_finite() || sample <= 0.0 {
            return;
        }
        let mut bits = self.0.load(Ordering::Relaxed);
        loop {
            let old = f64::from_bits(bits);
            let new = if old > 0.0 { old + Self::ALPHA * (sample - old) } else { sample };
            match self.0.compare_exchange_weak(bits, new.to_bits(), Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return,
                Err(observed) => bits = observed,
            }
        }
    }

    pub fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::Relaxed))
    }

    pub fn reset(&self) {
        self.0.store(0.0f64.to_bits(), Ordering::Relaxed);
    }
}

/// Global speed over a sliding window of samples.
#[derive(Debug)]
pub struct SpeedMeter {
    window: std::time::Duration,
    samples: VecDeque<(Instant, u64)>,
}

impl SpeedMeter {
    pub fn new(window: std::time::Duration) -> Self {
        Self { window, samples: VecDeque::with_capacity(64) }
    }

    pub fn push(&mut self, now: Instant, total: u64) {
        self.samples.push_back((now, total));
        while let Some(&(t, _)) = self.samples.front() {
            if now.duration_since(t) > self.window && self.samples.len() > 1 {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }

    /// Bytes per second over the window, or 0 when there is not enough history yet.
    pub fn speed(&self) -> f64 {
        match (self.samples.front(), self.samples.back()) {
            (Some(&(t0, b0)), Some(&(t1, b1))) if self.samples.len() > 1 => {
                let dt = t1.duration_since(t0).as_secs_f64();
                if dt <= 0.0 {
                    0.0
                } else {
                    (b1.saturating_sub(b0)) as f64 / dt
                }
            }
            _ => 0.0,
        }
    }

    pub fn reset(&mut self) {
        self.samples.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_converges() {
        let r = Rate::new();
        r.note(0.0);
        assert_eq!(r.get(), 0.0, "a zero sample must not prime the average");
        for _ in 0..40 {
            r.note(100.0);
        }
        assert!((r.get() - 100.0).abs() < 1.0, "got {}", r.get());
        r.reset();
        assert_eq!(r.get(), 0.0);
    }

    #[test]
    fn meter_needs_two_samples() {
        let mut m = SpeedMeter::new(std::time::Duration::from_secs(2));
        let t = Instant::now();
        m.push(t, 0);
        assert_eq!(m.speed(), 0.0);
        m.push(t + std::time::Duration::from_secs(1), 1_000_000);
        assert!((m.speed() - 1_000_000.0).abs() < 1.0);
    }
}
