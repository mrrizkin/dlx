//! Throughput measurement: a per-item EWMA and a windowed global meter.

use std::collections::VecDeque;
use std::time::Instant;

/// Exponentially weighted moving average of bytes per second.
///
/// Used by the hedger to decide whether one segment is being served more slowly than the others:
/// comparing EWMAs of equal age is fair, comparing raw byte counts is not.
#[derive(Debug, Clone)]
pub struct Ewma {
    alpha: f64,
    value: f64,
    primed: bool,
}

impl Ewma {
    pub fn new(alpha: f64) -> Self {
        Self { alpha, value: 0.0, primed: false }
    }

    /// Feeds a new instantaneous rate (bytes/sec).
    pub fn update(&mut self, sample: f64) {
        if !self.primed {
            self.value = sample;
            self.primed = true;
        } else {
            self.value += self.alpha * (sample - self.value);
        }
    }

    pub fn value(&self) -> f64 {
        self.value
    }

    pub fn reset(&mut self) {
        self.value = 0.0;
        self.primed = false;
    }
}

impl Default for Ewma {
    fn default() -> Self {
        Self::new(0.3)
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
    fn ewma_converges() {
        let mut e = Ewma::new(0.5);
        e.update(0.0);
        for _ in 0..40 {
            e.update(100.0);
        }
        assert!((e.value() - 100.0).abs() < 1.0, "got {}", e.value());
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
