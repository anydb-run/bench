//! HDR histogram wrappers and open-loop latency accounting.
//!
//! Every latency is recorded in nanoseconds regardless of the reporting unit.
//! The histogram is created with three significant digits, so one million
//! samples stay below 64 KiB while p99 resolution stays within 1%.

use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

use crate::error::{Error, Result};

/// Significant digits of every recorded distribution.
const SIGFIG: u8 = 3;
/// Nanoseconds per microsecond.
const NS_PER_US: u64 = 1_000;
/// Smallest recorded latency, keeping zero out of the logarithmic buckets.
const MIN_NS: u64 = 1;

/// One latency distribution.
#[derive(Debug, Clone)]
pub struct Hist {
  inner: Histogram<u64>,
}

/// Percentile summary in microseconds.
#[derive(Debug, Clone, Copy, Default)]
pub struct LatSummary {
  /// Recorded sample count.
  pub count: u64,
  /// Arithmetic mean.
  pub mean_us: f64,
  /// Median.
  pub p50_us: f64,
  /// 95th percentile.
  pub p95_us: f64,
  /// 99th percentile.
  pub p99_us: f64,
  /// Maximum sample.
  pub max_us: f64,
}

impl Hist {
  /// Creates an empty distribution that auto-resizes its highest trackable
  /// value.
  ///
  /// # Errors
  ///
  /// Returns a histogram creation failure.
  pub fn new() -> Result<Self> {
    Histogram::new(SIGFIG)
      .map(|inner| Self { inner })
      .map_err(|err| Error::Hist(err.to_string()))
  }

  /// Records one nanosecond sample.
  ///
  /// # Errors
  ///
  /// Returns a recording failure for an out-of-range sample.
  pub fn record_ns(&mut self, ns: u64) -> Result<()> {
    self
      .inner
      .record(ns.max(MIN_NS))
      .map_err(|err| Error::Hist(err.to_string()))
  }

  /// Records one microsecond sample.
  ///
  /// # Errors
  ///
  /// Returns a recording failure for an out-of-range sample.
  pub fn record_us(&mut self, us: u64) -> Result<()> {
    self.record_ns(us.saturating_mul(NS_PER_US))
  }

  /// Records one duration.
  ///
  /// # Errors
  ///
  /// Returns a recording failure for an out-of-range duration.
  pub fn record_duration(&mut self, dur: Duration) -> Result<()> {
    self.record_ns(u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX))
  }

  /// Records one open-loop sample from the intended start to completion.
  ///
  /// The clock starts at `min(intended, start)`: when the loop is on schedule
  /// that is the actual start, and when it is behind it is the moment the
  /// request should have started. This is the coordinated-omission-free
  /// definition: queueing delay caused by a slow earlier request is counted
  /// against the later request instead of disappearing.
  ///
  /// # Errors
  ///
  /// Returns a recording failure for an out-of-range duration.
  pub fn record_observed(&mut self, intended: Instant, start: Instant, end: Instant) -> Result<()> {
    let base = start.min(intended);
    let latency = end.checked_duration_since(base).unwrap_or_default();
    self.record_duration(latency)
  }

  /// Folds another distribution into this one.
  ///
  /// # Errors
  ///
  /// Returns a merge failure when the histograms are incompatible.
  pub fn merge(&mut self, other: &Self) -> Result<()> {
    self
      .inner
      .add(&other.inner)
      .map_err(|err| Error::Hist(err.to_string()))
  }

  /// Recorded sample count.
  #[inline]
  pub fn count(&self) -> u64 {
    self.inner.len()
  }

  /// Whether no sample was recorded.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Single quantile value in microseconds.
  #[inline]
  #[must_use]
  pub fn quantile_us(&self, quantile: f64) -> f64 {
    self.inner.value_at_quantile(quantile) as f64 / NS_PER_US as f64
  }

  /// 99.9th percentile latency in microseconds.
  #[inline]
  #[must_use]
  pub fn p999_us(&self) -> f64 {
    self.quantile_us(0.999)
  }

  /// Percentile summary in microseconds.
  pub fn summary(&self) -> LatSummary {
    let us = |ns: u64| ns as f64 / NS_PER_US as f64;
    LatSummary {
      count: self.inner.len(),
      mean_us: us(self.inner.mean() as u64),
      p50_us: us(self.inner.value_at_quantile(0.50)),
      p95_us: us(self.inner.value_at_quantile(0.95)),
      p99_us: us(self.inner.value_at_quantile(0.99)),
      max_us: us(self.inner.max()),
    }
  }

  /// Transfers every sample into `target`.
  ///
  /// # Errors
  ///
  /// Returns a merge failure.
  pub fn drain_into(&self, target: &mut Self) -> Result<()> {
    target.merge(self)
  }
}

/// Tracks the intended emission time of an open-loop schedule.
#[derive(Debug, Clone, Copy)]
pub struct OpenLoop {
  /// Intended start of the next operation.
  next: Instant,
  /// Emission interval.
  interval: Duration,
}

impl OpenLoop {
  /// Builds a schedule starting at `start`.
  ///
  /// # Errors
  ///
  /// Returns an input error when `rate_per_s` is zero.
  pub fn new(start: Instant, rate_per_s: u64) -> Result<Self> {
    if rate_per_s == 0 {
      return Err(Error::Input(String::from("rate_per_s must be positive")));
    }
    let interval = Duration::from_nanos((1_000_000_000_u64 / rate_per_s).max(MIN_NS));
    Ok(Self {
      next: start,
      interval,
    })
  }

  /// Consumes the intended start of the next operation.
  pub fn take(&mut self) -> Instant {
    let intended = self.next;
    self.next = intended + self.interval;
    intended
  }

  /// Returns the next intended start and whether the schedule was reset.
  ///
  /// An offered rate above the measured service rate cannot be sustained. When
  /// the loop falls more than `max_lag` behind, the schedule restarts at `now`
  /// instead of accumulating an unbounded backlog; the caller reports the reset
  /// count and the achieved rate beside the queue-inclusive latency.
  pub fn next(&mut self, now: Instant, max_lag: Duration) -> (Instant, bool) {
    if now.saturating_duration_since(self.next) > max_lag {
      self.next = now + self.interval;
      return (now, true);
    }
    let intended = self.next;
    self.next = intended + self.interval;
    (intended, false)
  }

  /// Emission interval.
  #[inline]
  pub const fn interval(&self) -> Duration {
    self.interval
  }
}
