//! Thread-local heap accounting for the memory-bound benchmark dimensions.
//!
//! The benchmark runs on one `hio` core, so a thread-local counter is enough
//! and avoids the atomics the workspace forbids. Allocations that started on
//! another thread are ignored by the releasing thread through a saturating
//! subtraction, which keeps the counter monotone under that mismatch.

use core::{
  alloc::{GlobalAlloc, Layout},
  result::Result as CoreResult,
};
use std::{alloc::System, cell::Cell, thread_local};

thread_local! {
  /// Bytes currently owned by this thread.
  static LIVE: Cell<usize> = const { Cell::new(0) };
  /// Highest `LIVE` value observed on this thread.
  static PEAK: Cell<usize> = const { Cell::new(0) };
}

/// Records one allocation delta on the current thread.
fn add(layout: Layout) {
  let _ = LIVE.try_with(|live| {
    let next = live.get().saturating_add(layout.size());
    live.set(next);
    let _ = PEAK.try_with(|peak| {
      if next > peak.get() {
        peak.set(next);
      }
    });
  });
}

/// Records one release on the current thread.
fn sub(layout: Layout) {
  let _ = LIVE.try_with(|live| {
    live.set(live.get().saturating_sub(layout.size()));
  });
}

/// Allocator that mirrors [`System`] while tracking the current thread.
pub struct Tracking;

// SAFETY: every method forwards to `System` with the same layout and returns
// its pointer unchanged; the bookkeeping only touches thread-local cells.
unsafe impl GlobalAlloc for Tracking {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      add(layout);
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      add(layout);
    }
    ptr
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    sub(layout);
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.dealloc(ptr, layout) };
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: the caller upholds `GlobalAlloc::realloc`'s contract.
    let next = unsafe { System.realloc(ptr, layout, new_size) };
    if !next.is_null() {
      if new_size >= layout.size() {
        add(Layout::from_size_align(new_size - layout.size(), layout.align()).unwrap_or(layout));
      } else {
        sub(Layout::from_size_align(layout.size() - new_size, layout.align()).unwrap_or(layout));
      }
    }
    next
  }
}

// The benchmark and its regression tests are the only linking binaries, so the
// tracking allocator is the process allocator for both.
#[global_allocator]
static TRACKING: Tracking = Tracking;

/// Heap state of the current thread.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllocSnapshot {
  /// Live bytes.
  pub live_byte: usize,
  /// Peak live bytes since the last reset.
  pub peak_byte: usize,
}

/// Reads the current thread's heap state.
#[must_use]
pub fn snapshot() -> AllocSnapshot {
  AllocSnapshot {
    live_byte: LIVE.with(Cell::get),
    peak_byte: PEAK.with(Cell::get),
  }
}

/// Sets the peak watermark to the current live size and returns the state
/// before the reset.
#[must_use]
pub fn reset_peak() -> AllocSnapshot {
  let live = LIVE.with(Cell::get);
  let peak = PEAK.with(|cell| cell.replace(live));
  AllocSnapshot {
    live_byte: live,
    peak_byte: peak,
  }
}

/// Clears the peak watermark and returns the current live baseline.
#[must_use]
pub fn begin_peak() -> usize {
  let _ = reset_peak();
  LIVE.with(Cell::get)
}

/// Peak heap growth above `base` since [`begin_peak`].
#[must_use]
pub fn peak_since(base: usize) -> usize {
  PEAK.with(Cell::get).saturating_sub(base)
}

/// Runs `body` and returns its value with the peak heap delta it caused.
///
/// The baseline is captured after the peak watermark is reset, so only bytes
/// allocated by `body` participate.
///
/// # Errors
///
/// Returns whatever `body` returns.
pub fn measure_peak<T, E>(body: impl FnOnce() -> CoreResult<T, E>) -> CoreResult<(T, usize), E> {
  let _ = reset_peak();
  let base = LIVE.with(Cell::get);
  let value = body()?;
  let peak = PEAK.with(Cell::get).saturating_sub(base);
  Ok((value, peak))
}
