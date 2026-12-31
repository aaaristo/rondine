//! Counts the memory of the program. Monty reads its use from there.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::Ordering::Relaxed;

use monty_types::{BASELINE_MEMORY, LIVE_MEMORY};

struct Counting;

// SAFETY: every call goes on to the system's allocator unchanged; only the sizes are counted.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            LIVE_MEMORY.fetch_add(l.size(), Relaxed);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(l) };
        if !p.is_null() {
            LIVE_MEMORY.fetch_add(l.size(), Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE_MEMORY.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(p, l, size) };
        if !new.is_null() {
            LIVE_MEMORY.fetch_add(size, Relaxed);
            LIVE_MEMORY.fetch_sub(l.size(), Relaxed);
        }
        new
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// What is in use now.
pub(crate) fn live() -> usize {
    LIVE_MEMORY.load(Relaxed)
}

/// From here on, the program counts as using `used` bytes.
pub(crate) fn measure_from(used: usize) {
    BASELINE_MEMORY.store(live().saturating_sub(used), Relaxed);
}
