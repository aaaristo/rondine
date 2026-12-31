//! Counts the memory of the program. Monty reads its use from there.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::Ordering::Relaxed;

use monty_types::{BASELINE_MEMORY, LIVE_MEMORY};

struct Counting;

/// Monty doesn't interrupt a single calculation, and it asks for the time only after many operations. In WebAssembly nothing else
/// can end the program, so there a large number has a price in steps. When they are used up, the memory counts as full: Monty
/// checks that before every large calculation.
///
/// The digits of a number are 32 bits wide in WebAssembly. Texts have an alignment of 1, lists and dictionaries one of 8 or more, but
/// the order of a sorted list looks the same. So the price must leave room for sorting a hundred thousand values.
#[cfg(target_arch = "wasm32")]
pub(crate) mod large_numbers {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU32};

    static WORK: AtomicU32 = AtomicU32::new(0);
    static ALLOWED: AtomicU32 = AtomicU32::new(u32::MAX);
    static FULL: AtomicBool = AtomicBool::new(false);
    /// Counts as used while the memory is "full".
    const EXTRA: usize = 1 << 30;
    /// A number of 3 million digits. Dividing larger ones takes more than ten seconds. Sorting with a `key` reaches this between
    /// 100,000 and 300,000 values.
    const LARGEST_KB: u32 = 1536;

    pub(super) fn allocated(l: Layout) {
        if l.align() != 4 || l.size() < 2048 || ALLOWED.load(Relaxed) == u32::MAX {
            return;
        }
        let kb = (l.size() / 1024) as u32;
        let price = if kb > LARGEST_KB { u32::MAX } else { kb * kb.min(64) };
        let work = WORK.load(Relaxed).saturating_add(price);
        WORK.store(work, Relaxed);
        if work > ALLOWED.load(Relaxed) {
            fill();
        }
    }

    fn fill() {
        if !FULL.swap(true, Relaxed) {
            LIVE_MEMORY.fetch_add(EXTRA, Relaxed);
        }
    }

    /// Whether this, and not the program's memory, was the limit.
    pub(crate) fn full() -> bool {
        FULL.load(Relaxed)
    }

    /// The program goes on, after `work` steps for large numbers.
    pub(crate) fn start(work: u32, allowed: u32) {
        WORK.store(work, Relaxed);
        ALLOWED.store(allowed.min(u32::MAX - 1), Relaxed);
    }

    /// To be called when the program's use is known, see [`measure_from`].
    pub(crate) fn check() {
        if WORK.load(Relaxed) > ALLOWED.load(Relaxed) {
            fill();
        }
    }

    pub(crate) fn work() -> u32 {
        WORK.load(Relaxed)
    }

    /// The program stops for now, and the app's own memory counts as before.
    pub(crate) fn stop() -> u32 {
        ALLOWED.store(u32::MAX, Relaxed);
        if FULL.swap(false, Relaxed) {
            LIVE_MEMORY.fetch_sub(EXTRA, Relaxed);
        }
        WORK.load(Relaxed)
    }
}
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod large_numbers {
    pub(super) fn allocated(_: super::Layout) {}
    pub(crate) fn full() -> bool {
        false
    }
}

// SAFETY: every call goes on to the system's allocator unchanged; only the sizes are counted.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        large_numbers::allocated(l);
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            LIVE_MEMORY.fetch_add(l.size(), Relaxed);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        large_numbers::allocated(l);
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
    #[cfg(target_arch = "wasm32")]
    large_numbers::check();
}
