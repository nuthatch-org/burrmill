//! Allocation counts for the hot paths (#660): this crate's unit tests run under a counting
//! allocator, and `assert_allocs!` holds a block to an exact number once it has warmed up.
//!
//! The count is the calling thread's alone, so tests running beside each other do not see one
//! another's. What a block hands to another thread is therefore not counted: measure a path that
//! stays on its own.
//!
//! The numbers in the tests are what the paths do today, for the toolchain in `rust-toolchain.toml`
//! and the versions in `Cargo.lock`. One that moves is either a new allocation to remove or, where
//! it is wanted or a dependency brought it, the new number to write down.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    // `const` and without a destructor, so the allocator can read it at any point of a thread.
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

struct Counting;

fn count() {
    ALLOCATIONS.with(|n| n.set(n.get() + 1));
}

// A `realloc` counts as one: a buffer that grows on a hot path is what this is here to see.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        count();
        unsafe { System.realloc(p, l, new) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// How many times `f` allocated on this thread, and what it returned.
pub(crate) fn counted<T>(f: impl FnOnce() -> T) -> (u64, T) {
    let before = ALLOCATIONS.with(Cell::get);
    let out = f();
    (ALLOCATIONS.with(Cell::get) - before, out)
}

/// Runs `$block` once to warm up, then again counted, and holds that run to exactly `$n`
/// allocations. The second run's value is the macro's.
macro_rules! assert_allocs {
    ($n:expr, $block:expr) => {{
        let _ = std::hint::black_box($block);
        let (allocations, out) = $crate::allocs::counted(|| $block);
        assert_eq!(
            allocations,
            $n,
            "allocations in `{}` after warm-up",
            stringify!($block)
        );
        std::hint::black_box(out)
    }};
}

mod tests {
    #[test]
    fn a_block_that_allocates_nothing_counts_nothing() {
        let mut v: Vec<u64> = Vec::with_capacity(8);
        assert_allocs!(0, {
            v.clear();
            v.push(1);
        });
    }

    #[test]
    fn an_allocation_and_a_growth_each_count() {
        assert_allocs!(1, Vec::<u8>::with_capacity(1));
        assert_allocs!(2, {
            let mut v = std::hint::black_box(Vec::<u8>::with_capacity(1));
            v.reserve_exact(64);
            v
        });
    }

    #[test]
    #[should_panic(expected = "after warm-up")]
    fn an_allocation_where_none_is_expected_fails() {
        assert_allocs!(0, Vec::<u8>::with_capacity(1));
    }
}
