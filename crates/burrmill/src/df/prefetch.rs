//! A prefetch of the per-group state a hash aggregate's merge is about to touch.
//!
//! The final aggregate over high-cardinality keys adds each state row into slot `g` of a table of
//! some megabytes, in the order the rows came and not the order of `g`. Every add waits on a cache
//! miss. The group numbers of the next rows are already known, so their slots are asked for a few
//! rows ahead. A prefetch changes no value and cannot fault, so an address past the end is harmless.

/// Rows ahead of the one being added whose slot is requested.
pub(super) const AHEAD: usize = 16;

/// Asks the cache for the line holding `slots[i]`. A no-op off x86-64.
#[inline(always)]
pub(super) fn slot<T>(slots: *const T, i: usize) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a prefetch is a hint. It reads no memory architecturally and does not fault on an
    // invalid address, and the address is formed with `wrapping_add`, so no pointer rule is broken.
    unsafe {
        core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_T0 }>(
            slots.wrapping_add(i).cast::<i8>(),
        );
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = (slots, i);
}
