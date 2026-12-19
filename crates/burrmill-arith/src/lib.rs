//! Exact integer arithmetic that refuses rather than wraps: Burrmill's overflow kernel.
//!
//! - [`checked_add_i128`] and its siblings, and the [`SumI128`] accumulator: 64- and 128-bit
//!   arithmetic that answers `None` where the exact result does not fit.
//! - [`Limbs`]: fixed-width two's complement integers of 2 to 5 little-endian 64-bit limbs (128 to
//!   320 bits), with checked add, subtract and negate, small multiply and divide, and conversions.
//!
//! The crate has no dependencies and no `unsafe`, and it never allocates.
//!
//! **One source, two builds.** This file is the crate's root for Cargo. Rattle builds the same
//! `checked.rs` and `limbs.rs` from `lib.rt`, its own root, which marks the crate `#![total]`, so a
//! proved build shows that no function here can panic, loop forever or reach undefined behaviour.
//! Keep the two roots' module lists the same. See the README.

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod checked;
mod limbs;

pub use checked::{
    checked_add_i128, checked_add_i64, checked_mul_i128, checked_mul_i64, checked_neg_i128,
    checked_neg_i64, checked_sub_i128, checked_sub_i64, SumI128,
};
pub use limbs::Limbs;
