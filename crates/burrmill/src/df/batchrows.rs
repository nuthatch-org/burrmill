//! Rows per batch from the memory budget and the width of the columns a scan reads.
//!
//! A fixed 8,192 rows is a fraction of a megabyte for TPC-H's `lineitem` but tens of megabytes for
//! a few hundred wide columns, and a pool bound split across the threads may hold few of those.
//! The scan's batch is sized so that it takes no more than a [`SHARE`]th of a thread's part of
//! the pool, within [`MIN_ROWS`] and the session's ceiling. The session's own batch size, which
//! every other operator follows, is the ceiling: `DataSourceExec` splits anything larger, so a
//! scan cannot usefully exceed it.

use arrow::datatypes::{DataType, Schema};
use datafusion_execution::memory_pool::MemoryLimit;

/// The rows a batch has when the budget is no constraint.
pub(super) const DEFAULT_ROWS: usize = 8192;
/// The fewest rows a batch is cut to; below this the per-batch cost outweighs the saving.
const MIN_ROWS: usize = 256;
/// A scan's batch takes at most one in this many of a thread's share of the pool.
const SHARE: usize = 64;
/// The session's batch size: [`DEFAULT_ROWS`]. 16,384 was tried for threads with 128 MiB or
/// more of the pool, and every TPC-H query at SF10 under 2 GiB got slower (about 1.5x in total).
pub(super) fn session_rows() -> usize {
    DEFAULT_ROWS
}

/// An estimate of the bytes one row of `dt` holds in memory, variable-width values at a typical
/// length. Cheap and stable rather than exact.
pub(super) fn value_bytes(dt: &DataType) -> usize {
    if let Some(w) = dt.primitive_width() {
        return w;
    }
    match dt {
        DataType::Boolean => 1,
        DataType::Utf8 | DataType::Binary => 4 + 24,
        DataType::LargeUtf8 | DataType::LargeBinary => 8 + 24,
        DataType::Utf8View | DataType::BinaryView => 16 + 24,
        DataType::Dictionary(k, v) => value_bytes(k) + value_bytes(v) / 8,
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            8 + 4 * value_bytes(f.data_type())
        }
        DataType::FixedSizeList(f, n) => value_bytes(f.data_type()) * (*n).max(0) as usize,
        DataType::Struct(fields) => fields.iter().map(|f| value_bytes(f.data_type())).sum(),
        _ => 32,
    }
}

/// Rows per scan batch for the columns `projection` picks from `schema` (all, if none), at most
/// `ceiling`. An unbounded pool leaves the ceiling.
pub(super) fn scan_rows(
    schema: &Schema,
    projection: Option<&Vec<usize>>,
    pool: MemoryLimit,
    threads: usize,
    ceiling: usize,
) -> usize {
    let MemoryLimit::Finite(bytes) = pool else {
        return ceiling;
    };
    let width: usize = match projection {
        Some(p) => p
            .iter()
            .filter_map(|&i| schema.fields().get(i))
            .map(|f| value_bytes(f.data_type()))
            .sum(),
        None => schema
            .fields()
            .iter()
            .map(|f| value_bytes(f.data_type()))
            .sum(),
    };
    let budget = bytes / threads.max(1) / SHARE;
    (budget / width.max(1)).clamp(MIN_ROWS.min(ceiling), ceiling)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Field;

    fn schema(n: usize, dt: DataType) -> Schema {
        Schema::new(
            (0..n)
                .map(|i| Field::new(format!("c{i}"), dt.clone(), true))
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn narrow_scans_keep_the_ceiling() {
        let s = schema(4, DataType::Int64);
        let rows = scan_rows(&s, None, MemoryLimit::Finite(2 << 30), 8, 8192);
        assert_eq!(rows, 8192);
    }

    #[test]
    fn wide_scans_under_a_small_pool_shrink() {
        let s = schema(400, DataType::Utf8);
        let rows = scan_rows(&s, None, MemoryLimit::Finite(64 << 20), 8, 8192);
        assert!((256..8192).contains(&rows), "{rows}");
        // The projection, not the table, sets the width.
        let one = vec![0];
        assert_eq!(
            scan_rows(&s, Some(&one), MemoryLimit::Finite(256 << 20), 8, 8192),
            8192
        );
    }

    #[test]
    fn unbounded_and_floor() {
        let s = schema(10_000, DataType::Int64);
        assert_eq!(scan_rows(&s, None, MemoryLimit::Infinite, 8, 8192), 8192);
        assert_eq!(
            scan_rows(&s, None, MemoryLimit::Finite(1 << 20), 8, 8192),
            256
        );
        assert_eq!(
            scan_rows(&s, None, MemoryLimit::Finite(1 << 20), 8, 100),
            100
        );
    }
}
