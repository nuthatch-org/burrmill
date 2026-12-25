//! A join whose build side is larger than its budget answers with a spill directory and is refused
//! without one (#383). The statements are TPC-H Q21's shape: an `EXISTS` and a `NOT EXISTS` of a
//! table against itself on one key, with an inequality beside it, which DataFusion plans as a
//! partitioned hash join building on the whole table, and which cannot spill.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::{Budget, BurrmillError, Engine};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

const KEYS: i64 = 800_000;

/// Each key three times, in three passes over the keys; an even key's three rows share a supplier,
/// an odd key's have three.
fn write(path: &Path) {
    write_passes(path, 3);
}

/// As [`write`], over `passes` passes.
fn write_passes(path: &Path, passes: i64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
    ]));
    // Uncompressed and without dictionaries, so the file holds about what its rows hold decoded.
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .build();
    let mut w = ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    for pass in 0..passes {
        let k: Vec<i64> = (0..KEYS).map(|i| (i * 7919) % KEYS).collect();
        let s: Vec<i64> = k
            .iter()
            .map(|k| if k % 2 == 0 { 5 } else { pass })
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(s))],
        )
        .unwrap();
        w.write(&batch).unwrap();
    }
    w.close().unwrap();
}

const EXISTS: &str = "SELECT count(*) AS n FROM t a WHERE EXISTS \
    (SELECT 1 FROM t b WHERE b.k = a.k AND b.s <> a.s)";
const NOT_EXISTS: &str = "SELECT count(*) AS n FROM t a WHERE NOT EXISTS \
    (SELECT 1 FROM t b WHERE b.k = a.k AND b.s <> a.s)";

fn engine(file: &Path, memory_bytes: usize, spill: Option<&Path>) -> Engine {
    engine_on(file, memory_bytes, spill, 2)
}

/// As [`engine`], on `threads` threads, which is also its target partitions.
///
/// A statement that groups the 800,000 keys holds about 12 MB in each partition's final aggregate,
/// and two of them with a repartition between them come to more than the 28 MB pool. Whether one
/// spills or borrows what the other holds depends on which asks first, so on how the two threads
/// are scheduled, and a host with a few cores and the binary's other tests running sometimes
/// refuses a replay's next batch. On one partition there is one final aggregate and nothing to
/// race: it spills as the same bytes are asked for, in the same order, every time.
fn engine_on(file: &Path, memory_bytes: usize, spill: Option<&Path>, threads: usize) -> Engine {
    Engine::builder()
        .parquet(file, "t")
        .budget(Budget {
            memory_bytes,
            threads,
            spill: spill.map(|d| (d.to_path_buf(), 4 << 30)),
        })
        .open()
        .unwrap()
}

fn count(e: &Engine, sql: &str) -> Result<i64, BurrmillError> {
    let b = e.sql(sql)?;
    let c = b[0].column(0);
    let n = c.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(n.len(), 1);
    Ok(n.value(0))
}

fn plan(e: &Engine, sql: &str) -> String {
    let b = e.sql(&format!("EXPLAIN {sql}")).unwrap();
    arrow::util::pretty::pretty_format_batches(&b)
        .unwrap()
        .to_string()
}

#[test]
fn a_join_larger_than_its_budget_spills() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("t.parquet");
    write(&file);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    let odd = 3 * (KEYS / 2);
    let budget = 32 << 20;
    assert!(
        std::fs::metadata(&file).unwrap().len() > budget as u64,
        "the build side must not fit"
    );

    let refusing = engine(&file, budget, None);
    assert!(plan(&refusing, EXISTS).contains("HashJoinExec"));
    for sql in [EXISTS, NOT_EXISTS] {
        match count(&refusing, sql) {
            Err(BurrmillError::LimitExceeded(m)) => assert!(
                m.contains("a spill directory would let operators that can spill do so"),
                "{m}"
            ),
            r => panic!("{sql} answered {r:?} past its budget with nowhere to spill"),
        }
    }

    let spilling = engine(&file, budget, Some(&spill));
    // Its keys are not in order, so the `<>` stays beside the rows and the join sorts them.
    for sql in [EXISTS, NOT_EXISTS] {
        let p = plan(&spilling, sql);
        assert!(
            p.contains("SortMergeJoinExec") && !p.contains("__other_smallest"),
            "{p}"
        );
    }
    assert_eq!(count(&spilling, EXISTS).unwrap(), odd);
    assert_eq!(count(&spilling, NOT_EXISTS).unwrap(), 3 * KEYS - odd);

    // Any other comparison beside the key keeps the sort-merge join, which spills.
    let later = "SELECT count(*) AS n FROM t a WHERE EXISTS \
        (SELECT 1 FROM t b WHERE b.k = a.k AND b.s > a.s)";
    let p = plan(&spilling, later);
    assert!(
        p.contains("SortMergeJoinExec") && !p.contains("HashJoinExec"),
        "{p}"
    );
    assert_eq!(count(&spilling, later).unwrap(), later_rows());
}

/// As [`write`], with the rows in key order, as TPC-H's `lineitem` is.
fn write_sorted(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
    ]));
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .build();
    let mut w = ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    let k: Vec<i64> = (0..KEYS).flat_map(|k| [k, k, k]).collect();
    let s: Vec<i64> = k
        .iter()
        .enumerate()
        .map(|(i, k)| if k % 2 == 0 { 5 } else { (i % 3) as i64 })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(s))],
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

#[test]
fn another_value_of_the_key_joins_the_keys_smallest_and_largest() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("t.parquet");
    write_sorted(&file);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    let odd = 3 * (KEYS / 2);
    let budget = 32 << 20;
    assert!(std::fs::metadata(&file).unwrap().len() > budget as u64);
    let e = engine(&file, budget, Some(&spill));
    // The files are in key order, so the `<>` is put to each key's smallest and largest supplier.
    for sql in [EXISTS, NOT_EXISTS] {
        let p = plan(&e, sql);
        assert!(p.contains("__other_smallest"), "{p}");
    }
    assert_eq!(count(&e, EXISTS).unwrap(), odd);
    assert_eq!(count(&e, NOT_EXISTS).unwrap(), 3 * KEYS - odd);
    // Every odd key's three rows have suppliers 0, 1 and 2, so each has another one; no even key.
    // Nulls and equal values are covered by the comparison itself.
}

#[test]
fn another_value_of_the_key_builds_on_the_asking_rows_where_they_fit() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("t.parquet");
    write_sorted(&file);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    let budget = 32 << 20;
    let e = engine(&file, budget, Some(&spill));
    // A few rows of a thousand keys ask: the join's table is theirs, and no key's smallest and
    // largest are held.
    for (sql, want) in [
        (
            "SELECT count(*) AS n FROM t a WHERE a.k < 1000 AND a.s = 2 AND EXISTS \
            (SELECT 1 FROM t b WHERE b.k = a.k AND b.s <> a.s)",
            // One row of each odd key has supplier 2, and the key has others.
            500,
        ),
        (
            "SELECT count(*) AS n FROM t a WHERE a.k < 1000 AND a.s = 5 AND NOT EXISTS \
            (SELECT 1 FROM t b WHERE b.k = a.k AND b.s <> a.s)",
            // Every row of an even key has supplier 5, and the key has no other.
            1500,
        ),
    ] {
        let p = plan(&e, sql);
        // The logical plan still groups; the physical plan joins the rows.
        assert!(!p.contains("__other_smallest@"), "{p}");
        assert!(
            p.contains("CollectLeft") && p.contains("filter=s@0 != s@1"),
            "{p}"
        );
        assert_eq!(count(&e, sql).unwrap(), want, "{p}");
    }
}

/// The rows of `write` with a larger supplier on another row of their key: an odd key's three rows
/// have three suppliers, so two of them do.
fn later_rows() -> i64 {
    2 * (KEYS / 2)
}

#[test]
fn a_join_that_fits_keeps_its_hash_join() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("t.parquet");
    write(&file);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    // The build side's file holds under half the statement pool, so it stays a hash join.
    let roomy = engine(&file, 256 << 20, Some(&spill));
    let p = plan(&roomy, EXISTS);
    assert!(
        p.contains("HashJoinExec") && !p.contains("SortMergeJoinExec"),
        "{p}"
    );
    assert_eq!(count(&roomy, EXISTS).unwrap(), 3 * (KEYS / 2));
}

#[test]
fn a_join_building_on_groups_keeps_its_hash_join() {
    let tmp = tempfile::tempdir().unwrap();
    let (file, outer) = (tmp.path().join("t.parquet"), tmp.path().join("u.parquet"));
    write(&file);
    write_passes(&outer, 6);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    // As TPC-H Q18's `IN`: the grouped side's files are larger than the pool, and the other side's
    // larger still, so the join builds on the keys the `HAVING` kept: the even ones, whose
    // suppliers sum to 15. One partition, as in `engine_on`: it groups every key.
    let sql = "SELECT count(*) AS n FROM u WHERE k IN \
        (SELECT k FROM t GROUP BY k HAVING sum(s) > 10)";
    let e = Engine::builder()
        .parquet(&file, "t")
        .parquet(&outer, "u")
        .budget(Budget {
            memory_bytes: 32 << 20,
            threads: 2,
            spill: Some((spill, 4 << 30)),
        })
        .open()
        .unwrap();
    let p = plan(&e, sql);
    assert!(
        p.contains("HashJoinExec") && !p.contains("SortMergeJoinExec"),
        "{p}"
    );
    assert_eq!(count(&e, sql).unwrap(), 6 * (KEYS / 2));
}

#[test]
fn a_filtered_build_side_keeps_its_hash_join() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("t.parquet");
    write(&file);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    let budget = 32 << 20;
    assert!(
        std::fs::metadata(&file).unwrap().len() > budget as u64,
        "the unfiltered side must not fit"
    );
    // As TPC-H Q12: the table's files are larger than the pool, but the side that builds is kept
    // to a few rows by an equality and two ranges on literals, so it fits in a hash join.
    let filtered = "SELECT count(*) AS n FROM t a JOIN t b ON a.k = b.k \
        WHERE a.s = 1 AND a.k >= 0 AND a.k < 700000";
    let e = engine(&file, budget, Some(&spill));
    let p = plan(&e, filtered);
    assert!(
        p.contains("HashJoinExec") && !p.contains("SortMergeJoinExec"),
        "{p}"
    );
    // The odd keys have a supplier per pass; a key below 700000 has one row with s = 1.
    let want: i64 = (0..700_000i64).filter(|k| k % 2 == 1).count() as i64 * 3;
    assert_eq!(count(&e, filtered).unwrap(), want);

    // One comparison of two columns, as Q21's `NOT EXISTS`, keeps half, which does not fit; the
    // comparison beside the key is not a `<>`, so the rows themselves are the build side.
    let half = "SELECT count(*) AS n FROM t a WHERE EXISTS \
        (SELECT 1 FROM t b WHERE b.k = a.k AND b.s > a.s AND b.s > b.k)";
    let p = plan(&e, half);
    assert!(
        p.contains("SortMergeJoinExec") && !p.contains("HashJoinExec"),
        "{p}"
    );
}

/// An inner join of a table with itself has equal row counts on both sides, so the footers do not
/// place its build side, and its build side is over the budget by the bytes its files hold: it is
/// a sort-merge join, as it was before the footers' row counts were used.
#[test]
fn an_inner_join_not_placed_by_rows_over_the_budget_by_bytes_is_a_sort_merge_join() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("t.parquet");
    write(&file);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    let budget = 32 << 20;
    assert!(
        std::fs::metadata(&file).unwrap().len() > budget as u64,
        "the build side must not fit"
    );
    let sql = "SELECT count(*) AS n FROM t a JOIN t b ON a.k = b.k AND a.s < b.s";
    let spilling = engine(&file, budget, Some(&spill));
    let p = plan(&spilling, sql);
    assert!(
        p.contains("SortMergeJoinExec") && !p.contains("HashJoinExec"),
        "{p}"
    );
    count(&spilling, sql).unwrap();
}

/// `rows` of `(k, s)` as [`write`] writes them, every twentieth key NULL, and key 7 on every
/// `hot`th row besides.
fn write_scattered(path: &Path, rows: i64, salt: i64, hot: i64) -> Vec<(Option<i64>, i64)> {
    let mix = |i: i64, of: i64| (i.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 17).rem_euclid(of);
    let data: Vec<_> = (0..rows)
        .map(|i| {
            let k = (i % 20 != 0).then(|| {
                if i % hot == 1 {
                    7
                } else {
                    mix(i + salt, 500_000)
                }
            });
            (k, mix(i + 2 * salt + 11, 100))
        })
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Int64, false),
    ]));
    let (k, s): (Vec<_>, Vec<_>) = data.iter().copied().unzip();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(s))],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .build();
    let mut w =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    data
}

/// A condition beside the key is read with each column on its own side (#435). The smaller table
/// builds, so the join's sides are swapped and its condition lists the right side's column first;
/// DataFusion 55's sort-merge join then answered `a.s < b.s` as `b.s < a.s`. Half of the building
/// side has one key, so a join that partitions by the key cannot split it (#653).
#[test]
fn a_condition_beside_the_key_keeps_its_sides_in_a_sort_merge_join() {
    let tmp = tempfile::tempdir().unwrap();
    let (l, r) = (tmp.path().join("l.parquet"), tmp.path().join("r.parquet"));
    let a = write_scattered(&l, 1_500_000, 0, 100_000);
    let b = write_scattered(&r, 1_200_000, 7, 2);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    let e = Engine::builder()
        .parquet(&l, "l")
        .parquet(&r, "r")
        .budget(Budget {
            memory_bytes: 32 << 20,
            threads: 1,
            spill: Some((spill, 4 << 30)),
        })
        .open()
        .unwrap();

    // Counted from the rows themselves: the pairs, and the rows of each side with no pair.
    let mut right: HashMap<i64, Vec<(i64, usize)>> = HashMap::new();
    for (i, &(k, s)) in b.iter().enumerate() {
        if let Some(k) = k {
            right.entry(k).or_default().push((s, i));
        }
    }
    let (mut pairs, mut matched) = (0i64, 0i64);
    let mut right_matched = vec![false; b.len()];
    for &(k, s) in &a {
        let mut found = false;
        for &(t, i) in k.and_then(|k| right.get(&k)).into_iter().flatten() {
            if s < t {
                pairs += 1;
                found = true;
                right_matched[i] = true;
            }
        }
        matched += i64::from(found);
    }
    let left_alone = a.len() as i64 - matched;
    let right_alone = right_matched.iter().filter(|m| !**m).count() as i64;

    let join =
        |kind: &str| format!("SELECT count(*) AS n FROM l a {kind} r b ON a.k = b.k AND a.s < b.s");
    let exists = |not: &str| {
        format!(
            "SELECT count(*) AS n FROM l a WHERE {not} EXISTS \
             (SELECT 1 FROM r b WHERE b.k = a.k AND a.s < b.s)"
        )
    };
    for (sql, want) in [
        (join("JOIN"), pairs),
        (join("LEFT JOIN"), pairs + left_alone),
        (join("RIGHT JOIN"), pairs + right_alone),
        (join("FULL JOIN"), pairs + left_alone + right_alone),
        (exists(""), matched),
        (exists("NOT"), left_alone),
    ] {
        let p = plan(&e, &sql);
        assert!(
            p.contains("SortMergeJoinExec") || p.contains("GraceHashJoinExec"),
            "{sql}\n{p}"
        );
        assert_eq!(count(&e, &sql).unwrap(), want, "{sql}");
    }
}
