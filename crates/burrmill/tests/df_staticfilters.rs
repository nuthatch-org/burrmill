//! A Parquet scan evaluates its `WHERE` in the reader only when that filter should drop most
//! rows before the other columns are decoded (`df/staticfilters.rs`). An unclustered equality
//! or range stays on the filter above the scan. A direct join's filter stays in the reader
//! when its build side is tiny next to the scan, or when the scan reads text the predicate
//! does not. A join's filter that reaches the scan through another join stays when that build
//! side is at most an eighth of the scan.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

const ROWS: i64 = 20_000;

/// `rows`: `n` is 0..ROWS, `d` and `q` scatter over 0..100 and 0..50 as Q6's date and quantity do,
/// `price` is `n` and `note` is text.
fn engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("d", DataType::Int64, false),
        Field::new("q", DataType::Int64, false),
        Field::new("price", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]));
    let n: Vec<i64> = (0..ROWS).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(Int64Array::from_iter_values(
                n.iter().map(|x| x * 7919 % 100),
            )),
            Arc::new(Int64Array::from_iter_values(
                n.iter().map(|x| x / 100 * 37 % 50),
            )),
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(StringArray::from_iter_values(
                n.iter().map(|x| format!("note {x}")),
            )),
        ],
    )
    .unwrap();
    let rows = dir.join(format!("rows-{:064x}.parquet", 0));
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&rows).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&rows).unwrap().len();
    e.register_facts("rows", &[], vec![(rows, len)], &[], (None, None))
        .unwrap();

    let keys = dir.join(format!("keys-{:064x}.parquet", 0));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(
            (0..ROWS).step_by(100),
        ))],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&keys).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&keys).unwrap().len();
    e.register_facts("keys", &[], vec![(keys, len)], &[], (None, None))
        .unwrap();
    e
}

fn answer(e: &Engine, sql: &str) -> Vec<String> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r.to_string())
        .collect()
}

/// The `rows` scan's line in `EXPLAIN ANALYZE`.
fn rows_scan(e: &Engine, sql: &str) -> String {
    let mut plan = String::new();
    for b in e.sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap() {
        for row in burrmill::df::encode::rows(&b).unwrap() {
            plan.push_str(&row.to_string());
        }
    }
    plan.split("\\n")
        .find(|l| l.contains("DataSourceExec") && l.contains("rows-"))
        .unwrap_or_else(|| panic!("no rows scan in {plan}"))
        .to_string()
}

/// The rows the reader's row filter dropped in the `rows` scan, from `EXPLAIN ANALYZE`.
fn pruned_in_reader(e: &Engine, sql: &str) -> String {
    pruned_on(rows_scan(e, sql))
}

/// The `rows` scan a join probes, the one that holds the join's dynamic filter.
fn probed_rows_scan(e: &Engine, sql: &str) -> String {
    let mut plan = String::new();
    for b in e.sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap() {
        for row in burrmill::df::encode::rows(&b).unwrap() {
            plan.push_str(&row.to_string());
        }
    }
    plan.split("\\n")
        .find(|l| {
            l.contains("DataSourceExec") && l.contains("rows-") && l.contains("DynamicFilter")
        })
        .unwrap_or_else(|| panic!("no probed rows scan in {plan}"))
        .to_string()
}

fn pruned_on(line: String) -> String {
    line.split("pushdown_rows_pruned=")
        .nth(1)
        .and_then(|m| m.split([',', ']']).next())
        .unwrap_or_else(|| panic!("no pushdown_rows_pruned in {line}"))
        .to_string()
}

/// The answer from `sql`'s filter applied by hand to every row.
fn expected(keep: impl Fn(i64, i64, i64) -> bool) -> (i64, i64) {
    let kept: Vec<i64> = (0..ROWS)
        .filter(|&n| keep(n, n * 7919 % 100, n / 100 * 37 % 50))
        .collect();
    (kept.len() as i64, kept.iter().sum())
}

#[test]
fn a_q6_shaped_scan_filters_above_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, CAST(sum(price) AS BIGINT) AS s FROM rows \
               WHERE d >= 10 AND d < 24 AND q >= 5 AND q <= 7 AND n < 15000";
    let (c, s) = expected(|n, d, q| (10..24).contains(&d) && (5..=7).contains(&q) && n < 15000);
    assert!(c > 0 && c < ROWS / 10, "{c}");
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    assert_eq!(pruned_in_reader(&e, sql), "0", "the reader evaluated {sql}");
}

/// `d` is not a sort column of `rows`, so `d = 17` keeps a share of every page and the reader
/// does not evaluate it.
#[test]
fn an_unclustered_equality_filters_above_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql =
        "SELECT count(*) AS c, CAST(sum(price) AS BIGINT) AS s FROM rows WHERE d = 17 AND q < 24";
    let (c, s) = expected(|_, d, q| d == 17 && q < 24);
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    assert_eq!(pruned_in_reader(&e, sql), "0", "the reader evaluated {sql}");
}

/// `n` holds 20,000 values and no order is declared: an equality or a short `IN` list on it is a
/// point lookup, and the reader decodes `note` only for the rows it finds.
#[test]
fn a_lookup_beside_text_filters_in_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    for (filter, found, first) in [
        ("n = 17", 1, "note 17"),
        ("n IN (11, 13)", 2, "note 11"),
        ("n IN (3, 5, 7, 11, 13)", 5, "note 11"),
    ] {
        let sql = format!("SELECT count(*) AS c, min(note) AS m FROM rows WHERE {filter}");
        assert_eq!(
            answer(&e, &sql),
            [format!(r#"{{"c":{found},"m":"{first}"}}"#)]
        );
        assert_ne!(pruned_in_reader(&e, &sql), "0", "read whole: {sql}");
    }
}

/// `d` holds 100 values, so an equality keeps too many rows to be a lookup, and a list of 30
/// values of `n` is no lookup either. Without a variable-width column to spare, `n = 17` stays
/// above the reader as well.
#[test]
fn a_filter_that_is_not_a_lookup_filters_above_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let list = (0..30)
        .map(|n| n.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    for sql in [
        "SELECT count(*) AS c, min(note) AS m FROM rows WHERE d = 17".to_string(),
        format!("SELECT count(*) AS c, min(note) AS m FROM rows WHERE n IN ({list})"),
        "SELECT count(*) AS c, min(note) AS m FROM rows WHERE n = 17 OR q = 3".to_string(),
        "SELECT count(*) AS c, sum(price) AS s FROM rows WHERE n = 17".to_string(),
    ] {
        assert_eq!(
            pruned_in_reader(&e, &sql),
            "0",
            "the reader evaluated {sql}"
        );
    }
}

#[test]
fn a_text_column_beside_a_range_filters_above_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, max(note) AS m FROM rows WHERE d >= 10 AND d < 24 AND q < 24";
    let (c, _) = expected(|_, d, q| (10..24).contains(&d) && q < 24);
    let m = (0..ROWS)
        .filter(|n| (10..24).contains(&(n * 7919 % 100)) && n / 100 * 37 % 50 < 24)
        .map(|n| format!("note {n}"))
        .max()
        .unwrap();
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"m":"{m}"}}"#)]);
    assert_eq!(pruned_in_reader(&e, sql), "0", "the reader evaluated {sql}");
}

/// TPC-H Q3's shape: a join's filter on a scan the join probes directly, where the build side is
/// the same table and so not a 256th of it. At SF10 Q3's `lineitem` scan, with the filter of its
/// join to a year of orders, took 2.59 s of CPU in the reader, 1.28 s of it the row filter, and
/// the statement 593–629 ms; with the filter left to the join, 387–397 ms (#433).
#[test]
fn a_join_filter_from_the_join_it_feeds_filters_above_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, CAST(sum(a.price) AS BIGINT) AS s FROM rows a JOIN rows b ON a.n = b.n \
               WHERE a.d >= 10 AND a.d < 24";
    let (c, s) = expected(|_, d, _| (10..24).contains(&d));
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    let scan = probed_rows_scan(&e, sql);
    assert_eq!(pruned_on(scan), "0", "the reader evaluated {sql}");
}

/// TPC-H Q10's `lineitem` shape: an equality with a literal beside the filter of the join that
/// probes the scan, fixed-width columns read besides, and a build side that is not a 256th of
/// the scan. In the reader at SF10 that scan took 7.14 s of CPU, 2.64 s of it the row filter;
/// read whole, 1.25 s (#433).
#[test]
fn an_equality_beside_the_probing_joins_filter_filters_above_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, CAST(sum(a.price) AS BIGINT) AS s FROM rows a JOIN rows b ON a.n = b.n \
               WHERE a.q = 7";
    let (c, s) = expected(|_, _, q| q == 7);
    assert!(c > 0, "{c}");
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    let scan = probed_rows_scan(&e, sql);
    assert_eq!(pruned_on(scan), "0", "the reader evaluated {sql}");
}

/// An equality beside such a join's filter where a text column is read besides: the row filter
/// spares that column's decoding for the rows it drops.
#[test]
fn an_equality_beside_the_probing_joins_filter_with_text_still_filters_in_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, max(r.note) AS m FROM rows r JOIN keys k ON k.k = r.n \
               WHERE r.q = 7";
    let kept: Vec<i64> = (0..ROWS)
        .filter(|n| n % 100 == 0 && n / 100 * 37 % 50 == 7)
        .collect();
    let m = kept.iter().map(|n| format!("note {n}")).max().unwrap();
    assert_eq!(
        answer(&e, sql),
        [format!(r#"{{"c":{},"m":"{m}"}}"#, kept.len())]
    );
    let scan = rows_scan(&e, sql);
    assert!(scan.contains("DynamicFilter"), "no join filter in {scan}");
    assert_ne!(pruned_in_reader(&e, sql), "0", "{sql}");
}

/// TPC-H Q7's shape: a join's filter that reaches the scan through another join. In the reader it
/// cuts what the join between them holds and carries: at SF10 Q7's `orders` scan, with the filter
/// of the join to the customers above the join to `lineitem`, gave that join 1.21M orders to
/// build on, and 15.00M with the filter left to the join, and its joins carried 18.23M rows where
/// they had carried 117.0K (#433).
#[test]
fn a_join_filter_through_another_join_still_filters_in_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, CAST(sum(price) AS BIGINT) AS s \
               FROM rows r JOIN keys a ON a.k = r.d JOIN keys b ON b.k = r.n \
               WHERE r.q >= 0 AND r.q < 50";
    let (c, s) = expected(|n, d, _| n % 100 == 0 && d == 0);
    assert!(c > 0, "{c}");
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    let scan = rows_scan(&e, sql);
    assert_eq!(scan.matches("DynamicFilter").count(), 2, "{scan}");
    assert_ne!(pruned_in_reader(&e, sql), "0", "{sql}");
}

/// A column's name and its value at row `n`.
type Column = (&'static str, fn(i64) -> i64);

/// Registers `name` with the Int64 columns `cols`, each `(name, value at row n)`, over `rows` rows.
fn register(e: &mut Engine, dir: &std::path::Path, name: &str, rows: i64, cols: &[Column]) {
    let schema = Arc::new(Schema::new(
        cols.iter()
            .map(|(c, _)| Field::new(*c, DataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        cols.iter()
            .map(|(_, f)| Arc::new(Int64Array::from_iter_values((0..rows).map(f))) as _)
            .collect(),
    )
    .unwrap();
    let path = dir.join(format!("{name}-{:064x}.parquet", 0));
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts(name, &[], vec![(path, len)], &[], (None, None))
        .unwrap();
}

/// A scattered, incompressible value of `n`, so a table's file size follows its row count.
fn scatter(n: i64) -> i64 {
    n.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 3
}

/// TPC-H Q7's `orders` scan: the customers it joins read more than an eighth of what the scan
/// reads, but a join of one nation above them cuts that scan to the customers of the nation, so
/// the build holds a few rows, not the file's. Counting the bytes of the file kept the filter
/// out of the reader, and the join between them built on every order: at SF10, 15.00M orders
/// and 772.9 MB, against 1.21M and 52.4 MB with it.
#[test]
fn a_build_under_a_small_joins_filter_still_filters_in_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    // `fact` is lineitem, `orders` its orders, `cust` the customers of one of 50 nations in `nat`.
    register(
        &mut e,
        tmp.path(),
        "fact",
        ROWS,
        &[
            ("ok", |n| n % (ROWS / 4)),
            ("v", |n| n),
            ("pad", scatter),
            ("pad2", |n| scatter(n + 1)),
        ],
    );
    register(
        &mut e,
        tmp.path(),
        "orders",
        ROWS,
        &[("ok", |n| n), ("ck", |n| scatter(n).rem_euclid(ROWS))],
    );
    register(
        &mut e,
        tmp.path(),
        "cust",
        ROWS,
        &[("ck", |n| n), ("nk", |n| n % 50), ("pad", scatter)],
    );
    register(&mut e, tmp.path(), "nat", 1, &[("nk", |_| 7)]);
    let sql = "SELECT count(*) AS c FROM fact f JOIN orders o ON o.ok = f.ok \
               JOIN cust c ON c.ck = o.ck JOIN nat t ON t.nk = c.nk";
    let want = (0..ROWS)
        .filter(|n| scatter(n % (ROWS / 4)).rem_euclid(ROWS) % 50 == 7)
        .count();
    assert!(want > 0, "{want}");
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{want}}}"#)]);
    let plan = e.sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap();
    let mut text = String::new();
    for b in plan {
        for row in burrmill::df::encode::rows(&b).unwrap() {
            text.push_str(&row.to_string());
        }
    }
    let orders = text
        .split("\\n")
        .find(|l| l.contains("DataSourceExec") && l.contains("orders-"))
        .unwrap_or_else(|| panic!("no orders scan in {text}"))
        .to_string();
    assert!(
        orders.contains("DynamicFilter"),
        "no join filter in {orders}"
    );
    assert_ne!(pruned_on(orders), "0", "{text}");
}

/// TPC-H Q4's shape: a semi join's filter and a comparison of two columns, over a scan that reads
/// only the columns they read. In the reader, Q4's `lineitem` scan took 2.54 s of CPU at SF10 and
/// the statement 408–514 ms; with the join's filter left to the join, 0.87 s and 242–329 ms (#433).
#[test]
fn a_join_filter_over_only_its_columns_filters_above_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, CAST(sum(k) AS BIGINT) AS s FROM keys \
               WHERE EXISTS (SELECT 1 FROM rows WHERE n = k AND q > d)";
    let kept: Vec<i64> = (0..ROWS)
        .step_by(100)
        .filter(|n| n / 100 * 37 % 50 > n * 7919 % 100)
        .collect();
    let (c, s) = (kept.len(), kept.iter().sum::<i64>());
    assert!(c > 0 && c < (ROWS / 100) as usize, "{c}");
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    let scan = rows_scan(&e, sql);
    assert!(scan.contains("DynamicFilter"), "no join filter in {scan}");
    assert_eq!(pruned_in_reader(&e, sql), "0", "the reader evaluated {sql}");
}

/// A direct join whose build side is one row, against a scan that reads a fixed-width column
/// besides the key. The wide `note` is not in the query; it only makes the file large, so the
/// build side is far under a 256th of what the scan reads.
#[test]
fn a_tiny_build_sides_filter_stays_in_the_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("price", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]));
    let n: Vec<i64> = (0..ROWS).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(StringArray::from_iter_values(
                n.iter().map(|x| format!("{x:064x}{x:064x}")),
            )),
        ],
    )
    .unwrap();
    let rows = tmp.path().join(format!("rows-{:064x}.parquet", 0));
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&rows).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&rows).unwrap().len();
    e.register_facts("rows", &[], vec![(rows, len)], &[], (None, None))
        .unwrap();

    let keys = tmp.path().join(format!("keys-{:064x}.parquet", 0));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7i64]))]).unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&keys).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&keys).unwrap().len();
    e.register_facts("keys", &[], vec![(keys, len)], &[], (None, None))
        .unwrap();

    let sql = "SELECT CAST(sum(r.price) AS BIGINT) AS s FROM rows r JOIN keys k ON k.k = r.n";
    assert_eq!(answer(&e, sql), [r#"{"s":7}"#.to_string()]);
    let scan = rows_scan(&e, sql);
    assert!(scan.contains("DynamicFilter"), "no join filter in {scan}");
    assert_ne!(pruned_in_reader(&e, sql), "0", "{sql}");
}

/// TPC-H Q18's `orders` scan: a join on a `HAVING`'s few groups and a join on a larger build side
/// meet in one scan, and the reader evaluates its conjuncts in order, each over the rows the one
/// before kept. The groups' filter goes first whichever join reaches the scan first; at SF10 that
/// took the row filter from 880 to 80 ms of CPU (#472).
#[test]
fn a_havings_groups_filter_is_evaluated_before_a_larger_joins() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sql = "SELECT count(*) AS c, CAST(sum(r.price) AS BIGINT) AS s \
               FROM rows r JOIN keys a ON a.k = r.d \
               JOIN (SELECT k AS g FROM keys GROUP BY k HAVING sum(k) > 19000) h ON h.g = r.n";
    let (c, s) = expected(|n, d, _| n > 19000 && n % 100 == 0 && d == 0);
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    let scan = probed_rows_scan(&e, sql);
    let first = scan.find("DynamicFilter").expect("a join filter");
    let predicate = &scan[first..];
    let on_n = predicate.find("n@").expect("the groups' filter on n");
    let on_d = predicate.find("d@").expect("the larger join's filter on d");
    assert!(on_n < on_d, "the groups' filter is not first in {scan}");
}
