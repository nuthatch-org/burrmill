//! Any Parquet a host names, opened as one table: arbitrary file names, nested directories, hive
//! partitions, and a prefix in an object store, each pruned as a nest's segments are (#338).

use std::path::Path;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Float32Array, Float64Array, Int32Array,
    Int64Array, ListArray, StringArray, StructArray, TimestampMicrosecondArray,
    TimestampMillisecondArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::{Budget, BurrmillError, Engine, QueryMetrics};
use parquet::file::properties::WriterProperties;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("who", DataType::Utf8, false),
    ]))
}

/// `rows` rows from `first`, in row groups of 256.
fn bytes(first: i64, rows: i64) -> Vec<u8> {
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(first..first + rows)),
            Arc::new(StringArray::from_iter_values(
                (first..first + rows).map(|n| format!("w{}", n % 7)),
            )),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(256))
        .build();
    let mut out = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut out, schema(), Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    out
}

fn write(root: &Path, rel: &str, first: i64, rows: i64) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, bytes(first, rows)).unwrap();
}

fn one(e: &Engine, sql: &str) -> String {
    let b = e.sql(sql).unwrap();
    arrow::util::pretty::pretty_format_batches(&b)
        .unwrap()
        .to_string()
}

fn count(e: &Engine, sql: &str) -> i64 {
    let b = e.sql(&format!("SELECT CAST(({sql}) AS BIGINT)")).unwrap();
    let c = b[0].column(0);
    c.as_any().downcast_ref::<Int64Array>().unwrap().value(0)
}

fn metered(e: &Engine, sql: &str) -> QueryMetrics {
    let mut m = QueryMetrics::default();
    e.sql_for_each_metered(sql, Some(&mut m), |_| Ok(()))
        .unwrap();
    m
}

fn budget() -> Budget {
    Budget {
        memory_bytes: 256 << 20,
        threads: 2,
        spill: None,
    }
}

/// A bare file name is relative to the working directory, which a test cannot change for itself
/// alone, so this runs itself again in the directory that holds the file.
#[test]
fn a_file_opens_by_bare_relative_dotted_and_absolute_paths() {
    const CHILD: &str = "BURRMILL_TEST_IN_DATA_DIR";
    if std::env::var_os(CHILD).is_none() {
        let tmp = tempfile::tempdir().unwrap();
        write(tmp.path(), "o.parquet", 0, 3);
        write(tmp.path(), "sub/o.parquet", 0, 3);
        let o = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_file_opens_by_bare_relative_dotted_and_absolute_paths",
            ])
            .current_dir(tmp.path())
            .env(CHILD, "1")
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&o.stdout);
        assert!(o.status.success() && out.contains("1 passed"), "{out}");
        return;
    }
    let absolute = std::env::current_dir().unwrap().join("o.parquet");
    for path in [
        Path::new("o.parquet"),
        Path::new("./o.parquet"),
        Path::new("sub/o.parquet"),
        &absolute,
    ] {
        for b in [
            Engine::builder().parquet(path, "o"),
            Engine::builder().parquet_files(&[path.to_path_buf()], "o"),
        ] {
            let e = b
                .budget(budget())
                .open()
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert_eq!(count(&e, "SELECT COUNT(*) FROM o"), 3, "{}", path.display());
        }
    }
}

#[test]
fn a_directory_of_any_names_is_one_table_and_markers_are_skipped() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "part-00000.snappy.parquet", 0, 1_000);
    write(tmp.path(), "nested/deeper/trades.parquet", 1_000, 500);
    std::fs::write(tmp.path().join("_SUCCESS"), b"").unwrap();
    std::fs::write(tmp.path().join("_metadata.parquet"), b"not parquet").unwrap();
    std::fs::write(tmp.path().join(".part-0.parquet.crc"), b"").unwrap();
    let e = Engine::builder()
        .parquet(tmp.path(), "trades")
        .budget(budget())
        .open()
        .unwrap();
    assert_eq!(count(&e, "SELECT COUNT(*) FROM trades"), 1_500);
    assert_eq!(
        count(&e, "SELECT SUM(id) FROM trades"),
        (0..1_500).sum::<i64>()
    );

    let file = Engine::builder()
        .parquet(&tmp.path().join("nested/deeper/trades.parquet"), "t")
        .open()
        .unwrap();
    assert_eq!(count(&file, "SELECT MIN(id) FROM t"), 1_000);
}

#[test]
fn hive_directories_are_columns_and_a_filter_on_one_reads_only_its_files() {
    let tmp = tempfile::tempdir().unwrap();
    for (i, (year, region)) in [(2023, "eu"), (2024, "eu"), (2024, "us"), (2025, "us")]
        .iter()
        .enumerate()
    {
        write(
            tmp.path(),
            &format!("year={year}/region={region}/data-{i}.parquet"),
            i as i64 * 1_000,
            1_000,
        );
    }
    let e = Engine::builder()
        .parquet(tmp.path(), "t")
        .budget(budget())
        .open()
        .unwrap();
    assert_eq!(
        e.describe("SELECT * FROM t").unwrap(),
        [
            ("id".to_string(), "BIGINT".to_string()),
            ("who".into(), "VARCHAR".into()),
            ("year".into(), "BIGINT".into()),
            ("region".into(), "VARCHAR".into()),
        ]
    );
    assert_eq!(count(&e, "SELECT COUNT(*) FROM t WHERE year = 2024"), 2_000);
    assert_eq!(
        count(
            &e,
            "SELECT MIN(id) FROM t WHERE year = 2024 AND region = 'us'"
        ),
        2_000
    );
    let grouped = one(
        &e,
        "SELECT region, COUNT(*) AS n FROM t GROUP BY region ORDER BY region",
    );
    assert!(
        grouped.contains("| eu     | 2000 |") && grouped.contains("| us     | 2000 |"),
        "{grouped}"
    );

    let all = metered(&e, "SELECT SUM(id) FROM t");
    let one_file = metered(&e, "SELECT SUM(id) FROM t WHERE year = 2025");
    assert!(
        one_file.sealed_bytes_read * 3 < all.sealed_bytes_read,
        "{} of {}",
        one_file.sealed_bytes_read,
        all.sealed_bytes_read
    );
    assert!(
        one_file.sealed_bytes_scanned * 3 < all.sealed_bytes_scanned,
        "{one_file:?} {all:?}"
    );
}

#[test]
fn row_groups_a_filter_excludes_are_not_read() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "a.parquet", 0, 8_192);
    let e = Engine::builder()
        .parquet(tmp.path(), "t")
        .budget(budget())
        .open()
        .unwrap();
    let all = metered(&e, "SELECT SUM(id) FROM t");
    let few = metered(&e, "SELECT SUM(id) FROM t WHERE id BETWEEN 100 AND 300");
    assert!(
        few.sealed_bytes_scanned * 8 < all.sealed_bytes_scanned,
        "{} of {}",
        few.sealed_bytes_scanned,
        all.sealed_bytes_scanned
    );
    assert!(few.sealed_bytes_read * 8 < all.sealed_bytes_read);
}

#[test]
fn a_prefix_in_a_store_is_a_table_and_two_stores_do_not_meet() {
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path as Key};
    let put = |s: &object_store::memory::InMemory, k: &str, first, rows| {
        futures::executor::block_on(s.put(
            &Key::parse(k).unwrap(),
            PutPayload::from(bytes(first, rows)),
        ))
        .unwrap();
    };
    let a = object_store::memory::InMemory::new();
    put(&a, "lake/trades/day=2024-01-01/x.parquet", 0, 100);
    put(&a, "lake/trades/day=2024-01-02/y.parquet", 100, 100);
    put(&a, "lake/other/z.parquet", 0, 5);
    let b = object_store::memory::InMemory::new();
    put(&b, "lake/trades/day=2024-01-01/x.parquet", 0, 7);
    let a: Arc<dyn ObjectStore> = Arc::new(a);
    let b: Arc<dyn ObjectStore> = Arc::new(b);

    let r = Engine::builder()
        .parquet_store(a.clone(), "lake/trades", "t")
        .open();
    assert!(matches!(r, Err(BurrmillError::Config(_))), "{:?}", r.err());

    let e = futures::executor::block_on(
        Engine::builder()
            .parquet_store(a, "lake/trades", "t")
            .parquet_store(b, "lake/trades", "u")
            .budget(budget())
            .open_async(),
    )
    .unwrap();
    assert_eq!(count(&e, "SELECT COUNT(*) FROM t"), 200);
    assert_eq!(count(&e, "SELECT COUNT(*) FROM u"), 7);
    assert_eq!(
        count(&e, "SELECT COUNT(*) FROM t WHERE day = DATE '2024-01-02'"),
        100
    );
    assert_eq!(
        e.describe("SELECT day FROM t").unwrap()[0].1,
        "DATE".to_string()
    );
}

#[test]
fn a_table_named_twice_or_a_partition_shadowing_a_column_refuses() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "a/x.parquet", 0, 10);
    write(tmp.path(), "b/id=3/x.parquet", 0, 10);
    let r = Engine::builder()
        .parquet(&tmp.path().join("a"), "t")
        .parquet(&tmp.path().join("a"), "T")
        .open();
    assert!(
        matches!(&r, Err(BurrmillError::Config(m)) if m.contains("two tables")),
        "{:?}",
        r.err()
    );
    let r = Engine::builder().parquet(&tmp.path().join("b"), "t").open();
    assert!(
        matches!(&r, Err(BurrmillError::Config(m)) if m.contains("also a column")),
        "{:?}",
        r.err()
    );
    let r = Engine::builder()
        .parquet(&tmp.path().join("missing"), "t")
        .open();
    assert!(
        matches!(r, Err(BurrmillError::NoSegments(_))),
        "{:?}",
        r.err()
    );
}

#[test]
fn sql_still_cannot_read_a_file() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "a.parquet", 0, 10);
    let e = Engine::builder().parquet(tmp.path(), "t").open().unwrap();
    let path = tmp.path().join("a.parquet");
    for sql in [
        format!("SELECT * FROM read_parquet('{}')", path.display()),
        format!("SELECT * FROM '{}'", path.display()),
        format!("SELECT * FROM parquet_scan('{}')", path.display()),
    ] {
        assert!(e.sql(&sql).is_err(), "{sql}");
    }
}

/// A one-row-group file of the columns given, each nullable or REQUIRED as said.
fn columns(path: &Path, cols: Vec<(&str, ArrayRef, bool)>) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let batch = RecordBatch::try_from_iter_with_nullable(cols).unwrap();
    let f = std::fs::File::create(path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// `x` alone, REQUIRED when it holds no NULL, as DuckDB's `COPY table TO` writes it.
fn x(path: &Path, a: ArrayRef) {
    let nullable = a.null_count() > 0;
    columns(path, vec![("x", a, nullable)]);
}

fn ints(v: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}

fn structs(v: &[Option<i64>]) -> ArrayRef {
    let nullable = v.iter().any(Option::is_none);
    let child = Arc::new(Field::new("n", DataType::Int64, nullable));
    Arc::new(StructArray::from(vec![(child, ints(v))]))
}

fn lists(v: &[Option<i64>]) -> ArrayRef {
    let item = Arc::new(Field::new("item", DataType::Int64, v.contains(&None)));
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1, v.len()));
    Arc::new(ListArray::new(item, offsets, ints(v), None))
}

/// The files `a` and `b` under `t/`, in that path order and then the other.
fn both_orders(a: &ArrayRef, b: &ArrayRef, mut check: impl FnMut(&Path, &str)) {
    for (order, first, second) in [("as given", a, b), ("reversed", b, a)] {
        let tmp = tempfile::tempdir().unwrap();
        x(&tmp.path().join("t/a.parquet"), first.clone());
        x(&tmp.path().join("t/b.parquet"), second.clone());
        check(&tmp.path().join("t"), order);
    }
}

fn open(dir: &Path) -> Result<Engine, BurrmillError> {
    Engine::builder().parquet(dir, "t").open()
}

#[test]
fn a_column_is_nullable_if_any_file_says_so() {
    let (required, nulls) = ([Some(1), Some(2)], [None, Some(3)]);
    both_orders(&ints(&required), &ints(&nulls), |dir, order| {
        let e = open(dir).unwrap();
        let n = |w: &str| count(&e, &format!("SELECT count(*) FROM t WHERE {w}"));
        assert_eq!(n("x IS NULL"), 1, "{order}");
        assert_eq!(n("x IS NOT NULL"), 3, "{order}");
        assert_eq!(count(&e, "SELECT count(x) FROM t"), 3, "{order}");
        assert_eq!(count(&e, "SELECT sum(x) FROM t"), 6, "{order}");
    });
    let strings = |v: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(v)) };
    both_orders(
        &strings(vec![Some("a")]),
        &strings(vec![None, Some("b")]),
        |dir, order| {
            let e = open(dir).unwrap();
            let n = count(&e, "SELECT count(*) FROM t WHERE x IS NULL");
            assert_eq!(n, 1, "{order}");
        },
    );
    for (nested, sql) in [
        (structs as fn(&[Option<i64>]) -> ArrayRef, "x.n"),
        (lists, "x[1]"),
    ] {
        both_orders(&nested(&required), &nested(&nulls), |dir, order| {
            let e = open(dir).unwrap();
            let q = format!("SELECT count(*) FROM t WHERE {sql} IS NULL");
            assert_eq!(count(&e, &q), 1, "{sql} {order}");
        });
    }
}

#[test]
fn a_nest_and_a_store_take_nullability_from_every_file() {
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path as Key};
    both_orders(
        &ints(&[Some(1), Some(2)]),
        &ints(&[None, Some(3)]),
        |dir, order| {
            let tmp = tempfile::tempdir().unwrap();
            let segments = tmp.path().join("segments");
            std::fs::create_dir_all(&segments).unwrap();
            let store = object_store::memory::InMemory::new();
            for (from, to) in [("a", "t-0"), ("b", "t-1")] {
                let file = dir.join(format!("{from}.parquet"));
                std::fs::copy(&file, segments.join(format!("{to}.parquet"))).unwrap();
                let payload = PutPayload::from(std::fs::read(&file).unwrap());
                for key in [
                    format!("lake/{to}.parquet"),
                    format!("n/segments/{to}.parquet"),
                ] {
                    let key = Key::parse(key).unwrap();
                    futures::executor::block_on(store.put(&key, payload.clone())).unwrap();
                }
            }
            let store: Arc<dyn ObjectStore> = Arc::new(store);
            let sql = "SELECT count(*) FROM t WHERE x IS NULL";
            let nest = Engine::open_nest(tmp.path()).unwrap();
            assert_eq!(count(&nest, sql), 1, "nest {order}");
            for builder in [
                Engine::builder().parquet_store(store.clone(), "lake", "t"),
                Engine::builder().store(store.clone(), "n"),
            ] {
                let e = futures::executor::block_on(builder.budget(budget()).open_async()).unwrap();
                assert_eq!(count(&e, sql), 1, "store {order}");
            }
        },
    );
}

/// The later file's `x` would be read through a conversion that changes values, or that a filter
/// is evaluated on the wrong side of, so the table is refused.
#[test]
fn files_whose_types_do_not_convert_exactly_are_refused() {
    let dec = |scale, v: i128| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(vec![v])
                .with_precision_and_scale(10, scale)
                .unwrap(),
        )
    };
    let long: ArrayRef = ints(&[Some(1)]);
    let double: ArrayRef = Arc::new(Float64Array::from(vec![2.7]));
    let float: ArrayRef = Arc::new(Float32Array::from(vec![0.5]));
    let date: ArrayRef = Arc::new(Date32Array::from(vec![19_723]));
    let micros: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![123]));
    let millis: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![0]));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["2024-01-01 00:00:00"]));
    // (first, later): refused in this order.
    for (first, later) in [
        (&long, &double),
        (&long, &dec(2, 270)),
        (&float, &double),
        (&dec(2, 313), &dec(4, 31259)),
        (&micros, &millis),
        (&millis, &micros),
        (&long, &date),
        (&long, &micros),
        (&text, &micros),
        (&text, &double),
        (&text, &dec(2, 313)),
        (&structs(&[Some(1)]), &{
            let child = Arc::new(Field::new("n", DataType::Float64, false));
            Arc::new(StructArray::from(vec![(child, double.clone())])) as ArrayRef
        }),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        x(&tmp.path().join("t/a.parquet"), first.clone());
        x(&tmp.path().join("t/b.parquet"), later.clone());
        let told = open(&tmp.path().join("t")).err().map(|e| e.to_string());
        let pair = (first.data_type(), later.data_type());
        assert!(
            told.as_ref()
                .is_some_and(|m| m.contains("b.parquet") && m.contains("x")),
            "{pair:?}: {told:?}"
        );
    }
}

#[test]
fn files_whose_types_convert_exactly_still_answer() {
    let dec = |scale, v: i128| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(vec![v])
                .with_precision_and_scale(10, scale)
                .unwrap(),
        )
    };
    let int: ArrayRef = Arc::new(Int32Array::from(vec![3]));
    let long: ArrayRef = ints(&[Some(3)]);
    let double: ArrayRef = Arc::new(Float64Array::from(vec![3.5]));
    let float: ArrayRef = Arc::new(Float32Array::from(vec![3.5]));
    for (first, later, filter, want) in [
        (&int, &long, "x = 3", 2),
        (&long, &int, "x = 3", 2),
        (&double, &long, "x < 3.5", 1),
        (&double, &float, "x = 3.5", 2),
        (&dec(4, 31300), &dec(2, 313), "x = 3.13", 2),
        (&dec(4, 31300), &dec(2, 313), "x = 3.1301", 0),
        (&dec(2, 300), &long, "x < 3.001", 2),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        x(&tmp.path().join("t/a.parquet"), first.clone());
        x(&tmp.path().join("t/b.parquet"), later.clone());
        let e = open(&tmp.path().join("t")).unwrap();
        let got = count(&e, &format!("SELECT count(*) FROM t WHERE {filter}"));
        assert_eq!(got, want, "{:?} {filter}", later.data_type());
    }
}

#[test]
fn a_later_file_with_other_names_is_refused_and_an_extra_column_is_dropped() {
    let one = || ints(&[Some(1)]);
    let two = |name| {
        let child = Arc::new(Field::new(name, DataType::Int64, false));
        Arc::new(StructArray::from(vec![(child, ints(&[Some(2)]))])) as ArrayRef
    };
    for (first, later, named) in [
        (
            vec![("a", one()), ("b", one())],
            vec![("a", one())],
            "has no column b",
        ),
        (vec![("a", one())], vec![("A", one())], "A"),
        (vec![("s", two("n"))], vec![("s", two("N"))], "N"),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        for (file, cols) in [("a", first), ("b", later)] {
            let cols = cols.into_iter().map(|(n, a)| (n, a, false)).collect();
            columns(&tmp.path().join(format!("t/{file}.parquet")), cols);
        }
        let told = open(&tmp.path().join("t")).err().map(|e| e.to_string());
        assert!(told.as_ref().is_some_and(|m| m.contains(named)), "{told:?}");
    }
    let tmp = tempfile::tempdir().unwrap();
    x(&tmp.path().join("t/a.parquet"), one());
    columns(
        &tmp.path().join("t/b.parquet"),
        vec![("y", one(), false), ("x", one(), false)],
    );
    let e = open(&tmp.path().join("t")).unwrap();
    assert_eq!(count(&e, "SELECT sum(x) FROM t"), 2);
    assert_eq!(e.describe("SELECT * FROM t").unwrap().len(), 1);
}
