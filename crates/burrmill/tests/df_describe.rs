//! `DESCRIBE` and `SUMMARIZE` of a query or a table. The expected text is what DuckDB 2.0.1 answers
//! for the same rows (`v2.0.1 8d78114e90`, `.mode list`, `.nullvalue NULL`), one `|`-joined row a
//! line, except where a test says otherwise.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
    StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use burrmill::Engine;

fn days(s: &str) -> i32 {
    let d = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap();
    (d - chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days() as i32
}

fn micros(s: &str) -> i64 {
    chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
        .unwrap()
        .and_utc()
        .timestamp_micros()
}

fn write(dir: &std::path::Path, name: &str, columns: Vec<(Field, ArrayRef)>) {
    let schema = Arc::new(Schema::new(
        columns.iter().map(|(f, _)| f.clone()).collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        columns.into_iter().map(|(_, a)| a).collect(),
    )
    .unwrap();
    let f = std::fs::File::create(dir.join(format!("{name}.parquet"))).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// `m`, six rows of every type with NULLs, and `n`, three labelled keys.
fn engine() -> (tempfile::TempDir, Engine) {
    let tmp = tempfile::tempdir().unwrap();
    let dates = ["2024-01-01", "2024-01-05", "2024-01-11"].map(days);
    let f = |n: &str, t: DataType| Field::new(n, t, true);
    write(
        tmp.path(),
        "m",
        vec![
            (
                f("i", DataType::Int32),
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    Some(3),
                    None,
                    Some(5),
                    None,
                    Some(9),
                ])),
            ),
            (
                f("b", DataType::Int64),
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    None,
                    Some(30),
                    Some(50),
                    Some(70),
                    Some(90),
                ])),
            ),
            (
                f("d", DataType::Decimal128(10, 2)),
                Arc::new(
                    Decimal128Array::from(vec![
                        Some(150),
                        Some(226),
                        None,
                        Some(400),
                        Some(576),
                        Some(300),
                    ])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
                ),
            ),
            (
                f("s", DataType::Utf8),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("bb"),
                    None,
                    Some("a"),
                    Some("dddd"),
                    Some("dddd"),
                ])),
            ),
            (
                f("dt", DataType::Date32),
                Arc::new(Date32Array::from(vec![
                    Some(dates[0]),
                    Some(dates[1]),
                    Some(dates[2]),
                    None,
                    Some(days("2024-02-10")),
                    Some(days("2024-02-22")),
                ])),
            ),
            (
                f("f", DataType::Float64),
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    None,
                    Some(3.5),
                    Some(4.5),
                    Some(5.5),
                    Some(2.5),
                ])),
            ),
            (
                f("ts", DataType::Timestamp(TimeUnit::Microsecond, None)),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(micros("2024-01-01 10:00:00")),
                    Some(micros("2024-01-02 10:00:00")),
                    Some(micros("2024-01-03 10:00:00")),
                    None,
                    Some(micros("2024-01-05 10:00:00")),
                    Some(micros("2024-01-06 12:00:00")),
                ])),
            ),
            (
                f("bo", DataType::Boolean),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    Some(true),
                    Some(true),
                    Some(false),
                ])),
            ),
        ],
    );
    write(
        tmp.path(),
        "n",
        vec![
            (
                f("i", DataType::Int32),
                Arc::new(Int32Array::from(vec![1, 3, 9])),
            ),
            (
                f("label", DataType::Utf8),
                Arc::new(StringArray::from(vec!["one", "three", "nine"])),
            ),
        ],
    );
    let e = Engine::builder()
        .parquet(&tmp.path().join("m.parquet"), "m")
        .parquet(&tmp.path().join("n.parquet"), "n")
        .open()
        .unwrap();
    (tmp, e)
}

/// The header and the rows, `|`-joined, NULL as `NULL`.
fn text(e: &Engine, sql: &str) -> String {
    let batches = e.sql(sql).unwrap();
    let mut lines = vec![
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>()
            .join("|"),
    ];
    for b in &batches {
        for r in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| {
                    if c.is_null(r) {
                        "NULL".into()
                    } else {
                        array_value_to_string(c, r).unwrap()
                    }
                })
                .collect();
            lines.push(cells.join("|"));
        }
    }
    lines.join("\n")
}

const DESCRIBE_M: &str = "column_name|column_type|null|key|default|extra
i|INTEGER|YES|NULL|NULL|NULL
b|BIGINT|YES|NULL|NULL|NULL
d|DECIMAL(10,2)|YES|NULL|NULL|NULL
s|VARCHAR|YES|NULL|NULL|NULL
dt|DATE|YES|NULL|NULL|NULL
f|DOUBLE|YES|NULL|NULL|NULL
ts|TIMESTAMP|YES|NULL|NULL|NULL
bo|BOOLEAN|YES|NULL|NULL|NULL";

const SUMMARY: &str =
    "column_name|column_type|min|max|approx_unique|avg|std|q25|q50|q75|count|null_percentage";

#[test]
fn describe_a_table() {
    let (_t, e) = engine();
    assert_eq!(text(&e, "DESCRIBE m"), DESCRIBE_M);
    assert_eq!(text(&e, "describe m;"), DESCRIBE_M);
    assert_eq!(text(&e, "DESCRIBE SELECT * FROM m"), DESCRIBE_M);
    assert_eq!(text(&e, "DESCRIBE (SELECT * FROM m)"), DESCRIBE_M);
}

#[test]
fn describe_a_query_with_a_join() {
    let (_t, e) = engine();
    assert_eq!(
        text(
            &e,
            "DESCRIBE SELECT m.i, n.label, m.f + 1 AS ff, count(*) OVER () AS c \
             FROM m JOIN n ON m.i = n.i"
        ),
        "column_name|column_type|null|key|default|extra
i|INTEGER|YES|NULL|NULL|NULL
label|VARCHAR|YES|NULL|NULL|NULL
ff|DOUBLE|YES|NULL|NULL|NULL
c|BIGINT|YES|NULL|NULL|NULL"
    );
}

#[test]
fn describe_reads_no_rows_and_refuses_what_a_query_would() {
    let (_t, e) = engine();
    let err = e.sql("DESCRIBE nowhere").unwrap_err().to_string();
    assert!(err.contains("nowhere"), "{err}");
    assert!(e.sql("DESCRIBE").is_err());
    assert!(e.sql("DESCRIBE m; SELECT 1").is_err());
}

#[test]
fn summarize_a_mixed_table() {
    let (_t, e) = engine();
    assert_eq!(
        text(&e, "SUMMARIZE m"),
        format!(
            "{SUMMARY}
i|INTEGER|1|9|4|4.5|3.415650255319866|2|4|7|6|33.33
b|BIGINT|10|90|5|50.0|31.622776601683793|25|50|75|6|16.67
d|DECIMAL(10,2)|1.50|5.76|5|3.304|1.6547749091643855|2.07|3.00|4.44|6|16.67
s|VARCHAR|a|dddd|3|NULL|NULL|NULL|NULL|NULL|6|16.67
dt|DATE|2024-01-01|2024-02-22|5|2024-01-22 04:48:00|NULL|2024-01-04|2024-01-11|2024-02-13|6|16.67
f|DOUBLE|1.5|5.5|5|3.5|1.5811388300841898|2.25|3.5|4.75|6|16.67
ts|TIMESTAMP|2024-01-01 10:00:00|2024-01-06 12:00:00|5|2024-01-03 20:00:00|NULL|2024-01-02 04:00:00|2024-01-03 10:00:00|2024-01-05 16:30:00|6|16.67
bo|BOOLEAN|false|true|2|NULL|NULL|NULL|NULL|NULL|6|16.67"
        )
    );
}

#[test]
fn summarize_a_query_with_a_join_and_one_with_no_rows() {
    let (_t, e) = engine();
    assert_eq!(
        text(
            &e,
            "SUMMARIZE SELECT m.i, n.label FROM m JOIN n ON m.i = n.i"
        ),
        format!(
            "{SUMMARY}
i|INTEGER|1|9|3|4.333333333333333|4.163331998932265|2|3|8|3|0.00
label|VARCHAR|nine|three|3|NULL|NULL|NULL|NULL|NULL|3|0.00"
        )
    );
    assert_eq!(
        text(&e, "SUMMARIZE SELECT d, dt FROM m WHERE i > 100"),
        format!(
            "{SUMMARY}
d|DECIMAL(10,2)|NULL|NULL|0|NULL|NULL|NULL|NULL|NULL|0|NULL
dt|DATE|NULL|NULL|0|NULL|NULL|NULL|NULL|NULL|0|NULL"
        )
    );
}

#[test]
fn summarize_names_the_type_it_cannot_summarise() {
    let (_t, e) = engine();
    let err = e
        .sql("SUMMARIZE SELECT [i] AS l FROM m")
        .unwrap_err()
        .to_string();
    assert!(err.contains("SUMMARIZE") && err.contains('l'), "{err}");
}

#[test]
fn deterministic_mode_answers_describe_and_refuses_the_float_statistics_it_refuses_elsewhere() {
    let (_t, e) = engine();
    e.set_deterministic(true);
    assert_eq!(text(&e, "DESCRIBE m"), DESCRIBE_M);
    let err = e.sql("SUMMARIZE m").unwrap_err().to_string();
    assert!(err.contains("deterministic"), "{err}");
}

/// `rows` rows of a key, a value with a few repeats and a time, in row groups of 50,000.
fn big(dir: &std::path::Path, rows: i64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Float64, true),
        Field::new("t", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]));
    let f = std::fs::File::create(dir.join("big.parquet")).unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(50_000))
        .build();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema.clone(), Some(props)).unwrap();
    for lo in (0..rows).step_by(50_000) {
        let hi = (lo + 50_000).min(rows);
        // A permutation of 0..rows, so the quartiles are known and no order helps.
        let key = |i: i64| (i * 7919) % rows;
        let k = Int64Array::from_iter_values((lo..hi).map(key));
        let v =
            Float64Array::from_iter((lo..hi).map(|i| (i % 5 != 0).then(|| key(i) as f64 / 4.0)));
        let t = TimestampMicrosecondArray::from_iter_values(
            (lo..hi).map(|i| key(i) * 1_000_000 + 1_700_000_000_000_000),
        );
        let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(v), Arc::new(t)])
            .unwrap();
        w.write(&b).unwrap();
    }
    w.close().unwrap();
}

fn cell(b: &RecordBatch, col: &str, row: usize) -> String {
    let i = b.schema().index_of(col).unwrap();
    array_value_to_string(b.column(i), row).unwrap()
}

/// Past the row threshold SUMMARIZE reads no column whole: under a 40 MiB budget, no spill, a
/// table of 1.5 million rows (the old window path fails that budget on it) is
/// summarised, within 3% of the exact distinct counts and quartiles.
#[test]
fn summarize_a_table_past_the_threshold_under_a_small_budget() {
    let rows = 1_500_000i64;
    let tmp = tempfile::tempdir().unwrap();
    big(tmp.path(), rows);
    let e = Engine::builder()
        .parquet(&tmp.path().join("big.parquet"), "big")
        .budget(burrmill::Budget {
            memory_bytes: 40 << 20,
            threads: 2,
            spill: None,
        })
        .open()
        .unwrap();
    let b = &e.sql("SUMMARIZE big").unwrap()[0];
    assert_eq!(b.num_rows(), 3);
    let within = |got: &str, want: f64, what: &str| {
        let got: f64 = got.parse().unwrap_or_else(|_| panic!("{what}: {got}"));
        assert!(
            (got - want).abs() <= 0.03 * want.abs().max(1.0),
            "{what}: {got} against {want}"
        );
    };
    let n = rows as f64;
    // k, a permutation of 0..n: distinct n, quartiles at n/4, n/2, 3n/4.
    assert_eq!(cell(b, "count", 0), rows.to_string());
    within(&cell(b, "approx_unique", 0), n, "k approx_unique");
    within(&cell(b, "q25", 0), n * 0.25, "k q25");
    within(&cell(b, "q50", 0), n * 0.5, "k q50");
    within(&cell(b, "q75", 0), n * 0.75, "k q75");
    // v, the same over four fifths of the rows, divided by four.
    within(&cell(b, "approx_unique", 1), n * 0.8, "v approx_unique");
    within(&cell(b, "q50", 1), n * 0.5 / 4.0, "v q50");
    assert_eq!(cell(b, "min", 0), "0");
    assert_eq!(cell(b, "max", 0), (rows - 1).to_string());
    // t, in seconds from the epoch plus a fixed offset.
    within(&cell(b, "approx_unique", 2), n, "t approx_unique");
    assert!(
        cell(b, "q50", 2).starts_with("2023-11-"),
        "{}",
        cell(b, "q50", 2)
    );
}
