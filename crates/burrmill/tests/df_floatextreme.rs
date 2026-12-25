//! `min` and `max` of FLOAT and DOUBLE in DuckDB's order: every NaN, of either sign, is one value
//! above infinity, and NULLs are passed over. The files are written with arrow's writer, whose
//! footer ranges leave the NaNs out.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float32Array, Float64Array, Int64Array};
use arrow::datatypes::{DataType, Float32Type, Float64Type, Int64Type};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

type Row = (i64, i64, Option<f64>);

/// `(g, i, v)`: groups 0 to 11 are the small awkward cases, the rest enough rows for many batches.
fn rows() -> Vec<Row> {
    let (inf, nan) = (f64::INFINITY, f64::NAN);
    let neg_nan = -nan;
    let small: [&[Option<f64>]; 12] = [
        &[Some(inf), Some(inf)],
        &[Some(nan), Some(0.0)],
        &[Some(-inf), Some(nan)],
        &[Some(-inf), Some(-inf)],
        &[None, None],
        &[None, Some(nan)],
        &[Some(neg_nan), Some(1.0)],
        &[Some(neg_nan), Some(neg_nan)],
        &[Some(1.5), Some(nan), Some(-2.5), Some(inf), None],
        &[Some(f64::from(f32::MAX)), Some(inf)],
        &[Some(f64::from(f32::MIN)), Some(-inf)],
        &[Some(neg_nan), Some(-inf), Some(inf)],
    ];
    let mut out: Vec<(i64, Option<f64>)> = Vec::new();
    for (g, values) in small.iter().enumerate() {
        out.extend(values.iter().map(|&v| (g as i64, v)));
    }
    for k in 0..30_000i64 {
        let g = 12 + k % 41;
        let v = match k {
            _ if g == 13 => Some(inf),
            _ if g == 14 => Some(-inf),
            _ if k % 1009 == 0 => Some(nan),
            _ if k % 1013 == 0 => Some(neg_nan),
            _ if k % 1019 == 0 => Some(inf),
            _ if k % 1021 == 0 => Some(-inf),
            _ if k % 11 == 0 => None,
            _ => Some(((k * 7919) % 100_003 - 50_000) as f64),
        };
        out.push((g, v));
    }
    out.into_iter()
        .enumerate()
        .map(|(i, (g, v))| (g, i as i64, v))
        .collect()
}

fn batch(rows: &[Row], t: &DataType) -> RecordBatch {
    let v: ArrayRef = match t {
        DataType::Float32 => Arc::new(Float32Array::from_iter(
            rows.iter().map(|r| r.2.map(|v| v as f32)),
        )),
        _ => Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.2))),
    };
    RecordBatch::try_from_iter_with_nullable(vec![
        (
            "g",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
            false,
        ),
        (
            "i",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef,
            false,
        ),
        ("v", v, true),
    ])
    .unwrap()
}

/// One file of row groups of `group` rows for each slice.
fn write(dir: &Path, t: &DataType, slices: &[&[Row]], group: usize) -> Vec<(PathBuf, u64)> {
    std::fs::create_dir_all(dir).unwrap();
    slices
        .iter()
        .enumerate()
        .map(|(f, rows)| {
            let path = dir.join(format!("t-{f:064x}.parquet"));
            let batch = batch(rows, t);
            let props = parquet::file::properties::WriterProperties::builder()
                .set_max_row_group_row_count(Some(group))
                .build();
            let file = std::fs::File::create(&path).unwrap();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            let len = std::fs::metadata(&path).unwrap().len();
            (path, len)
        })
        .collect()
}

fn engine(threads: usize, files: Vec<(PathBuf, u64)>) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads,
        spill: None,
    })
    .unwrap();
    e.set_small_statement_bytes(0);
    e.register_facts("t", &[], files, &[], (None, None))
        .unwrap();
    e
}

/// Every cell as text, any NaN as `NaN`.
fn answer(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    let batches = e.sql(sql).unwrap_or_else(|err| panic!("{sql}\n{err:?}"));
    let mut out = Vec::new();
    for b in batches {
        for i in 0..b.num_rows() {
            out.push(b.columns().iter().map(|c| cell(c, i)).collect());
        }
    }
    out
}

fn cell(c: &ArrayRef, i: usize) -> String {
    if c.is_null(i) {
        return "NULL".into();
    }
    match c.data_type() {
        DataType::Float32 => text(Some(c.as_primitive::<Float32Type>().value(i).into())),
        DataType::Float64 => text(Some(c.as_primitive::<Float64Type>().value(i))),
        DataType::Int64 => c.as_primitive::<Int64Type>().value(i).to_string(),
        t => panic!("unexpected {t}"),
    }
}

fn text(v: Option<f64>) -> String {
    match v {
        None => "NULL".into(),
        Some(v) if v.is_nan() => "NaN".into(),
        Some(v) => v.to_string(),
    }
}

/// DuckDB's order of two floats.
fn order(a: &f64, b: &f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (false, false) => a.partial_cmp(b).unwrap(),
        (a, b) => a.cmp(&b),
    }
}

/// `[min, max]` of the values, narrowed as the column is.
fn extremes<'a>(rows: impl IntoIterator<Item = &'a Row>, t: &DataType) -> Vec<String> {
    let values: Vec<f64> = rows
        .into_iter()
        .filter_map(|r| r.2)
        .map(|v| match t {
            DataType::Float32 => f64::from(v as f32),
            _ => v,
        })
        .collect();
    vec![
        text(values.iter().copied().min_by(order)),
        text(values.iter().copied().max_by(order)),
    ]
}

fn keyed(key: i64, mut rest: Vec<String>) -> Vec<String> {
    rest.insert(0, key.to_string());
    rest
}

#[test]
fn min_and_max_follow_duckdbs_order() {
    let data = rows();
    let mut groups: Vec<i64> = data.iter().map(|r| r.0).collect();
    groups.dedup();
    groups.sort_unstable();
    groups.dedup();
    let of = |g: i64| data.iter().filter(move |r| r.0 == g);
    for t in [DataType::Float32, DataType::Float64] {
        let grouped: Vec<_> = groups
            .iter()
            .map(|&g| keyed(g, extremes(of(g), &t)))
            .collect();
        let windowed: Vec<_> = data
            .iter()
            .map(|r| keyed(r.1, extremes(of(r.0), &t)))
            .collect();
        let head = &data[..200];
        let running: Vec<_> = (0..head.len())
            .map(|k| keyed(head[k].1, extremes(&head[..=k], &t)))
            .collect();
        let sliding: Vec<_> = (0..head.len())
            .map(|k| {
                let from = k.saturating_sub(2);
                keyed(head[k].1, extremes(&head[from..=k], &t))
            })
            .collect();
        let at_max: Vec<_> = data
            .iter()
            .filter(|r| r.0 < 12 && ![6, 7, 11].contains(&r.0))
            .filter(|r| {
                let max = &extremes(of(r.0), &t)[1];
                r.2.is_some() && &extremes([*r], &t)[1] == max
            })
            .map(|r| vec![r.1.to_string()])
            .collect();
        // The groups whose maximum is NaN come first; the lowest three keys break the tie.
        let top: Vec<_> = grouped
            .iter()
            .filter(|r| r[2] == "NaN")
            .take(3)
            .map(|r| vec![r[0].clone()])
            .collect();

        let cases: Vec<(String, Vec<Vec<String>>)> = vec![
            (
                "SELECT g, min(v), max(v) FROM t GROUP BY g ORDER BY g".into(),
                grouped.clone(),
            ),
            (
                "SELECT min(v), max(v) FROM t".into(),
                vec![extremes(&data, &t)],
            ),
            (
                "SELECT max(v) FROM t".into(),
                vec![vec![extremes(&data, &t)[1].clone()]],
            ),
            (
                "SELECT min(v) FROM t".into(),
                vec![vec![extremes(&data, &t)[0].clone()]],
            ),
            (
                "SELECT min(v), max(v) FROM t WHERE g = 0".into(),
                vec![extremes(of(0), &t)],
            ),
            (
                "SELECT min(v), max(v) FROM t WHERE g = 4".into(),
                vec![vec!["NULL".into(), "NULL".into()]],
            ),
            (
                "SELECT i, min(v) OVER (PARTITION BY g), max(v) OVER (PARTITION BY g) \
                 FROM t ORDER BY i"
                    .into(),
                windowed,
            ),
            (
                "SELECT i, min(v) OVER (ORDER BY i), max(v) OVER (ORDER BY i) FROM t \
                 ORDER BY i LIMIT 200"
                    .into(),
                running,
            ),
            (
                "SELECT i, min(v) OVER w, max(v) OVER w FROM t \
                 WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) \
                 ORDER BY i LIMIT 200"
                    .into(),
                sliding,
            ),
            (
                "SELECT i FROM t WHERE g NOT IN (6, 7, 11) AND g < 12 \
                 QUALIFY v = max(v) OVER (PARTITION BY g) ORDER BY i"
                    .into(),
                at_max,
            ),
            (
                "SELECT g FROM (SELECT g, max(v) m FROM t GROUP BY g ORDER BY m DESC NULLS LAST, g \
                 LIMIT 3)"
                    .into(),
                top,
            ),
        ];

        let tmp = tempfile::tempdir().unwrap();
        let thirds: Vec<&[Row]> = data.chunks(data.len() / 3 + 1).collect();
        // The awkward groups apart from the bulk, after it, and in row groups of two.
        let (small, bulk) = data.split_at(30);
        let mut apart = write(&tmp.path().join("small"), &t, &[small], 2);
        apart.extend(write(&tmp.path().join("bulk"), &t, &[bulk], 4096));
        apart.reverse();
        let layouts = [
            write(&tmp.path().join("one"), &t, &[&data], 1 << 20),
            write(&tmp.path().join("three"), &t, &thirds, 1000),
            apart,
        ];
        for (l, files) in layouts.into_iter().enumerate() {
            for threads in [1, 8] {
                let e = engine(threads, files.clone());
                for (sql, want) in &cases {
                    let got = answer(&e, sql);
                    let at = got.iter().zip(want).position(|(a, b)| a != b);
                    assert!(
                        got == *want,
                        "{t} layout {l} threads {threads}: {sql}\nrow {at:?}: {:?}, want {:?}; \
                         {} rows, want {}",
                        at.map(|k| &got[k]),
                        at.map(|k| &want[k]),
                        got.len(),
                        want.len()
                    );
                }
            }
        }
    }
}

/// The NaN sits in a row group whose footer range ends below a number already seen.
#[test]
fn a_nan_outside_the_footer_range_is_still_the_maximum() {
    for t in [DataType::Float32, DataType::Float64] {
        for nan in [f64::NAN, -f64::NAN] {
            let tmp = tempfile::tempdir().unwrap();
            let first: Vec<Row> = (0..20_000).map(|i| (0, i, Some(100.0))).collect();
            let then: Vec<Row> = (0..20_000)
                .map(|i| (0, i, Some(if i == 19_999 { nan } else { 5.0 })))
                .collect();
            let one: Vec<Row> = first.iter().chain(&then).copied().collect();
            let layouts = [
                write(&tmp.path().join("two"), &t, &[&first, &then], 20_000),
                write(&tmp.path().join("one"), &t, &[&one], 20_000),
            ];
            for files in layouts {
                for threads in [1, 8] {
                    let e = engine(threads, files.clone());
                    for (sql, want) in [
                        ("SELECT max(v) FROM t", vec!["NaN"]),
                        ("SELECT min(v) FROM t", vec!["5"]),
                        ("SELECT min(v), max(v) FROM t", vec!["5", "NaN"]),
                    ] {
                        assert_eq!(
                            answer(&e, sql),
                            vec![want],
                            "{t} {:016x} threads {threads}: {sql}",
                            nan.to_bits()
                        );
                    }
                }
            }
        }
    }
}
