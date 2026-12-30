//! A group-by on a column the Parquet files are already ordered by runs one group at a time.
//!
//! Two files meet on a key, so each partition's running total for that key is only part of it. The
//! combined answer has to match one thread, which sees the key whole, and an unordered file stays
//! on the hash aggregate.

use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::{Budget, Engine};
use parquet::file::metadata::{ParquetMetaDataReader, ParquetMetaDataWriter, SortingColumn};
use parquet::file::properties::WriterProperties;

fn write(dir: &Path, name: &str, k: Vec<i64>, v: Vec<i64>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(k)) as ArrayRef,
            Arc::new(Int64Array::from(v)),
        ],
    )
    .unwrap();
    let f = std::fs::File::create(dir.join(format!("t-{name}.parquet"))).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

fn engine(dir: &Path, threads: usize) -> Engine {
    let e = Engine::builder()
        .segments(dir)
        .threads(threads)
        .budget(Budget {
            memory_bytes: 256 << 20,
            threads,
            spill: None,
        })
        .open()
        .unwrap();
    e.set_small_statement_bytes(0);
    e
}

fn rows(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for b in e.sql(sql).unwrap_or_else(|err| panic!("{sql}\n{err}")) {
        let cols: Vec<ArrayRef> = b
            .columns()
            .iter()
            .map(|c| arrow::compute::cast(c, &DataType::Utf8).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            out.push(
                cols.iter()
                    .map(|c| {
                        let s = c.as_any().downcast_ref::<StringArray>().unwrap();
                        if s.is_null(i) {
                            "NULL".to_string()
                        } else {
                            s.value(i).to_string()
                        }
                    })
                    .collect(),
            );
        }
    }
    out
}

fn plan(e: &Engine, sql: &str) -> String {
    for b in e.sql(&format!("EXPLAIN {sql}")).unwrap() {
        let kind = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let plans = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..plans.len() {
            if kind.value(i) == "physical_plan" {
                return plans.value(i).to_string();
            }
        }
    }
    panic!("no physical plan");
}

const SQL: &str = "SELECT k, sum(v) AS s, count(v) AS c FROM t GROUP BY k ORDER BY k";

#[test]
fn a_key_split_across_sorted_files_is_one_group() {
    let dir = tempfile::tempdir().unwrap();
    // 2 is the last key of the first file and the first of the second.
    write(dir.path(), "a", vec![1, 1, 2], vec![10, 5, 3]);
    write(dir.path(), "b", vec![2, 3], vec![4, 7]);
    let one = rows(&engine(dir.path(), 1), SQL);
    let many = rows(&engine(dir.path(), 4), SQL);
    assert_eq!(
        one,
        vec![
            vec!["1".to_string(), "15".to_string(), "2".to_string()],
            vec!["2".to_string(), "7".to_string(), "2".to_string()],
            vec!["3".to_string(), "7".to_string(), "1".to_string()],
        ]
    );
    assert_eq!(many, one);
    let p = plan(&engine(dir.path(), 4), SQL);
    assert!(
        p.contains("RunningGroupsExec"),
        "sorted files were hashed:\n{p}"
    );
}

/// Fewer files than threads leaves the sorted group-by with fewer partitions than the plan's
/// target, and a filter or computed column under it was then given a round-robin to reach it.
#[test]
fn fewer_sorted_files_than_threads_over_a_computed_column() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a", vec![1, 1, 2], vec![10, 5, 3]);
    for sql in [
        "SELECT k, sum(v) AS s FROM t WHERE v > 3 GROUP BY k ORDER BY k",
        "SELECT k, sum(x) - min(x) AS r FROM (SELECT k, v * v AS x FROM t) d GROUP BY k ORDER BY k",
    ] {
        let one = rows(&engine(dir.path(), 1), sql);
        let two = engine(dir.path(), 2);
        assert_eq!(rows(&two, sql), one, "{sql}");
        let p = plan(&two, sql);
        assert!(p.contains("RunningGroupsExec"), "{p}");
    }
}

#[test]
fn an_unsorted_file_keeps_the_hash_aggregate() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a", vec![2, 1, 2, 3], vec![1, 4, 5, 6]);
    let e = engine(dir.path(), 2);
    let p = plan(&e, SQL);
    assert!(
        !p.contains("RunningGroupsExec"),
        "unsorted input was streamed:\n{p}"
    );
    assert_eq!(
        rows(&e, SQL),
        vec![
            vec!["1".to_string(), "4".to_string(), "1".to_string()],
            vec!["2".to_string(), "6".to_string(), "2".to_string()],
            vec!["3".to_string(), "6".to_string(), "1".to_string()],
        ]
    );
}

const SQL_NULLS: &str =
    "SELECT k, sum(v) AS s, count(v) AS c FROM t GROUP BY k ORDER BY k NULLS FIRST";

fn write_nulls(dir: &Path, name: &str, k: Vec<Option<i64>>, v: Vec<i64>, sorting: bool) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(k)) as ArrayRef,
            Arc::new(Int64Array::from(v)),
        ],
    )
    .unwrap();
    let props = sorting.then(|| {
        WriterProperties::builder()
            .set_sorting_columns(Some(vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: true,
            }]))
            .build()
    });
    let f = std::fs::File::create(dir.join(format!("t-{name}.parquet"))).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, props).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

#[test]
fn null_keys_stay_on_the_hash_aggregate() {
    // One null group, whether or not the writer declared the sort. Min/max leave the nulls out,
    // so two files would each emit their own null group if that metadata were trusted.
    let cases = [
        (false, 1, "no sorting_columns, one file"),
        (true, 1, "sorting_columns, one file"),
        (false, 2, "no sorting_columns, two files"),
        (true, 2, "sorting_columns, two files"),
    ];
    for (sorting, files, label) in cases {
        let dir = tempfile::tempdir().unwrap();
        write_nulls(
            dir.path(),
            "a",
            vec![None, None, Some(1)],
            vec![10, 5, 3],
            sorting,
        );
        if files == 2 {
            write_nulls(dir.path(), "b", vec![None, Some(2)], vec![4, 7], sorting);
        }
        let e = engine(dir.path(), 4);
        let p = plan(&e, SQL_NULLS);
        assert!(
            !p.contains("RunningGroupsExec"),
            "{label} was streamed:\n{p}"
        );
        let got = rows(&e, SQL_NULLS);
        let expect = if files == 1 {
            vec![
                vec!["NULL".to_string(), "15".to_string(), "2".to_string()],
                vec!["1".to_string(), "3".to_string(), "1".to_string()],
            ]
        } else {
            vec![
                vec!["NULL".to_string(), "19".to_string(), "3".to_string()],
                vec!["1".to_string(), "3".to_string(), "1".to_string()],
                vec!["2".to_string(), "7".to_string(), "1".to_string()],
            ]
        };
        assert_eq!(got, expect, "{label}");
    }
}

/// Two row groups, both written with the key as the leading sort. `change` replaces the second
/// group's declaration. The values are 1, 2, 4, 2: the row-group ranges still look ordered, so
/// trusting only the first group's sort would stream the key and split 2.
fn write_two_groups(dir: &Path, change: Option<Vec<SortingColumn>>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1_i64, 2, 4, 2])) as ArrayRef,
            Arc::new(Int64Array::from(vec![10_i64, 1, 3, 4])),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .set_sorting_columns(Some(vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }]))
        .build();
    let path = dir.join("t-a.parquet");
    let f = std::fs::File::create(&path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();

    let bytes = std::fs::read(&path).unwrap();
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&std::fs::File::open(&path).unwrap())
        .unwrap();
    let mut builder = meta.into_builder();
    let mut groups = builder.take_row_groups();
    assert_eq!(groups.len(), 2, "the writer did not split the row groups");
    let second = groups.pop().unwrap();
    groups.push(
        second
            .into_builder()
            .set_sorting_columns(change)
            .build()
            .unwrap(),
    );
    let _ = builder.take_column_index();
    let _ = builder.take_offset_index();
    let meta = builder.set_row_groups(groups).build();
    let n = bytes.len();
    let footer = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
    let mut out = std::fs::File::create(&path).unwrap();
    out.write_all(&bytes[..n - footer - 8]).unwrap();
    ParquetMetaDataWriter::new(&mut out, &meta)
        .finish()
        .unwrap();
}

#[test]
fn a_later_row_group_without_the_same_sort_is_not_trusted() {
    let expect = vec![
        vec!["1".to_string(), "10".to_string(), "1".to_string()],
        vec!["2".to_string(), "5".to_string(), "2".to_string()],
        vec!["4".to_string(), "3".to_string(), "1".to_string()],
    ];
    for (change, label) in [
        (None, "the later row group declares no sort"),
        (
            Some(vec![SortingColumn {
                column_idx: 0,
                descending: true,
                nulls_first: false,
            }]),
            "the later row group sorts descending",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        write_two_groups(dir.path(), change);
        let e = engine(dir.path(), 2);
        let p = plan(&e, SQL);
        assert!(
            !p.contains("RunningGroupsExec"),
            "{label} was streamed:\n{p}"
        );
        assert_eq!(rows(&e, SQL), expect, "{label}");
    }
}

#[test]
fn overlapping_files_keep_the_hash_aggregate() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a", vec![1, 3], vec![10, 1]);
    write(dir.path(), "b", vec![2, 4], vec![20, 2]);
    let e = engine(dir.path(), 4);
    let p = plan(&e, SQL);
    assert!(
        !p.contains("RunningGroupsExec"),
        "overlapping files were streamed:\n{p}"
    );
    assert_eq!(
        rows(&e, SQL),
        vec![
            vec!["1".to_string(), "10".to_string(), "1".to_string()],
            vec!["2".to_string(), "20".to_string(), "1".to_string()],
            vec!["3".to_string(), "1".to_string(), "1".to_string()],
            vec!["4".to_string(), "2".to_string(), "1".to_string()],
        ]
    );
}

#[test]
fn a_rewritten_file_is_proved_again() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a", vec![1, 1, 2], vec![10, 5, 3]);
    let e = engine(dir.path(), 2);
    let p = plan(&e, SQL);
    assert!(
        p.contains("RunningGroupsExec"),
        "the first write was hashed:\n{p}"
    );
    assert_eq!(
        rows(&e, SQL),
        vec![
            vec!["1".to_string(), "15".to_string(), "2".to_string()],
            vec!["2".to_string(), "3".to_string(), "1".to_string()],
        ]
    );
    let path = dir.path().join("t-a.parquet");
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    write(dir.path(), "a", vec![2, 1, 2], vec![1, 4, 5]);
    let later = Ord::max(SystemTime::now(), modified + Duration::from_secs(60));
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(later)
        .unwrap();
    let e = engine(dir.path(), 2);
    let p = plan(&e, SQL);
    assert!(
        !p.contains("RunningGroupsExec"),
        "the rewritten file kept the old proof:\n{p}"
    );
    assert_eq!(
        rows(&e, SQL),
        vec![
            vec!["1".to_string(), "4".to_string(), "1".to_string()],
            vec!["2".to_string(), "6".to_string(), "2".to_string()],
        ]
    );
}

/// Keys that repeat four times each, over batches of 8,192 rows, so groups straddle batches. The
/// boundaries come from the comparison kernels, not a row-by-row walk, and the answer is the hash
/// aggregate's on one thread.
#[test]
fn groups_straddling_batches_are_found_by_the_kernels() {
    let dir = tempfile::tempdir().unwrap();
    let n = 40_003i64;
    let k: Vec<i64> = (0..n).map(|i| i / 4).collect();
    let v: Vec<i64> = (0..n).map(|i| i % 7).collect();
    write(dir.path(), "a", k, v.clone());
    let e = engine(dir.path(), 1);
    let got = rows(&e, SQL);
    assert_eq!(got.len(), (n as usize).div_ceil(4));
    for (key, row) in got.iter().enumerate() {
        let lo = key as i64 * 4;
        let hi = (lo + 4).min(n);
        let sum: i64 = (lo..hi).map(|i| i % 7).sum();
        assert_eq!(
            row,
            &vec![key.to_string(), sum.to_string(), (hi - lo).to_string()]
        );
    }
    let analyzed = rows(&e, &format!("EXPLAIN ANALYZE {SQL}"))
        .into_iter()
        .map(|r| r[1].clone())
        .collect::<String>();
    let line = analyzed
        .lines()
        .find(|l| l.contains("RunningGroupsExec"))
        .unwrap_or_else(|| panic!("no RunningGroupsExec:\n{analyzed}"));
    assert!(line.contains("row_batches=0"), "{line}");
    assert!(
        line.contains("kernel_batches=") && !line.contains("kernel_batches=0"),
        "{line}"
    );
}

#[test]
fn float_extrema_merge_a_nan_only_partition_in_either_order() {
    use arrow::array::{Float32Array, Float64Array};

    let sql = "SELECT k, min(f), max(f), min(d), max(d) FROM t WHERE k > 0 GROUP BY k ORDER BY k";
    // DuckDB 2.0.1 orders NaN above infinity and skips NULL.
    for (other, minimum) in [
        (Some(-2.5), "-2.5"),
        (Some(f64::INFINITY), "inf"),
        (Some(f64::NEG_INFINITY), "-inf"),
        (None, "NaN"),
    ] {
        for reverse in [false, true] {
            for sorted in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                // Both files start at 1, so their names break the tie. An interleaved
                // second key disqualifies the same input from running aggregation.
                for (name, nan) in [("a", !reverse), ("b", reverse)] {
                    let v = if nan { Some(f64::NAN) } else { other };
                    let keys = if sorted || name == "a" {
                        [1, 1, 1]
                    } else {
                        [1, 2, 1]
                    };
                    let batch = RecordBatch::try_from_iter_with_nullable([
                        (
                            "k",
                            Arc::new(Int64Array::from(keys.to_vec())) as ArrayRef,
                            false,
                        ),
                        (
                            "f",
                            Arc::new(Float32Array::from(vec![v.map(|x| x as f32); 3])) as ArrayRef,
                            true,
                        ),
                        (
                            "d",
                            Arc::new(Float64Array::from(vec![v; 3])) as ArrayRef,
                            true,
                        ),
                    ])
                    .unwrap();
                    let file = std::fs::File::create(dir.path().join(format!("t-{name}.parquet")))
                        .unwrap();
                    let mut writer =
                        parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
                    writer.write(&batch).unwrap();
                    writer.close().unwrap();
                }
                for threads in [1, 8] {
                    let e = engine(dir.path(), threads);
                    let p = plan(&e, sql);
                    assert_eq!(p.contains("RunningGroupsExec"), sorted, "{p}");
                    let result = rows(&e, sql);
                    assert_eq!(result.len(), if sorted { 1 } else { 2 });
                    assert_eq!(
                        result[0],
                        ["1", minimum, "NaN", minimum, "NaN"],
                        "{threads} threads, reverse={reverse}\n{p}"
                    );
                }
            }
        }
    }
}
