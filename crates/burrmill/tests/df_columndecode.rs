//! `EXPLAIN ANALYZE` on a Parquet scan says how long the reader spent decoding and, for each
//! column the scan reads, the size of its chunks in the footer. When a sample is asked for it
//! also says how long each column took to decode on its own.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

const ROWS: i64 = 30_000;

/// `rows(a, b, note)` in three row groups of 10,000.
fn engine(dir: &std::path::Path) -> Engine {
    let e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 2,
        spill: None,
    })
    .unwrap();
    let mut e = e;
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]));
    let n: Vec<i64> = (0..ROWS).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(Int64Array::from_iter_values(
                n.iter().map(|x| x * 7919 % 1000),
            )),
            Arc::new(StringArray::from_iter_values(
                n.iter().map(|x| format!("note {x}")),
            )),
        ],
    )
    .unwrap();
    let path = dir.join(format!("rows-{:064x}.parquet", 0));
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(10_000))
        .build();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts("rows", &[], vec![(path, len)], &[], (None, None))
        .unwrap();
    e
}

/// The `rows` scan's line in `EXPLAIN ANALYZE`.
fn scan(e: &Engine, sql: &str) -> String {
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

/// The value of `name=` in a scan line, in nanoseconds for a time.
fn metric(line: &str, name: &str) -> Option<u64> {
    let v = line.split(&format!("{name}=")).nth(1)?;
    let v = v.split([',', ']']).next()?.trim();
    let (num, unit) = v.split_at(
        v.find(|c: char| c.is_alphabetic() || c == 'µ')
            .unwrap_or(v.len()),
    );
    let x: f64 = num.trim().parse().ok()?;
    let scale = match unit {
        "" => 1.0,
        "K" => 1e3,
        "M" => 1e6,
        "G" => 1e9,
        "ns" => 1.0,
        "µs" | "us" => 1e3,
        "ms" => 1e6,
        "s" => 1e9,
        "B" => 1.0,
        "KB" | "KiB" => 1024.0,
        "MB" | "MiB" => 1024.0 * 1024.0,
        other => panic!("unit {other} in {line}"),
    };
    Some((x * scale) as u64)
}

#[test]
fn a_scan_reports_its_decode_time_and_each_columns_footer_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let line = scan(&e, "SELECT sum(a), sum(length(note)) FROM rows");
    assert!(line.contains("decode_time="), "{line}");
    for col in ["a", "note"] {
        let compressed = metric(&line, &format!("compressed_bytes[{col}]"));
        let plain = metric(&line, &format!("uncompressed_bytes[{col}]"));
        assert!(compressed.is_some_and(|b| b > 0), "{col}: {line}");
        assert!(plain.is_some_and(|b| b > 0), "{col}: {line}");
    }
    // A column the statement does not read has no counters, and no sample is taken unasked.
    assert!(!line.contains("[b]"), "{line}");
    assert!(!line.contains("sample_decode_time"), "{line}");
}

#[test]
fn a_column_costs_more_bytes_than_a_narrower_one() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let line = scan(&e, "SELECT sum(a), sum(length(note)) FROM rows");
    let a = metric(&line, "uncompressed_bytes[a]").unwrap();
    let note = metric(&line, "uncompressed_bytes[note]").unwrap();
    // 30,000 8-byte integers against 30,000 strings of 6 to 10 bytes and a 4-byte length each.
    assert!(note > a, "note {note} a {a}: {line}");
}

#[test]
fn a_sample_decodes_one_row_group_in_n_a_column_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    e.set_column_decode_sample(2);
    let line = scan(&e, "SELECT sum(a), sum(length(note)) FROM rows");
    // Row groups 0 and 2 of the three.
    for col in ["a", "note"] {
        assert_eq!(
            metric(&line, &format!("sample_rows[{col}]")),
            Some(20_000),
            "{line}"
        );
        assert!(
            line.contains(&format!("sample_decode_time[{col}]=")),
            "{line}"
        );
    }
    assert!(!line.contains("sample_rows[b]"), "{line}");
    // The sample does not change the answer.
    let rows: Vec<String> = e
        .sql("SELECT sum(a) FROM rows")
        .unwrap()
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r.to_string())
        .collect();
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].contains(&(ROWS * (ROWS - 1) / 2).to_string()),
        "{rows:?}"
    );
}

#[test]
fn page_pruning_keeps_ids_and_strings_in_step_across_different_page_breaks() {
    use arrow::array::Int32Array;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(format!("rows-{:064x}.parquet", 0));
    // Keep neighbours of a key break and a string break after each long skip.
    let input: Vec<_> = (0..4096_i32)
        .map(|id| {
            let hit = matches!(id, 1023 | 1024 | 1031 | 1032 | 3071 | 3072 | 3095 | 3096);
            let payload = format!("{id}-{}", "x".repeat(85 + id as usize % 11));
            (id, i32::from(hit), payload)
        })
        .collect();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from_iter_values(input.iter().map(|r| r.0)))
                as arrow::array::ArrayRef,
        ),
        (
            "k",
            Arc::new(Int32Array::from_iter_values(input.iter().map(|r| r.1))),
        ),
        (
            "payload",
            Arc::new(StringArray::from_iter_values(input.iter().map(|r| &r.2))),
        ),
    ])
    .unwrap();
    // Keys reach the row limit. Strings reach the byte limit in three batches.
    let props = parquet::file::properties::WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_write_batch_size(8)
        .set_data_page_row_count_limit(256)
        .set_data_page_size_limit(2048)
        .build();
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    let meta = writer.close().unwrap();
    let indexes = &meta.offset_index().unwrap()[0];
    let starts = |col: usize, row| {
        indexes[col]
            .page_locations()
            .iter()
            .any(|p| p.first_row_index == row)
    };
    for (key, string) in [(1024, 1032), (3072, 3096)] {
        assert!(starts(1, key) && starts(2, string) && !starts(1, string));
    }

    let mut e = Engine::open_empty().unwrap();
    let len = path.metadata().unwrap().len();
    e.register_facts("rows", &[], vec![(path, len)], &[], (None, None))
        .unwrap();
    let sql = "SELECT id, payload FROM rows WHERE k = 1 ORDER BY id";
    let actual: Vec<_> = e
        .sql(sql)
        .unwrap()
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect();
    let expected: Vec<_> = input
        .iter()
        .filter(|r| r.1 == 1)
        .map(|r| serde_json::json!({"id": r.0, "payload": r.2}))
        .collect();
    assert_eq!(actual, expected);
    let line = scan(&e, sql);
    assert!(
        line.contains("page_index_pages_pruned=16 total → 4 matched"),
        "{line}"
    );
}
