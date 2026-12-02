//! nuthatch's `sql_errors::enrich` writes its hints from the wording of an error, so each bad
//! statement here must land in the class, and name what it extracts, that the hint keys on. The
//! classes were DuckDB's for the same statements (bench `error-parity`, 14/14); if nuthatch moves
//! to structured error kinds, this test and the wording it pins can go.

use std::sync::Arc;

use arrow::array::{ArrayRef, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

/// nuthatch `sql_errors.rs` `between`, verbatim.
fn between<'a>(s: &'a str, a: &str, b: &str) -> Option<&'a str> {
    let start = s.find(a)? + a.len();
    let rest = &s[start..];
    let end = rest.find(b)?;
    Some(&rest[..end])
}

/// nuthatch `sql_errors.rs` `quoted_after`, verbatim.
fn quoted_after(s: &str, marker: &str) -> Option<String> {
    let after = &s[s.find(marker)? + marker.len()..];
    let open = after.find('"')? + 1;
    let rest = &after[open..];
    let close = rest.find('"')?;
    Some(rest[..close].to_string())
}

/// The class `enrich` would pick, in its own order, with what it extracts.
fn classify(raw: &str) -> String {
    if let Some(name) = between(raw, "Table with name ", " does not exist") {
        return format!("unknown-table({})", name.trim());
    }
    if let Some(col) = quoted_after(raw, "Referenced column ") {
        return format!("unknown-column({col})");
    }
    if raw.contains("syntax error") {
        return "syntax".into();
    }
    if raw.contains("No function matches") && raw.contains("VARCHAR") {
        let bool_agg = raw.contains("bool_and(VARCHAR)") || raw.contains("bool_or(VARCHAR)");
        return if bool_agg {
            "bool-aggregate".into()
        } else {
            "function-on-varchar".into()
        };
    }
    if raw.contains("Cannot mix values of type")
        && raw.contains("VARCHAR")
        && raw.contains("BOOLEAN")
    {
        return "mixed-varchar-boolean".into();
    }
    if raw.contains("Out of Memory Error") {
        return "out-of-memory".into();
    }
    if raw.contains("Invalid Error: don't know what type:") {
        return "corrupt-segment".into();
    }
    "unclassified".into()
}

/// Each statement with the class its error must land in, or `OK` where it answers.
const CASES: &[(&str, &str)] = &[
    ("SELECT * FROM nosuch", "unknown-table(nosuch)"),
    (
        "SELECT count(*) FROM token__transfers",
        "unknown-table(token__transfers)",
    ),
    ("SELECT valu FROM token__transfer", "unknown-column(valu)"),
    ("SELECT t.valu FROM token__transfer t", "unclassified"),
    ("SELECT \"Value\" FROM token__transfer", "OK"),
    ("SELECT from FROM token__transfer", "syntax"),
    (
        "SELECT sum(value) FROM token__transfer",
        "function-on-varchar",
    ),
    (
        "SELECT avg(\"from\") FROM token__transfer",
        "function-on-varchar",
    ),
    (
        "SELECT bool_and(enabled) FROM token__transfer",
        "bool-aggregate",
    ),
    (
        "SELECT count(*) FROM token__transfer WHERE enabled AND true",
        "OK",
    ),
    (
        "SELECT COALESCE(enabled, true) FROM token__transfer",
        "mixed-varchar-boolean",
    ),
    (
        "SELECT CASE WHEN block_number > 1 THEN enabled ELSE false END FROM token__transfer",
        "mixed-varchar-boolean",
    ),
    ("SELEC 1", "syntax"),
    ("SELECT 1 FROM", "syntax"),
];

fn nest() -> (tempfile::TempDir, Engine) {
    let tmp = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("from", DataType::Utf8, true),
        Field::new("to", DataType::Utf8, true),
        Field::new("value", DataType::Utf8, true),
        Field::new("enabled", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(UInt64Array::from(vec![1u64, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec!["0xa", "0xb"])),
            Arc::new(StringArray::from(vec!["0xb", "0xc"])),
            Arc::new(StringArray::from(vec!["10", "4"])),
            Arc::new(StringArray::from(vec!["true", "false"])),
        ],
    )
    .unwrap();
    let f = std::fs::File::create(
        tmp.path()
            .join(format!("token__transfer-{:064x}.parquet", 1)),
    )
    .unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let engine = Engine::open_segments(tmp.path()).unwrap();
    (tmp, engine)
}

#[test]
fn each_bad_statement_lands_in_the_class_nuthatch_keys_on() {
    let (_tmp, engine) = nest();
    let mut wrong = Vec::new();
    for (sql, want) in CASES {
        let raw = engine.sql(sql).err().map(|e| e.to_string());
        let got = raw.as_deref().map_or("OK".to_string(), classify);
        if got != *want {
            wrong.push(format!("{sql}\n  want {want}, got {got}: {raw:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
