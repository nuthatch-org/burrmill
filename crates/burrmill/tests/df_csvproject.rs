//! A large CSV opened for one statement is read for the columns it names: the others are not typed
//! or built, and that changes neither the answer nor the receipt. Over 4 MiB, so it is read in
//! chunks, where the columns are chosen.

use std::path::Path;

use burrmill::{Budget, Engine};

fn budget() -> Budget {
    Budget {
        memory_bytes: 2 << 30,
        threads: 4,
        spill: None,
    }
}

/// About 6 MiB of `id,qty,price,day,note`; `bad` is the row whose `day` is not a date.
fn csv(bad: Option<u64>) -> String {
    let mut s = String::from("id,qty,price,day,note\n");
    let mut row = 0u64;
    while s.len() < 6 << 20 {
        let day = if bad == Some(row) {
            "not a day".to_string()
        } else {
            format!("2024-{:02}-{:02}", row % 12 + 1, row % 28 + 1)
        };
        s.push_str(&format!(
            "{row},{},{}.{:02},{day},note {}\n",
            row % 97,
            row % 1000,
            row % 100,
            row % 13
        ));
        row += 1;
    }
    s
}

const SQL: &str = "SELECT qty, count(*), sum(price) FROM t GROUP BY qty ORDER BY qty";

fn run(dir: &Path, text: &str, sql: &str, hinted: bool) -> Result<(String, String), String> {
    let p = dir.join("t.csv");
    std::fs::write(&p, text).unwrap();
    let mut b = Engine::builder().csv(&p, "t").budget(budget());
    if hinted {
        b = b.csv_statement(sql);
    }
    let e = b.open().map_err(|e| e.to_string())?;
    e.set_deterministic(true);
    let (got, r) = e.sql_receipt(sql).map_err(|e| e.to_string())?;
    let shown = arrow::util::pretty::pretty_format_batches(&got)
        .unwrap()
        .to_string();
    Ok((shown, r.to_json()))
}

#[test]
fn a_malformed_cell_in_an_unread_column_changes_neither_the_answer_nor_the_receipt() {
    let t = tempfile::tempdir().unwrap();
    let clean = csv(None);
    let dirty = csv(Some(1234));
    // Read whole, the bad cell is refused where it is.
    let refused = run(t.path(), &dirty, SQL, false).unwrap_err();
    assert!(refused.contains("column 4 (day)"), "{refused}");

    let (answer, receipt) = run(t.path(), &clean, SQL, false).unwrap();
    // Read for the statement, the same file gives the same answer and receipt.
    assert_eq!(
        run(t.path(), &clean, SQL, true).unwrap(),
        (answer.clone(), receipt.clone())
    );
    // And with the bad cell in a column it does not name: the same answer, and the receipt the same
    // but for the file's own hash.
    let (a, r) = run(t.path(), &dirty, SQL, true).unwrap();
    assert_eq!(a, answer);
    let strip = |r: &str| {
        let v: serde_json::Value = serde_json::from_str(r).unwrap();
        let mut v = v;
        v["inputs"] = serde_json::Value::Null;
        v["digest"] = serde_json::Value::Null;
        v.to_string()
    };
    assert_eq!(strip(&r), strip(&receipt));
    // The statement that does name it is refused, hinted or not.
    let day = "SELECT count(*) FROM t WHERE day >= DATE '2024-06-01'";
    let refused = run(t.path(), &dirty, day, true).unwrap_err();
    assert!(refused.contains("column 4 (day)"), "{refused}");
}

#[test]
fn counting_rows_and_a_statement_that_names_every_column_read_as_they_are() {
    let t = tempfile::tempdir().unwrap();
    let text = csv(None);
    for sql in [
        "SELECT count(*) FROM t",
        "SELECT * FROM t WHERE id = 5000",
        "SELECT note, max(day) FROM t GROUP BY note ORDER BY note",
        "DESCRIBE t",
    ] {
        assert_eq!(
            run(t.path(), &text, sql, true).unwrap(),
            run(t.path(), &text, sql, false).unwrap(),
            "{sql}"
        );
    }
}

#[test]
fn a_statement_the_table_was_not_read_for_is_refused_and_not_answered_with_nulls() {
    let t = tempfile::tempdir().unwrap();
    let p = t.path().join("t.csv");
    std::fs::write(&p, csv(None)).unwrap();
    let e = Engine::builder()
        .csv(&p, "t")
        .budget(budget())
        .csv_statement("SELECT count(*) FROM t")
        .open()
        .unwrap();
    assert!(e.sql("SELECT count(*) FROM t").is_ok());
    // Refused in planning (a sum of nulls of no type) or at the scan; never answered.
    for sql in [
        "SELECT sum(qty) FROM t",
        "SELECT count(*) FROM t WHERE qty > 5",
        "SELECT qty FROM t",
    ] {
        let err = e.sql(sql).unwrap_err().to_string();
        assert!(
            err.contains("was not read") || err.contains("Null"),
            "{sql}: {err}"
        );
    }
}
