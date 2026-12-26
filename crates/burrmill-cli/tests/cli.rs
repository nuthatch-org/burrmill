//! The binary as a user runs it: tables named from paths, each output format, strict decimals,
//! receipts made and verified, and what it refuses.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

fn write(path: &Path, first: i64, rows: i64) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Utf8, true),
    ]));
    let b = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(first..first + rows)),
            Arc::new(StringArray::from_iter(
                (first..first + rows).map(|i| (i % 4 != 0).then(|| format!("k{}", i % 3))),
            )),
        ],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&b).unwrap();
    w.close().unwrap();
}

fn data() -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    write(&t.path().join("data/trades.parquet"), 0, 10);
    write(&t.path().join("data/quotes/part-0.parquet"), 0, 5);
    write(&t.path().join("data/quotes/part-1.parquet"), 5, 5);
    write(&t.path().join("lake/day=2024-01-01/a.parquet"), 0, 3);
    write(&t.path().join("lake/day=2024-01-02/a.parquet"), 3, 4);
    t
}

fn burrmill(args: &[&str]) -> (i32, String, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_burrmill"))
        .args(args)
        .output()
        .unwrap();
    (
        o.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

#[test]
fn a_directory_names_its_tables() {
    let t = data();
    let d = t.path().join("data");
    let lake = t.path().join("lake");
    let (code, out, err) = burrmill(&[
        "q",
        "SELECT (SELECT COUNT(*) FROM trades) AS a, (SELECT COUNT(*) FROM quotes) AS b, \
         (SELECT COUNT(*) FROM lake WHERE day = DATE '2024-01-02') AS c, \
         (SELECT COUNT(*) FROM named) AS d",
        d.to_str().unwrap(),
        lake.to_str().unwrap(),
        &format!("named={}", d.join("trades.parquet").display()),
    ]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "a,b,c,d\n10,10,4,10\n");
}

#[test]
fn every_format_writes_what_it_reads() {
    let t = data();
    let d = t.path().join("data");
    let sql = "SELECT id, k FROM trades ORDER BY id LIMIT 3";
    let (_, json, _) = burrmill(&["q", sql, d.to_str().unwrap(), "--format", "json"]);
    assert_eq!(
        json,
        "[{\"id\":0,\"k\":null},{\"id\":1,\"k\":\"k1\"},{\"id\":2,\"k\":\"k2\"}]\n"
    );
    for (format, read) in [("parquet", true), ("arrow", false)] {
        let out = t.path().join(format!("out.{format}"));
        let (code, _, err) = burrmill(&[
            "q",
            sql,
            d.to_str().unwrap(),
            "--format",
            format,
            "--out",
            out.to_str().unwrap(),
        ]);
        assert_eq!(code, 0, "{err}");
        let rows: usize = if read {
            let f = std::fs::File::open(&out).unwrap();
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)
                .unwrap()
                .build()
                .unwrap()
                .map(|b| b.unwrap().num_rows())
                .sum()
        } else {
            let f = std::fs::File::open(&out).unwrap();
            arrow::ipc::reader::StreamReader::try_new(f, None)
                .unwrap()
                .map(|b| b.unwrap().num_rows())
                .sum()
        };
        assert_eq!(rows, 3, "{format}");
    }
}

#[test]
fn a_receipt_is_made_verified_and_an_edit_refused() {
    let t = data();
    let d = t.path().join("data");
    let receipt = t.path().join("r.json");
    let sql = "SELECT k, SUM(id) AS s FROM quotes GROUP BY k";
    let (code, out, err) = burrmill(&[
        "q",
        sql,
        d.to_str().unwrap(),
        "--receipt",
        receipt.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "{err}");
    // Deterministic, so the rows come in one order.
    assert_eq!(out, "k,s\n,12\nk0,18\nk1,8\nk2,7\n");
    let (code, _, err) = burrmill(&["verify", receipt.to_str().unwrap(), d.to_str().unwrap()]);
    assert_eq!(code, 0, "{err}");
    write(&d.join("quotes/part-1.parquet"), 6, 5);
    let (code, _, err) = burrmill(&["verify", receipt.to_str().unwrap(), d.to_str().unwrap()]);
    assert_eq!(code, 1);
    assert!(err.contains("receipt does not verify"), "{err}");
}

#[test]
fn strict_decimals_and_bad_arguments_are_refused() {
    let t = data();
    let d = t.path().join("data");
    let (code, _, err) = burrmill(&["q", "SELECT 1 / 2", d.to_str().unwrap(), "--strict"]);
    assert_eq!(code, 1);
    assert!(err.contains("div("), "{err}");
    let (code, out, _) = burrmill(&["q", "SELECT 1 / 2 AS h", d.to_str().unwrap()]);
    assert_eq!((code, out.as_str()), (0, "h\n0.5\n"));
    assert_eq!(
        burrmill(&["q", "SELECT 1", d.to_str().unwrap(), "--format", "xml"]).0,
        2
    );
    let (code, _, err) = burrmill(&[
        "q",
        "SELECT * FROM read_parquet('/etc/passwd')",
        d.to_str().unwrap(),
    ]);
    assert_eq!(code, 1, "{err}");
}

fn text(dir: &Path, name: &str, body: &str) -> String {
    let p = dir.join(name);
    std::fs::write(&p, body).unwrap();
    p.to_str().unwrap().to_string()
}

#[test]
fn csv_json_and_ndjson_files_are_tables() {
    let t = tempfile::tempdir().unwrap();
    let csv = text(t.path(), "Trades.CSV", "id,amount\n1,1.50\n2,2.25\n");
    let json = text(
        t.path(),
        "who.json",
        r#"[{"id": 1, "who": "a"}, {"id": 2, "who": "b"}]"#,
    );
    let ndjson = text(
        t.path(),
        "events.ndjson",
        "{\"id\": 2, \"n\": 3}\n{\"id\": 2, \"n\": 4}\n",
    );
    let jsonl = text(t.path(), "more.jsonl", "{\"id\": 1}\n");
    let sql = "SELECT w.who, SUM(t.amount) AS amount, (SELECT SUM(n) FROM events) AS n, \
               (SELECT COUNT(*) FROM more) AS m, (SELECT COUNT(*) FROM named) AS c \
               FROM Trades t JOIN who w ON t.id = w.id GROUP BY w.who ORDER BY w.who";
    let named = format!("named={csv}");
    let (code, out, err) = burrmill(&["q", sql, &csv, &json, &ndjson, &jsonl, &named]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "who,amount,n,m,c\na,1.50,7,1,2\nb,2.25,7,1,2\n");
    let (code, out, err) = burrmill(&["q", "SELECT n FROM events ORDER BY n", &ndjson]);
    assert_eq!((code, out.as_str()), (0, "n\n3\n4\n"), "{err}");
}

#[test]
fn a_csv_receipt_verifies_and_an_edit_to_the_file_is_refused() {
    let t = tempfile::tempdir().unwrap();
    let body = "k,v\na,1\nb,2\na,3\n";
    let csv = text(t.path(), "kv.csv", body);
    let receipt = t.path().join("r.json");
    let (code, out, err) = burrmill(&[
        "q",
        "SELECT k, SUM(v) AS s FROM kv GROUP BY k",
        &csv,
        "--receipt",
        receipt.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "k,s\na,4\nb,2\n");
    let r = std::fs::read_to_string(&receipt).unwrap();
    // Named by its bytes, as a Parquet file is: `csv:<sha256>:<bytes>`.
    let input = r
        .split("\"inputs\":[\"")
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap();
    let parts: Vec<&str> = input.split(':').collect();
    assert_eq!(parts[0], "csv", "{r}");
    assert_eq!(parts[1].len(), 64, "{r}");
    assert_eq!(parts[2], body.len().to_string(), "{r}");
    let (code, _, err) = burrmill(&["verify", receipt.to_str().unwrap(), &csv]);
    assert_eq!(code, 0, "{err}");
    text(t.path(), "kv.csv", &body.replace("b,2", "b,5"));
    let (code, _, err) = burrmill(&["verify", receipt.to_str().unwrap(), &csv]);
    assert_eq!(code, 1);
    assert!(err.contains("receipt does not verify"), "{err}");
}

#[test]
fn a_malformed_or_oversized_file_is_refused_with_where() {
    let t = tempfile::tempdir().unwrap();
    let csv = text(t.path(), "bad.csv", "a,b,c\n1,2,3\n4,5\n6,7,8\n");
    let (code, _, err) = burrmill(&["q", "SELECT * FROM bad", &csv]);
    assert_eq!(code, 1);
    assert!(
        err.contains(
            "bad.csv: refused at row 2, column 3 (c): 2 fields where the other rows have 3"
        ),
        "{err}"
    );
    let ndjson = text(
        t.path(),
        "bad.ndjson",
        "{\"a\": 1}\n{\"a\": 2}\n{\"a\": nope}\n",
    );
    let (code, _, err) = burrmill(&["q", "SELECT * FROM bad", &ndjson]);
    assert_eq!(code, 1);
    assert!(
        err.contains("bad.ndjson: not a readable json file: line 3, column 8"),
        "{err}"
    );
    let ok = text(t.path(), "ok.csv", "a,b\n1,2\n3,4\n");
    let (code, _, err) = burrmill(&["q", "SELECT * FROM ok", &ok, "--memory", "40"]);
    assert_eq!(code, 1);
    assert!(
        err.contains("limit exceeded") && err.contains("ok.csv"),
        "{err}"
    );
}

/// `burrmill PATH... < script`, as CI drives it: no prompt, every dot-command, a statement over
/// lines, an error the session survives, and each `.mode`'s bytes.
#[test]
fn a_scripted_session_runs_its_statements_and_commands() {
    use std::io::Write as _;
    let t = tempfile::tempdir().unwrap();
    let csv = text(t.path(), "t.csv", "id,k\n1,a\n2,\n3,c\n");
    let json = text(t.path(), "j.ndjson", "{\"x\": 1.5}\n");
    text(
        t.path(),
        "more.sql",
        "SELECT 41 + 1\n  AS n;\n.mode table\n",
    );
    let script = "\
.help
.tables
.schema t
.schema nope
-- a comment, then a statement over two lines
SELECT id,
       k FROM t ORDER BY id;
.mode csv
SELECT * FROM t ORDER BY id; SELECT ';' AS semi;
.mode json
SELECT * FROM t ORDER BY id;
SELECT nope FROM t;
.mode xml
.timer on
SELECT x FROM j;
.timer off
.read more.sql
.schema
.frobnicate
.quit
SELECT 'never' AS z;
";
    let mut child = Command::new(env!("CARGO_BIN_EXE_burrmill"))
        .args([&csv, &json])
        .current_dir(t.path())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let o = child.wait_with_output().unwrap();
    let (out, err) = (
        String::from_utf8(o.stdout).unwrap(),
        String::from_utf8(o.stderr).unwrap(),
    );
    let help = out.split_once("line at the prompt.\n").map(|(h, _)| h);
    assert!(
        help.is_some_and(
            |h| [".tables", ".schema", ".timer", ".mode", ".read", ".quit"]
                .iter()
                .all(|c| h.contains(c))
        ),
        "{out}"
    );
    let rest = &out[help.unwrap().len() + "line at the prompt.\n".len()..];
    assert_eq!(
        rest,
        "\
+------------+
| table_name |
+------------+
| j          |
| t          |
+------------+
(2 rows)
+-------------+-----------+-------------+
| column_name | data_type | is_nullable |
+-------------+-----------+-------------+
| id          | BIGINT    | YES         |
| k           | VARCHAR   | YES         |
+-------------+-----------+-------------+
(2 rows)
+----+------+
| id | k    |
+----+------+
| 1  | a    |
| 2  | NULL |
| 3  | c    |
+----+------+
(3 rows)
id,k
1,a
2,
3,c
semi
;
[{\"id\":1,\"k\":\"a\"},{\"id\":2,\"k\":null},{\"id\":3,\"k\":\"c\"}]
[{\"x\":1.5}]
[{\"n\":42}]
+------------+-------------+--------------+-------------+
| table_name | column_name | data_type    | is_nullable |
+------------+-------------+--------------+-------------+
| j          | x           | DECIMAL(2,1) | YES         |
| t          | id          | BIGINT       | YES         |
| t          | k           | VARCHAR      | YES         |
+------------+-------------+--------------+-------------+
(3 rows)
"
    );
    let lines: Vec<&str> = err.lines().collect();
    assert_eq!(lines[0], "error: no table nope", "{err}");
    assert!(lines[1].starts_with("error: plan error: "), "{err}");
    assert!(
        err.contains("error: .mode table, .mode csv or .mode json\n"),
        "{err}"
    );
    assert!(err.contains("\ntime: "), "{err}");
    assert_eq!(err.matches("time: ").count(), 1, "{err}");
    assert!(
        err.ends_with("error: no command .frobnicate; .help lists them\n"),
        "{err}"
    );
    // An error does not end the session, but a script that had one says so.
    assert_eq!(o.status.code(), Some(1));
    let (code, out, err) = burrmill_in(&[&csv], "SELECT COUNT(*) AS n FROM t");
    assert_eq!(
        (code, out.as_str()),
        (0, "+---+\n| n |\n+---+\n| 3 |\n+---+\n(1 row)\n"),
        "{err}"
    );
    let (code, out, _) = burrmill_in(&[], ".mode csv\nSELECT 1 AS a;\n");
    assert_eq!((code, out.as_str()), (0, "a\n1\n"));
}

fn burrmill_in(args: &[&str], stdin: &str) -> (i32, String, String) {
    use std::io::Write as _;
    let mut child = Command::new(env!("CARGO_BIN_EXE_burrmill"))
        .args(args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let o = child.wait_with_output().unwrap();
    (
        o.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

/// Ctrl-C, as the signal: the statement running is cancelled within the engine's bound, and the
/// session goes on to the next.
#[cfg(unix)]
#[test]
fn ctrl_c_cancels_the_statement_running_and_not_the_session() {
    use std::io::{BufRead as _, Write as _};
    use std::time::{Duration, Instant};
    // The engine's join bound is 100 ms in release (#344); an unoptimised build on a loaded runner
    // misses it by tens, as crates/burrmill/tests/df_host.rs allows. The rest is margin.
    let bound = Duration::from_millis(if cfg!(debug_assertions) { 1000 } else { 250 });
    let t = tempfile::tempdir().unwrap();
    let body: String = std::iter::once("id\n".to_string())
        .chain((0..60_000).map(|i| format!("{i}\n")))
        .collect();
    let csv = text(t.path(), "big.csv", &body);
    let mut seen = Vec::new();
    // A shared runner can stall one attempt; a cancel that is not seen is late on every one.
    for _ in 0..3 {
        let mut child = Command::new(env!("CARGO_BIN_EXE_burrmill"))
            .args([&csv])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(
                b".mode csv\nSELECT 'go' AS x;\nSELECT sum(a.id * b.id) AS s FROM big a, big b;\n\
                  SELECT 'after' AS y;\n",
            )
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let cancelled = std::thread::spawn(move || {
            let mut line = String::new();
            std::io::BufReader::new(stderr)
                .read_line(&mut line)
                .unwrap();
            (Instant::now(), line)
        });
        let mut stdout = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut out = String::new();
        while !out.contains("go\n") {
            assert!(stdout.read_line(&mut out).unwrap() > 0, "{out}");
        }
        // Into the join, which runs for many seconds.
        std::thread::sleep(Duration::from_millis(300));
        let sent = Instant::now();
        let kill = Command::new("kill")
            .args(["-INT", &child.id().to_string()])
            .status()
            .unwrap();
        assert!(kill.success());
        let (back, line) = cancelled.join().unwrap();
        assert_eq!(line, "cancelled\n");
        std::io::Read::read_to_string(&mut stdout, &mut out).unwrap();
        let status = child.wait().unwrap();
        assert_eq!(out, "x\ngo\ny\nafter\n");
        assert_eq!(status.code(), Some(1));
        eprintln!("back {:?} after the signal", back - sent);
        seen.push(back - sent);
        if back - sent < bound {
            break;
        }
    }
    assert!(seen.iter().any(|l| *l < bound), "late by {seen:?}");
}

fn csv(path: &Path, rows: &[&str]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, format!("id,v\n{}\n", rows.join("\n"))).unwrap();
}

#[test]
fn a_glob_is_one_table_named_for_its_stem() {
    let t = tempfile::tempdir().unwrap();
    write(&t.path().join("people1.parquet"), 0, 3);
    write(&t.path().join("people2.parquet"), 3, 4);
    write(&t.path().join("people3.parquet"), 7, 5);
    write(&t.path().join("other.parquet"), 0, 100);
    let pattern = t.path().join("people*.parquet");
    let (code, out, err) = burrmill(&[
        "q",
        "SELECT COUNT(*), SUM(id) FROM people",
        pattern.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "count_star(),sum(id)\n12,66\n");
}

#[test]
fn a_named_glob_unions_csv_files() {
    let t = tempfile::tempdir().unwrap();
    csv(&t.path().join("data/a.csv"), &["1,x", "2,y"]);
    csv(&t.path().join("data/b.csv"), &["3,z"]);
    let arg = format!("x={}", t.path().join("data/*.csv").display());
    let (code, out, err) = burrmill(&["q", "SELECT COUNT(*) AS n FROM x", &arg]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "n\n3\n");
}

#[test]
fn a_glob_that_matches_nothing_is_refused() {
    let t = tempfile::tempdir().unwrap();
    let pattern = t.path().join("none*.parquet");
    let (code, _, err) = burrmill(&["q", "SELECT 1", pattern.to_str().unwrap()]);
    assert_ne!(code, 0);
    assert!(err.contains("none*.parquet matches no files"), "{err}");
}

#[test]
fn a_glob_of_mixed_formats_is_refused() {
    let t = tempfile::tempdir().unwrap();
    write(&t.path().join("m1.parquet"), 0, 1);
    csv(&t.path().join("m2.csv"), &["1,x"]);
    let pattern = t.path().join("m*");
    let (code, _, err) = burrmill(&["q", "SELECT 1", pattern.to_str().unwrap()]);
    assert_ne!(code, 0);
    assert!(
        err.contains("m* matches files of more than one format"),
        "{err}"
    );
}

#[test]
fn version_prints_the_engine_string_a_receipt_carries() {
    let t = data();
    let d = t.path().join("data");
    let receipt = t.path().join("r.json");
    let (code, _, err) = burrmill(&[
        "q",
        "SELECT 1",
        d.to_str().unwrap(),
        "--receipt",
        receipt.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "{err}");
    let text = std::fs::read_to_string(&receipt).unwrap();
    let rest = text.split("\"engine\":\"").nth(1).expect(&text);
    let engine = rest.split('"').next().unwrap();
    assert!(engine.starts_with("burrmill "), "{engine}");
    for flag in ["--version", "-V"] {
        let (code, out, err) = burrmill(&[flag]);
        assert_eq!((code, err.as_str()), (0, ""));
        assert_eq!(out, format!("{engine}\n"));
    }
}

#[test]
fn help_goes_to_stdout_and_a_usage_error_to_stderr() {
    for args in [&["--help"][..], &["-h"], &["q", "--help"]] {
        let (code, out, err) = burrmill(args);
        assert_eq!(code, 0, "{args:?}");
        assert!(out.starts_with("usage:"), "{args:?}: {out}");
        assert_eq!(err, "");
    }
    let (code, out, err) = burrmill(&["q"]);
    assert_eq!(code, 2);
    assert_eq!(out, "");
    assert!(err.contains("usage:"));
}

#[test]
fn json_on_stdout_ends_with_a_newline_and_a_file_does_not() {
    let t = data();
    let d = t.path().join("data");
    let sql = "SELECT id FROM trades ORDER BY id LIMIT 2";
    let (_, out, _) = burrmill(&["q", sql, d.to_str().unwrap(), "--format", "json"]);
    assert_eq!(out, "[{\"id\":0},{\"id\":1}]\n");
    let file = t.path().join("o.json");
    let args = [
        "q",
        sql,
        d.to_str().unwrap(),
        "--format",
        "json",
        "--out",
        file.to_str().unwrap(),
    ];
    assert_eq!(burrmill(&args).0, 0);
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "[{\"id\":0},{\"id\":1}]"
    );
}

#[test]
fn an_all_text_csv_has_a_header_unless_said_not_to() {
    let t = tempfile::tempdir().unwrap();
    let csv = text(t.path(), "people.csv", "name,city\nann,sofia\nbob,varna\n");
    let (code, out, err) = burrmill(&["q", "SELECT name FROM people", &csv]);
    assert_eq!((code, out.as_str()), (0, "name\nann\nbob\n"), "{err}");
    let (code, out, _) = burrmill(&["q", "SELECT * FROM people", &csv, "--no-header"]);
    assert_eq!(code, 0);
    assert_eq!(out, "column_1,column_2\nname,city\nann,sofia\nbob,varna\n");

    let spaced = text(t.path(), "spaced.csv", "full name,city\nann,sofia\n");
    let (code, out, _) = burrmill(&["q", "SELECT * FROM spaced", &spaced]);
    assert_eq!(
        (code, out.as_str()),
        (0, "column_1,column_2\nfull name,city\nann,sofia\n")
    );
    let (code, out, _) = burrmill(&["q", "SELECT * FROM spaced", &spaced, "--header"]);
    assert_eq!((code, out.as_str()), (0, "full name,city\nann,sofia\n"));
}

#[test]
fn a_bad_cell_in_a_short_csv_and_a_long_row_are_refused_at_their_row() {
    let t = tempfile::tempdir().unwrap();
    let bad = text(
        t.path(),
        "badtype.csv",
        "who,amount\nann,10\nbob,5\ncy,3\ndee,x\n",
    );
    let (code, _, err) = burrmill(&["q", "SELECT * FROM badtype", &bad]);
    assert_eq!(code, 1);
    assert!(
        err.contains("refused at row 4, column 2 (amount): not a INTEGER"),
        "{err}"
    );
    let mut long = String::from("who,amount\n");
    for i in 1..=100 {
        long.push_str(&if i == 50 {
            format!("p{i},{i},extra\n")
        } else {
            format!("p{i},{i}\n")
        });
    }
    let long = text(t.path(), "long100.csv", &long);
    let (code, _, err) = burrmill(&["q", "SELECT COUNT(*) FROM long100", &long]);
    assert_eq!(code, 1);
    assert!(
        err.contains("long100.csv: refused at row 50, column 3 (column_3): 3 fields where the other rows have 2")
            && !err.contains("more"),
        "{err}"
    );
}

#[test]
fn refusals_say_what_to_do_instead() {
    let t = tempfile::tempdir().unwrap();
    let csv = text(t.path(), "big.csv", "a\n9223372036854775807\n1\n");
    let (code, _, err) = burrmill(&["q", "SELECT a + 1 FROM big", &csv]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("overflow, refused"), "{err}");
    assert!(err.contains("HUGEINT"), "{err}");

    let (code, _, err) = burrmill(&["q", "SELECT [1, 2] AS l FROM big", &csv, "--format", "csv"]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("--format json, parquet or arrow"), "{err}");
}

#[test]
fn a_parquet_path_without_a_directory_part_opens() {
    let t = tempfile::tempdir().unwrap();
    write(&t.path().join("o.parquet"), 0, 3);
    write(&t.path().join("sub/o.parquet"), 0, 3);
    let absolute = format!("o={}", t.path().join("o.parquet").display());
    let answer = |table: &str| {
        let o = Command::new(env!("CARGO_BIN_EXE_burrmill"))
            .current_dir(t.path())
            .args(["q", "SELECT * FROM o ORDER BY 1", table])
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "{table}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8(o.stdout).unwrap()
    };
    let expected = answer(&absolute);
    assert_eq!(expected.lines().count(), 4, "{expected}");
    for table in [
        "o=o.parquet",
        "o.parquet",
        "o=./o.parquet",
        "o=sub/o.parquet",
        // A glob's matches have no directory part either.
        "o=o*.parquet",
        "o*.parquet",
    ] {
        assert_eq!(answer(table), expected, "{table}");
    }
}

/// How the test server treats a Range GET.
#[derive(Clone, Copy, PartialEq)]
enum Ranges {
    Served,
    Ignored,
    /// The first GET after each HEAD is answered 200, as Cloudflare does for a large file.
    IgnoredAfterHead,
    /// 206 promising the whole range, closed after half of it.
    CutOff,
    /// A complete 206 of half the range, with a Content-Range that says so.
    Short,
}

/// A server on 127.0.0.1 for one file: HEAD, and GET treating Range as `Ranges` says. It counts
/// HEADs, GETs, GETs answered with the whole file, and the body bytes of its 206 answers.
struct Server {
    url: String,
    heads: Arc<std::sync::atomic::AtomicU64>,
    gets: Arc<std::sync::atomic::AtomicU64>,
    sent: Arc<std::sync::atomic::AtomicU64>,
    whole: Arc<std::sync::atomic::AtomicU64>,
}

fn serve(file: &Path, ranges: Ranges, length: bool) -> Server {
    use std::io::{BufRead, BufReader, Write};
    use std::sync::atomic::Ordering::SeqCst;
    let body = Arc::new(std::fs::read(file).unwrap());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let whole = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let heads = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let gets = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let after_head = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (s2, w2) = (sent.clone(), whole.clone());
    let (h2, g2) = (heads.clone(), gets.clone());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let (body, sent, whole) = (body.clone(), s2.clone(), w2.clone());
            let (heads, gets, after_head) = (h2.clone(), g2.clone(), after_head.clone());
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut out = stream;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let method = line.split(' ').next().unwrap().to_string();
                    let mut range = None;
                    loop {
                        let mut h = String::new();
                        reader.read_line(&mut h).unwrap();
                        if h.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = h.to_ascii_lowercase().strip_prefix("range: bytes=") {
                            let (a, b) = v.trim().split_once('-').unwrap();
                            range =
                                Some((a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()));
                        }
                    }
                    let n = body.len();
                    let len_header = |l: usize| {
                        if length {
                            format!("Content-Length: {l}\r\n")
                        } else {
                            String::new()
                        }
                    };
                    let ignore = match method.as_str() {
                        "HEAD" => {
                            heads.fetch_add(1, SeqCst);
                            after_head.store(true, SeqCst);
                            false
                        }
                        _ => {
                            gets.fetch_add(1, SeqCst);
                            let first = after_head.swap(false, SeqCst);
                            ranges == Ranges::Ignored
                                || (ranges == Ranges::IgnoredAfterHead && first)
                        }
                    };
                    let mut close = false;
                    let (head, payload): (String, &[u8]) = match (method.as_str(), range) {
                        ("HEAD", _) => (
                            format!(
                                "HTTP/1.1 200 OK\r\n{}Accept-Ranges: bytes\r\n\r\n",
                                len_header(n)
                            ),
                            &[],
                        ),
                        ("GET", Some((a, b))) if !ignore => {
                            let mut b = b.min(n - 1);
                            if ranges == Ranges::Short {
                                b = a + (b - a) / 2;
                            }
                            let mut part = &body[a..=b];
                            let promised = part.len();
                            if ranges == Ranges::CutOff {
                                part = &part[..promised / 2];
                                close = true;
                            }
                            sent.fetch_add(part.len() as u64, SeqCst);
                            (
                                format!(
                                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {a}-{b}/{n}\r\n\r\n",
                                    promised
                                ),
                                part,
                            )
                        }
                        _ => {
                            whole.fetch_add(1, SeqCst);
                            (
                                format!("HTTP/1.1 200 OK\r\nContent-Length: {n}\r\n\r\n"),
                                &body[..],
                            )
                        }
                    };
                    if out.write_all(head.as_bytes()).is_err()
                        || out.write_all(payload).is_err()
                        || close
                    {
                        return;
                    }
                }
            });
        }
    });
    Server {
        url: format!("http://127.0.0.1:{port}/lake/trades.parquet"),
        heads,
        gets,
        sent,
        whole,
    }
}

#[test]
fn a_url_answers_as_the_same_file_read_locally() {
    use std::sync::atomic::Ordering::SeqCst;
    let t = tempfile::tempdir().unwrap();
    let f = t.path().join("trades.parquet");
    write(&f, 0, 200_000);
    let size = std::fs::metadata(&f).unwrap().len();
    let server = serve(&f, Ranges::Served, true);
    for sql in [
        "SELECT COUNT(*) AS n FROM trades",
        "SELECT SUM(id) AS s, COUNT(*) AS n FROM trades WHERE id BETWEEN 1000 AND 1999",
        "SELECT id FROM trades WHERE id > 199990 ORDER BY id",
    ] {
        let local = burrmill(&["q", sql, f.to_str().unwrap()]);
        assert_eq!(local.0, 0, "{}", local.2);
        let remote = burrmill(&["q", sql, &server.url]);
        assert_eq!(remote.0, 0, "{}", remote.2);
        assert_eq!(remote.1, local.1, "{sql}");
    }
    let named = burrmill(&["q", "SELECT COUNT(*) FROM t", &format!("t={}", server.url)]);
    assert_eq!(named.0, 0, "{}", named.2);
    assert_eq!(
        server.whole.load(SeqCst),
        0,
        "a read without a Range header"
    );
    // Three sessions with one column each: nowhere near the file three times over.
    assert!(
        server.sent.load(SeqCst) < size * 3,
        "{} of {size}",
        server.sent.load(SeqCst)
    );
}

#[test]
fn a_server_without_ranges_is_refused_naming_the_url() {
    let t = tempfile::tempdir().unwrap();
    let f = t.path().join("trades.parquet");
    write(&f, 0, 10);
    let server = serve(&f, Ranges::Ignored, true);
    let (code, _, err) = burrmill(&["q", "SELECT COUNT(*) FROM trades", &server.url]);
    assert_ne!(code, 0);
    assert!(err.contains(&server.url) && err.contains("206"), "{err}");
    // Asked twice, then refused.
    assert_eq!(server.gets.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn a_range_ignored_once_after_head_is_asked_again() {
    use std::sync::atomic::Ordering::SeqCst;
    let t = tempfile::tempdir().unwrap();
    let f = t.path().join("trades.parquet");
    write(&f, 0, 200_000);
    let sql = "SELECT SUM(id) AS s FROM trades";
    let local = burrmill(&["q", sql, f.to_str().unwrap()]);
    let [plain, ignoring] = [Ranges::Served, Ranges::IgnoredAfterHead].map(|mode| {
        let server = serve(&f, mode, true);
        let remote = burrmill(&["q", sql, &server.url]);
        assert_eq!(remote.0, 0, "{}", remote.2);
        assert_eq!(remote.1, local.1);
        let count = [&server.heads, &server.gets, &server.whole, &server.sent];
        count.map(|c| c.load(SeqCst))
    });
    let [heads, gets, whole, sent] = plain;
    println!("HEAD {heads}, GET {gets}, 206 body bytes {sent}");
    assert_eq!((heads, whole), (1, 0));
    // One more GET, answered with the whole file; the same ranges are read.
    assert_eq!(ignoring, [1, gets + 1, 1, sent]);
}

#[test]
fn a_truncated_206_is_refused_naming_the_url() {
    let t = tempfile::tempdir().unwrap();
    let f = t.path().join("trades.parquet");
    write(&f, 0, 10);
    for (mode, says) in [
        (Ranges::CutOff, "response body"),
        (Ranges::Short, "for other bytes"),
    ] {
        let server = serve(&f, mode, true);
        let (code, _, err) = burrmill(&["q", "SELECT COUNT(*) FROM trades", &server.url]);
        assert_ne!(code, 0);
        assert!(err.contains(&server.url) && err.contains(says), "{err}");
        assert_eq!(server.gets.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}

#[test]
fn a_server_without_content_length_is_refused_naming_the_url() {
    let t = tempfile::tempdir().unwrap();
    let f = t.path().join("trades.parquet");
    write(&f, 0, 10);
    let server = serve(&f, Ranges::Served, false);
    let (code, _, err) = burrmill(&["q", "SELECT COUNT(*) FROM trades", &server.url]);
    assert_ne!(code, 0);
    assert!(
        err.contains(&server.url) && err.contains("Content-Length"),
        "{err}"
    );
}

const FORMATS: [&str; 4] = ["csv", "json", "parquet", "arrow"];

/// Every name in `dir`, to show no temporary file is left beside an output.
#[cfg(unix)]
fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A table `t` of enough rows that no format fits them in the file size limit below.
#[cfg(unix)]
fn wide_table(dir: &Path) -> String {
    let p = dir.join("t.parquet");
    write(&p, 0, 5000);
    format!("t={}", p.display())
}

/// The binary with a file size limit, so that writing the answer fails part way, in any format.
#[cfg(unix)]
fn burrmill_out_of_space(args: &[&str]) -> (i32, String) {
    let o = Command::new("sh")
        .args(["-c", "trap '' XFSZ; ulimit -f 1; exec \"$0\" \"$@\""])
        .arg(env!("CARGO_BIN_EXE_burrmill"))
        .args(args)
        .output()
        .unwrap();
    (
        o.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

#[cfg(unix)]
#[test]
fn a_failed_write_leaves_an_existing_file_as_it_was() {
    let t = tempfile::tempdir().unwrap();
    let table = wide_table(t.path());
    let dir = t.path().join("out");
    std::fs::create_dir(&dir).unwrap();
    let out = dir.join("old");
    for format in FORMATS {
        std::fs::write(&out, "keep me\n").unwrap();
        let (code, err) = burrmill_out_of_space(&[
            "q",
            "SELECT * FROM t",
            &table,
            "--format",
            format,
            "--out",
            out.to_str().unwrap(),
        ]);
        assert_eq!(code, 1, "{format}: {err}");
        assert_eq!(std::fs::read(&out).unwrap(), b"keep me\n", "{format}");
        assert_eq!(names(&dir), ["old"], "{format}");
    }
    // The refusal first reported: CSV cannot hold a list.
    let (code, _, err) = burrmill(&[
        "q",
        "SELECT [1, 2] AS l FROM t",
        &table,
        "--out",
        out.to_str().unwrap(),
    ]);
    assert_eq!(code, 1);
    assert!(err.contains("Nested type"), "{err}");
    assert_eq!(std::fs::read(&out).unwrap(), b"keep me\n");
    assert_eq!(names(&dir), ["old"]);
}

#[cfg(unix)]
#[test]
fn a_failed_write_to_a_new_name_leaves_nothing() {
    let t = tempfile::tempdir().unwrap();
    let table = wide_table(t.path());
    let dir = t.path().join("out");
    std::fs::create_dir(&dir).unwrap();
    for format in FORMATS {
        let out = dir.join("new");
        let (code, err) = burrmill_out_of_space(&[
            "q",
            "SELECT * FROM t",
            &table,
            "--format",
            format,
            "--out",
            out.to_str().unwrap(),
        ]);
        assert_eq!(code, 1, "{format}: {err}");
        assert_eq!(names(&dir), [""; 0], "{format}");
    }
}

#[test]
fn an_output_that_is_also_an_input_is_read_then_replaced() {
    let t = tempfile::tempdir().unwrap();
    for format in FORMATS {
        let file = t.path().join("t.csv");
        std::fs::write(&file, "a\n1\n2\n").unwrap();
        let table = format!("t={}", file.display());
        let path = file.to_str().unwrap();
        let sql = "SELECT a + 1 AS a FROM t ORDER BY a";
        let fresh = t.path().join("fresh");
        for out in [fresh.to_str().unwrap(), path] {
            let (code, _, err) = burrmill(&["q", sql, &table, "--format", format, "--out", out]);
            assert_eq!(code, 0, "{format}: {err}");
        }
        assert_eq!(
            std::fs::read(&file).unwrap(),
            std::fs::read(&fresh).unwrap(),
            "{format}"
        );
        // And a refused write leaves the input whole.
        std::fs::write(&file, "a\n1\n2\n").unwrap();
        let (code, _, _) = burrmill(&["q", "SELECT [a] FROM t", &table, "--out", path]);
        assert_eq!(code, 1);
        assert_eq!(std::fs::read(&file).unwrap(), b"a\n1\n2\n");
    }
}

#[cfg(unix)]
#[test]
fn an_output_keeps_its_permissions_and_its_symlink() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let t = tempfile::tempdir().unwrap();
    let table = wide_table(t.path());
    let real = t.path().join("real");
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o7777;
    let run = |out: &Path| {
        burrmill(&[
            "q",
            "SELECT 1 AS a FROM t LIMIT 1",
            &table,
            "--out",
            out.to_str().unwrap(),
        ])
    };

    // A link to a link, relative, to a file not yet made.
    symlink("real", t.path().join("near")).unwrap();
    symlink("near", t.path().join("far")).unwrap();
    for _ in 0..2 {
        let (code, _, err) = run(&t.path().join("far"));
        assert_eq!(code, 0, "{err}");
        assert_eq!(std::fs::read(&real).unwrap(), b"a\n1\n");
        for link in ["near", "far"] {
            assert!(t.path().join(link).is_symlink(), "{link}");
        }
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o640)).unwrap();
    }
    assert_eq!(mode(&real), 0o640);

    // A new file gets what any new file gets.
    let plain = t.path().join("plain");
    std::fs::File::create(&plain).unwrap();
    let new = t.path().join("new");
    assert_eq!(run(&new).0, 0);
    assert_eq!(mode(&new), mode(&plain));

    // A read-only file is still refused, though its directory would allow a rename.
    std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o440)).unwrap();
    std::fs::write(&plain, "").unwrap();
    if std::fs::OpenOptions::new().write(true).open(&real).is_err() {
        let (code, _, err) = run(&real);
        assert_eq!(code, 1, "{err}");
        assert_eq!(mode(&real), 0o440);
    }
}

#[cfg(unix)]
#[test]
fn a_stream_as_the_output_is_written_in_place() {
    let t = tempfile::tempdir().unwrap();
    let table = wide_table(t.path());
    let sql = "SELECT 1 AS a FROM t LIMIT 1";

    for stream in ["/dev/stdout", "/dev/fd/1"] {
        let (code, out, err) = burrmill(&["q", sql, &table, "--out", stream]);
        assert_eq!(code, 0, "{stream}: {err}");
        assert_eq!(out, "a\n1\n", "{stream}");
    }
    assert_eq!(burrmill(&["q", sql, &table, "--out", "/dev/null"]).0, 0);

    // Standard output sent to a file stays that file, not a new one renamed over it.
    let file = t.path().join("redirected");
    let held = std::fs::File::create(&file).unwrap();
    let inode = std::os::unix::fs::MetadataExt::ino(&held.metadata().unwrap());
    let status = Command::new(env!("CARGO_BIN_EXE_burrmill"))
        .args(["q", sql, &table, "--out", "/dev/stdout"])
        .stdout(held)
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(std::fs::read(&file).unwrap(), b"a\n1\n");
    let after = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&file).unwrap());
    assert_eq!(after, inode);

    let fifo = t.path().join("fifo");
    assert!(
        Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let reader = {
        let fifo = fifo.clone();
        std::thread::spawn(move || std::fs::read(fifo).unwrap())
    };
    let (code, _, err) = burrmill(&["q", sql, &table, "--out", fifo.to_str().unwrap()]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(reader.join().unwrap(), b"a\n1\n");
}
