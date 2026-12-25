//! Deterministic mode (#340): one statement over the same rows answers the same Arrow IPC bytes at
//! 1, 2, 8 and 32 threads over three splits of the rows into segments. Without the mode some of
//! these statements answer in a different order, which is what makes the comparison a test.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Float64Array, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::{Budget, Engine};
use parquet::file::properties::WriterProperties;

const ROWS: i64 = 6_000;

/// The same rows cut into `segments` files of row groups of `group` rows.
fn layout(dir: &Path, segments: usize, group: usize) {
    std::fs::create_dir_all(dir).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("x", DataType::Float64, true),
    ]));
    let per = (ROWS as usize).div_ceil(segments);
    for s in 0..segments {
        let lo = (s * per) as i64;
        let hi = ((s + 1) * per).min(ROWS as usize) as i64;
        let ids: Vec<i64> = (lo..hi).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from_iter(ids.iter().map(|i| match i % 11 {
                    0 => None,
                    n => Some(format!("key-with-a-long-name-{}", n % 5)),
                }))),
                Arc::new(Int64Array::from_iter(
                    ids.iter().map(|i| (i % 13 != 0).then_some(i % 7)),
                )),
                Arc::new(Float64Array::from_iter(ids.iter().map(|i| {
                    (i % 17 != 0).then_some((*i as f64) * 0.1 + 1e15 * ((i % 3) as f64))
                }))),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group))
            .build();
        let f = std::fs::File::create(dir.join(format!("t-{s:064x}.parquet"))).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, schema.clone(), Some(props)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }
}

fn engines(root: &Path, deterministic: bool) -> Vec<(String, Engine)> {
    let mut out = Vec::new();
    for (i, (segments, group)) in [(1, 6_000), (4, 700), (13, 97)].iter().enumerate() {
        let dir = root.join(format!("layout{i}"));
        if !dir.exists() {
            layout(&dir, *segments, *group);
        }
        // Every partition count, and once more as a small statement is planned, in one.
        for (threads, small) in [(1, 0), (2, 0), (8, 0), (32, 0), (8, 4 << 20)] {
            let e = Engine::builder()
                .segments(&dir)
                .budget(Budget {
                    memory_bytes: 512 << 20,
                    threads,
                    spill: None,
                })
                .small_statement_bytes(small)
                .open()
                .unwrap();
            e.set_deterministic(deterministic);
            out.push((
                format!("{segments} segments at {threads} threads, small below {small}"),
                e,
            ));
        }
    }
    out
}

const STATEMENTS: &[&str] = &[
    "SELECT * FROM t",
    "SELECT k, COUNT(*), SUM(v), SUM(x), AVG(x), MIN(x), MAX(x) FROM t GROUP BY k",
    "SELECT v, k FROM t ORDER BY v LIMIT 50",
    "SELECT * FROM t LIMIT 30",
    "SELECT * FROM t ORDER BY v DESC LIMIT 25 OFFSET 7",
    "SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS n, id FROM t",
    "SELECT id, lag(id) OVER (ORDER BY v) AS before FROM t",
    "SELECT k, array_agg(id) AS ids FROM t WHERE id < 400 GROUP BY k",
    "SELECT k, string_agg(CAST(id AS VARCHAR), ',') AS ids FROM t WHERE id < 300 GROUP BY k",
    "SELECT k, first_value(id) AS f FROM t GROUP BY k",
    "SELECT v, SUM(x) OVER (ORDER BY v ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM t",
    "SELECT a.k, COUNT(*) FROM t a JOIN t b ON a.v = b.v AND a.id < 200 AND b.id < 200 GROUP BY a.k",
    "SELECT k FROM t UNION ALL SELECT k FROM t WHERE v = 3",
    "SELECT DISTINCT k, v FROM t",
    "SELECT * FROM (SELECT id, v FROM t LIMIT 40) s WHERE v > 2",
    "SELECT k, quantile_cont(x, 0.5) AS m, median(v) AS mv FROM t GROUP BY k",
    // NULLs inside each list, whose child values the plan leaves as it likes.
    "SELECT k, array_agg(v) AS vs FROM t WHERE id < 500 GROUP BY k",
    // -0.0 and 0.0 tie in the sort, so the LIMIT may keep either.
    "SELECT round(sign(v - 3) / 7, 0) AS z FROM t ORDER BY 1 DESC LIMIT 900",
];

const REFUSED: &[(&str, &str)] = &[
    ("SELECT stddev(x) FROM t", "stddev"),
    ("SELECT k, var_pop(x) FROM t GROUP BY k", "var_pop"),
    ("SELECT corr(x, v) FROM t", "corr"),
    ("SELECT approx_median(x) FROM t", "approx_median"),
    ("SELECT random() FROM t", "random"),
    ("SELECT now()", "now"),
    (
        "SELECT first_value(id) OVER (PARTITION BY k ORDER BY v) FROM t",
        "ROWS frame",
    ),
];

#[test]
fn every_thread_count_and_layout_answers_the_same_bytes() {
    let tmp = tempfile::tempdir().unwrap();
    let engines = engines(tmp.path(), true);
    for sql in STATEMENTS {
        let (first, want) = (&engines[0].0, engines[0].1.sql_ipc(sql).unwrap());
        for (name, e) in &engines[1..] {
            let got = e.sql_ipc(sql).unwrap();
            assert!(
                got == want,
                "{sql}: {name} answered other bytes than {first}"
            );
        }
    }
}

#[test]
fn what_cannot_be_made_deterministic_is_named_and_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("one");
    layout(&dir, 1, 1_000);
    let e = Engine::open_segments(&dir).unwrap();
    for (sql, _) in REFUSED {
        assert!(e.sql(sql).is_ok(), "{sql} answers without the mode");
    }
    e.set_deterministic(true);
    for (sql, says) in REFUSED {
        let m = e.sql(sql).unwrap_err().to_string();
        assert!(
            m.contains("deterministic mode") && m.contains(says),
            "{sql}: {m}"
        );
    }
    // Exact over floats whatever the partitioning, so answered.
    assert!(e.sql("SELECT SUM(x), AVG(x) FROM t").is_ok());
}

#[test]
fn without_the_mode_the_same_statements_do_differ() {
    let tmp = tempfile::tempdir().unwrap();
    let engines = engines(tmp.path(), false);
    let differs = STATEMENTS.iter().any(|sql| {
        let want = engines[0].1.sql_ipc(sql).unwrap();
        engines[1..]
            .iter()
            .any(|(_, e)| e.sql_ipc(sql).unwrap() != want)
    });
    assert!(differs, "the comparison would pass without the mode");
}

#[test]
fn an_answer_is_cut_into_batches_of_a_fixed_size() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("one");
    layout(&dir, 13, 97);
    let e = Engine::open_segments(&dir).unwrap();
    e.set_deterministic(true);
    let sizes: Vec<usize> = e
        .sql("SELECT * FROM t")
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .collect();
    assert_eq!(sizes, [ROWS as usize]);
    let empty = e.sql("SELECT * FROM t WHERE id < 0").unwrap();
    assert_eq!(empty.len(), 1);
    assert_eq!(empty[0].num_rows(), 0);
}

/// The determinism oracle's seed 6120: the top rows of the left join's preserved side, which
/// `NarrowJoins` computes once, are sorted per partition by `abs(abs(..))` and merged, and the
/// sanity check found the merge's order unmet and refused the statement at two threads and up.
#[test]
fn a_page_ordered_by_a_nested_abs_answers_the_same_at_every_thread_count() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ev");
    std::fs::create_dir_all(&dir).unwrap();
    let docs = [
        Some(r#"{"a": 1}"#),
        Some(r#"{"a": "7"}"#),
        Some("not json"),
        None,
    ];
    let addrs = [Some("0xa"), Some("0xb"), Some("0xc"), None];
    let n = 120u64;
    let ev = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("block_number", DataType::UInt64, false),
            Field::new("from", DataType::Utf8, true),
            Field::new("doc", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(UInt64Array::from_iter_values((0..n).map(|i| 1 + i / 3))),
            Arc::new(StringArray::from_iter(
                (0..n).map(|i| addrs[(i * 7 % 4) as usize]),
            )),
            Arc::new(StringArray::from_iter(
                (0..n).map(|i| docs[(i * 5 % 4) as usize]),
            )),
        ],
    )
    .unwrap();
    let lbl = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("addr", DataType::Utf8, true)])),
        vec![Arc::new(StringArray::from(vec!["0xa", "0xa", "0xb"]))],
    )
    .unwrap();
    for (name, b) in [("ev", ev), ("lbl", lbl)] {
        let f = std::fs::File::create(dir.join(format!("{name}-{:064x}.parquet", 1))).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, b.schema(), None).unwrap();
        w.write(&b).unwrap();
        w.close().unwrap();
    }
    let sql = "SELECT abs(abs(e.block_number)) * -0.5 AS c0, \
               upper(rpad(TRY(e.doc ->> 'a'), 1, '*')) AS c1 \
               FROM ev e LEFT JOIN lbl l ON l.addr = e.\"from\" \
               ORDER BY 1 DESC NULLS FIRST, 2 DESC NULLS LAST LIMIT 20 OFFSET 1";
    let answers: Vec<Vec<u8>> = [1, 2, 8]
        .into_iter()
        .map(|threads| {
            let e = Engine::builder()
                .segments(&dir)
                .budget(Budget {
                    memory_bytes: 512 << 20,
                    threads,
                    spill: None,
                })
                .open()
                .unwrap();
            e.set_deterministic(true);
            e.sql_ipc(sql)
                .unwrap_or_else(|err| panic!("{threads} threads: {err}"))
        })
        .collect();
    assert!(answers.iter().all(|a| *a == answers[0]));
}

/// The determinism oracle's seed 381: the first branch of a UNION ALL fills the LIMIT, so one
/// thread never reads the second, whose `CAST(ts AS DECIMAL(10, 3))` overflows; two threads read
/// both and fail. Only scheduling decided whether the cast was reached, so the statement is
/// refused at every thread count.
#[test]
fn a_limit_over_a_branch_that_can_fail_is_refused_at_every_thread_count() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ev");
    std::fs::create_dir_all(&dir).unwrap();
    let n = 120u64;
    let ev = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("block_number", DataType::UInt64, false),
            Field::new("amount", DataType::Int64, true),
            Field::new("ts", DataType::UInt64, false),
        ])),
        vec![
            Arc::new(UInt64Array::from_iter_values((0..n).map(|i| 1 + i / 3))),
            Arc::new(Int64Array::from_iter_values((0..n).map(|i| i as i64 - 60))),
            Arc::new(UInt64Array::from_iter_values((0..n).map(|_| 1_704_240_000))),
        ],
    )
    .unwrap();
    let f = std::fs::File::create(dir.join(format!("ev-{:064x}.parquet", 1))).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, ev.schema(), None).unwrap();
    w.write(&ev).unwrap();
    w.close().unwrap();
    let sql = "SELECT * FROM (\
               SELECT CASE WHEN NOT (e.block_number IN (9, 29, 44)) THEN sign(e.block_number) \
                           ELSE CASE WHEN -3 IN (4, 25, 12) THEN e.amount ELSE 0 END END AS x \
               FROM ev e \
               UNION ALL \
               SELECT 51 FROM ev e \
               WHERE ((e.ts::DOUBLE) - e.amount) < (CAST(e.ts AS DECIMAL(10, 3)) - e.amount)\
               ) d LIMIT 20";
    let answers: Vec<Result<Vec<u8>, String>> = [1, 2, 8]
        .into_iter()
        .map(|threads| {
            let e = Engine::builder()
                .segments(&dir)
                .budget(Budget {
                    memory_bytes: 512 << 20,
                    threads,
                    spill: None,
                })
                .open()
                .unwrap();
            e.set_deterministic(true);
            e.sql_ipc(sql).map_err(|err| err.to_string())
        })
        .collect();
    for (i, a) in answers.iter().enumerate() {
        let err = a.as_ref().expect_err(&format!("answered at run {i}"));
        assert!(err.contains("deterministic mode"), "{err}");
    }
}

/// 120 rows in four files of 30, with a column that fails each kind of expression: `big` does
/// not fit an INT, `hi` is i64::MAX, `zero` divides nothing, `s` is not a date, and `late` is
/// harmless in the first rows and fails from row 60.
fn failing_rows(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("block_number", DataType::UInt64, false),
        Field::new("amount", DataType::Int64, true),
        Field::new("ts", DataType::UInt64, false),
        Field::new("big", DataType::Int64, false),
        Field::new("hi", DataType::Int64, false),
        Field::new("zero", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("late", DataType::Int64, false),
    ]));
    for file in 0..4i64 {
        let ids: Vec<i64> = (file * 30..(file + 1) * 30).collect();
        let col = |f: &dyn Fn(i64) -> i64| {
            Arc::new(Int64Array::from_iter_values(ids.iter().map(|i| f(*i))))
        };
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                col(&|i| i),
                Arc::new(UInt64Array::from_iter_values(
                    ids.iter().map(|i| 1 + *i as u64 / 3),
                )),
                col(&|i| i - 60),
                Arc::new(UInt64Array::from_iter_values(
                    ids.iter().map(|_| 1_704_240_000),
                )),
                col(&|_| 5_000_000_000),
                col(&|_| i64::MAX),
                col(&|_| 0),
                Arc::new(StringArray::from_iter_values(
                    ids.iter().map(|_| "not a date"),
                )),
                col(&|i| if i >= 60 { 5_000_000_000 } else { 1 }),
            ],
        )
        .unwrap();
        let f = std::fs::File::create(dir.join(format!("ev-{:064x}.parquet", file + 1))).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, schema.clone(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }
}

/// What `sql` answers on a fresh engine of `threads`: a hash of the bytes, or the refusal or
/// failure with its message.
fn outcome(dir: &Path, threads: usize, sql: &str) -> String {
    let e = Engine::builder()
        .segments(dir)
        .budget(Budget {
            memory_bytes: 512 << 20,
            threads,
            spill: None,
        })
        .open()
        .unwrap();
    e.set_deterministic(true);
    match e.sql_ipc(sql) {
        Ok(b) => {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            b.hash(&mut h);
            format!("answered {:016x}", h.finish())
        }
        Err(err) => {
            let m = err.to_string();
            if m.contains("deterministic mode") {
                "refused".to_string()
            } else {
                format!("failed: {}", m.lines().next().unwrap_or(""))
            }
        }
    }
}

/// Every outcome of `sql` over `runs` runs at each of 1, 2 and 8 threads, as a table row.
fn outcomes(
    dir: &Path,
    sql: &str,
    runs: usize,
) -> Vec<(usize, std::collections::BTreeMap<String, usize>)> {
    [1, 2, 8]
        .into_iter()
        .map(|threads| {
            let mut seen = std::collections::BTreeMap::new();
            for _ in 0..runs {
                *seen.entry(outcome(dir, threads, sql)).or_insert(0) += 1;
            }
            (threads, seen)
        })
        .collect()
}

/// A UNION ALL whose second branch holds `branch`, under a LIMIT the first branch fills.
fn union_over(branch: &str) -> String {
    format!("SELECT * FROM (SELECT e.amount AS x FROM ev e UNION ALL SELECT {branch}) d LIMIT 20")
}

/// `expr` in the second branch's projection.
fn projected(expr: &str) -> String {
    union_over(&format!("{expr} FROM ev e"))
}

/// `pred` in the second branch's WHERE, as the oracle's seed 381 has it.
fn filtered(pred: &str) -> String {
    union_over(&format!("51 FROM ev e WHERE {pred}"))
}

/// #508: a LIMIT may stop before a failing expression is reached. Each statement must have one
/// outcome at every thread count and on every run: the same bytes, or a refusal, or a failure.
/// A failure's text is not compared, only that it is one.
#[test]
fn a_limit_that_stops_early_has_one_outcome_at_every_thread_count() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ev");
    failing_rows(&dir);
    let cases: Vec<(&str, String)> = vec![
        (
            "decimal128 overflow, projected",
            projected("CAST(e.ts AS DECIMAL(5, 0))"),
        ),
        (
            "decimal128 overflow, filtered",
            filtered("CAST(e.ts AS DECIMAL(5, 0)) > 0"),
        ),
        (
            "decimal256 overflow, projected",
            projected("CAST(e.ts AS DECIMAL(40, 38))"),
        ),
        (
            "decimal64 overflow, projected",
            projected("arrow_cast(e.ts, 'Decimal64(5, 0)')"),
        ),
        (
            "decimal64 overflow, filtered",
            filtered("arrow_cast(e.ts, 'Decimal64(5, 0)') > 0"),
        ),
        (
            "decimal32 overflow, filtered",
            filtered("arrow_cast(e.ts, 'Decimal32(5, 0)') > 0"),
        ),
        ("INT narrowing, projected", projected("CAST(e.big AS INT)")),
        (
            "INT narrowing, filtered",
            filtered("CAST(e.big AS INT) > 0"),
        ),
        (
            "SMALLINT narrowing, filtered",
            filtered("CAST(e.big AS SMALLINT) > 0"),
        ),
        ("DATE narrowing, projected", projected("CAST(e.s AS DATE)")),
        (
            "DATE narrowing, filtered",
            filtered("CAST(e.s AS DATE) IS NOT NULL"),
        ),
        (
            "integer add overflow, projected",
            projected("e.hi + e.amount"),
        ),
        (
            "integer add overflow, filtered",
            filtered("e.hi + e.amount > 0"),
        ),
        (
            "integer multiply overflow, projected",
            projected("e.hi * e.amount"),
        ),
        (
            "integer multiply overflow, filtered",
            filtered("e.hi * e.amount > 0"),
        ),
        (
            "division by zero, projected",
            projected("e.amount / e.zero"),
        ),
        (
            "division by zero, filtered",
            filtered("e.amount / e.zero > 0"),
        ),
        ("modulo by zero, projected", projected("e.amount % e.zero")),
        (
            "modulo by zero, filtered",
            filtered("e.amount % e.zero > 0"),
        ),
        (
            "failing cast in EXISTS",
            filtered("EXISTS (SELECT 1 FROM ev f WHERE CAST(f.big AS INT) > 0)"),
        ),
        (
            "failing cast in IN subquery",
            filtered("e.id IN (SELECT CAST(f.big AS INT) FROM ev f)"),
        ),
        (
            "failing cast in scalar subquery",
            projected("(SELECT CAST(max(f.big) AS INT) FROM ev f)"),
        ),
        (
            "failing cast in scalar subquery, filtered",
            filtered("(SELECT CAST(max(f.big) AS INT) FROM ev f) > 0"),
        ),
        (
            "no union: late failing cast under LIMIT",
            "SELECT CAST(e.late AS INT) AS x FROM ev e LIMIT 20".to_string(),
        ),
        (
            "no union: late failing cast in a filter under LIMIT",
            "SELECT e.id FROM ev e WHERE CAST(e.late AS INT) > 0 LIMIT 20".to_string(),
        ),
        (
            "no union: late division by zero under LIMIT",
            "SELECT e.amount / (e.late - e.late) AS x FROM ev e LIMIT 20".to_string(),
        ),
        (
            "no union: late failing cast under a join and LIMIT",
            "SELECT a.id, CAST(b.late AS INT) AS x FROM ev a JOIN ev b ON a.id = b.id LIMIT 20"
                .to_string(),
        ),
    ];
    let mut diverging = Vec::new();
    println!(
        "{:<54} | {:<24} | {:<24} | {:<24}",
        "case", "1 thread", "2 threads", "8 threads"
    );
    for (name, sql) in &cases {
        let rows = outcomes(&dir, sql, 20);
        let mut line = format!("{name:<54}");
        let mut all = std::collections::BTreeSet::new();
        for (_, seen) in &rows {
            let mut classes = std::collections::BTreeMap::new();
            for (o, n) in seen {
                let class = if o.starts_with("failed") {
                    "failed"
                } else {
                    o.split(' ').next().unwrap()
                };
                let class = if class == "answered" {
                    o.as_str()
                } else {
                    class
                };
                *classes
                    .entry(class.chars().take(17).collect::<String>())
                    .or_insert(0) += n;
            }
            let cell: Vec<String> = classes.iter().map(|(o, n)| format!("{n}x {o}")).collect();
            line += &format!(" | {:<24}", cell.join(", "));
            all.extend(classes.into_keys());
        }
        println!("{line}");
        if all.len() > 1 {
            diverging.push(format!("{name}: {all:?}"));
        }
    }
    assert!(
        diverging.is_empty(),
        "outcomes depend on scheduling:\n{}",
        diverging.join("\n")
    );
}

/// A statement, and the same one with every tie of its order spelled out and nothing hidden from
/// its sort, so that its first column is the answer whatever breaks ties.
const ORDERED: &[(&str, &str)] = &[
    (
        "SELECT id FROM t ORDER BY v LIMIT 9",
        "SELECT id, v FROM t ORDER BY v, id LIMIT 9",
    ),
    (
        "SELECT id FROM t ORDER BY v + 0 DESC LIMIT 9 OFFSET 4",
        "SELECT id, v + 0 AS w FROM t ORDER BY w DESC, id LIMIT 9 OFFSET 4",
    ),
    (
        "SELECT CAST(id AS VARCHAR) AS c FROM t ORDER BY v DESC NULLS FIRST, id DESC LIMIT 9",
        "SELECT CAST(id AS VARCHAR) AS c, v, id AS j FROM t ORDER BY v DESC NULLS FIRST, j DESC LIMIT 9",
    ),
    (
        "SELECT id FROM t ORDER BY v NULLS LAST, id DESC OFFSET 5990",
        "SELECT id, v FROM t ORDER BY v NULLS LAST, id DESC OFFSET 5990",
    ),
    (
        "SELECT id FROM (SELECT * FROM t ORDER BY v DESC, id) s WHERE id > 100 LIMIT 9",
        "SELECT id, v FROM t WHERE id > 100 ORDER BY v DESC, id LIMIT 9",
    ),
    (
        "SELECT id FROM (SELECT id FROM t ORDER BY v, id LIMIT 20) s LIMIT 9",
        "SELECT id, v FROM t ORDER BY v, id LIMIT 9",
    ),
    (
        "SELECT a.id FROM t a JOIN t b ON a.id = b.id + 1 ORDER BY b.v, b.id LIMIT 9",
        "SELECT a.id, b.v, b.id AS j FROM t a JOIN t b ON a.id = b.id + 1 ORDER BY b.v, j LIMIT 9",
    ),
    (
        "SELECT k FROM t GROUP BY k ORDER BY sum(id) DESC LIMIT 3",
        "SELECT k, sum(id) AS s FROM t GROUP BY k ORDER BY s DESC LIMIT 3",
    ),
    (
        "SELECT DISTINCT ON (v) id FROM t ORDER BY v DESC, k",
        "SELECT id, v FROM (SELECT id, v, row_number() OVER (PARTITION BY v \
         ORDER BY k, id) AS n FROM t) s WHERE n = 1 ORDER BY v DESC",
    ),
    (
        "SELECT DISTINCT ON (v) id FROM t ORDER BY v, id DESC LIMIT 3",
        "SELECT max(id), v FROM t GROUP BY v ORDER BY v LIMIT 3",
    ),
    (
        "SELECT DISTINCT ON (v) id FROM t",
        "SELECT min(id), v FROM t GROUP BY v ORDER BY v NULLS FIRST",
    ),
];

/// The requested order picks the rows and orders them; determinism only breaks its ties.
#[test]
fn an_order_by_what_is_not_selected_still_picks_the_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let engines = engines(tmp.path(), true);
    let plain = self::engines(tmp.path(), false);
    let first_column = |e: &Engine, sql: &str| -> Vec<String> {
        let mut out = Vec::new();
        for b in e.sql(sql).unwrap() {
            let c = arrow::compute::cast(b.column(0), &DataType::Utf8).unwrap();
            let c = c.as_any().downcast_ref::<StringArray>().unwrap();
            out.extend(c.iter().map(|v| v.unwrap_or("NULL").to_string()));
        }
        out
    };
    for (sql, spelled) in ORDERED {
        // One partition of one file, with no deterministic rewrite.
        let want = first_column(&plain[0].1, spelled);
        assert!(!want.is_empty(), "{spelled}");
        for (name, e) in &engines {
            assert_eq!(first_column(e, sql), want, "{sql}: {name}");
        }
    }
}

/// A filter or a projection over an ordered LIMIT may be split across threads, so the order is
/// sorted by again above it, over enough batches that a split shows.
#[test]
fn an_order_below_a_filter_or_a_limit_reaches_the_answer() {
    const N: i64 = 400_000;
    let tmp = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let ids = Arc::new(Int64Array::from_iter_values(0..N));
    let batch = RecordBatch::try_new(schema.clone(), vec![ids]).unwrap();
    let f = std::fs::File::create(tmp.path().join(format!("u-{:064x}.parquet", 1))).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let e = Engine::builder()
        .segments(tmp.path())
        .budget(Budget {
            memory_bytes: 512 << 20,
            threads: 8,
            spill: None,
        })
        .small_statement_bytes(0)
        .open()
        .unwrap();
    e.set_deterministic(true);
    // The ids from the top down, the order every statement below asks for.
    let down = || (0..N).rev();
    let inner = "SELECT id FROM u ORDER BY 0 - id LIMIT 300000";
    let cases: Vec<(String, Vec<i64>)> = vec![
        (
            format!("SELECT id FROM ({inner}) s WHERE id % 3 = 1"),
            down().take(300_000).filter(|i| i % 3 == 1).collect(),
        ),
        (
            format!("SELECT id FROM ({inner}) s WHERE id % 3 = 1 LIMIT 50000 OFFSET 7"),
            down().filter(|i| i % 3 == 1).skip(7).take(50_000).collect(),
        ),
        (
            "SELECT id + 0 FROM (SELECT * FROM u ORDER BY 0 - id) s \
             WHERE CAST(id AS VARCHAR) LIKE '%7%' LIMIT 90000"
                .into(),
            down()
                .filter(|i| i.to_string().contains('7'))
                .take(90_000)
                .collect(),
        ),
        (
            format!(
                "SELECT id FROM (SELECT id FROM ({inner}) a WHERE id % 2 = 0 LIMIT 90000) b \
                 WHERE id % 3 = 0"
            ),
            down()
                .filter(|i| i % 2 == 0)
                .take(90_000)
                .filter(|i| i % 3 == 0)
                .collect(),
        ),
        (
            // Two orders carried up, one inside the other.
            format!(
                "SELECT id FROM (SELECT id FROM (SELECT id FROM ({inner}) a WHERE id % 2 = 0 \
                 LIMIT 100000) b WHERE id % 3 = 0 LIMIT 9000) c WHERE id % 5 = 0"
            ),
            down()
                .filter(|i| i % 2 == 0)
                .take(100_000)
                .filter(|i| i % 3 == 0)
                .take(9_000)
                .filter(|i| i % 5 == 0)
                .collect(),
        ),
    ];
    for (sql, want) in &cases {
        for run in 0..4 {
            let mut got = Vec::new();
            for b in e.sql(sql).unwrap() {
                assert_eq!(b.num_columns(), 1, "{sql}");
                let c = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                got.extend_from_slice(c.values());
            }
            assert!(&got == want, "{sql}: other rows or order on run {run}");
        }
    }
}
