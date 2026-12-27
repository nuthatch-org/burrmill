//! Generated `ASOF [LEFT] JOIN`s against a nearest-row reference (#345, #496).
//!
//! The data is drawn before the SQL is rendered, so the answer can be computed from the same
//! vectors in a few lines: for each left row, the right row whose `ts` satisfies the inequality and
//! is nearest; NULL keys and NULL `ts` never match; `LEFT` keeps the unmatched with NULLs. A price's
//! `ts` is unique, so which row is nearest never rests on a tie. Rows compare as multisets.
//!
//! The draws are the bench's `asof` (`fuzz.rs`), seed for seed, which compared against DuckDB.
//! `BURRMILL_SEED=<n>` reruns one case; `BURRMILL_CASES=<n>` runs more than the default.

use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::datatypes::DataType;
use burrmill::Engine;

/// splitmix64, as the bench draws it.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

const SYMS: [Option<&str>; 4] = [Some("a"), Some("b"), Some("c"), None];

/// `(sym, ts, value)`: a trade's value is `q`, a price's is `px`.
type Row = (Option<&'static str>, Option<i64>, i64);

struct Case {
    trades: Vec<Row>,
    prices: Vec<Row>,
    left: bool,
    /// Whether `sym` must be equal as well as `ts` ordered.
    by_sym: bool,
    /// The inequality as `left.ts <op> right.ts`.
    op: &'static str,
    /// `WHERE q > n`.
    filter: Option<i64>,
    aggregate: bool,
    sql: String,
}

fn lit(v: Option<impl std::fmt::Display>, quote: bool, ty: &str) -> String {
    match v {
        Some(v) if quote => format!("'{v}'"),
        Some(v) => v.to_string(),
        None => format!("CAST(NULL AS {ty})"),
    }
}

fn values(rows: &[Row]) -> String {
    rows.iter()
        .map(|(s, t, v)| {
            format!(
                "({}, {}, {v})",
                lit(*s, true, "VARCHAR"),
                lit(*t, false, "INTEGER")
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn case(r: &mut Rng) -> Case {
    let trades: Vec<Row> = (0..1 + r.below(25))
        .map(|i| {
            let sym = SYMS[r.below(4)];
            let ts = (r.below(9) != 0).then(|| r.below(40) as i64);
            (sym, ts, i as i64)
        })
        .collect();
    let mut stamps: Vec<i64> = (0..40).collect();
    for i in (1..stamps.len()).rev() {
        stamps.swap(i, r.below(i + 1));
    }
    let prices: Vec<Row> = stamps[..1 + r.below(25)]
        .iter()
        .enumerate()
        .map(|(i, ts)| {
            let ts = (r.below(12) != 0).then_some(*ts);
            (SYMS[r.below(4)], ts, 100 + i as i64)
        })
        .collect();
    let left = r.below(2) == 1;
    // Each side as a name, an alias or a derived table, whose spans the parser starts differently.
    let side = |r: &mut Rng, table: &str, alias: &str| match r.below(3) {
        0 => (table.to_string(), table.to_string()),
        1 => (format!("{table} AS {alias}"), alias.to_string()),
        _ => (
            format!("(SELECT * FROM {table}) {alias}"),
            alias.to_string(),
        ),
    };
    let (lrel, l) = side(r, "t", "tt");
    let (rrel, rr) = side(r, "p", "pp");
    let (by_sym, op, cond) = match r.below(5) {
        0 => {
            let by_sym = r.below(2) == 0;
            let using = if by_sym {
                "USING (sym, ts)"
            } else {
                "USING (ts)"
            };
            (by_sym, ">=", using.to_string())
        }
        _ => {
            let op = [">=", ">", "<=", "<"][r.below(4)];
            let flip = match op {
                ">=" => "<=",
                ">" => "<",
                "<=" => ">=",
                _ => ">",
            };
            let ineq = if r.below(2) == 0 {
                format!("{l}.ts {op} {rr}.ts")
            } else {
                format!("{rr}.ts {flip} {l}.ts")
            };
            match r.below(3) {
                0 => (false, op, format!("ON {ineq}")),
                1 => (true, op, format!("ON {l}.sym = {rr}.sym AND {ineq}")),
                _ => (true, op, format!("ON {ineq} AND {rr}.sym = {l}.sym")),
            }
        }
    };
    let filter = (r.below(3) == 0).then(|| r.below(10) as i64);
    let kind = if left { "ASOF LEFT JOIN" } else { "ASOF JOIN" };
    let mut body =
        format!("{l}.sym, {l}.ts, {l}.q, {rr}.ts AS pts, {rr}.px FROM {lrel} {kind} {rrel} {cond}");
    if let Some(n) = filter {
        body += &format!(" WHERE {l}.q > {n}");
    }
    let aggregate = r.below(4) == 0;
    let with = format!(
        "WITH t(sym, ts, q) AS (VALUES {}), p(sym, ts, px) AS (VALUES {}) ",
        values(&trades),
        values(&prices)
    );
    let sql = if aggregate {
        format!("{with}SELECT count(*) AS n, sum(px) AS s, count(pts) AS m FROM (SELECT {body}) x")
    } else {
        format!("{with}SELECT {body}")
    };
    Case {
        trades,
        prices,
        left,
        by_sym,
        op,
        filter,
        aggregate,
        sql,
    }
}

fn text(v: Option<impl ToString>) -> String {
    v.map_or("NULL".into(), |v| v.to_string())
}

/// The nearest-row rule, over the drawn vectors.
fn reference(c: &Case) -> Vec<Vec<String>> {
    let mut rows: Vec<(&Row, Option<&Row>)> = Vec::new();
    for t in &c.trades {
        let nearest = c
            .prices
            .iter()
            .filter(|p| !c.by_sym || (t.0.is_some() && t.0 == p.0))
            .filter_map(|p| {
                let (lt, pt) = (t.1?, p.1?);
                let holds = match c.op {
                    ">=" => lt >= pt,
                    ">" => lt > pt,
                    "<=" => lt <= pt,
                    _ => lt < pt,
                };
                // The nearest is the largest `ts` below the left's, or the smallest above it.
                let distance = if c.op.starts_with('>') {
                    lt - pt
                } else {
                    pt - lt
                };
                holds.then_some((distance, p))
            })
            .min_by_key(|(d, _)| *d)
            .map(|(_, p)| p);
        if nearest.is_some() || c.left {
            rows.push((t, nearest));
        }
    }
    rows.retain(|(t, _)| c.filter.is_none_or(|n| t.2 > n));
    if c.aggregate {
        let px: Vec<i64> = rows.iter().filter_map(|(_, p)| p.map(|p| p.2)).collect();
        let pts = rows
            .iter()
            .filter(|(_, p)| p.is_some_and(|p| p.1.is_some()));
        let sum = (!px.is_empty()).then(|| px.iter().sum::<i64>());
        return vec![vec![
            rows.len().to_string(),
            text(sum),
            pts.count().to_string(),
        ]];
    }
    rows.iter()
        .map(|(t, p)| {
            vec![
                text(t.0),
                text(t.1),
                t.2.to_string(),
                text(p.and_then(|p| p.1)),
                text(p.map(|p| p.2)),
            ]
        })
        .collect()
}

fn answer(engine: &Engine, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let batches = engine.sql(sql).map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for b in &batches {
        let cols: Vec<Arc<dyn Array>> = b
            .columns()
            .iter()
            .map(|c| arrow::compute::cast(c, &DataType::Utf8).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            rows.push(
                cols.iter()
                    .map(|c| {
                        let c = c.as_any().downcast_ref::<StringArray>().unwrap();
                        text(c.is_valid(i).then(|| c.value(i)))
                    })
                    .collect(),
            );
        }
    }
    Ok(rows)
}

fn check(engine: &Engine, seed: u64) {
    let c = case(&mut Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
    let mut want = reference(&c);
    let mut got =
        answer(engine, &c.sql).unwrap_or_else(|e| panic!("seed={seed}: refused: {e}\n{}", c.sql));
    want.sort();
    got.sort();
    assert_eq!(got, want, "seed={seed}: {}", c.sql);
}

#[test]
fn asof_joins_answer_the_nearest_row() {
    let engine = Engine::builder().open().unwrap();
    if let Some(seed) = std::env::var("BURRMILL_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        return check(&engine, seed);
    }
    let cases = std::env::var("BURRMILL_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300u64);
    for seed in 1..=cases {
        check(&engine, seed);
    }
}

#[test]
fn dense_asof_fits_input_sized_budget() {
    let engine = Engine::builder()
        .budget(burrmill::Budget {
            memory_bytes: 64 << 20,
            threads: 2,
            spill: None,
        })
        .open()
        .unwrap();
    // Every left row matches all 4096 right rows before nearest selection.
    let result = engine.sql(
        "SELECT l.i, r.j FROM range(4096) l(i)
        ASOF LEFT JOIN range(4096) r(j) ON l.i + 4096 > r.j",
    );
    eprintln!("dense ASOF peak {} bytes", engine.take_memory_peak());
    let batches = result.unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 4096);
    for b in batches {
        let j = b
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert!(j.iter().all(|v| v == Some(4095)));
    }
}

#[test]
fn parquet_asof_after_join() {
    use arrow::array::Int64Array;
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    let dir = tempfile::tempdir().unwrap();
    let files = |name: &str, count: i64| {
        (0..8)
            .map(|part| {
                let path = dir.path().join(format!("{name}{part}.parquet"));
                let ids = (part..count).step_by(8);
                let batch = RecordBatch::try_from_iter(vec![
                    (
                        "id",
                        Arc::new(Int64Array::from_iter_values(ids.clone())) as Arc<dyn Array>,
                    ),
                    (
                        "k",
                        Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i % 16))),
                    ),
                    (
                        "ts",
                        Arc::new(Int64Array::from_iter_values(ids.map(|i| i / 32))),
                    ),
                ])
                .unwrap();
                let mut writer = ArrowWriter::try_new(
                    std::fs::File::create(&path).unwrap(),
                    batch.schema(),
                    None,
                )
                .unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
                path
            })
            .collect::<Vec<_>>()
    };
    let fills = files("fills", 2048);
    let tokens = files("tokens", 16);
    let book = files("book", 2048);
    for threads in [1, 2, 4, 8] {
        let engine = Engine::builder()
            .threads(threads)
            .small_statement_bytes(0)
            .parquet_files(&fills, "fills")
            .parquet_files(&tokens, "tokens")
            .parquet_files(&book, "book")
            .open()
            .unwrap();
        for kind in ["LEFT", ""] {
            let sql = format!(
                "WITH t AS (SELECT f.id, f.k, f.ts FROM fills f JOIN tokens m ON f.k=m.id)
                SELECT t.id, b.k, b.ts FROM t ASOF {kind} JOIN book b
                ON t.k=b.k AND t.ts*2 > b.ts*2 ORDER BY t.id"
            );
            for _ in 0..3 {
                let rows = answer(&engine, &sql).unwrap();
                let start = if kind.is_empty() { 32 } else { 0 };
                assert_eq!(rows.len(), 2048 - start);
                for (id, row) in (start..2048).zip(rows) {
                    let ts = (id / 32).checked_sub(1);
                    assert_eq!(
                        row,
                        [id.to_string(), text(ts.map(|_| id % 16)), text(ts)],
                        "threads={threads}"
                    );
                }
            }
        }
    }
}

#[test]
fn chained_asof_nulls_and_empty_inputs() {
    let engine = Engine::builder().threads(4).open().unwrap();
    let sql = "WITH a(id,k,t) AS (VALUES (1,1,3),(2,NULL,3),(3,1,NULL),(4,2,1)),
        b(k,t,v) AS (VALUES (1,2,NULL),(1,1,42),(NULL,2,11),(2,NULL,12))
        SELECT a.id,b.t,b.v,c.t FROM a ASOF LEFT JOIN b ON a.k=b.k AND a.t>b.t
        ASOF LEFT JOIN b c ON b.k=c.k AND b.t>c.t ORDER BY a.id";
    assert_eq!(
        answer(&engine, sql).unwrap(),
        [
            ["1", "2", "NULL", "1"],
            ["2", "NULL", "NULL", "NULL"],
            ["3", "NULL", "NULL", "NULL"],
            ["4", "NULL", "NULL", "NULL"],
        ]
    );
    for (left, right, kind, count) in [(0, 2, "LEFT", 0), (2, 0, "LEFT", 2), (2, 0, "", 0)] {
        let sql = format!(
            "SELECT a.i,b.j FROM range({left}) a(i) ASOF {kind} JOIN range({right}) b(j) ON a.i>=b.j"
        );
        assert_eq!(answer(&engine, &sql).unwrap().len(), count);
    }
}
