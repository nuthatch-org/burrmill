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

#[cfg(feature = "datafusion")]
#[test]
fn asof_left_keeps_candidate_from_previous_parquet_file() {
    use arrow::array::Int64Array;
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let dir = tempfile::tempdir().unwrap();
    let prices = [(10_i64, 101_i64), (30, 303)];
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));
    let paths: Vec<_> = prices
        .iter()
        .enumerate()
        .map(|(i, &(ts, payload))| {
            let path = dir.path().join(format!("{i}.parquet"));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![ts])),
                    Arc::new(Int64Array::from(vec![payload])),
                ],
            )
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema.clone(), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            path
        })
        .collect();
    // The middle probe has exactly one qualifying row, across the file boundary.
    let probes = [(1_i64, 5_i64), (2, 20), (3, 35)];
    let want: Vec<_> = probes
        .iter()
        .map(|&(id, ts)| {
            let nearest = prices.iter().filter(|p| p.0 <= ts).max_by_key(|p| p.0);
            vec![id.to_string(), text(nearest.map(|p| p.1))]
        })
        .collect();
    let mut failures = Vec::new();
    for reverse in [false, true] {
        let mut files = paths.clone();
        if reverse {
            files.reverse();
        }
        for threads in [1, 2, 8] {
            let engine = Engine::builder()
                .parquet_files(&files, "prices")
                .budget(burrmill::Budget {
                    memory_bytes: 256 << 20,
                    threads,
                    spill: None,
                })
                .small_statement_bytes(0)
                .open()
                .unwrap();
            let sql = "WITH probes(id, ts) AS (VALUES (1, 5), (2, 20), (3, 35))
                SELECT probes.id, prices.payload FROM probes ASOF LEFT JOIN prices
                ON probes.ts >= prices.ts ORDER BY probes.id";
            let got = answer(&engine, sql);
            if got.as_ref() != Ok(&want) {
                failures.push(format!(
                    "threads={threads}, reverse={reverse}: {got:?}, expected {want:?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
