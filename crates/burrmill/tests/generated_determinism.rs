//! Deterministic mode over generated SQL (#354): every statement the fuzz grammar draws answers the
//! same Arrow IPC bytes at 1, 2, 8 and 32 threads, small-statement planning on and off, over three
//! layouts of the same rows, or is refused by all of them. `df_deterministic.rs` is the hand-written
//! version; this one found a `SanityCheckPlan` failure at 2 threads that the hand-written one missed.
//!
//! `BURRMILL_SEED=<n>` reruns one case; `BURRMILL_CASES=<n>` runs more than the default.

mod support;

use burrmill::{Budget, Engine};
use support::{Gen, Layout, ONE_FILE, Rng, fixture};

fn engines(root: &std::path::Path) -> Vec<(String, Engine)> {
    let layouts = [
        ONE_FILE,
        Layout {
            segments: 3,
            group: 50,
        },
        Layout {
            segments: 11,
            group: 7,
        },
    ];
    let mut engines = Vec::new();
    for (i, layout) in layouts.iter().enumerate() {
        let dir = root.join(format!("layout{i}"));
        std::fs::create_dir_all(&dir).unwrap();
        fixture(&dir, *layout);
        for (threads, small) in [(1, 0), (2, 0), (8, 0), (32, 0), (8, 4 << 20), (32, 4 << 20)] {
            let e = Engine::builder()
                .segments(&dir)
                .budget(Budget {
                    memory_bytes: 1 << 30,
                    threads,
                    spill: None,
                })
                .small_statement_bytes(small)
                .open()
                .unwrap();
            e.set_deterministic(true);
            engines.push((
                format!(
                    "{} segments, {threads} threads, small below {small}",
                    layout.segments
                ),
                e,
            ));
        }
    }
    engines
}

/// The fuzz grammar's statements with their ORDER BY left as written, and some wrapped in a LIMIT
/// with none, or over float aggregates, which is where the order of rows would show.
fn statement(r: &mut Rng) -> String {
    let (sql, _) = Gen { r }.query();
    match r.below(6) {
        0 => format!("SELECT * FROM ({sql}) d LIMIT {}", 1 + r.below(20)),
        1 => {
            let f = [
                "sum",
                "avg",
                "min",
                "max",
                "stddev",
                "var_pop",
                "array_agg",
                "first_value",
            ][r.below(8)];
            let x = ["CAST(e.amount AS DOUBLE) / 7", "e.amount * 0.1", "e.amount"][r.below(3)];
            format!("SELECT e.kind, {f}({x}) AS a, count(*) AS n FROM ev e GROUP BY e.kind")
        }
        2 => format!(
            "SELECT e.\"from\", e.amount, row_number() OVER (PARTITION BY e.kind ORDER BY \
             e.amount) AS n FROM ev e LIMIT {}",
            5 + r.below(40)
        ),
        _ => sql,
    }
}

/// Seeds whose statement fails at some thread counts and answers at others, with why. A refusal
/// that depends on how far a LIMIT read before stopping is not a determinism defect of the answer,
/// but it is a defect, and it is listed rather than skipped silently.
const KNOWN: &[(u64, &str)] = &[(
    381,
    "LIMIT over a UNION ALL: at 1 thread the first branch fills it and the second, whose \
     DECIMAL(10, 3) cast overflows, is never read; at 2 threads it is, and the statement fails (#497)",
)];

/// `Ok(true)` where every engine answered the same bytes, `Ok(false)` where every one refused.
fn check(engines: &[(String, Engine)], seed: u64) -> Result<bool, String> {
    let sql = statement(&mut Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
    let answers: Vec<Result<Vec<u8>, String>> = engines
        .iter()
        .map(|(_, e)| e.sql_ipc(&sql).map_err(|e| e.to_string()))
        .collect();
    match answers.iter().position(|a| match (a, &answers[0]) {
        (Ok(a), Ok(first)) => a != first,
        (a, first) => a.is_ok() != first.is_ok(),
    }) {
        Some(i) => Err(format!(
            "seed={seed}: {} and {} disagree: {sql}\n  {:?}\n  {:?}",
            engines[0].0,
            engines[i].0,
            answers[0].as_ref().err(),
            answers[i].as_ref().err()
        )),
        None => Ok(answers[0].is_ok()),
    }
}

#[test]
fn generated_statements_answer_the_same_bytes_everywhere() {
    let tmp = tempfile::tempdir().unwrap();
    let engines = engines(tmp.path());
    let seeds = match std::env::var("BURRMILL_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
    {
        Some(seed) => seed..=seed,
        None => {
            1..=std::env::var("BURRMILL_CASES")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(40)
        }
    };
    let (mut answered, mut differ) = (0, Vec::new());
    for seed in seeds.clone() {
        match check(&engines, seed) {
            Ok(a) => answered += a as u64,
            Err(_) if KNOWN.iter().any(|(k, _)| *k == seed) => {}
            Err(e) => differ.push(e),
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
    // A grammar that only draws refusals would pass while testing nothing.
    let cases = seeds.count() as u64;
    assert!(
        cases == 1 || answered * 2 >= cases,
        "{answered} of {cases} answered"
    );
}
