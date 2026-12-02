//! `engine-views <nest>` (gate 1): every authored view of a real nest through `burrmill::Engine`,
//! and the nest's pinned checks.
//!
//! `DIGESTS=<file>` compares each view's answer with a TSV of `view`, `rows` and `digest`, and
//! `DIGESTS_WRITE=<file>` writes one. The digest is FNV-1a over the sorted rows, each by value as
//! the frozen fixtures encode it, so a float summed in another order changes it.

use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use serde_json::Value;

use crate::df_views::load_nest;
use crate::tpch::frozen;

fn first_line(s: &str) -> String {
    s.lines().next().unwrap_or("").chars().take(220).collect()
}

/// Row count and digest of an answer, its rows by value and sorted.
fn digest(batches: &[arrow::record_batch::RecordBatch]) -> (usize, u64) {
    let mut lines: Vec<String> = frozen::rows(batches)
        .iter()
        .map(|r| serde_json::to_string(r).expect("a JSON value serialises"))
        .collect();
    lines.sort_unstable();
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for l in &lines {
        for b in l.bytes().chain(std::iter::once(b'\n')) {
            h ^= b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    (lines.len(), h)
}

fn read_digests(path: &str) -> anyhow::Result<HashMap<String, (usize, String)>> {
    let mut out = HashMap::new();
    for l in std::fs::read_to_string(path)?.lines() {
        let f: Vec<&str> = l.split('\t').collect();
        anyhow::ensure!(f.len() == 3, "{path}: not view, rows, digest: {l:?}");
        out.insert(f[0].to_string(), (f[1].parse()?, f[2].to_string()));
    }
    Ok(out)
}

pub fn run(root: &str) -> anyhow::Result<()> {
    let root = Path::new(root);
    let nest = load_nest(root)?;
    let want = std::env::var("DIGESTS")
        .ok()
        .map(|p| read_digests(&p))
        .transpose()?;
    let write_to = std::env::var("DIGESTS_WRITE").ok();

    let root_owned = root.to_path_buf();
    let views: Vec<(String, String)> = nest
        .views
        .iter()
        .map(|v| (v.name.clone(), v.body.clone()))
        .collect();
    let (engine, reg) = std::thread::spawn(move || -> anyhow::Result<_> {
        let mut e = burrmill::Engine::open_nest(&root_owned)?;
        let reg: Vec<Option<String>> = views
            .iter()
            .map(|(n, b)| {
                e.register_view(n, b)
                    .err()
                    .map(|e| first_line(&e.to_string()))
            })
            .collect();
        Ok((e, reg))
    })
    .join()
    .expect("engine thread")?;
    let engine = std::sync::Arc::new(engine);

    let (mut same, mut diff, mut unrecorded, mut fail) = (0, 0, 0, 0);
    let mut written = String::new();
    for (i, v) in nest.views.iter().enumerate() {
        if let Some(why) = &reg[i] {
            fail += 1;
            println!("REGISTER-FAIL {:<34} {}", v.name, why);
            continue;
        }
        let sql = format!("SELECT * FROM \"{}\"", v.name);
        let e2 = std::sync::Arc::clone(&engine);
        let q = sql.clone();
        let t = Instant::now();
        let got = std::thread::spawn(move || -> Result<(usize, u64), String> {
            let batches = e2
                .sql(&q)
                .map_err(|e| first_line(&e.to_string().replace('\n', " | ")))?;
            Ok(digest(&batches))
        })
        .join()
        .expect("engine thread");
        let cold_ms = t.elapsed().as_millis();
        let (rows, d) = match got {
            Ok(x) => x,
            Err(e) => {
                fail += 1;
                println!("FAIL  {:<34} {e}", v.name);
                continue;
            }
        };
        let d = format!("{d:016x}");
        written += &format!("{}\t{rows}\t{d}\n", v.name);
        // Warm medians when asked: the run above is the view's first, cold, query.
        let ms = match std::env::var("TIMING")
            .ok()
            .and_then(|t| t.parse::<usize>().ok())
        {
            Some(n) if n > 0 => {
                let e3 = std::sync::Arc::clone(&engine);
                let q = sql.clone();
                let mut b = std::thread::spawn(move || {
                    (0..n)
                        .map(|_| {
                            let t = Instant::now();
                            let _ = e3.sql_for_each(&q, |b| {
                                std::hint::black_box(b.num_rows());
                                Ok(())
                            });
                            t.elapsed().as_millis()
                        })
                        .collect::<Vec<_>>()
                })
                .join()
                .expect("engine thread");
                if std::env::var("PROFILE").is_ok() {
                    let e4 = std::sync::Arc::clone(&engine);
                    let q = format!("EXPLAIN {sql}");
                    let plan_ms = std::thread::spawn(move || {
                        let mut v: Vec<u128> = (0..n)
                            .map(|_| {
                                let t = Instant::now();
                                let _ = e4.sql(&q);
                                t.elapsed().as_millis()
                            })
                            .collect();
                        v.sort_unstable();
                        v[v.len() / 2]
                    })
                    .join()
                    .expect("engine thread");
                    println!("      {} planning (EXPLAIN) median {plan_ms} ms", v.name);
                }
                b.sort_unstable();
                b[b.len() / 2]
            }
            _ => cold_ms,
        };
        let verdict = match want.as_ref().map(|w| w.get(&v.name)) {
            None => "",
            Some(None) => {
                unrecorded += 1;
                "NEW  "
            }
            Some(Some((r, w))) if *r == rows && *w == d => {
                same += 1;
                "SAME "
            }
            Some(Some((r, w))) => {
                diff += 1;
                println!("DIFF  {:<34} recorded rows={r} digest={w}", v.name);
                "DIFF "
            }
        };
        println!(
            "{verdict}{:<34} rows={rows:<7} digest={d} burrmill_ms={ms}",
            v.name
        );
    }

    let mut checks = 0;
    let mut checks_ok = 0;
    // `main` is inside a runtime, where dropping the engine panics; an early `?` here would drop it.
    let checked = (|| -> anyhow::Result<()> {
        if let Ok(dir) = std::fs::read_dir(root.join("checks")) {
            let mut files: Vec<_> = dir
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == "sql"))
                .collect();
            files.sort();
            for f in files {
                let stem = f.file_stem().unwrap().to_string_lossy().to_string();
                // A check with no expected file expects zero rows, as its header says.
                let expected: Value = match std::fs::read_to_string(
                    root.join("checks/expected").join(format!("{stem}.json")),
                ) {
                    Ok(t) => serde_json::from_str(&t)?,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Value::Array(vec![]),
                    Err(e) => return Err(e.into()),
                };
                let sql: String = std::fs::read_to_string(&f)?
                    .lines()
                    .filter(|l| !l.trim_start().starts_with("--"))
                    .collect::<Vec<_>>()
                    .join("\n");
                let sql = sql.trim().trim_end_matches(';').to_string();
                let e2 = std::sync::Arc::clone(&engine);
                let q = sql.clone();
                let bm = std::thread::spawn(move || -> Result<Value, String> {
                    let batches = e2.sql(&q).map_err(|e| first_line(&e.to_string()))?;
                    let mut rows = Vec::new();
                    for b in &batches {
                        rows.extend(burrmill::df::encode::rows(b).map_err(|e| e.to_string())?);
                    }
                    Ok(Value::Array(rows))
                })
                .join()
                .expect("engine thread");
                checks += 1;
                let bm_ok = bm.as_ref().is_ok_and(|v| *v == expected);
                checks_ok += bm_ok as usize;
                println!(
                    "CHECK {stem:<14} burrmill={}",
                    if bm_ok {
                        "expected".to_string()
                    } else {
                        format!("{bm:?}")
                    }
                );
            }
        }
        Ok(())
    })();
    std::thread::spawn(move || drop(engine))
        .join()
        .expect("drop engine");
    checked?;
    if let Some(p) = write_to {
        std::fs::write(&p, written)?;
        println!("digests written to {p}");
    }
    println!(
        "VIEWS\tviews={}\tsame={same}\tdiffering={diff}\tunrecorded={unrecorded}\tfailing={fail}\tchecks={checks_ok}/{checks}",
        nest.views.len()
    );
    Ok(())
}

/// `engine-analyze <nest> <view>`: `EXPLAIN ANALYZE` of one authored view through `Engine`, after a
/// warm-up, so operator timings are the steady state rather than the first read of the footers.
pub fn analyze(root: &str, view: &str) -> anyhow::Result<()> {
    let nest = load_nest(Path::new(root))?;
    let root_owned = Path::new(root).to_path_buf();
    let views: Vec<(String, String)> = nest
        .views
        .iter()
        .map(|v| (v.name.clone(), v.body.clone()))
        .collect();
    let view = view.to_string();
    std::thread::spawn(move || -> anyhow::Result<()> {
        let mut e = open_engine(&root_owned)?;
        for (n, b) in &views {
            let _ = e.register_view(n, b);
        }
        // A path to a statement instead of a view's name analyses that statement.
        let sql = match std::fs::read_to_string(&view) {
            Ok(text) => text.trim().trim_end_matches(';').to_string(),
            Err(_) => format!("SELECT * FROM \"{view}\""),
        };
        let t = std::time::Instant::now();
        let mut rows = 0usize;
        e.sql_for_each(&sql, |b| {
            rows += b.num_rows();
            Ok(())
        })?;
        eprintln!("first run: {rows} rows in {} ms", t.elapsed().as_millis());
        // Warm repeats before the analysed run, so a profiler over the process sees the query
        // rather than opening the nest.
        let repeats = std::env::var("REPEATS")
            .ok()
            .and_then(|r| r.parse::<usize>().ok())
            .unwrap_or(0);
        for i in 0..repeats {
            let t = std::time::Instant::now();
            let mut rows = 0usize;
            e.sql_for_each(&sql, |b| {
                rows += b.num_rows();
                Ok(())
            })?;
            eprintln!(
                "repeat {}: {rows} rows in {} ms",
                i + 1,
                t.elapsed().as_millis()
            );
        }
        use arrow::array::Array;
        for b in e.sql(&format!("EXPLAIN ANALYZE {sql}"))? {
            let plan = b.column(1);
            let plan = arrow::compute::cast(plan, &arrow::datatypes::DataType::Utf8)?;
            let plan = plan
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            for i in 0..plan.len() {
                println!("{}", plan.value(i));
            }
        }
        std::thread::spawn(move || drop(e)).join().expect("drop");
        Ok(())
    })
    .join()
    .expect("analyze thread")
}

/// `engine-explain <nest> <view>`: the plan of one authored view through `Engine`, not run. For a
/// view that cannot be run to completion to be analysed.
pub fn explain(root: &str, view: &str) -> anyhow::Result<()> {
    let nest = load_nest(Path::new(root))?;
    let root_owned = Path::new(root).to_path_buf();
    let views: Vec<(String, String)> = nest
        .views
        .iter()
        .map(|v| (v.name.clone(), v.body.clone()))
        .collect();
    let view = view.to_string();
    std::thread::spawn(move || -> anyhow::Result<()> {
        let mut e = burrmill::Engine::open_nest(&root_owned)?;
        for (n, b) in &views {
            let _ = e.register_view(n, b);
        }
        use arrow::array::Array;
        // A path to a statement instead of a view's name explains that statement.
        let sql = match std::fs::read_to_string(&view) {
            Ok(text) => text.trim().trim_end_matches(';').to_string(),
            Err(_) => format!("SELECT * FROM \"{view}\""),
        };
        for b in e.sql(&format!("EXPLAIN {sql}"))? {
            let kind = arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Utf8)?;
            let kind = kind
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            let plan = arrow::compute::cast(b.column(1), &arrow::datatypes::DataType::Utf8)?;
            let plan = plan
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            for i in 0..plan.len() {
                println!("== {}\n{}", kind.value(i), plan.value(i));
            }
        }
        std::thread::spawn(move || drop(e)).join().expect("drop");
        Ok(())
    })
    .join()
    .expect("explain thread")
}

/// `BUDGET_MB` (with `THREADS`, default 2) opens the session a host opens, batch size and all.
fn open_engine(root: &Path) -> anyhow::Result<burrmill::Engine> {
    Ok(
        match std::env::var("BUDGET_MB")
            .ok()
            .and_then(|m| m.parse::<usize>().ok())
        {
            Some(mb) => burrmill::Engine::open_nest_budgeted(
                root,
                burrmill::Budget {
                    memory_bytes: mb << 20,
                    threads: std::env::var("THREADS")
                        .ok()
                        .and_then(|t| t.parse().ok())
                        .unwrap_or(2),
                    spill: None,
                },
            )?,
            None => burrmill::Engine::open_nest(root)?,
        },
    )
}

/// An `Engine` over the nest with every authored view, and the names of the views it answers.
pub fn burrmill_views(root: &str) -> anyhow::Result<(burrmill::Engine, Vec<String>)> {
    let nest = load_nest(Path::new(root))?;
    let root_owned = Path::new(root).to_path_buf();
    let views: Vec<(String, String)> = nest
        .views
        .iter()
        .map(|v| (v.name.clone(), v.body.clone()))
        .collect();
    std::thread::spawn(move || -> anyhow::Result<_> {
        let mut e = burrmill::Engine::open_nest(&root_owned)?;
        let mut ok = Vec::new();
        for (n, b) in &views {
            if e.register_view(n, b).is_ok()
                && e.sql_for_each(&format!("SELECT * FROM \"{n}\""), |_| Ok(()))
                    .is_ok()
            {
                ok.push(n.clone());
            }
        }
        Ok((e, ok))
    })
    .join()
    .expect("engine")
}
