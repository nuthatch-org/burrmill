//! `burrmill-gate`: the performance gate and the receipts (#661, `bench/README.md`).
//!
//! ```text
//! burrmill-gate check [--baseline FILE] [--measured FILE]   gate against bench/baseline.json
//! burrmill-gate reference --duckdb CLI                      write bench/reference.json
//! burrmill-gate receipt --duckdb CLI [--corpus DIR]         write bench/receipts/*.json
//! burrmill-gate data                                        write bench/data
//! ```
//!
//! `check` and `receipt` need valgrind (`VALGRIND`, `valgrind` on PATH unless set).

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

use anyhow::{Context, ensure};
use burrmill::{Budget, Engine};
use burrmill_gate::*;
use serde_json::{Value, json};

mod data;
mod probe;
mod receipt;

/// The system allocator, counted: how many allocations, their bytes, and the most held at once.
struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn took(size: usize) {
    ALLOCATIONS.fetch_add(1, Relaxed);
    BYTES.fetch_add(size as u64, Relaxed);
    let live = LIVE.fetch_add(size, Relaxed) + size;
    PEAK.fetch_max(live, Relaxed);
}

// SAFETY: every call goes to `System` unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        took(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        took(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        LIVE.fetch_sub(layout.size(), Relaxed);
        took(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

pub(crate) struct Paths {
    pub bench: PathBuf,
}

impl Paths {
    fn new() -> anyhow::Result<Self> {
        let bench = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../bench")
            .canonicalize()
            .context("bench/")?;
        Ok(Self { bench })
    }
    pub fn data(&self) -> PathBuf {
        self.bench.join("data")
    }
    pub fn queries(&self) -> PathBuf {
        self.bench.join("queries")
    }
}

/// `burrmill-gate run`: the process the other commands measure.
pub(crate) fn run_command(
    home: &Path,
    tables: &Path,
    queries: &Path,
    id: &str,
    threads: usize,
    extra: &[&str],
) -> anyhow::Result<Command> {
    let exe = std::env::current_exe()?;
    let mut c = probe::command(exe.to_str().context("the binary's path")?, home);
    c.arg("run")
        .arg(id)
        .arg("--tables")
        .arg(tables)
        .arg("--queries")
        .arg(queries)
        .args(["--threads", &threads.to_string()])
        .args(extra);
    Ok(c)
}

/// Opens the tables, runs the query `--repeat` times and prints what it cost as JSON.
/// `--setup-only` stops before the query, so its cost can be taken off; `--no-answer` leaves the
/// checksum out of a measured process.
fn run(args: &[String]) -> anyhow::Result<()> {
    let id = args.first().context("run QUERY")?;
    let tables_dir = PathBuf::from(option(args, "--tables").context("--tables")?);
    let queries_dir = PathBuf::from(option(args, "--queries").context("--queries")?);
    let threads = option(args, "--threads").context("--threads")?.parse()?;
    let repeat = option(args, "--repeat").map_or(Ok(1), str::parse)?;
    let flag = |f: &str| args.iter().any(|a| a == f);
    let query = queries(&queries_dir)?
        .into_iter()
        .find(|q| &q.id == id)
        .with_context(|| format!("no query {id}"))?;

    let mut builder = Engine::builder().budget(Budget {
        memory_bytes: 2 << 30,
        threads,
        spill: None,
    });
    for (name, path) in tables(&tables_dir)? {
        builder = builder.parquet(&path, &name);
    }
    let engine = builder.open()?;
    if flag("--setup-only") {
        return Ok(());
    }
    // A deliberate regression, to see the gate fail: every statement runs twice.
    let per_run = if std::env::var_os("BURRMILL_GATE_INJECT").is_some() {
        2
    } else {
        1
    };
    let mut times = Vec::new();
    let mut first = None;
    for _ in 0..repeat {
        let before = (
            ALLOCATIONS.load(Relaxed),
            BYTES.load(Relaxed),
            LIVE.load(Relaxed),
        );
        PEAK.store(before.2, Relaxed);
        let at = Instant::now();
        let mut batches = engine.sql(&query.sql)?;
        for _ in 1..per_run {
            batches = engine.sql(&query.sql)?;
        }
        times.push(at.elapsed().as_secs_f64() * 1000.0);
        if first.is_none() {
            let allocations = ALLOCATIONS.load(Relaxed) - before.0;
            let bytes = BYTES.load(Relaxed) - before.1;
            let peak = PEAK.load(Relaxed) - before.2;
            let answer = match flag("--no-answer") {
                true => None,
                false => Some(answer_checksum(&batches)?),
            };
            first = Some((allocations, bytes, peak, answer));
        }
    }
    let (allocations, bytes, peak, answer) = first.context("--repeat 0")?;
    println!(
        "{}",
        json!({
            "answer": answer,
            "allocations": allocations,
            "allocated_bytes": bytes,
            "peak_bytes": peak,
            "times_ms": times,
        })
    );
    Ok(())
}

pub(crate) fn option<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(String::as_str)
}

pub(crate) fn read_json(path: &Path) -> anyhow::Result<Value> {
    let text = std::fs::read_to_string(path).with_context(|| path.display().to_string())?;
    serde_json::from_str(&text).with_context(|| path.display().to_string())
}

pub(crate) fn write_json(path: &Path, value: &Value) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, serde_json::to_string_pretty(value)? + "\n")
        .with_context(|| path.display().to_string())
}

/// One query as the gate measures it: one thread, instructions less those of opening the tables.
fn measure(home: &Path, paths: &Paths, id: &str, setup: u64) -> anyhow::Result<Measured> {
    let (data, queries) = (paths.data(), paths.queries());
    let ran = probe::run(run_command(home, &data, &queries, id, 1, &[])?)?;
    let report: Value = serde_json::from_str(&ran.stdout)?;
    let counted = run_command(home, &data, &queries, id, 1, &["--no-answer"])?;
    let total = probe::instructions(&counted, home, &[])?;
    Ok(Measured {
        instructions: total.saturating_sub(setup),
        allocations: report["allocations"].as_u64().context("allocations")?,
        answer: report["answer"].as_str().context("answer")?.to_string(),
    })
}

fn check(args: &[String], paths: &Paths) -> anyhow::Result<bool> {
    let baseline_path =
        option(args, "--baseline").map_or_else(|| paths.bench.join("baseline.json"), PathBuf::from);
    let measured_path =
        PathBuf::from(option(args, "--measured").unwrap_or("target/gate/measured.json"));
    let reference = read_json(&paths.bench.join("reference.json"))?;
    // With no baseline every query fails, and `--measured` holds what one would say.
    let baseline = match baseline_path.exists() {
        true => read_json(&baseline_path)?,
        false => Value::Null,
    };
    let data = data_checksum(&paths.data())?;
    for (name, file) in [("reference", &reference), ("baseline", &baseline)] {
        ensure!(
            file.is_null() || file["data_sha256"] == data.as_str(),
            "bench/data is not what the {name} was made from (bench/README.md)"
        );
    }

    let home = tempfile::tempdir()?;
    let queries = queries(&paths.queries())?;
    let first = queries.first().context("no queries")?;
    let setup = run_command(
        home.path(),
        &paths.data(),
        &paths.queries(),
        &first.id,
        1,
        &["--setup-only"],
    )?;
    let setup = probe::instructions(&setup, home.path(), &[])?;

    let mut failed = false;
    let mut entries = serde_json::Map::new();
    println!(
        "{:<24} {:>15} {:>8} {:>12} {:>8}",
        "query", "instructions", "", "allocations", ""
    );
    for q in &queries {
        let now = measure(home.path(), paths, &q.id, setup)?;
        let entry = &baseline["queries"][&q.id];
        let base = entry["instructions"]
            .as_u64()
            .zip(entry["allocations"].as_u64())
            .map(|(instructions, allocations)| Measured {
                instructions,
                allocations,
                answer: String::new(),
            });
        let change = |from: Option<u64>, to| {
            from.map_or(String::new(), |f| format!("{:+.2}%", percent(f, to)))
        };
        println!(
            "{:<24} {:>15} {:>8} {:>12} {:>8}",
            q.id,
            now.instructions,
            change(base.as_ref().map(|b| b.instructions), now.instructions),
            now.allocations,
            change(base.as_ref().map(|b| b.allocations), now.allocations),
        );
        let answer = reference["answers"][&q.id].as_str().unwrap_or("none");
        for why in failures(&now, base.as_ref(), answer) {
            println!("  FAIL {}: {why}", q.id);
            failed = true;
        }
        entries.insert(
            q.id.clone(),
            json!({ "instructions": now.instructions, "allocations": now.allocations }),
        );
    }
    write_json(
        &measured_path,
        &json!({
            "environment": receipt::machine(home.path())?,
            "data_sha256": data,
            "queries": entries,
        }),
    )?;
    println!("measured: {}", measured_path.display());
    Ok(!failed)
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rest = args.get(1..).unwrap_or_default();
    match args.first().map(String::as_str) {
        Some("run") => run(rest),
        Some("data") => data::generate(&Paths::new()?.data()),
        Some("check") => {
            if !check(rest, &Paths::new()?)? {
                std::process::exit(1);
            }
            Ok(())
        }
        Some("reference") => receipt::reference(rest, &Paths::new()?),
        Some("receipt") => receipt::receipts(rest, &Paths::new()?),
        _ => anyhow::bail!("usage: burrmill-gate check|reference|receipt|data (bench/README.md)"),
    }
}
