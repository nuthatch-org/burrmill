//! `reference` and `receipt`: DuckDB, as the pinned CLI, answering and measured beside Burrmill.
//! Both engines are measured from outside in the same ways.

use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, ensure};
use burrmill_gate::*;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};

use crate::{Paths, option, probe, read_json, run_command, write_json};

/// The rival. A new version is a deliberate change: here, and every receipt again.
const DUCKDB_VERSION: &str = "v2.0.1";
const RUNS: usize = 10;

struct Duck {
    cli: String,
    version: String,
}

impl Duck {
    fn new(args: &[String], home: &Path) -> anyhow::Result<Self> {
        let cli = option(args, "--duckdb").context("--duckdb PATH-TO-CLI")?;
        let cli = Path::new(cli)
            .canonicalize()
            .with_context(|| cli.to_string())?;
        let cli = cli.to_str().context("the CLI's path")?.to_string();
        let mut c = probe::command(&cli, home);
        c.args(["-no-agent", "--version"]);
        let version = probe::run(c)?.stdout.trim().to_string();
        ensure!(
            version.split_whitespace().next() == Some(DUCKDB_VERSION),
            "DuckDB {DUCKDB_VERSION} is the pinned rival, and {cli} is {version}"
        );
        Ok(Self { cli, version })
    }

    /// A CLI process running `script`.
    fn command(
        &self,
        home: &Path,
        script: &str,
    ) -> anyhow::Result<(Command, tempfile::NamedTempFile)> {
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(file.path(), script)?;
        let mut c = probe::command(&self.cli, home);
        c.args(["-no-agent", "-bail", "-init", "/dev/null", "-f"])
            .arg(file.path());
        Ok((c, file))
    }

    /// The checksum of DuckDB's answer, carried here as a Parquet file it writes.
    fn answer(&self, home: &Path, setup: &str, sql: &str) -> anyhow::Result<String> {
        let dir = tempfile::tempdir()?;
        let out = dir.path().join("answer.parquet");
        let script = format!(
            "{setup}COPY ({}\n) TO '{}' (FORMAT parquet);\n",
            sql,
            out.display()
        );
        let (command, _file) = self.command(home, &script)?;
        probe::run(command)?;
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&out)?)?.build()?;
        answer_checksum(&reader.collect::<Result<Vec<_>, _>>()?)
    }
}

/// The views DuckDB reads the same files through.
fn views(data: &Path, threads: usize) -> anyhow::Result<String> {
    let mut out = format!("SET threads = {threads};\n");
    // Its I/O threads are apart from `threads`, 32 by default: none for a one-thread count.
    if threads == 1 {
        out += "SET async_threads = 0;\n";
    }
    for (name, path) in tables(data)? {
        let files = if path.is_dir() {
            path.join("*.parquet")
        } else {
            path
        };
        out += &format!(
            "CREATE VIEW {name} AS SELECT * FROM read_parquet('{}');\n",
            files.display()
        );
    }
    Ok(out)
}

pub fn reference(args: &[String], paths: &Paths) -> anyhow::Result<()> {
    let home = tempfile::tempdir()?;
    let duck = Duck::new(args, home.path())?;
    let setup = views(&paths.data(), 1)?;
    let mut answers = serde_json::Map::new();
    for q in queries(&paths.queries())? {
        let answer = duck
            .answer(home.path(), &setup, &q.sql)
            .with_context(|| q.id.clone())?;
        println!("{} {answer}", q.id);
        answers.insert(q.id, answer.into());
    }
    write_json(
        &paths.bench.join("reference.json"),
        &json!({
            "duckdb": duck.version,
            "data_sha256": data_checksum(&paths.data())?,
            "answers": answers,
        }),
    )
}

/// The first line of `path` holding `key`, after its separator.
fn field(path: &str, key: &str, separator: char) -> String {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .find(|l| l.starts_with(key))
        .and_then(|l| l.split_once(separator))
        .map(|(_, v)| v.trim().trim_matches('"').to_string())
        .unwrap_or_default()
}

pub fn machine(home: &Path) -> anyhow::Result<Value> {
    let kib: u64 = field("/proc/meminfo", "MemTotal", ':')
        .split_whitespace()
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    let mut rustc = probe::command("rustc", home);
    // rustup's shim looks for its toolchains under the real home.
    if let Some(real) = std::env::var_os("HOME") {
        rustc.env("HOME", real);
    }
    if let Some(path) = std::env::var_os("PATH") {
        rustc.env("PATH", path);
    }
    rustc.arg("--version");
    Ok(json!({
        "cpu": field("/proc/cpuinfo", "model name", ':'),
        "logical_cpus": std::thread::available_parallelism()?.get(),
        "memory_gib": kib >> 20,
        "os": field("/etc/os-release", "PRETTY_NAME", '='),
        "kernel": std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default().trim(),
        "rustc": probe::run(rustc)?.stdout.trim(),
        "valgrind": probe::valgrind_version(home)?,
    }))
}

fn git(args: &[&str]) -> anyhow::Result<String> {
    let out = Command::new("git")
        .args(["-C", env!("CARGO_MANIFEST_DIR")])
        .args(args)
        .output()?;
    ensure!(out.status.success(), "git {args:?} failed");
    Ok(String::from_utf8(out.stdout)?.trim().to_string())
}

/// Ten times, their median, and the median without the runs `outliers` names.
fn timing(runs: &[f64]) -> Value {
    let dropped = outliers(runs);
    let kept: Vec<f64> = runs
        .iter()
        .enumerate()
        .filter(|(i, _)| dropped.iter().all(|d| d.0 != i + 1))
        .map(|(_, &v)| v)
        .collect();
    let round = |v: f64| (v * 1000.0).round() / 1000.0;
    json!({
        "runs_ms": runs.iter().map(|&v| round(v)).collect::<Vec<_>>(),
        "median_ms": round(median(runs)),
        "without_outliers": {
            "label": format!("Without {} Outliers", dropped.len()),
            "median_ms": round(median(&kept)),
            "dropped": dropped
                .iter()
                .map(|(run, ms, why)| json!({ "run": run, "ms": round(*ms), "why": why }))
                .collect::<Vec<_>>(),
        },
    })
}

/// The seconds each `.timer` line reported, as milliseconds.
fn timer_ms(stdout: &str) -> Vec<f64> {
    stdout
        .lines()
        .filter_map(|l| l.split("Run Time (s): real ").nth(1))
        .filter_map(|l| l.split_whitespace().next()?.parse::<f64>().ok())
        .map(|s| s * 1000.0)
        .collect()
}

/// What one engine's processes are: opening the tables alone, the query once, and warm repeats.
struct Engine {
    setup: Command,
    once: Command,
    warm: Command,
    _files: Vec<tempfile::NamedTempFile>,
}

/// Peak RSS, cold and warm times, instructions and DHAT's heap, for one engine. `once` and `setup`
/// run again for each, one thread for the two valgrind counts.
fn measure(
    home: &Path,
    at_threads: &Engine,
    at_one: &Engine,
    warm_ms: impl Fn(&str) -> anyhow::Result<Vec<f64>>,
) -> anyhow::Result<Value> {
    let mut cold = Vec::new();
    let mut rss = Vec::new();
    // One unmeasured run first, so every measured one finds the files in the page cache.
    for i in 0..=RUNS {
        let ran = probe::run(clone(&at_threads.once))?;
        if i > 0 {
            cold.push(ran.wall_ms);
            rss.push(ran.peak_rss_kib);
        }
    }
    let warm = warm_ms(&probe::run(clone(&at_threads.warm))?.stdout)?;
    ensure!(warm.len() == RUNS, "{} warm times, not {RUNS}", warm.len());
    // DuckDB's threads spin when they wait, and valgrind runs one thread at a time: without a fair
    // turn a count can be many times over. Three counts, all kept, so that would show.
    let fair = ["--fair-sched=yes"];
    let mut counts = Vec::new();
    for _ in 0..3 {
        let once = probe::instructions(&at_one.once, home, &fair)?;
        counts.push(once.saturating_sub(probe::instructions(&at_one.setup, home, &fair)?));
    }
    let mut sorted = counts.clone();
    sorted.sort_unstable();
    let (once, setup) = (
        probe::heap(&at_one.once, home)?,
        probe::heap(&at_one.setup, home)?,
    );
    let rss_runs: Vec<f64> = rss.iter().map(|&k| k as f64).collect();
    Ok(json!({
        "cold": timing(&cold),
        "warm": timing(&warm),
        "peak_rss_kib": median(&rss_runs) as u64,
        "instructions": sorted[1],
        "instruction_runs": counts,
        "heap": {
            "allocations": once.blocks.saturating_sub(setup.blocks),
            "allocated_bytes": once.bytes.saturating_sub(setup.bytes),
            "process_peak_bytes": once.peak_bytes,
        },
    }))
}

fn clone(c: &Command) -> Command {
    let mut out = Command::new(c.get_program());
    out.args(c.get_args()).env_clear();
    for (k, v) in c.get_envs() {
        if let Some(v) = v {
            out.env(k, v);
        }
    }
    out
}

fn burrmill(
    home: &Path,
    data: &Path,
    queries: &Path,
    id: &str,
    threads: usize,
) -> anyhow::Result<Engine> {
    let repeat = (RUNS + 1).to_string();
    let command = |extra: &[&str]| run_command(home, data, queries, id, threads, extra);
    Ok(Engine {
        setup: command(&["--setup-only"])?,
        once: command(&["--no-answer"])?,
        warm: command(&["--no-answer", "--repeat", &repeat])?,
        _files: Vec::new(),
    })
}

fn duckdb(
    duck: &Duck,
    home: &Path,
    data: &Path,
    sql: &str,
    threads: usize,
) -> anyhow::Result<Engine> {
    // The CLI times a line, so a statement is written on one.
    let line = format!("{};\n", sql.replace('\n', " "));
    let views = views(data, threads)?;
    let setup = format!("{views}.mode trash\n");
    let (s, f1) = duck.command(home, &setup)?;
    let (once, f2) = duck.command(home, &format!("{setup}{line}"))?;
    let warm = format!("{setup}{line}.timer on\n{}", line.repeat(RUNS));
    let (warm, f3) = duck.command(home, &warm)?;
    Ok(Engine {
        setup: s,
        once,
        warm,
        _files: vec![f1, f2, f3],
    })
}

/// `receipt --rss-only`: the peak RSS of each engine's cold process, 10 runs, into the receipt
/// already written. The rest of it stands.
fn peak_rss(home: &Path, path: &Path, engines: [Engine; 2]) -> anyhow::Result<()> {
    let mut receipt = read_json(path)?;
    for (name, engine) in ["burrmill", "duckdb"].into_iter().zip(engines) {
        let mut runs = Vec::new();
        for _ in 0..RUNS {
            runs.push(probe::run(clone(&engine.once))?.peak_rss_kib as f64);
        }
        receipt[name]["peak_rss_kib"] = (median(&runs) as u64).into();
    }
    write_json(path, &receipt)
}

/// A receipt for each fixed query, or for each of `bench/queries/corpus` over `--corpus DIR`.
pub fn receipts(args: &[String], paths: &Paths) -> anyhow::Result<()> {
    let home = tempfile::tempdir()?;
    let home = home.path();
    let duck = Duck::new(args, home)?;
    let corpus = option(args, "--corpus").map(PathBuf::from);
    let (data, queries_dir) = match &corpus {
        Some(dir) => (dir.canonicalize()?, paths.queries().join("corpus")),
        None => (paths.data(), paths.queries()),
    };
    let dirty = !git(&[
        "status",
        "--porcelain",
        "--",
        ":/crates",
        ":/bench/queries",
        ":/bench/data",
        ":/vendor",
    ])?
    .is_empty();
    ensure!(
        !dirty,
        "commit before measuring: a receipt names the commit it was measured at"
    );
    let commit = git(&["rev-parse", "HEAD"])?;
    let mut machine = machine(home)?;
    // Times are wall times: what else the machine was doing belongs beside them.
    machine["load_average_at_start"] = std::fs::read_to_string("/proc/loadavg")?.trim().into();
    let threads = match option(args, "--threads") {
        Some(n) => n.parse()?,
        None => std::thread::available_parallelism()?.get().min(8),
    };
    let data_sha256 = data_checksum(&data)?;
    let reference = read_json(&paths.bench.join("reference.json"))?;
    let only = option(args, "--only");
    for q in queries(&queries_dir)? {
        if only.is_some_and(|o| o != q.id) {
            continue;
        }
        eprintln!("{}", q.id);
        if args.iter().any(|a| a == "--rss-only") {
            let engines = [
                burrmill(home, &data, &queries_dir, &q.id, threads)?,
                duckdb(&duck, home, &data, &q.sql, threads)?,
            ];
            let path = paths.bench.join("receipts").join(format!("{}.json", q.id));
            peak_rss(home, &path, engines)?;
            continue;
        }
        let ours = probe::run(run_command(home, &data, &queries_dir, &q.id, 1, &[])?)?;
        let ours: Value = serde_json::from_str(&ours.stdout)?;
        let answer = ours["answer"].as_str().context("answer")?;
        let theirs = duck.answer(home, &views(&data, 1)?, &q.sql)?;
        ensure!(
            answer == theirs,
            "{}: Burrmill's answer is not DuckDB's",
            q.id
        );
        if corpus.is_none() {
            ensure!(
                reference["answers"][&q.id] == theirs.as_str(),
                "{}: bench/reference.json is stale",
                q.id
            );
        }
        let mut burrmill_side = measure(
            home,
            &burrmill(home, &data, &queries_dir, &q.id, threads)?,
            &burrmill(home, &data, &queries_dir, &q.id, 1)?,
            |stdout| {
                let report: Value = serde_json::from_str(stdout)?;
                let times = report["times_ms"].as_array().context("times_ms")?;
                Ok(times.iter().skip(1).filter_map(Value::as_f64).collect())
            },
        )?;
        burrmill_side["heap"]["gate_allocations"] = ours["allocations"].clone();
        burrmill_side["heap"]["gate_peak_bytes"] = ours["peak_bytes"].clone();
        let duck_side = measure(
            home,
            &duckdb(&duck, home, &data, &q.sql, threads)?,
            &duckdb(&duck, home, &data, &q.sql, 1)?,
            |stdout| Ok(timer_ms(stdout)),
        )?;
        write_json(
            &paths.bench.join("receipts").join(format!("{}.json", q.id)),
            &json!({
                "commit": commit,
                "machine": machine,
                "engine": { "name": "burrmill", "version": burrmill::engine_version() },
                "rival": { "name": "DuckDB", "version": duck.version },
                "query_id": q.id,
                "sql": q.sql,
                "inputs": {
                    "corpus": if corpus.is_some() { "real" } else { "generated" },
                    "sha256": data_sha256,
                },
                "answer_sha256": answer,
                "method": {
                    "build": "release",
                    "runs": RUNS,
                    "threads": threads,
                    "cold": "a fresh process: wall time from spawn to exit, files in the page cache",
                    "warm": "repeats in one process after a first; DuckDB's .timer resolves 1 ms",
                    "counts": "one thread, less the same process stopped before the query; callgrind instructions, DHAT allocations",
                    "duckdb_heap": "DHAT sees malloc only, not what DuckDB takes from its statically linked jemalloc",
                },
                "burrmill": burrmill_side,
                "duckdb": duck_side,
            }),
        )?;
    }
    Ok(())
}
