//! `burrmill`: SQL over Parquet, CSV and JSON files, with the three things datafusion-cli and DuckDB
//! do not offer (#343): strict decimals, answers independent of threads and file layout, and
//! receipts.
//!
//! ```text
//! burrmill q SQL [NAME=]PATH... [--strict] [--deterministic] [--receipt FILE]
//!                [--header | --no-header] [--format csv|json|parquet|arrow] [--out FILE] [--threads N] [--memory BYTES]
//!                [--spill DIR [--spill-cap BYTES]]
//! burrmill verify RECEIPT [NAME=]PATH... [--threads N] [--memory BYTES] [--spill DIR [--spill-cap BYTES]]
//! burrmill [[NAME=]PATH...] [--strict] [--deterministic] [--threads N] [--memory BYTES]
//!                [--spill DIR [--spill-cap BYTES]]
//! ```
//!
//! With no command, `burrmill` is a shell over the tables the paths name (`shell.rs`).
//!
//! A PATH holding `segments/` is a nest. A directory's `.parquet` files are each a table named by
//! the file, and its subdirectories each one table of everything beneath; a directory whose
//! subdirectories are all `key=value` is itself one table. A file ending `.csv` is read as CSV, and
//! one ending `.json`, `.ndjson` or `.jsonl` as JSON, by `burrmill-ingest` (#389); any other file as
//! Parquet. `NAME=PATH` names one table outright.
//!
//! A statement past `--memory` is refused unless `--spill DIR` names somewhere operators that can
//! spill may write, up to `--spill-cap` bytes. The files go in a `datafusion-*` directory under
//! DIR that is removed with the engine; DIR itself is kept.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::record_batch::RecordBatch;
use burrmill::{Budget, Engine, EngineBuilder, Receipt};

mod http;
mod shell;

const USAGE: &str = "usage:
  burrmill q SQL [NAME=]PATH... [--strict] [--deterministic] [--receipt FILE]
                 [--header | --no-header] [--format csv|json|parquet|arrow] [--out FILE] [--threads N] [--memory BYTES]
                 [--spill DIR [--spill-cap BYTES]]
  burrmill verify RECEIPT [NAME=]PATH... [--header | --no-header] [--threads N] [--memory BYTES]
                 [--spill DIR [--spill-cap BYTES]]
  burrmill [[NAME=]PATH...] [--strict] [--deterministic] [--header | --no-header]
                 [--threads N] [--memory BYTES] [--spill DIR [--spill-cap BYTES]]
                 a shell over the tables; .help in it lists its commands

A PATH is a Parquet file or directory, a nest, or a .csv, .json, .ndjson or .jsonl file, or the
https:// URL of one .parquet file, read by byte ranges (the server must answer Range with 206).
CSV and JSON are read into memory, out of --memory. A CSV's header is found from the file;
--header and --no-header say it has one or has none.
A statement needing more than --memory is refused, unless --spill names a directory (made if
absent) that operators able to spill may write to, up to --spill-cap bytes (32 GiB unless set).";

/// The most `--spill` may hold on disk when `--spill-cap` does not say.
const SPILL_CAP: u64 = 32 << 30;

#[derive(Debug, Default)]
struct Args {
    command: String,
    first: String,
    paths: Vec<String>,
    strict: bool,
    deterministic: bool,
    receipt: Option<PathBuf>,
    format: Format,
    out: Option<PathBuf>,
    threads: Option<usize>,
    memory: Option<usize>,
    /// `--spill`: where operators that can spill may write. Unset, nothing spills.
    spill: Option<PathBuf>,
    spill_cap: Option<u64>,
    /// `--header` or `--no-header`: whether a CSV's first row is its header; unset to decide.
    header: Option<bool>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum Format {
    #[default]
    Csv,
    Json,
    Parquet,
    Arrow,
}

fn parse(argv: &[String]) -> Result<Args, String> {
    let mut a = Args::default();
    let mut rest = Vec::new();
    let mut it = argv.iter();
    let value = |it: &mut std::slice::Iter<String>, flag: &str| {
        it.next()
            .cloned()
            .ok_or_else(|| format!("{flag} takes a value"))
    };
    while let Some(x) = it.next() {
        match x.as_str() {
            "--strict" => a.strict = true,
            "--header" => a.header = Some(true),
            "--no-header" => a.header = Some(false),
            "--deterministic" => a.deterministic = true,
            "--receipt" => a.receipt = Some(value(&mut it, x)?.into()),
            "--out" | "-o" => a.out = Some(value(&mut it, x)?.into()),
            "--format" => {
                a.format = match value(&mut it, x)?.as_str() {
                    "csv" => Format::Csv,
                    "json" => Format::Json,
                    "parquet" => Format::Parquet,
                    "arrow" => Format::Arrow,
                    f => return Err(format!("no format {f}: csv, json, parquet or arrow")),
                }
            }
            "--threads" => a.threads = Some(value(&mut it, x)?.parse().map_err(|_| "--threads N")?),
            "--memory" => {
                a.memory = Some(value(&mut it, x)?.parse().map_err(|_| "--memory BYTES")?)
            }
            "--spill" => a.spill = Some(value(&mut it, x)?.into()),
            "--spill-cap" => {
                a.spill_cap = Some(
                    value(&mut it, x)?
                        .parse()
                        .map_err(|_| "--spill-cap BYTES")?,
                )
            }
            "-h" | "--help" => return Err(String::new()),
            f if f.starts_with("--") => return Err(format!("no option {f}")),
            _ => rest.push(x.clone()),
        }
    }
    let mut rest = rest.into_iter();
    a.command = rest.next().ok_or("")?;
    a.first = rest.next().ok_or("")?;
    a.paths = rest.collect();
    if !matches!(a.command.as_str(), "q" | "verify") {
        return Err(format!("no command {}", a.command));
    }
    if a.paths.is_empty() {
        return Err("name the files to read".into());
    }
    check_spill(&a)?;
    // A receipt is made only of a deterministic answer.
    a.deterministic |= a.receipt.is_some() || a.command == "verify";
    Ok(a)
}

fn check_spill(a: &Args) -> Result<(), String> {
    if a.spill_cap.is_some() && a.spill.is_none() {
        return Err("--spill-cap needs --spill DIR".into());
    }
    Ok(())
}

/// The tables `paths` name, each added to `b`.
fn tables(mut b: EngineBuilder, paths: &[String]) -> Result<EngineBuilder, String> {
    let mut nest = false;
    for p in paths {
        if let Some((given, url)) = url_table(p) {
            let (store, dir) = http::HttpStore::new(url)?;
            let name = match given {
                Some(n) => n.to_string(),
                None => http::HttpStore::stem(url)
                    .ok_or_else(|| format!("{url}: no file name to give a table"))?,
            };
            b = b.parquet_store(store, &dir, &name);
            continue;
        }
        let (given, pattern) = match p.split_once('=').filter(|(n, _)| !n.contains('/')) {
            Some((name, path)) => (Some(name), path),
            None => (None, p.as_str()),
        };
        if pattern.contains(['*', '?', '[']) {
            b = glob_table(b, pattern, given)?;
            continue;
        }
        if let Some(name) = given {
            b = file(b, Path::new(pattern), name);
            continue;
        }
        let path = Path::new(p);
        if path.join("segments").is_dir() {
            if nest {
                return Err("one nest at a time; name other tables NAME=PATH".into());
            }
            nest = true;
            b = b.nest(path);
        } else if path.is_file() {
            b = file(b, path, &stem(path)?);
        } else if path.is_dir() {
            let mut entries: Vec<PathBuf> = std::fs::read_dir(path)
                .map_err(|e| format!("{p}: {e}"))?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|e| {
                    e.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| !n.starts_with('.') && !n.starts_with('_'))
                })
                .collect();
            entries.sort();
            let dirs: Vec<&PathBuf> = entries.iter().filter(|e| e.is_dir()).collect();
            let partitioned = !dirs.is_empty()
                && dirs.iter().all(|d| {
                    d.file_name()
                        .is_some_and(|n| n.to_string_lossy().contains('='))
                });
            if partitioned {
                b = b.parquet(path, &stem(path)?);
                continue;
            }
            let mut any = false;
            for e in &entries {
                if e.is_dir() || e.extension().is_some_and(|x| x == "parquet") {
                    b = b.parquet(e, &stem(e)?);
                    any = true;
                }
            }
            if !any {
                return Err(format!("no .parquet files or directories under {p}"));
            }
        } else {
            return Err(format!("nothing at {p}"));
        }
    }
    Ok(b)
}

/// `[NAME=]URL` for an `https://` (or `http://`) path: the name given, and the URL.
fn url_table(p: &str) -> Option<(Option<&str>, &str)> {
    if http::is_url(p) {
        return Some((None, p));
    }
    p.split_once('=')
        .filter(|(n, u)| !n.contains('/') && http::is_url(u))
        .map(|(n, u)| (Some(n), u))
}

/// A tokio runtime that outlives the open: the connections a URL's reads reuse are driven by it.
fn http_runtime() -> Result<&'static tokio::runtime::Runtime, String> {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    if let Some(rt) = RT.get() {
        return Ok(rt);
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    Ok(RT.get_or_init(|| rt))
}

/// One table over every file `pattern` matches, sorted and each once, named `name` or else the
/// pattern's file stem with its glob characters removed (`people*.parquet` is `people`).
fn glob_table(
    b: EngineBuilder,
    pattern: &str,
    name: Option<&str>,
) -> Result<EngineBuilder, String> {
    let walk = glob::glob(pattern).map_err(|e| format!("{pattern}: {e}"))?;
    let mut files = Vec::new();
    for m in walk {
        let m = m.map_err(|e| format!("{pattern}: {e}"))?;
        if m.is_file() {
            files.push(m);
        }
    }
    files.sort();
    files.dedup();
    let Some(first) = files.first() else {
        return Err(format!("{pattern} matches no files"));
    };
    let k = kind(first);
    if files.iter().any(|f| kind(f) != k) {
        return Err(format!("{pattern} matches files of more than one format"));
    }
    let name = match name {
        Some(n) => n.to_string(),
        None => {
            let last = pattern
                .rsplit(['/', std::path::MAIN_SEPARATOR])
                .next()
                .unwrap_or(pattern);
            let stem = stem(Path::new(last))?;
            let stem: String = stem.chars().filter(|c| !"*?[]".contains(*c)).collect();
            let stem = stem.trim_matches(['_', '-', '.']).to_string();
            if stem.is_empty() {
                return Err(format!(
                    "{pattern}: no name left for a table; give NAME={pattern}"
                ));
            }
            stem
        }
    };
    Ok(match k {
        Kind::Csv => b.csv_files(&files, &name),
        Kind::Json => b.json_files(&files, &name),
        Kind::Parquet => b.parquet_files(&files, &name),
    })
}

/// How a file is read, by its extension, ignoring case.
#[derive(Debug, PartialEq)]
enum Kind {
    Parquet,
    Csv,
    Json,
}

fn kind(p: &Path) -> Kind {
    let ext = p
        .extension()
        .and_then(|x| x.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some("csv") => Kind::Csv,
        Some("json" | "ndjson" | "jsonl") => Kind::Json,
        _ => Kind::Parquet,
    }
}

/// The table `name` over the file or directory at `path`, read as its extension says.
fn file(b: EngineBuilder, path: &Path, name: &str) -> EngineBuilder {
    match kind(path) {
        Kind::Csv => b.csv(path, name),
        Kind::Json => b.json(path, name),
        Kind::Parquet => b.parquet(path, name),
    }
}

fn stem(p: &Path) -> Result<String, String> {
    let name = p
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("{} has no name to give a table", p.display()))?;
    let stem = match kind(p) {
        Kind::Parquet => name.strip_suffix(".parquet"),
        Kind::Csv | Kind::Json => p.file_stem().and_then(|s| s.to_str()),
    };
    Ok(stem.unwrap_or(name).to_string())
}

fn budget(a: &Args) -> Budget {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    Budget {
        memory_bytes: a.memory.unwrap_or(4 << 30),
        threads: a.threads.unwrap_or(cores.min(8)),
        spill: a
            .spill
            .clone()
            .map(|d| (d, a.spill_cap.unwrap_or(SPILL_CAP))),
    }
}

fn engine(a: &Args) -> Result<Engine, String> {
    let mut b = Engine::builder().budget(budget(a)).csv_header(a.header);
    // The one statement `q` runs, so a CSV is read for the columns it names.
    if a.command == "q" {
        b = b.csv_statement(&a.first);
    }
    let b = tables(b, &a.paths)?;
    let e = if a.paths.iter().any(|p| url_table(p).is_some()) {
        http_runtime()?.block_on(b.open_async())
    } else {
        b.open()
    }
    .map_err(|e| e.to_string())?;
    e.set_strict_decimals(a.strict);
    e.set_deterministic(a.deterministic);
    Ok(e)
}

/// An engine error, with what to do instead when the refusal is one the user can act on.
fn explain(e: impl std::fmt::Display) -> String {
    let m = spill_hint(e.to_string());
    if m.contains("exact arithmetic overflow, refused") {
        format!(
            "{m}\n  hint: the result does not fit its type and Burrmill will not wrap it. Cast an \
             operand to a wider type (CAST(x AS HUGEINT) or DECIMAL(38,0)), or filter out the rows \
             that are out of range; TRY_CAST gives NULL instead of an error."
        )
    } else {
        m
    }
}

/// A refusal for want of memory or disk, with the flag that would raise the bound. The first two
/// phrases are only said by an engine with nowhere to spill, the third only by one that has.
fn spill_hint(m: String) -> String {
    if m.contains("a spill directory would let") || m.contains("DiskManager is disabled") {
        format!(
            "{m}\n  hint: --spill DIR lets operators that can spill write to DIR, up to --spill-cap \
             bytes"
        )
    } else if m.contains("max_temp_directory_size") {
        format!("{m}\n  hint: the statement needed more disk than --spill-cap allows; raise it")
    } else {
        m
    }
}

/// A write failure, with what to do instead when the format cannot hold a nested column.
fn explain_write(e: &str, format: Format) -> String {
    if e.contains("Nested type") {
        let hint = match format {
            Format::Csv => {
                "use --format json, parquet or arrow, which keep list and struct columns, or flatten them in the SQL (a[1], s.field, or CAST(x AS VARCHAR))"
            }
            _ => {
                "use --format parquet, which keeps list and struct columns, or flatten them in the SQL (a[1], s.field, or CAST(x AS VARCHAR))"
            }
        };
        format!("{e}\n  hint: this format cannot hold a list or struct column. To keep one, {hint}")
    } else {
        e.to_string()
    }
}

fn write(
    format: Format,
    batches: &[RecordBatch],
    out: &mut (dyn Write + Send),
) -> Result<(), String> {
    let io = |e: &dyn std::fmt::Display| e.to_string();
    let Some(schema) = batches.first().map(|b| b.schema()) else {
        return Ok(());
    };
    match format {
        Format::Csv => {
            let mut w = arrow::csv::WriterBuilder::new()
                .with_header(true)
                .build(out);
            for b in batches {
                w.write(b).map_err(|e| io(&e))?;
            }
        }
        Format::Json => {
            let mut w = arrow::json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow::json::writer::JsonArray>(out);
            for b in batches {
                w.write(b).map_err(|e| io(&e))?;
            }
            w.finish().map_err(|e| io(&e))?;
        }
        Format::Arrow => {
            let mut w =
                arrow::ipc::writer::StreamWriter::try_new(out, &schema).map_err(|e| io(&e))?;
            for b in batches {
                w.write(b).map_err(|e| io(&e))?;
            }
            w.finish().map_err(|e| io(&e))?;
        }
        Format::Parquet => {
            let mut w =
                parquet::arrow::ArrowWriter::try_new(out, schema, None).map_err(|e| io(&e))?;
            for b in batches {
                w.write(b).map_err(|e| io(&e))?;
            }
            w.close().map_err(|e| io(&e))?;
        }
    }
    Ok(())
}

/// Ctrl-C while `q` or `verify` may hold spill files cancels the statement, so the engine is
/// dropped and removes them; the signal's default would leave them on disk. With no statement
/// running, or pressed again, it exits at once.
fn cancel_on_ctrlc(e: &Engine) -> Arc<AtomicBool> {
    let running = Arc::new(AtomicBool::new(true));
    let (token, seen) = (e.cancel_token(), running.clone());
    if let Err(m) = ctrlc::set_handler(move || {
        if seen.swap(false, Ordering::SeqCst) {
            token.cancel();
        } else {
            std::process::exit(130);
        }
    }) {
        eprintln!("burrmill: Ctrl-C will leave spill files behind: {m}");
    }
    running
}

fn run(a: &Args) -> Result<(), String> {
    let e = engine(a)?;
    let running = a.spill.as_ref().map(|_| cancel_on_ctrlc(&e));
    let done = || {
        if let Some(r) = &running {
            r.store(false, Ordering::SeqCst);
        }
    };
    if a.command == "verify" {
        let text = std::fs::read_to_string(&a.first).map_err(|x| format!("{}: {x}", a.first))?;
        let r = Receipt::parse(text.trim()).map_err(|x| x.to_string())?;
        e.set_strict_decimals(r.strict_decimals);
        e.verify_receipt(&r).map_err(explain)?;
        eprintln!("verified: {}", r.statement);
        return Ok(());
    }
    let batches = match &a.receipt {
        Some(path) => {
            let (batches, r) = e.sql_receipt(&a.first).map_err(explain)?;
            std::fs::write(path, r.to_json() + "\n")
                .map_err(|x| format!("{}: {x}", path.display()))?;
            batches
        }
        None => e.sql(&a.first).map_err(explain)?,
    };
    // The answer is whole in memory: the spill directory goes before a write that may be slow.
    done();
    drop(e);
    match &a.out {
        Some(path) => {
            let f = std::fs::File::create(path).map_err(|x| format!("{}: {x}", path.display()))?;
            write(a.format, &batches, &mut std::io::BufWriter::new(f))
                .map_err(|x| explain_write(&x, a.format))
        }
        None => {
            let mut out = std::io::BufWriter::new(std::io::stdout());
            write(a.format, &batches, &mut out).map_err(|x| explain_write(&x, a.format))?;
            if a.format == Format::Json && !batches.is_empty() {
                out.write_all(
                    b"
",
                )
                .map_err(|x| x.to_string())?;
            }
            out.flush().map_err(|x| x.to_string())
        }
    }
}

/// The first argument that is not an option or an option's value: the command, if one is named.
fn command(argv: &[String]) -> Option<&str> {
    let mut it = argv.iter();
    while let Some(x) = it.next() {
        match x.as_str() {
            "--receipt" | "--out" | "-o" | "--format" | "--threads" | "--memory" | "--spill"
            | "--spill-cap" => {
                it.next();
            }
            f if f.starts_with('-') => {}
            c => return Some(c),
        }
    }
    None
}

/// `burrmill [PATH...]`: the shell's options are the engine's, and every other argument is a path.
fn parse_shell(argv: &[String]) -> Result<Args, String> {
    let mut a = Args {
        command: "shell".into(),
        ..Args::default()
    };
    let mut it = argv.iter();
    let value = |it: &mut std::slice::Iter<String>, flag: &str| {
        it.next()
            .cloned()
            .ok_or_else(|| format!("{flag} takes a value"))
    };
    while let Some(x) = it.next() {
        match x.as_str() {
            "--strict" => a.strict = true,
            "--header" => a.header = Some(true),
            "--no-header" => a.header = Some(false),
            "--deterministic" => a.deterministic = true,
            "--threads" => a.threads = Some(value(&mut it, x)?.parse().map_err(|_| "--threads N")?),
            "--memory" => {
                a.memory = Some(value(&mut it, x)?.parse().map_err(|_| "--memory BYTES")?)
            }
            "--spill" => a.spill = Some(value(&mut it, x)?.into()),
            "--spill-cap" => {
                a.spill_cap = Some(
                    value(&mut it, x)?
                        .parse()
                        .map_err(|_| "--spill-cap BYTES")?,
                )
            }
            f if f.starts_with('-') => return Err(format!("no option {f} without a command")),
            _ => a.paths.push(x.clone()),
        }
    }
    check_spill(&a)?;
    Ok(a)
}

/// The shell: a prompt on a terminal, otherwise stdin's statements with no prompt.
fn run_shell(a: &Args) -> ExitCode {
    use std::io::IsTerminal;
    let e = match engine(a) {
        Ok(e) => e,
        Err(m) => {
            eprintln!("burrmill: {m}");
            return ExitCode::FAILURE;
        }
    };
    let interactive = std::io::stdin().is_terminal();
    let mut shell = shell::Shell::new(
        &e,
        Box::new(std::io::BufWriter::new(std::io::stdout())),
        Box::new(std::io::stderr()),
    );
    let interrupt = shell.interrupt();
    // Ctrl-C cancels the statement running. With none, a script stops; at a prompt the line editor
    // has the key, and between statements it does nothing.
    if let Err(m) = ctrlc::set_handler(move || {
        if !interrupt.cancel() && !interactive {
            std::process::exit(130);
        }
    }) {
        eprintln!("burrmill: Ctrl-C will not cancel a statement: {m}");
    }
    let r = if interactive {
        shell::interactive(&mut shell, &budget(a))
    } else {
        shell.script(std::io::stdin().lock()).map(drop)
    };
    match r {
        // A reader that has gone, as `| head` does, is not a failure.
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
        Err(m) => {
            eprintln!("burrmill: {m}");
            ExitCode::FAILURE
        }
        Ok(()) if shell.failed && !interactive => ExitCode::FAILURE,
        Ok(()) => ExitCode::SUCCESS,
    }
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.iter().any(|x| x == "--version" || x == "-V") {
        println!("{}", burrmill::engine_version());
        return ExitCode::SUCCESS;
    }
    let help = argv.iter().any(|x| x == "-h" || x == "--help");
    if !help && !matches!(command(&argv), Some("q" | "verify")) {
        return match parse_shell(&argv) {
            Ok(a) => run_shell(&a),
            Err(m) => {
                eprintln!("burrmill: {m}\n{USAGE}");
                ExitCode::from(2)
            }
        };
    }
    let a = match parse(&argv) {
        Ok(a) => a,
        Err(m) => {
            if m.is_empty() && help {
                println!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            if !m.is_empty() {
                eprintln!("burrmill: {m}");
            }
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match run(&a) {
        Ok(()) => ExitCode::SUCCESS,
        Err(m) => {
            eprintln!("burrmill: {m}");
            ExitCode::FAILURE
        }
    }
}
