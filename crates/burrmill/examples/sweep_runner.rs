//! The engine side of `scripts/wrong-answer-sweep/sweep.py`: statements on stdin, rows on stdout.
//!
//! cargo run --release --example sweep_runner --features datafusion -- t1=a.parquet,b.parquet t2=c.parquet
//!
//! A request is one line, `mode \t threads \t memory \t spill-dir \t small-bytes \t sql`: mode is
//! `default`, `deterministic` or `strict`, an empty spill directory refuses rather than spills, and
//! an empty `small-bytes` leaves the engine's own threshold for one-partition planning. An answer
//! is one tab-separated line a row, NULL as `\N`, then a line starting `\x01OK` or `\x01ERR`.

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;

use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use burrmill::{Budget, Engine};

type Tables = Vec<(String, Vec<PathBuf>)>;

fn open(tables: &Tables, threads: usize, memory: usize, spill: &str) -> Result<Engine, String> {
    let mut b = Engine::builder().budget(Budget {
        memory_bytes: memory,
        threads,
        spill: (!spill.is_empty()).then(|| (PathBuf::from(spill), 4 << 30)),
    });
    for (name, files) in tables {
        b = b.parquet_files(files, name);
    }
    b.open().map_err(|e| e.to_string())
}

fn render(batches: &[RecordBatch]) -> Result<String, String> {
    let options = FormatOptions::default().with_null("\\N");
    let mut out = String::new();
    for b in batches {
        let columns = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        for row in 0..b.num_rows() {
            for (i, c) in columns.iter().enumerate() {
                if i > 0 {
                    out.push('\t');
                }
                out.push_str(&c.value(row).to_string());
            }
            out.push('\n');
        }
    }
    Ok(out)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tables: Tables = std::env::args()
        .skip(1)
        .map(|a| {
            let (name, files) = a.split_once('=').ok_or("usage: NAME=FILE[,FILE...]")?;
            Ok((
                name.to_string(),
                files.split(',').map(PathBuf::from).collect(),
            ))
        })
        .collect::<Result<_, &str>>()?;
    let mut engines: HashMap<String, Engine> = HashMap::new();
    let mut out = std::io::stdout().lock();
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        let f: Vec<&str> = line.splitn(6, '\t').collect();
        let [mode, threads, memory, spill, small, sql] = f[..] else {
            return Err("a request has six fields".into());
        };
        let key = format!("{threads} {memory} {spill} {small}");
        let answer = catch_unwind(AssertUnwindSafe(|| -> Result<String, String> {
            if !engines.contains_key(&key) {
                let e = open(
                    &tables,
                    threads.parse().map_err(|_| "threads")?,
                    memory.parse().map_err(|_| "memory")?,
                    spill,
                )?;
                if !small.is_empty() {
                    e.set_small_statement_bytes(small.parse().map_err(|_| "small-bytes")?);
                }
                engines.insert(key.clone(), e);
            }
            let e = &engines[&key];
            e.set_deterministic(mode == "deterministic");
            e.set_strict_decimals(mode == "strict");
            render(&e.sql(sql).map_err(|e| e.to_string())?)
        }));
        match answer {
            Ok(Ok(rows)) => write!(out, "{rows}\x01OK\n")?,
            Ok(Err(m)) => writeln!(out, "\x01ERR {}", m.replace('\n', " "))?,
            Err(_) => {
                // A panic may leave the engine broken.
                engines.remove(&key);
                writeln!(out, "\x01ERR panic")?;
            }
        }
        out.flush()?;
    }
    Ok(())
}
