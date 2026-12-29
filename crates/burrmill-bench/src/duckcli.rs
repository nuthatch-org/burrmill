//! DuckDB as a CLI process rather than the bundled library, for `tpch`, `csv-ingest`, `nuthatch`,
//! `df-fold`, `engine-views` and `engine-sql` when `DUCKDB=<path to the duckdb CLI>` is set (#414): the bundled crate is pinned to the 1.5 line,
//! and the comparison has to be against the current release. Answers come back through a Parquet
//! file the CLI writes, read with this workspace's Arrow and encoded as Burrmill's rows are; times
//! are what the CLI's `.timer` reports for each statement, as datafusion-cli's are.

use std::path::Path;
use std::process::Command;
use std::time::Duration;

/// The CLI's `--version` line, e.g. `v2.0.1 (Cyanoptera) 8d78114e90`.
pub(crate) fn version(bin: &str) -> anyhow::Result<String> {
    let out = Command::new(bin)
        .args(["-no-agent", "--version"])
        .output()?;
    anyhow::ensure!(out.status.success(), "{bin} --version failed");
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Runs `script` in one CLI session, refusing on any error, and gives its stdout and the
/// session's peak RSS in MiB, from `wait4`.
fn session(bin: &str, script: &str) -> Result<(String, u64), String> {
    session_timed(bin, script).map(|(o, r, _)| (o, r))
}

/// [`session`], and the wall time from spawn to exit: the process start is in it, the script's
/// writing is not.
fn session_timed(bin: &str, script: &str) -> Result<(String, u64, Duration), String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let (f, out, err) = (
        dir.path().join("script.sql"),
        dir.path().join("stdout"),
        dir.path().join("stderr"),
    );
    std::fs::write(&f, script).map_err(|e| e.to_string())?;
    let file = |p: &Path| std::fs::File::create(p).map_err(|e| e.to_string());
    let at = std::time::Instant::now();
    let child = Command::new(bin)
        .args(["-no-agent", "-bail", "-init", "/dev/null", "-f"])
        .arg(&f)
        .stdout(file(&out)?)
        .stderr(file(&err)?)
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut status = 0;
    // SAFETY: an all-zero rusage is valid, and the pid is this process's own child, waited once.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    let pid = unsafe { libc::wait4(child.id() as libc::pid_t, &mut status, 0, &mut usage) };
    if pid < 0 {
        return Err(std::io::Error::last_os_error().to_string());
    }
    let wall = at.elapsed();
    let read = |p: &Path| std::fs::read_to_string(p).map_err(|e| e.to_string());
    let (out, err) = (read(&out)?, read(&err)?);
    if !libc::WIFEXITED(status) || libc::WEXITSTATUS(status) != 0 || err.contains("Error") {
        return Err(err
            .lines()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("duckdb failed")
            .to_string());
    }
    // Linux gives ru_maxrss in KiB.
    Ok((out, usage.ru_maxrss as u64 >> 10, wall))
}

/// The seconds `.timer` reported, in order, one for each statement after it was switched on.
fn timings(stdout: &str) -> Vec<f64> {
    stdout
        .lines()
        .filter_map(|l| l.split("Run Time (s): real ").nth(1))
        .filter_map(|l| l.split_whitespace().next()?.parse().ok())
        .collect()
}

/// The best of `runs` runs of `statements` after `setup`, in one session, their rows discarded.
/// A run is every statement once, and its time is theirs summed; the CLI times a line, so each
/// is written on one. Gives the session's peak RSS in MiB beside it.
pub(crate) fn best(
    bin: &str,
    setup: &str,
    statements: &[&str],
    runs: usize,
) -> Result<(Duration, u64), String> {
    let per_run = statements.len().max(1);
    let mut script = format!("{setup}\n.mode trash\n.timer on\n");
    for _ in 0..runs.max(1) {
        for s in statements {
            script += &format!("{};\n", one_line(s));
        }
    }
    let (out, rss) = session(bin, &script)?;
    let secs = timings(&out);
    let want = runs.max(1) * per_run;
    if secs.len() != want {
        return Err(format!("{} timings, expected {want}", secs.len()));
    }
    let best = secs
        .chunks(per_run)
        .map(|c| c.iter().sum::<f64>())
        .fold(f64::INFINITY, f64::min);
    Ok((Duration::from_secs_f64(best), rss))
}

/// `sql`'s rows after `setup`, encoded as [`crate::fuzz::burrmill_rows`] encodes Burrmill's, in
/// the order DuckDB gave them. DuckDB writes a `HUGEINT` to Parquet as a `DOUBLE`, so each such
/// column is cast first to `DECIMAL(38,0)`, which is what Burrmill's `HUGEINT` is.
pub(crate) fn rows(bin: &str, setup: &str, sql: &str) -> Result<Vec<String>, String> {
    let sql = one_line(sql);
    let (described, _) = session(
        bin,
        &format!("{setup}\n.mode list\n.separator \"\\t\"\n.headers off\nDESCRIBE ({sql});\n"),
    )?;
    let wide: Vec<String> = described
        .lines()
        .filter_map(|l| {
            let mut f = l.split('\t');
            let (name, ty) = (f.next()?, f.next()?);
            ty.ends_with("HUGEINT")
                .then(|| format!("CAST(\"{name}\" AS DECIMAL(38,0)) AS \"{name}\""))
        })
        .collect();
    let sql = if wide.is_empty() {
        sql
    } else {
        format!("SELECT * REPLACE ({}) FROM ({sql})", wide.join(", "))
    };
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let file = dir.path().join("answer.parquet");
    session(
        bin,
        &format!(
            "{setup}\nCOPY ({sql}) TO '{}' (FORMAT parquet, COMPRESSION snappy);\n",
            file.display()
        ),
    )?;
    read_rows(&file).map_err(|e| e.to_string())
}

fn read_rows(file: &Path) -> anyhow::Result<Vec<String>> {
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(file)?,
    )?
    .build()?;
    let mut out = Vec::new();
    for b in reader {
        for r in burrmill::df::encode::rows(&b?)? {
            out.push(r.to_string());
        }
    }
    Ok(out)
}

/// One fresh CLI process running `setup` and then `sql` once with its rows discarded: the wall time
/// from spawn to exit, process start and the statement's own time together (a cold start).
pub(crate) fn wall(bin: &str, setup: &str, sql: &str) -> Result<Duration, String> {
    let script = format!("{setup}\n.mode trash\n{};\n", one_line(sql));
    session_timed(bin, &script).map(|(_, _, wall)| wall)
}

/// One fresh CLI process running `sql` twice with its rows discarded, and the seconds `.timer`
/// gave the second: the statement alone, with the process and what it reads already warm.
pub(crate) fn second_run(bin: &str, setup: &str, sql: &str) -> Result<Duration, String> {
    let sql = one_line(sql);
    let script = format!("{setup}\n.mode trash\n{sql};\n.timer on\n{sql};\n");
    let (out, _) = session(bin, &script)?;
    match timings(&out).as_slice() {
        [t] => Ok(Duration::from_secs_f64(*t)),
        other => Err(format!("{} timings, expected 1", other.len())),
    }
}

/// The median of `runs` timed runs of `sql` after one untimed run, in one session, rows discarded,
/// and the session's peak RSS in MiB.
pub(crate) fn median(
    bin: &str,
    setup: &str,
    sql: &str,
    runs: usize,
) -> Result<(Duration, u64), String> {
    let sql = one_line(sql);
    let runs = runs.max(1);
    let mut script = format!("{setup}\n.mode trash\n{sql};\n.timer on\n");
    for _ in 0..runs {
        script += &format!("{sql};\n");
    }
    let (out, rss) = session(bin, &script)?;
    let mut secs = timings(&out);
    if secs.len() != runs {
        return Err(format!("{} timings, expected {runs}", secs.len()));
    }
    secs.sort_by(f64::total_cmp);
    Ok((Duration::from_secs_f64(secs[runs / 2]), rss))
}

/// Runs `script`, discarding its output: does DuckDB accept it?
pub(crate) fn exec(bin: &str, script: &str) -> Result<(), String> {
    session(bin, script).map(|_| ())
}

/// `sql` on one line, which is what the CLI times. Comments are dropped, since a `--` comment would
/// swallow the rest of the line once the newlines are gone; quoted text is kept as written, except
/// that a newline inside it becomes a space.
pub(crate) fn one_line(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut quote = None;
    while let Some(c) = chars.next() {
        match (quote, c) {
            (None, '-') if chars.peek() == Some(&'-') => {
                while chars.next_if(|&c| c != '\n').is_some() {}
            }
            (None, '/') if chars.peek() == Some(&'*') => {
                chars.next();
                let mut last = ' ';
                for c in chars.by_ref() {
                    if last == '*' && c == '/' {
                        break;
                    }
                    last = c;
                }
                out.push(' ');
            }
            _ => {
                match quote {
                    None if c == '\'' || c == '"' => quote = Some(c),
                    Some(q) if c == q => quote = None,
                    _ => {}
                }
                out.push(if c == '\n' { ' ' } else { c });
            }
        }
    }
    // The caller ends the statement itself, or puts it in parentheses.
    out.trim().trim_end_matches(';').trim_end().to_string()
}

/// The release this harness compares against, and nothing else.
pub(crate) const PINNED: &str = "v2.0.1";

/// `bin`'s `--version` line, refused unless it is the pinned release.
pub(crate) fn pinned_version(bin: &str) -> anyhow::Result<String> {
    let line = version(bin)?;
    anyhow::ensure!(
        line.split_whitespace().next() == Some(PINNED),
        "refusing {bin}: it reports {line:?}, and this benchmark runs only DuckDB {PINNED}"
    );
    Ok(line)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_line_drops_comments_and_keeps_quoted_text() {
        assert_eq!(
            one_line(
                "SELECT 1, -- one\n  '--not /* a */ comment' /* two\nlines */ FROM \"a--b\"\n"
            ),
            "SELECT 1,    '--not /* a */ comment'   FROM \"a--b\""
        );
        assert_eq!(one_line("SELECT 'it''s' -- x"), "SELECT 'it''s'");
        assert_eq!(one_line("SELECT 4-2, 4/2"), "SELECT 4-2, 4/2");
        assert_eq!(one_line("SELECT ';'; -- after"), "SELECT ';'");
    }

    #[test]
    fn timings_are_read_in_order() {
        let out =
            "Run Time (s): real 0.012 user 0.01 sys 0.0\nRun Time (s): real 1.500 user 1 sys 0\n";
        assert_eq!(timings(out), [0.012, 1.5]);
    }
}
