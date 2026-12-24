//! Running one process and reading what it cost: wall time and peak RSS from `wait4`,
//! instructions from callgrind, heap allocations from DHAT.

use std::path::Path;
use std::process::Command;
use std::time::Instant;

pub struct Ran {
    pub stdout: String,
    pub stderr: String,
    pub wall_ms: f64,
    pub peak_rss_kib: u64,
}

/// A command with nothing of the caller's environment: its size alone moves instruction counts.
pub fn command(program: &str, home: &Path) -> Command {
    let mut c = Command::new(program);
    c.env_clear()
        .env("TZ", "UTC")
        .env("LANG", "C")
        .env("HOME", home);
    c.env("PATH", "/usr/local/bin:/usr/bin:/bin");
    for name in ["VALGRIND_LIB", "BURRMILL_GATE_INJECT"] {
        if let Some(v) = std::env::var_os(name) {
            c.env(name, v);
        }
    }
    c
}

/// Runs `command` to its end, refusing a failure.
pub fn run(mut command: Command) -> anyhow::Result<Ran> {
    let dir = tempfile::tempdir()?;
    let (out, err) = (dir.path().join("stdout"), dir.path().join("stderr"));
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::fs::File::create(&out)?)
        .stderr(std::fs::File::create(&err)?);
    let at = Instant::now();
    let child = command
        .spawn()
        .map_err(|e| anyhow::anyhow!("{:?}: {e}", command.get_program()))?;
    let mut status = 0;
    // SAFETY: a zeroed rusage is a valid one for `wait4` to fill.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: the child is ours and `Child` is not waited on afterwards.
    let reaped = unsafe { libc::wait4(child.id() as libc::pid_t, &mut status, 0, &mut usage) };
    let wall_ms = at.elapsed().as_secs_f64() * 1000.0;
    anyhow::ensure!(reaped > 0, "wait4 failed");
    let stderr = std::fs::read_to_string(&err)?;
    anyhow::ensure!(
        libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0,
        "{command:?} failed (status {status}): {stderr}"
    );
    Ok(Ran {
        stdout: std::fs::read_to_string(&out)?,
        stderr,
        wall_ms,
        // Linux gives ru_maxrss in KiB.
        peak_rss_kib: usage.ru_maxrss as u64,
    })
}

fn valgrind_binary() -> String {
    std::env::var("VALGRIND").unwrap_or_else(|_| "valgrind".to_string())
}

pub fn valgrind_version(home: &Path) -> anyhow::Result<String> {
    let mut c = command(&valgrind_binary(), home);
    c.arg("--version");
    Ok(run(c)?.stdout.trim().to_string())
}

/// `command`'s program and arguments under a valgrind tool, its environment kept.
fn under(command: &Command, tool: &[String], home: &Path) -> Command {
    let mut c = self::command(&valgrind_binary(), home);
    c.args(tool)
        .arg(command.get_program())
        .args(command.get_args());
    c
}

/// Instructions the whole process executed, every thread's. `options` are more of valgrind's.
pub fn instructions(target: &Command, home: &Path, options: &[&str]) -> anyhow::Result<u64> {
    let file = tempfile::NamedTempFile::new()?;
    let mut tool = vec![
        "--tool=callgrind".to_string(),
        "-q".to_string(),
        format!("--callgrind-out-file={}", file.path().display()),
    ];
    tool.extend(options.iter().map(|o| o.to_string()));
    run(under(target, &tool, home))?;
    let text = std::fs::read_to_string(file.path())?;
    text.lines()
        .find_map(|l| {
            l.strip_prefix("summary: ")
                .or_else(|| l.strip_prefix("totals: "))
        })
        .and_then(|n| n.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| anyhow::anyhow!("callgrind wrote no instruction total"))
}

/// The allocations DHAT saw a whole process make through `malloc` and its kin.
pub struct Heap {
    pub blocks: u64,
    pub bytes: u64,
    pub peak_bytes: u64,
}

pub fn heap(target: &Command, home: &Path) -> anyhow::Result<Heap> {
    let tool = [
        "--tool=dhat".to_string(),
        "--dhat-out-file=/dev/null".to_string(),
    ];
    let ran = run(under(target, &tool, home))?;
    // `==pid== Total:     1,234 bytes in 56 blocks`
    let line = |key: &str| -> anyhow::Result<(u64, u64)> {
        let words: Vec<u64> = ran
            .stderr
            .lines()
            .find_map(|l| l.split_once(key).map(|(_, rest)| rest))
            .unwrap_or("")
            .split_whitespace()
            .filter_map(|w| w.replace(',', "").parse().ok())
            .collect();
        match words[..] {
            [bytes, blocks] => Ok((bytes, blocks)),
            _ => anyhow::bail!("DHAT printed no {key} line"),
        }
    };
    let (bytes, blocks) = line(" Total:")?;
    let (peak_bytes, _) = line(" At t-gmax:")?;
    Ok(Heap {
        blocks,
        bytes,
        peak_bytes,
    })
}
