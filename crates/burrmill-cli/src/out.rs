//! `--out FILE`: the answer is written beside the file and renamed over it once whole, so a write
//! that fails leaves what was there. A stream (a pipe, a device, `/dev/stdout`) is written in place.

use std::fs::{File, Metadata, OpenOptions};
use std::io::{BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};

/// Writes what `fill` produces to `path`.
pub fn write(
    path: &Path,
    fill: impl FnOnce(&mut BufWriter<File>) -> Result<(), String>,
) -> Result<(), String> {
    let at = |e: std::io::Error| format!("{}: {e}", path.display());
    let (target, stream) = follow(path);
    let old = match std::fs::metadata(path) {
        Ok(m) => Some(m),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => return Err(at(e)),
    };
    if stream || old.as_ref().is_some_and(|m| !m.is_file()) {
        let mut w = BufWriter::new(File::create(path).map_err(at)?);
        fill(&mut w)?;
        return w.flush().map_err(at);
    }
    // A rename needs only the directory's permission: still refuse a file we may not write.
    if old.is_some() {
        OpenOptions::new().write(true).open(&target).map_err(at)?;
    }
    let (temp, file) = Temp::beside(&target, old.is_some()).map_err(at)?;
    let mut w = BufWriter::new(file);
    fill(&mut w)?;
    let file = w.into_inner().map_err(|e| at(e.into_error()))?;
    if let Some(old) = &old {
        keep(&file, old).map_err(at)?;
    }
    // Some filesystems report a full disk or quota only here.
    file.sync_all().map_err(at)?;
    drop(file);
    std::fs::rename(&temp.0, &target).map_err(at)
}

/// The file `path` leads to through its symlinks, which need not exist, and whether any step is
/// under `/dev` or `/proc`: `/dev/stdout` redirected to a file looks like any file, but renaming
/// over it would leave the descriptor on the old one.
fn follow(path: &Path) -> (PathBuf, bool) {
    let mut p = path.to_path_buf();
    let mut stream = false;
    // Linux's own limit; `metadata` reports a loop.
    for _ in 0..40 {
        let real = match (parent(&p).canonicalize(), p.file_name()) {
            (Ok(dir), Some(name)) => dir.join(name),
            _ => p.clone(),
        };
        stream |= (real.starts_with("/dev") && !real.starts_with("/dev/shm"))
            || real.starts_with("/proc");
        match std::fs::read_link(&p) {
            Ok(to) => p = parent(&p).join(to),
            Err(_) => break,
        }
    }
    (p, stream)
}

fn parent(p: &Path) -> &Path {
    p.parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// The owner, where we may give it, and the permissions of the file being replaced.
fn keep(file: &File, old: &Metadata) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, fchown};
        // Only root can give a file away; anyone else keeps the group if they are in it.
        if fchown(file, Some(old.uid()), Some(old.gid())).is_err() {
            let _ = fchown(file, None, Some(old.gid()));
        }
    }
    // After the owner: a chown clears the set-id bits.
    file.set_permissions(old.permissions())
}

/// A temporary file, removed when dropped. Once renamed there is nothing left to remove.
struct Temp(PathBuf);

impl Temp {
    /// A new file in `target`'s directory, hidden so that no directory table picks it up. One that
    /// replaces a file is private until it takes that file's permissions.
    fn beside(target: &Path, private: bool) -> std::io::Result<(Temp, File)> {
        let mut open = OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        if private {
            std::os::unix::fs::OpenOptionsExt::mode(&mut open, 0o600);
        }
        let mut n = 0u32;
        loop {
            let name = format!(".burrmill-{}-{n}.tmp", std::process::id());
            let path = parent(target).join(name);
            match open.open(&path) {
                Ok(f) => return Ok((Temp(path), f)),
                Err(e) if e.kind() == ErrorKind::AlreadyExists && n < 100 => n += 1,
                Err(e) => return Err(e),
            }
        }
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
