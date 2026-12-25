// The engine's identity for a host's reuse keys: any change to the source or the manifest (which
// pins DataFusion) changes it. FNV-1a, because a persisted key cannot ride on std's hasher.
use std::path::{Path, PathBuf};
use std::process::Command;

fn files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            files(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn find_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n == ".blood") {
                continue;
            }
            find_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

fn find_blood() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("BLOOD") {
        if path.is_empty() {
            return None;
        }
        return Some(PathBuf::from(path));
    }
    if Command::new("blood")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return Some(PathBuf::from("blood"));
    }
    let home = std::env::var_os("HOME")?;
    let fallback = PathBuf::from(home).join(".blood/bin/blood");
    fallback.is_file().then_some(fallback)
}

/// Compiles the Blood Q6 kernel to a static library when the `blood-kernels` feature is on.
/// Off, this does nothing at all and the crate needs no Blood toolchain.
fn build_blood_kernel() {
    println!("cargo:rerun-if-env-changed=BLOOD");
    if std::env::var_os("CARGO_FEATURE_BLOOD_KERNELS").is_none() {
        return;
    }
    let blood_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap()).join("blood");
    let mut sources = Vec::new();
    find_files(&blood_dir, &mut sources);
    sources.sort();
    for source in &sources {
        println!("cargo:rerun-if-changed={}", source.display());
    }

    let blood = find_blood().unwrap_or_else(|| {
        panic!(
            "the `blood-kernels` feature needs the Blood compiler (tested with Blood 0.0.22) and \
             none was found: set BLOOD=/path/to/blood, put `blood` on PATH, or install it at \
             ~/.blood/bin/blood. The default build does not need it."
        )
    });
    if blood != PathBuf::from("blood") && !blood.exists() {
        panic!(
            "the `blood-kernels` feature is enabled but BLOOD={} does not exist; unset it or \
             point it at the Blood compiler",
            blood.display()
        );
    }

    let out_dir = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let lib_path = out_dir.join("libburrmill_blood_kernels.a");
    let header_path = out_dir.join("burrmill_blood_kernels.h");
    let output = Command::new(&blood)
        .current_dir(&blood_dir)
        .args([
            "build",
            "burrmill_kernels",
            "--release",
            "--emit",
            "staticlib",
            "--emit-header",
        ])
        .arg(&header_path)
        .arg("-o")
        .arg(&lib_path)
        .output()
        .unwrap_or_else(|e| panic!("failed to run Blood compiler at {}: {e}", blood.display()));
    if !output.status.success() {
        panic!(
            "Blood kernel build failed with {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    if !lib_path.is_file() {
        panic!(
            "Blood kernel build reported success but {} was not created",
            lib_path.display()
        );
    }
    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=burrmill_blood_kernels");
}

fn main() {
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let mut all = vec![root.join("Cargo.toml")];
    files(&root.join("src"), &mut all);
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for p in &all {
        let rel = p
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .into_owned();
        for b in rel.bytes().chain(std::fs::read(p).unwrap()) {
            h = (h ^ b as u64).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    println!("cargo:rustc-env=BURRMILL_SOURCE_HASH={h:016x}");
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=Cargo.toml");
    println!("cargo:rerun-if-changed=build.rs");
    build_blood_kernel();
}
