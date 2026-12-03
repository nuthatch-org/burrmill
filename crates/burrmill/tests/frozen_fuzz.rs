//! 2,000 statements from the bench's fuzz grammar, against DuckDB 1.5's answers frozen by value
//! (#496). They keep the shapes the differential fuzzer already found; new shapes are the
//! metamorphic and determinism checks' to find.

#[path = "support/frozen.rs"]
mod frozen;

use std::path::Path;

#[test]
fn fuzz_answers_as_frozen() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/frozen");
    let engine = burrmill::Engine::open_segments(&dir.join("fuzz")).expect("open");
    frozen::check_file(&dir.join("fuzz.jsonl"), |sql| {
        engine.sql(sql).map_err(|e| e.to_string())
    });
}
