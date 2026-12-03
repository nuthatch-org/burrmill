//! The `dialect-parity` corpus, against DuckDB 1.5's answers frozen by value (#496). A `tag` names
//! the convention a statement leans on, so a deliberate change can find the fixtures it moves.

#[path = "support/frozen.rs"]
mod frozen;

use std::path::Path;

#[test]
fn dialect_answers_as_frozen() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/frozen");
    let engine = burrmill::Engine::open_nest(&dir.join("dialect")).expect("open");
    frozen::check_file(&dir.join("dialect.jsonl"), |sql| {
        engine.sql(sql).map_err(|e| e.to_string())
    });
}
