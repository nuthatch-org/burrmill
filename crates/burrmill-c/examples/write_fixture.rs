//! Writes the Parquet directory the binding examples (`examples/{ocaml,gleam,zig}`) query.
//!
//! cargo run -p burrmill-c --example write_fixture -- DIR

use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).ok_or("usage: write_fixture DIR")?;
    std::fs::create_dir_all(&dir)?;
    for (file, addrs, values) in [
        ("part-0.parquet", ["alice", "bob"], [Some(40), None]),
        ("part-1.parquet", ["alice", "carol"], [Some(2), Some(7)]),
    ] {
        let batch = RecordBatch::try_from_iter([
            (
                "addr",
                Arc::new(StringArray::from(addrs.to_vec())) as ArrayRef,
            ),
            (
                "value",
                Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
            ),
        ])?;
        let out = std::fs::File::create(Path::new(&dir).join(file))?;
        let mut writer = ArrowWriter::try_new(out, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
    }
    Ok(())
}
