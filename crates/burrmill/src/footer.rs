//! Reading a footer whose `ARROW:schema` no longer describes the file (#754). The vendored scan
//! carries its own copy for the DataFusion path.

#[cfg(feature = "datafusion")]
use std::sync::Arc;

use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::errors::{ParquetError, Result};
#[cfg(feature = "datafusion")]
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::ChunkReader;

/// Only parquet's reconciliation error: an undecodable hint or a bad footer stays an error.
fn stale(e: &ParquetError) -> bool {
    matches!(e, ParquetError::ArrowError(m) if m.starts_with("incompatible arrow schema"))
}

fn or_native<T>(read: impl Fn(ArrowReaderOptions) -> Result<T>) -> Result<T> {
    match read(ArrowReaderOptions::new()) {
        Err(e) if stale(&e) => {
            read(ArrowReaderOptions::new().with_skip_arrow_metadata(true)).map_err(|_| e)
        }
        read => read,
    }
}

pub(crate) fn load(file: &impl ChunkReader) -> Result<ArrowReaderMetadata> {
    or_native(|options| ArrowReaderMetadata::load(file, options))
}

#[cfg(feature = "datafusion")]
pub(crate) fn of(footer: Arc<ParquetMetaData>) -> Result<ArrowReaderMetadata> {
    or_native(|options| ArrowReaderMetadata::try_new(Arc::clone(&footer), options))
}
