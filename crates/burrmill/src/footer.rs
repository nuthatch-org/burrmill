//! Footers whose `ARROW:schema` contradicts the Parquet schema, as a rewrite that carries the old
//! key over leaves them (#754). The Parquet schema is what the pages hold, so it wins.

use std::fs::File;
use std::sync::Arc;

use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::errors::Result;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

pub(crate) fn load(file: &File) -> Result<ArrowReaderMetadata> {
    from_metadata(Arc::new(
        ParquetMetaDataReader::new().parse_and_finish(file)?,
    ))
}

/// The hint where it fits, else the file without it; the first error if neither reads.
pub(crate) fn from_metadata(footer: Arc<ParquetMetaData>) -> Result<ArrowReaderMetadata> {
    ArrowReaderMetadata::try_new(Arc::clone(&footer), ArrowReaderOptions::new()).or_else(|first| {
        let native = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        ArrowReaderMetadata::try_new(footer, native).map_err(|_| first)
    })
}
