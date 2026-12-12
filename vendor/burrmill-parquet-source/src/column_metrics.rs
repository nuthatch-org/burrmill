//! burrmill: per-column decode metrics for `EXPLAIN ANALYZE`.
//!
//! The reader decodes every projected column of a batch in one call, so a timer around it
//! cannot say which column took the time. Two things are reported instead:
//!
//! - always, per partition and off the batch path: `decode_time`, the time spent inside the
//!   reader's decode calls (one pair of clock reads a batch), and for every projected column
//!   `compressed_bytes[col]` and `uncompressed_bytes[col]`, the column chunks' sizes in the
//!   footer summed over the row groups the scan plan reads (counted once per file when it
//!   opens, not per batch);
//! - when a sample is asked for (`ParquetSource::with_column_decode_sample(n)`, one row group
//!   in `n` of each file), `sample_decode_time[col]` and `sample_rows[col]`: that row group's
//!   column decoded on its own, with only the decoder's time counted, not the read of its bytes.
//!   The sample ignores the scan's row filter and selection, so it is the cost of decoding the
//!   whole column, which is what a cut to the decode would save at most.
//!
//! Metrics print summed by name, so the column is part of the name, not a label.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use datafusion_common::{DataFusionError, Result};
use datafusion_physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricCategory, Time,
};
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;

/// One column's counters, shared by every file of the partition.
#[derive(Clone)]
struct Column {
    compressed: Count,
    uncompressed: Count,
    sample_time: Option<Time>,
    sample_rows: Option<Count>,
}

/// A partition's decode metrics: made once with the partition, so a file adds no metric.
#[derive(Clone)]
pub(crate) struct ColumnMetrics {
    metrics: ExecutionPlanMetricsSet,
    partition: usize,
    sample_every: usize,
    decode_time: Time,
    columns: Arc<Mutex<HashMap<String, Column>>>,
}

impl ColumnMetrics {
    pub(crate) fn new(
        partition: usize,
        metrics: &ExecutionPlanMetricsSet,
        sample_every: usize,
    ) -> Self {
        Self {
            metrics: metrics.clone(),
            partition,
            sample_every,
            decode_time: MetricBuilder::new(metrics).subset_time("decode_time", partition),
            columns: Arc::default(),
        }
    }

    fn column(&self, name: &str) -> Column {
        let mut columns = self.columns.lock().unwrap_or_else(|e| e.into_inner());
        columns
            .entry(name.to_string())
            .or_insert_with(|| {
                let b = || MetricBuilder::new(&self.metrics);
                let sampled = self.sample_every > 0;
                Column {
                    compressed: b()
                        .with_category(MetricCategory::Bytes)
                        .counter(format!("compressed_bytes[{name}]"), self.partition),
                    uncompressed: b()
                        .with_category(MetricCategory::Bytes)
                        .counter(format!("uncompressed_bytes[{name}]"), self.partition),
                    sample_time: sampled.then(|| {
                        b().subset_time(format!("sample_decode_time[{name}]"), self.partition)
                    }),
                    sample_rows: sampled.then(|| {
                        b().with_category(MetricCategory::Rows)
                            .counter(format!("sample_rows[{name}]"), self.partition)
                    }),
                }
            })
            .clone()
    }

    /// The scan's decode timer for one file.
    pub(crate) fn decode_time(&self) -> Time {
        self.decode_time.clone()
    }

    /// Counts the footer's sizes of the projected columns over `row_groups`, and picks the
    /// sample. Once per file.
    pub(crate) fn open(
        &self,
        mask: &ProjectionMask,
        metadata: &ArrowReaderMetadata,
        row_groups: impl Iterator<Item = usize>,
    ) -> ColumnSample {
        let parquet = metadata.metadata();
        let schema = parquet.file_metadata().schema_descr();
        let leaves: Vec<(usize, Column)> = (0..schema.num_columns())
            .filter(|&i| mask.leaf_included(i))
            .map(|i| (i, self.column(&schema.column(i).path().string())))
            .collect();
        let mut picked = Vec::new();
        for (n, rg) in row_groups.enumerate() {
            let group = parquet.row_group(rg);
            for (i, column) in &leaves {
                let chunk = group.column(*i);
                column
                    .compressed
                    .add(usize::try_from(chunk.compressed_size()).unwrap_or(0));
                column
                    .uncompressed
                    .add(usize::try_from(chunk.uncompressed_size()).unwrap_or(0));
            }
            if self.sample_every > 0 && n % self.sample_every == 0 {
                picked.push(rg);
            }
        }
        ColumnSample {
            metadata: metadata.clone(),
            leaves,
            row_groups: picked,
        }
    }
}

/// The row groups of one file to decode column by column, and where to put the answers.
pub(crate) struct ColumnSample {
    metadata: ArrowReaderMetadata,
    leaves: Vec<(usize, Column)>,
    row_groups: Vec<usize>,
}

impl ColumnSample {
    pub(crate) fn is_empty(&self) -> bool {
        self.row_groups.is_empty()
    }

    /// Decodes each sampled row group's projected columns one at a time from `reader`, timing
    /// the decoder alone.
    pub(crate) async fn run(self, reader: &mut dyn AsyncFileReader, batch_size: usize) -> Result<()> {
        let schema = self.metadata.metadata().file_metadata().schema_descr_ptr();
        for rg in self.row_groups {
            for (leaf, column) in &self.leaves {
                let mut decoder = ParquetPushDecoderBuilder::new_with_metadata(self.metadata.clone())
                    .with_projection(ProjectionMask::leaves(&schema, [*leaf]))
                    .with_batch_size(batch_size)
                    .with_row_groups(vec![rg])
                    .build()
                    .map_err(DataFusionError::from)?;
                let (mut spent, mut rows) = (std::time::Duration::ZERO, 0);
                loop {
                    let t = Instant::now();
                    let step = decoder.try_decode().map_err(DataFusionError::from)?;
                    spent += t.elapsed();
                    match step {
                        DecodeResult::NeedsData(ranges) => {
                            let data = reader
                                .get_byte_ranges(ranges.clone())
                                .await
                                .map_err(DataFusionError::from)?;
                            decoder
                                .push_ranges(ranges, data)
                                .map_err(DataFusionError::from)?;
                        }
                        DecodeResult::Data(batch) => rows += batch.num_rows(),
                        DecodeResult::Finished => break,
                    }
                }
                if let (Some(time), Some(count)) = (&column.sample_time, &column.sample_rows) {
                    time.add_duration(spent);
                    count.add(rows);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_registered_once_for_every_file_of_a_partition() {
        let set = ExecutionPlanMetricsSet::new();
        let m = ColumnMetrics::new(0, &set, 0);
        m.column("a").compressed.add(3);
        m.column("a").compressed.add(4);
        let total = set
            .clone_inner()
            .sum_by_name("compressed_bytes[a]")
            .map(|v| v.as_usize());
        assert_eq!(total, Some(7));
        assert_eq!(
            set.clone_inner()
                .iter()
                .filter(|x| x.value().name() == "compressed_bytes[a]")
                .count(),
            1
        );
    }
}
