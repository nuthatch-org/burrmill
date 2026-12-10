//! `EXPLAIN ANALYZE` metrics for the operators that only move or copy batches: `elapsed_compute`,
//! rows in and out, and the bytes they copy. Without them the copies show up nowhere in a profile.

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use datafusion_physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};

/// A metric set one operator owns; each partition's [`Probe`] adds to it.
#[derive(Debug, Default)]
pub(super) struct Meter(ExecutionPlanMetricsSet);

impl Meter {
    pub(super) fn probe(&self, partition: usize) -> Probe {
        let b = || MetricBuilder::new(&self.0);
        Probe {
            elapsed: b().elapsed_compute(partition),
            rows_in: b().counter("input_rows", partition),
            rows_out: b().output_rows(partition),
            bytes_copied: b().counter("bytes_copied", partition),
        }
    }

    pub(super) fn snapshot(&self) -> Option<MetricsSet> {
        Some(self.0.clone_inner())
    }
}

/// One partition's counters. Cheap to clone into a stream's closure.
#[derive(Clone, Debug)]
pub(super) struct Probe {
    pub(super) elapsed: Time,
    pub(super) rows_in: Count,
    pub(super) rows_out: Count,
    pub(super) bytes_copied: Count,
}

impl Probe {
    /// Counts `batch` as read.
    pub(super) fn read(&self, batch: &RecordBatch) {
        self.rows_in.add(batch.num_rows());
    }

    /// Counts `batch` as put out.
    pub(super) fn put(&self, batch: &RecordBatch) {
        self.rows_out.add(batch.num_rows());
    }

    /// Counts the memory of `columns` as copied.
    pub(super) fn copied<'a>(&self, columns: impl IntoIterator<Item = &'a dyn Array>) {
        self.bytes_copied
            .add(columns.into_iter().map(|c| c.get_array_memory_size()).sum());
    }
}
