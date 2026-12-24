//! `LateTopK`: `SELECT <many columns> ... WHERE ... ORDER BY ... LIMIT k` over Parquet reads the
//! filter and sort columns first, and the other columns only for the k rows that win.
//!
//! The reader's own row filter cannot do this. It evaluates the `WHERE`, but which of the rows it
//! keeps are among the k is known only after the sort has seen them all, so every other column is
//! decoded for each row the `WHERE` keeps. ClickBench Q24 (`SELECT * ... WHERE URL LIKE
//! '%google%' ORDER BY EventTime LIMIT 10`) keeps 15K rows spread over the whole file, which
//! touches a page of nearly every column in every row group for ten rows of output.
//!
//! [`LateRowsExec`] takes the scan's place under the sort. It scans the columns the filters and
//! sort keys read, with each row's number in its file, keeps the k first rows by the sort keys,
//! then scans every column for those rows alone, through a [`ParquetAccessPlan`]. The filters and
//! the sort stay above it and see only rows that pass them.
//!
//! The first pass reads its columns in every row group. Where the file is laid out by the leading
//! sort key, the sort's own dynamic filter lets the scan it replaces skip most row groups, so
//! there, by the footers' statistics, it is that scan that runs.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, Scalar, UInt32Array};
use arrow::compute::kernels::cmp::{gt_eq, lt_eq};
use arrow::compute::{
    SortColumn, SortOptions, and, concat, concat_batches, filter_record_batch, lexsort_to_indices,
    take_record_batch,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result, Statistics};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{PartitionedFile, TableSchema};
use datafusion_datasource_parquet::source::ParquetSource;
use datafusion_datasource_parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{PhysicalExpr, PhysicalSortExpr, conjunction, split_conjunction};
use datafusion_physical_plan::common::spawn_buffered;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, replace_children_if_necessary,
};
use datafusion_session::PhysicalOptimizerRule;
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::RowNumber;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use tokio::sync::OnceCell;

/// The largest `LIMIT` read this way. Each row it keeps costs a page of every column.
const MAX_ROWS: usize = 1000;

/// How many columns the filters and sort keys must leave unread for two passes to be worth it.
const MIN_UNREAD: usize = 8;

/// The column of row numbers the first pass reads.
const ROW: &str = "__burrmill_row";

#[derive(Debug)]
pub(super) struct LateTopK(pub(super) super::deterministic::Flag);

impl PhysicalOptimizerRule for LateTopK {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Which of two rows that tie makes the k is this operator's choice and not the sort's.
        if self.0.load(Relaxed) {
            return Ok(plan);
        }
        Ok(plan
            .transform_up(|p| {
                let Some(sort) = p.downcast_ref::<SortExec>() else {
                    return Ok(Transformed::no(p));
                };
                let Some(k) = sort.fetch().filter(|k| (1..=MAX_ROWS).contains(k)) else {
                    return Ok(Transformed::no(p));
                };
                let order: Vec<PhysicalSortExpr> = sort.expr().iter().cloned().collect();
                let Some(input) = late(sort.input(), k, order, Vec::new())? else {
                    return Ok(Transformed::no(p));
                };
                Ok(Transformed::yes(replace_children_if_necessary(
                    p,
                    vec![input],
                )?))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "late_top_k"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `node` with its scan replaced by a [`LateRowsExec`], or `None` where the shape is not one it
/// reads. `order` and `filters` are what the plan above `node` sorts and filters by, over `node`'s
/// columns.
fn late(
    node: &Arc<dyn ExecutionPlan>,
    k: usize,
    mut order: Vec<PhysicalSortExpr>,
    mut filters: Vec<Arc<dyn PhysicalExpr>>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let input = if let Some(p) = node.downcast_ref::<ProjectionExec>() {
        let through =
            |e: &Arc<dyn PhysicalExpr>| substitute(e, &|c| Arc::clone(&p.expr()[c.index()].expr));
        for o in &mut order {
            o.expr = through(&o.expr)?;
        }
        for f in &mut filters {
            *f = through(f)?;
        }
        p.input()
    } else if let Some(f) = node.downcast_ref::<FilterExec>() {
        if f.fetch().is_some() {
            return Ok(None);
        }
        if let Some(kept) = f.projection().as_ref() {
            let schema = f.input().schema();
            let through = |e: &Arc<dyn PhysicalExpr>| {
                substitute(e, &|c| {
                    let i = kept[c.index()];
                    Arc::new(Column::new(schema.field(i).name(), i))
                })
            };
            for o in &mut order {
                o.expr = through(&o.expr)?;
            }
            for f in &mut filters {
                *f = through(f)?;
            }
        }
        filters.push(Arc::clone(f.predicate()));
        f.input()
    } else if node.is::<super::cancel::CancelExec>() {
        node.children()[0]
    } else {
        return Ok(LateRowsExec::try_new(node, k, order, filters)?.map(|e| Arc::new(e) as _));
    };
    match late(input, k, order, filters)? {
        Some(new) => Ok(Some(replace_children_if_necessary(
            Arc::clone(node),
            vec![new],
        )?)),
        None => Ok(None),
    }
}

/// `expr` with each column replaced by what `with` gives for it.
fn substitute(
    expr: &Arc<dyn PhysicalExpr>,
    with: &dyn Fn(&Column) -> Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    Arc::clone(expr)
        .transform_down(|e| match e.downcast_ref::<Column>() {
            Some(c) => Ok(Transformed::new(with(c), true, TreeNodeRecursion::Jump)),
            None => Ok(Transformed::no(e)),
        })
        .map(|t| t.data)
}

fn volatile(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|e| Ok(e.is_volatile_node()))
        .expect("the closure does not fail")
}

/// What the two passes share.
#[derive(Debug)]
struct Passes {
    /// The first pass: the columns `filters` and `order` read, then the row number. One partition
    /// for each file, or range of one, so that a row's partition names its file.
    keys: Arc<dyn ExecutionPlan>,
    /// The scan this replaces, without its dynamic filters.
    config: FileScanConfig,
    source: ParquetSource,
    files: Vec<PartitionedFile>,
    order: Vec<PhysicalSortExpr>,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    k: usize,
    /// The scan as it was planned, and the file column the leading sort key reads, if one.
    original: Arc<dyn ExecutionPlan>,
    lead: Option<String>,
    /// [`Passes::order_clustered`], asked once: it is a property of the files.
    clustered: OnceCell<bool>,
}

#[derive(Debug)]
pub(super) struct LateRowsExec {
    passes: Arc<Passes>,
    properties: Arc<PlanProperties>,
}

impl LateRowsExec {
    fn try_new(
        scan: &Arc<dyn ExecutionPlan>,
        k: usize,
        order: Vec<PhysicalSortExpr>,
        filters: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Option<Self>> {
        let Some(exec) = scan.downcast_ref::<DataSourceExec>() else {
            return Ok(None);
        };
        let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(None);
        };
        let Some(source) = config.file_source().downcast_ref::<ParquetSource>() else {
            return Ok(None);
        };
        // A scan already in order stops early by itself. With no filter the sort's own dynamic
        // filter already keeps the other columns to the rows that come near the top.
        if filters.is_empty()
            || config.limit.is_some()
            || config.preserve_order
            || exec.properties().output_ordering().is_some()
            || order.iter().any(|o| volatile(&o.expr))
            || filters.iter().any(volatile)
        {
            return Ok(None);
        }
        let table = source.table_schema();
        if !table.virtual_columns().is_empty() {
            return Ok(None);
        }
        // The table's column behind each of the scan's.
        let columns: Option<Vec<usize>> = match source.projection() {
            Some(p) => p
                .iter()
                .map(|e| e.expr.downcast_ref::<Column>().map(Column::index))
                .collect(),
            None => Some((0..table.table_schema().fields().len()).collect()),
        };
        let Some(columns) = columns else {
            return Ok(None);
        };
        let mut read: Vec<usize> = order
            .iter()
            .map(|o| &o.expr)
            .chain(&filters)
            .flat_map(collect_columns)
            .map(|c| c.index())
            .collect();
        read.sort_unstable();
        read.dedup();
        if columns.len() < read.len() + MIN_UNREAD {
            return Ok(None);
        }
        let Some(factory) = source.parquet_file_reader_factory() else {
            return Ok(None);
        };

        let fixed: Vec<Arc<dyn PhysicalExpr>> = source
            .filter()
            .iter()
            .flat_map(|p| {
                split_conjunction(p)
                    .into_iter()
                    .filter(|c| {
                        !c.exists(|e| Ok(e.is::<DynamicFilterPhysicalExpr>()))
                            .expect("the closure does not fail")
                    })
                    .map(Arc::clone)
                    .collect::<Vec<_>>()
            })
            .collect();
        let fixed = (!fixed.is_empty()).then(|| conjunction(fixed));

        let row = Arc::new(Field::new(ROW, DataType::Int64, false).with_extension_type(RowNumber));
        let numbered = TableSchema::builder(Arc::clone(table.file_schema()))
            .with_table_partition_cols(table.table_partition_cols().clone())
            .with_virtual_columns(vec![row])
            .build();
        let row_at = numbered.table_schema().fields().len() - 1;
        let unknown = Statistics::new_unknown(numbered.table_schema());
        let mut numbered = ParquetSource::new(numbered)
            .with_table_parquet_options(source.table_parquet_options().clone())
            .with_parquet_file_reader_factory(Arc::clone(factory));
        if let Some(fixed) = &fixed {
            numbered = numbered.with_predicate(Arc::clone(fixed));
        }
        let files: Vec<PartitionedFile> = config
            .file_groups
            .iter()
            .flat_map(|g| g.iter().cloned())
            .map(|mut f| {
                f.statistics = None;
                f
            })
            .collect();
        let projection: Vec<usize> = read.iter().map(|&i| columns[i]).chain([row_at]).collect();
        let keys = FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(numbered))
            .with_statistics(unknown)
            .with_output_ordering(Vec::new())
            .with_file_groups(one_each(&files))
            // Otherwise sibling partitions take files from one queue, and a row's partition
            // would not name its file.
            .with_preserve_order(true)
            .with_projection_indices(Some(projection))?
            .build();
        let keys: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(keys);

        let lead = order.first().and_then(|o| {
            let used: Vec<Column> = collect_columns(&o.expr).into_iter().collect();
            let [c] = used.as_slice() else {
                return None;
            };
            let field = table.file_schema().fields().get(columns[c.index()])?;
            Some(field.name().clone())
        });

        // The filters and keys, over the first pass's columns.
        let schema = keys.schema();
        let at = |e: &Arc<dyn PhysicalExpr>| {
            substitute(e, &|c| {
                let i = read.binary_search(&c.index()).expect("a column it reads");
                Arc::new(Column::new(schema.field(i).name(), i))
            })
        };
        let filters = filters.iter().map(at).collect::<Result<Vec<_>>>()?;
        let order = order
            .into_iter()
            .map(|o| Ok(PhysicalSortExpr::new(at(&o.expr)?, o.options)))
            .collect::<Result<Vec<_>>>()?;

        let source = match fixed {
            Some(fixed) => source.with_predicate(fixed),
            None => source.clone(),
        };
        Ok(Some(Self {
            passes: Arc::new(Passes {
                keys,
                config: config.clone(),
                source,
                files,
                order,
                filters,
                k,
                original: Arc::clone(scan),
                lead,
                clustered: OnceCell::new(),
            }),
            properties: Arc::clone(exec.properties()),
        }))
    }
}

fn external(e: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

fn one_each(files: &[PartitionedFile]) -> Vec<FileGroup> {
    files
        .iter()
        .map(|f| FileGroup::new(vec![f.clone()]))
        .collect()
}

impl Passes {
    /// The rows of `batch` that pass the filters, as their sort keys, `partition` and row number,
    /// cut to the first k.
    fn candidates(&self, batch: RecordBatch, partition: usize) -> Result<RecordBatch> {
        let mut batch = batch;
        for f in &self.filters {
            let keep = f.evaluate(&batch)?.into_array(batch.num_rows())?;
            batch = filter_record_batch(&batch, keep.as_boolean())?;
        }
        let rows = batch.num_rows();
        let mut arrays = Vec::with_capacity(self.order.len() + 2);
        for o in &self.order {
            arrays.push(o.expr.evaluate(&batch)?.into_array(rows)?);
        }
        arrays.push(Arc::new(UInt32Array::from(vec![partition as u32; rows])) as ArrayRef);
        arrays.push(Arc::clone(batch.column(batch.num_columns() - 1)));
        let fields: Vec<Field> = arrays
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(i.to_string(), a.data_type().clone(), true))
            .collect();
        self.first(&RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            arrays,
        )?)
    }

    /// The first k of `batch`'s candidates, ties going to the earlier file and row.
    fn first(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let ties = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let by: Vec<SortColumn> = batch
            .columns()
            .iter()
            .enumerate()
            .map(|(i, values)| SortColumn {
                values: Arc::clone(values),
                options: Some(self.order.get(i).map_or(ties, |o| o.options)),
            })
            .collect();
        let taken = take_record_batch(batch, &lexsort_to_indices(&by, Some(self.k))?)?;
        // A view taken from a batch holds on to the whole batch's strings.
        let columns = taken
            .columns()
            .iter()
            .map(|a| match a.data_type() {
                DataType::Utf8View => Arc::new(a.as_string_view().gc()) as ArrayRef,
                DataType::BinaryView => Arc::new(a.as_binary_view().gc()) as ArrayRef,
                _ => Arc::clone(a),
            })
            .collect();
        Ok(RecordBatch::try_new(taken.schema(), columns)?)
    }

    /// The k winning rows as (partition, row number).
    async fn winners(self: &Arc<Self>, ctx: &Arc<TaskContext>) -> Result<Vec<(usize, u64)>> {
        let token = super::cancel::statement_token(ctx);
        let at_once = ctx.session_config().target_partitions().max(1);
        let mut found = futures::stream::iter(0..self.files.len())
            .map(|partition| {
                let passes = Arc::clone(self);
                let input = self.keys.execute(partition, Arc::clone(ctx));
                let token = token.clone();
                async move {
                    let input = input?;
                    let schema = input.schema();
                    let batches = input.map(move |batch| {
                        if token.is_cancelled() {
                            return Err(DataFusionError::Execution("cancelled".into()));
                        }
                        passes.candidates(batch?, partition)
                    });
                    // Spawned, so the filters and each batch's sort run beside the decode. The
                    // schema is the input's in name only: the batches are candidates.
                    let batches = Box::pin(RecordBatchStreamAdapter::new(schema, batches));
                    Ok::<_, DataFusionError>(spawn_buffered(batches, 2))
                }
            })
            .buffer_unordered(at_once)
            .try_flatten_unordered(at_once);
        let mut best: Option<RecordBatch> = None;
        while let Some(batch) = found.try_next().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            best = Some(match best {
                Some(b) => self.first(&concat_batches(&b.schema(), [&b, &batch])?)?,
                None => batch,
            });
        }
        let Some(best) = best else {
            return Ok(Vec::new());
        };
        let n = best.num_columns();
        let partitions = best
            .column(n - 2)
            .as_primitive::<arrow::datatypes::UInt32Type>();
        let rows: &Int64Array = best.column(n - 1).as_primitive();
        Ok((0..best.num_rows())
            .map(|i| (partitions.value(i) as usize, rows.value(i) as u64))
            .collect())
    }

    /// Whether the row groups hold separate ranges of the leading sort key, so that a scan in
    /// their order soon has its k rows and can skip the rest: each range meets, on average, no
    /// more than a quarter of them.
    async fn order_clustered(&self) -> Result<bool> {
        let Some(lead) = &self.lead else {
            return Ok(false);
        };
        let schema = self.source.table_schema().file_schema();
        let factory = self
            .source
            .parquet_file_reader_factory()
            .expect("checked when planned");
        let unmetered = ExecutionPlanMetricsSet::new();
        let (mut mins, mut maxes) = (Vec::new(), Vec::new());
        let mut seen = HashSet::new();
        for file in &self.files {
            if !seen.insert(&file.object_meta.location) {
                continue;
            }
            let footer = factory
                .create_reader(0, file.clone(), None, &unmetered)?
                .get_metadata(None)
                .await
                .map_err(external)?;
            let statistics =
                StatisticsConverter::try_new(lead, schema, footer.file_metadata().schema_descr())
                    .map_err(external)?;
            mins.push(
                statistics
                    .row_group_mins(footer.row_groups())
                    .map_err(external)?,
            );
            maxes.push(
                statistics
                    .row_group_maxes(footer.row_groups())
                    .map_err(external)?,
            );
        }
        let all =
            |arrays: &[ArrayRef]| concat(&arrays.iter().map(|a| a.as_ref()).collect::<Vec<_>>());
        let (mins, maxes) = (all(&mins)?, all(&maxes)?);
        let groups = mins.len();
        let mut met = 0;
        for i in 0..groups {
            // A group with no statistics compares as null and counts for nothing, so it is
            // counted as meeting every group instead.
            if mins.is_null(i) || maxes.is_null(i) {
                met += groups;
                continue;
            }
            let from_below = lt_eq(&mins, &Scalar::new(maxes.slice(i, 1)))?;
            let from_above = gt_eq(&maxes, &Scalar::new(mins.slice(i, 1)))?;
            met += and(&from_below, &from_above)?.true_count();
        }
        Ok(met.saturating_mul(4) <= groups.saturating_mul(groups))
    }

    /// The scan's columns for `winners` alone.
    async fn rows(
        self: Arc<Self>,
        ctx: Arc<TaskContext>,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        let winners = self.winners(&ctx).await?;
        // Ranges of one file number their rows from the file's start, so their winners go
        // together. The same file listed twice without ranges is two files.
        let mut wanted: Vec<(usize, Vec<u64>)> = Vec::new();
        for (partition, row) in winners {
            let file = &self.files[partition];
            let of = match file.range {
                None => partition,
                Some(_) => self
                    .files
                    .iter()
                    .position(|f| {
                        f.range.is_some() && f.object_meta.location == file.object_meta.location
                    })
                    .unwrap_or(partition),
            };
            match wanted.iter_mut().find(|(f, _)| *f == of) {
                Some((_, rows)) => rows.push(row),
                None => wanted.push((of, vec![row])),
            }
        }
        if wanted.is_empty() {
            return Ok(futures::stream::empty().boxed());
        }
        let factory = self
            .source
            .parquet_file_reader_factory()
            .expect("checked when planned");
        let unmetered = ExecutionPlanMetricsSet::new();
        let mut files = Vec::with_capacity(wanted.len());
        for (of, mut rows) in wanted {
            rows.sort_unstable();
            let mut file = self.files[of].clone();
            file.range = None;
            let footer = factory
                .create_reader(0, file.clone(), None, &unmetered)?
                .get_metadata(None)
                .await
                .map_err(external)?;
            let mut plan = ParquetAccessPlan::new_none(footer.num_row_groups());
            let mut rows = rows.into_iter().peekable();
            let mut start = 0u64;
            for (i, group) in footer.row_groups().iter().enumerate() {
                let end = start + group.num_rows() as u64;
                let mut selection = Vec::new();
                let mut next = start;
                while let Some(row) = rows.next_if(|&r| r < end) {
                    selection.push(RowSelector::skip((row - next) as usize));
                    selection.push(RowSelector::select(1));
                    next = row + 1;
                }
                if !selection.is_empty() {
                    selection.push(RowSelector::skip((end - next) as usize));
                    let selection = RowSelection::from(selection);
                    plan.set(i, RowGroupAccess::Selection(selection));
                }
                start = end;
            }
            files.push(file.with_extension(plan));
        }
        let scan = FileScanConfigBuilder::from(self.config.clone())
            .with_source(Arc::new(self.source.clone()))
            .with_file_groups(one_each(&files))
            .build();
        let scan = DataSourceExec::from_data_source(scan);
        let streams = (0..files.len())
            .map(|i| Ok(spawn_buffered(scan.execute(i, Arc::clone(&ctx))?, 1)))
            .collect::<Result<Vec<_>>>()?;
        Ok(futures::stream::iter(streams).flatten().boxed())
    }
}

impl DisplayAs for LateRowsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let read: Vec<String> = self
            .passes
            .keys
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        write!(
            f,
            "LateRowsExec: rows={}, first_pass=[{}], columns={}",
            self.passes.k,
            read.join(", "),
            self.properties.eq_properties.schema().fields().len()
        )
    }
}

impl ExecutionPlan for LateRowsExec {
    fn name(&self) -> &str {
        "LateRowsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    // A leaf, so that no later rule takes its scan for one that is read once.
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema: SchemaRef = Arc::clone(self.properties.eq_properties.schema());
        let passes = Arc::clone(&self.passes);
        // Which way to read is one answer for every partition. The k rows are found once, over
        // every file, and come out of the first; the planned scan keeps its own partitions.
        let rows = futures::stream::once(async move {
            let clustered = *passes
                .clustered
                .get_or_try_init(|| passes.order_clustered())
                .await?;
            Ok::<_, DataFusionError>(if clustered {
                passes.original.execute(partition, ctx)?.boxed()
            } else if partition == 0 {
                Arc::clone(&passes).rows(ctx).await?
            } else {
                futures::stream::empty().boxed()
            })
        })
        .try_flatten()
        .boxed();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    // The scan's own, where the reader factory counts what either pass reads.
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.passes.source.metrics().clone_inner())
    }
}
