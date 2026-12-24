//! `GraceHashJoinExec`: a hash join whose build side does not fit, partitioned to disk (#435).
//!
//! The sort-merge fallback ([`super::spillingjoins`]) sorts both sides whole, which at TPC-H SF100
//! left Q21 under 2 GiB at 23 times DuckDB's time. This join writes each input partition's two
//! sides to the spill directory in buckets by a hash of the join keys, then joins one bucket's
//! build side with its probe side at a time, with DataFusion's own hash join, so each row is
//! written and read once and no side is sorted.
//!
//! Rows of one key share a bucket on both sides, so every join type answers as it does over the
//! whole inputs; a NULL key goes to a bucket like any other and the hash join treats it as it
//! would. A null-aware anti join is not given to this operator.
//!
//! A bucket whose build side is still over its share of the pool is partitioned again with another
//! hash. One that hashing cannot split, a single key's rows, is sorted and merged as before, and so
//! is one the pool refuses the hash join before it has answered a row.
//!
//! Nothing is kept in memory between the two passes: a bucket that would have fit is written too.

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::compute::{SortOptions, concat_batches, take_record_batch};
use arrow::datatypes::SchemaRef;
use datafusion_common::hash_utils::{RandomState, create_hashes};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{SpillFile, TaskContext};
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::{EquivalenceProperties, LexOrdering, PhysicalSortExpr};
use datafusion_physical_plan::joins::utils::JoinFilter;
use datafusion_physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, SpillMetrics,
};
use datafusion_physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    InputDistributionRequirements, PhysicalExpr, PlanProperties, SendableRecordBatchStream,
    SpillManager,
};
use futures::{StreamExt, TryStreamExt};

use crate::CancelToken;

/// The most times a bucket is partitioned again before it is sorted and merged.
const LEVELS: usize = 3;

/// What a row costs a hash table beside its columns: the chain, the bucket and the visited bit,
/// roughly.
const ROW_OVERHEAD: u64 = 32;

#[derive(Debug)]
pub(super) struct GraceHashJoinExec {
    /// The join over the two inputs, partitioned on the keys. Never executed itself.
    join: Arc<HashJoinExec>,
    /// Bytes a bucket's build side may hold in a hash table: all partitions' together.
    build_bytes: u64,
    metrics: ExecutionPlanMetricsSet,
    props: Arc<PlanProperties>,
}

impl GraceHashJoinExec {
    /// `join` in [`PartitionMode::Partitioned`], with the build sides of all partitions'
    /// buckets to share `build_bytes`.
    pub(super) fn new(join: HashJoinExec, build_bytes: u64) -> Self {
        // Buckets are answered one after another, so no order of either input survives.
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(join.schema()),
            join.properties().output_partitioning().clone(),
            join.properties().emission_type,
            join.properties().boundedness,
        ));
        Self {
            join: Arc::new(join),
            build_bytes,
            metrics: ExecutionPlanMetricsSet::new(),
            props,
        }
    }

    pub(super) fn filter(&self) -> Option<&JoinFilter> {
        self.join.filter()
    }

    /// This join with another filter over the same columns.
    pub(super) fn with_filter(&self, filter: Option<JoinFilter>) -> Result<Self> {
        let join = self.join.builder().with_filter(filter).build()?;
        Ok(Self::new(join, self.build_bytes))
    }
}

impl DisplayAs for GraceHashJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let on: Vec<String> = self
            .join
            .on()
            .iter()
            .map(|(l, r)| format!("({l}, {r})"))
            .collect();
        write!(
            f,
            "GraceHashJoinExec: join_type={:?}, on=[{}]",
            self.join.join_type(),
            on.join(", ")
        )?;
        if let Some(filter) = self.join.filter() {
            write!(f, ", filter={}", filter.expression())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for GraceHashJoinExec {
    fn name(&self) -> &str {
        "GraceHashJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.join.input_distribution_requirements()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.join.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.join.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let join = self
            .join
            .builder()
            .with_new_children(children)?
            .recompute_properties()
            .build()?;
        Ok(Arc::new(Self::new(join, self.build_bytes)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let partitions = self.join.left().output_partitioning().partition_count();
        if partitions != self.join.right().output_partitioning().partition_count() {
            return internal_err!("GraceHashJoinExec's inputs are partitioned differently");
        }
        let (left_keys, right_keys): (Vec<_>, Vec<_>) = self.join.on().iter().cloned().unzip();
        let run = Run {
            join: Arc::clone(&self.join),
            limit: self.build_bytes / partitions.max(1) as u64,
            // Each open or unread file holds a descriptor, in every partition of the join.
            fanout: (128 / partitions.max(1)).clamp(8, 32),
            token: super::cancel::statement_token(&ctx),
            spills: SpillMetrics::new(&self.metrics, partition),
            baseline: BaselineMetrics::new(&self.metrics, partition),
            reservation: MemoryConsumer::new(format!("GraceHashJoin[{partition}]"))
                .with_can_spill(true)
                .register(ctx.memory_pool()),
            work: VecDeque::new(),
            current: None,
            partition,
            ctx,
        };
        let schema = self.join.schema();
        let start = Start {
            left_keys,
            right_keys,
        };
        let out = futures::stream::try_unfold((run, Some(start)), |(mut run, start)| async move {
            if let Some(start) = start {
                run.partition_inputs(start).await?;
            }
            Ok::<_, DataFusionError>(run.next().await?.map(|b| (b, (run, None))))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out)))
    }
}

struct Start {
    left_keys: Vec<Arc<dyn PhysicalExpr>>,
    right_keys: Vec<Arc<dyn PhysicalExpr>>,
}

/// One bucket of one side, on disk.
#[derive(Clone, Default)]
struct Side {
    file: Option<Arc<dyn SpillFile>>,
    rows: u64,
    bytes: u64,
}

impl Side {
    /// What a hash table of these rows would hold.
    fn built_bytes(&self) -> u64 {
        self.bytes + self.rows * ROW_OVERHEAD
    }
}

struct Work {
    build: Side,
    probe: Side,
    level: usize,
    /// Partitioning it again would not make it smaller.
    whole: bool,
}

/// The state of one output partition.
struct Run {
    join: Arc<HashJoinExec>,
    limit: u64,
    fanout: usize,
    token: CancelToken,
    spills: SpillMetrics,
    baseline: BaselineMetrics,
    /// The rows waiting to be written.
    reservation: MemoryReservation,
    work: VecDeque<Work>,
    current: Option<SendableRecordBatchStream>,
    partition: usize,
    ctx: Arc<TaskContext>,
}

/// One side's buckets as they are written.
struct Buckets {
    spills: SpillManager,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    level: usize,
    parts: Vec<Bucket>,
    held: usize,
    hashes: Vec<u64>,
}

/// Appends a batch to a bucket's file and answers the bytes its rows hold, or with none finishes
/// the file. DataFusion does not name the type of a file being written, so a closure holds it.
type Writer =
    Box<dyn FnMut(Option<&RecordBatch>) -> Result<(usize, Option<Arc<dyn SpillFile>>)> + Send>;

fn writer(spills: &SpillManager) -> Result<Writer> {
    let mut file = spills.create_in_progress_file("GraceHashJoinExec")?;
    Ok(Box::new(move |batch| match batch {
        Some(batch) => Ok((file.append_batch(batch)?, None)),
        None => Ok((0, file.finish()?)),
    }))
}

#[derive(Default)]
struct Bucket {
    waiting: Vec<RecordBatch>,
    waiting_rows: usize,
    waiting_bytes: usize,
    file: Option<Writer>,
    side: Side,
}

impl Run {
    fn check(&self) -> Result<()> {
        if self.token.is_cancelled() {
            return Err(DataFusionError::Execution("cancelled".into()));
        }
        Ok(())
    }

    fn buckets(
        &self,
        schema: SchemaRef,
        keys: Vec<Arc<dyn PhysicalExpr>>,
        level: usize,
    ) -> Buckets {
        Buckets {
            spills: SpillManager::new(self.ctx.runtime_env(), self.spills.clone(), schema),
            keys,
            level,
            parts: (0..self.fanout).map(|_| Bucket::default()).collect(),
            held: 0,
            hashes: Vec::new(),
        }
    }

    /// Writes `input` into `into`'s buckets and answers them.
    async fn scatter(
        &mut self,
        mut input: SendableRecordBatchStream,
        mut into: Buckets,
    ) -> Result<Vec<Side>> {
        while let Some(batch) = input.next().await {
            self.check()?;
            self.add(&mut into, batch?)?;
        }
        for i in 0..into.parts.len() {
            self.flush(&mut into, i)?;
        }
        into.parts
            .into_iter()
            .map(|mut b| {
                if let Some(mut file) = b.file.take() {
                    b.side.file = file(None)?.1;
                }
                Ok(b.side)
            })
            .collect()
    }

    fn add(&mut self, into: &mut Buckets, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let keys = into
            .keys
            .iter()
            .map(|k| k.evaluate(&batch)?.into_array(rows))
            .collect::<Result<Vec<ArrayRef>>>()?;
        into.hashes.clear();
        into.hashes.resize(rows, 0);
        create_hashes(&keys, &RandomState::with_seed(0x435), &mut into.hashes)?;
        let fanout = into.parts.len();
        let mut picked = vec![Vec::new(); fanout];
        for (row, &h) in into.hashes.iter().enumerate() {
            picked[bucket_of(h, into.level, fanout)].push(row as u32);
        }
        for (i, rows) in picked.into_iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            let part = compact(take_record_batch(&batch, &UInt32Array::from(rows))?)?;
            let bytes = part.get_array_memory_size();
            if self.reservation.try_grow(bytes).is_err() {
                for j in 0..fanout {
                    self.flush(into, j)?;
                }
                // Refused still, the rows are written without waiting.
                if self.reservation.try_grow(bytes).is_err() {
                    into.parts[i].waiting_rows += part.num_rows();
                    into.parts[i].waiting.push(part);
                    self.flush(into, i)?;
                    continue;
                }
            }
            into.held += bytes;
            let b = &mut into.parts[i];
            b.waiting_bytes += bytes;
            b.waiting_rows += part.num_rows();
            b.waiting.push(part);
            if b.waiting_rows >= self.ctx.session_config().batch_size() {
                self.flush(into, i)?;
            }
        }
        // Rows waiting are not to crowd out the hash joins of the other partitions.
        if into.held as u64 > self.limit {
            for j in 0..fanout {
                self.flush(into, j)?;
            }
        }
        Ok(())
    }

    /// Writes bucket `i`'s waiting rows to its file.
    fn flush(&mut self, into: &mut Buckets, i: usize) -> Result<()> {
        let b = &mut into.parts[i];
        if b.waiting.is_empty() {
            return Ok(());
        }
        let batch = concat_batches(into.spills.schema(), &b.waiting)?;
        b.waiting.clear();
        let file = match &mut b.file {
            Some(f) => f,
            None => b.file.insert(writer(&into.spills)?),
        };
        let (bytes, _) = file(Some(&batch))?;
        b.side.rows += b.waiting_rows as u64;
        b.side.bytes += bytes as u64;
        b.waiting_rows = 0;
        let held = std::mem::take(&mut b.waiting_bytes);
        into.held -= held;
        self.reservation.shrink(held);
        Ok(())
    }

    async fn partition_inputs(&mut self, start: Start) -> Result<()> {
        let (left, right) = (Arc::clone(self.join.left()), Arc::clone(self.join.right()));
        let buckets = self.buckets(left.schema(), start.left_keys, 0);
        let input = left.execute(self.partition, Arc::clone(&self.ctx))?;
        let build = self.scatter(input, buckets).await?;
        let buckets = self.buckets(right.schema(), start.right_keys, 0);
        let input = right.execute(self.partition, Arc::clone(&self.ctx))?;
        let probe = self.scatter(input, buckets).await?;
        self.work.extend(
            build
                .into_iter()
                .zip(probe)
                .filter(|(b, p)| b.rows + p.rows > 0)
                .map(|(build, probe)| Work {
                    build,
                    probe,
                    level: 0,
                    whole: false,
                }),
        );
        Ok(())
    }

    /// The next batch of the join, or `None` once every bucket has answered.
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            self.check()?;
            if let Some(current) = &mut self.current {
                match current.try_next().await? {
                    Some(batch) => {
                        self.baseline.record_output(batch.num_rows());
                        return Ok(Some(batch));
                    }
                    None => self.current = None,
                }
            }
            let Some(work) = self.work.pop_front() else {
                self.baseline.done();
                return Ok(None);
            };
            if work.build.built_bytes() <= self.limit {
                self.current = Some(self.hash_join(work.build, work.probe).await?);
            } else if work.whole || work.level + 1 >= LEVELS {
                self.current = Some(self.sort_merge_join(work.build, work.probe)?);
            } else {
                self.split(work).await?;
            }
        }
    }

    /// Partitions an over-large bucket again, ahead of the buckets still waiting.
    async fn split(&mut self, work: Work) -> Result<()> {
        let level = work.level + 1;
        let (left_keys, right_keys) = self.join.on().iter().cloned().unzip();
        let (left, right) = (self.join.left().schema(), self.join.right().schema());
        let rows = work.build.rows;
        let buckets = self.buckets(Arc::clone(&left), left_keys, level);
        let input = read(&buckets.spills, work.build.file)?;
        let build = self.scatter(input, buckets).await?;
        let buckets = self.buckets(right, right_keys, level);
        let input = read(&buckets.spills, work.probe.file)?;
        let probe = self.scatter(input, buckets).await?;
        for (build, probe) in build.into_iter().zip(probe).rev() {
            if build.rows + probe.rows == 0 {
                continue;
            }
            let whole = build.rows == rows;
            self.work.push_front(Work {
                build,
                probe,
                level,
                whole,
            });
        }
        Ok(())
    }

    /// The two sides of a bucket as one-partition plans.
    fn sources(&self, build: Side, probe: Side) -> Result<[Arc<dyn ExecutionPlan>; 2]> {
        let source = |schema: SchemaRef, side: Side| -> Result<Arc<dyn ExecutionPlan>> {
            let spills = SpillManager::new(
                self.ctx.runtime_env(),
                self.spills.clone(),
                Arc::clone(&schema),
            );
            Ok(Arc::new(StreamingTableExec::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Spilled {
                    spills,
                    file: side.file,
                })],
                None,
                Vec::<LexOrdering>::new(),
                false,
                None,
            )?))
        };
        Ok([
            source(self.join.left().schema(), build)?,
            source(self.join.right().schema(), probe)?,
        ])
    }

    /// A bucket's hash join, or its sort-merge join where the pool refuses the hash table.
    async fn hash_join(&mut self, build: Side, probe: Side) -> Result<SendableRecordBatchStream> {
        let [left, right] = self.sources(build.clone(), probe.clone())?;
        let join = self
            .join
            .builder()
            .with_new_children(vec![left, right])?
            .with_partition_mode(PartitionMode::CollectLeft)
            .reset_state()
            .build()?;
        let mut stream = join.execute(0, Arc::clone(&self.ctx))?;
        // The table is built before the first row is answered.
        match stream.next().await {
            Some(Err(e)) if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) => {
                drop(stream);
                self.sort_merge_join(build, probe)
            }
            first => {
                let schema = stream.schema();
                let rest = futures::stream::iter(first).chain(stream);
                Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rest)))
            }
        }
    }

    fn sort_merge_join(&self, build: Side, probe: Side) -> Result<SendableRecordBatchStream> {
        let [left, right] = self.sources(build, probe)?;
        let sorted = |input: Arc<dyn ExecutionPlan>, keys: Vec<&Arc<dyn PhysicalExpr>>| {
            let order = keys.into_iter().map(|k| PhysicalSortExpr {
                expr: Arc::clone(k),
                options: SortOptions::default(),
            });
            let Some(order) = LexOrdering::new(order) else {
                return internal_err!("a join with no keys");
            };
            Ok(Arc::new(SortExec::new(order, input)) as Arc<dyn ExecutionPlan>)
        };
        let on = self.join.on();
        let left = sorted(left, on.iter().map(|(l, _)| l).collect())?;
        let right = sorted(right, on.iter().map(|(_, r)| r).collect())?;
        let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
            left,
            right,
            on.to_vec(),
            self.join.filter().cloned(),
            *self.join.join_type(),
            vec![SortOptions::default(); on.len()],
            self.join.null_equality(),
        )?);
        // The hash join's own projection, pushed into it, is put back above.
        let plan = match &self.join.projection {
            None => smj,
            Some(columns) => {
                let schema = smj.schema();
                let exprs = columns.iter().map(|&i| {
                    let name = schema.field(i).name();
                    ProjectionExpr::new(
                        Arc::new(Column::new(name, i)) as Arc<dyn PhysicalExpr>,
                        name.clone(),
                    )
                });
                Arc::new(ProjectionExec::try_new(exprs.collect::<Vec<_>>(), smj)?)
            }
        };
        plan.execute(0, Arc::clone(&self.ctx))
    }
}

/// `batch` with its view columns' strings in buffers of its own: a few rows taken of a batch would
/// otherwise hold, and be charged for, all of its strings.
fn compact(batch: RecordBatch) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|c| super::compactviews::gc_view(c).unwrap_or_else(|| Arc::clone(c)))
        .collect();
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &rows,
    )?)
}

/// The bucket of a key's hash at `level`, another at each level and none the repartitions' own.
fn bucket_of(hash: u64, level: usize, fanout: usize) -> usize {
    let salted = (hash ^ (level as u64).wrapping_mul(0xC2B2_AE3D_27D4_EB4F))
        .wrapping_mul(0x9E37_79B9_7F4A_7C15);
    ((salted >> 32) as usize) % fanout
}

/// The rows of a spilled bucket, none where nothing was written.
fn read(
    spills: &SpillManager,
    file: Option<Arc<dyn SpillFile>>,
) -> Result<SendableRecordBatchStream> {
    match file {
        Some(file) => spills.read_spill_as_stream_unbuffered(file, None),
        None => Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(spills.schema()),
            futures::stream::empty(),
        ))),
    }
}

/// A spilled bucket as a plan's one partition.
struct Spilled {
    spills: SpillManager,
    file: Option<Arc<dyn SpillFile>>,
}

impl fmt::Debug for Spilled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Spilled")
    }
}

impl PartitionStream for Spilled {
    fn schema(&self) -> &SchemaRef {
        self.spills.schema()
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        match read(&self.spills, self.file.clone()) {
            Ok(stream) => stream,
            Err(e) => Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(self.spills.schema()),
                futures::stream::once(async move { Err(e) }),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int64Array, StringViewArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::{JoinSide, JoinType, NullEquality};
    use datafusion_datasource::memory::MemorySourceConfig;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::BinaryExpr;
    use datafusion_physical_plan::joins::utils::ColumnIndex;

    use super::*;

    /// `rows` rows: a NULL key in 97, key 7 on every other row where `hot`, the rest distinct.
    fn input(prefix: &str, rows: i64, hot: bool) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{prefix}k"), DataType::Int64, true),
            Field::new(format!("{prefix}s"), DataType::Int64, false),
            Field::new(format!("{prefix}t"), DataType::Utf8View, false),
        ]));
        let batches: Vec<_> = (0..rows)
            .collect::<Vec<_>>()
            .chunks(500)
            .map(|chunk| {
                let k: Int64Array = chunk
                    .iter()
                    .map(|&i| match i {
                        i if i % 97 == 0 => None,
                        i if hot && i % 2 == 0 => Some(7),
                        i => Some(i % 3000),
                    })
                    .collect();
                let s: Int64Array = chunk.iter().map(|i| Some(i % 5)).collect();
                let t: StringViewArray = chunk
                    .iter()
                    .map(|i| Some(format!("a string too long to inline {i}")))
                    .collect();
                RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(s), Arc::new(t)])
                    .unwrap()
            })
            .collect();
        MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap()
    }

    /// `l.s <> r.s`, as Q21 has beside its key.
    fn filter() -> JoinFilter {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ls", DataType::Int64, false),
            Field::new("rs", DataType::Int64, false),
        ]));
        JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("ls", 0)),
                Operator::NotEq,
                Arc::new(Column::new("rs", 1)),
            )),
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Right,
                },
            ],
            schema,
        )
    }

    fn template(
        join_type: JoinType,
        hot: bool,
        filtered: bool,
        projection: Option<Vec<usize>>,
    ) -> HashJoinExec {
        // The hot key is on the build side only, so the answer stays small.
        let (left, right) = (input("l", 4000, hot), input("r", 1500, false));
        let on = vec![(
            Arc::new(Column::new("lk", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("rk", 0)) as Arc<dyn PhysicalExpr>,
        )];
        HashJoinExec::try_new(
            left,
            right,
            on,
            filtered.then(filter),
            &join_type,
            projection,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap()
    }

    fn context(pool: Arc<dyn MemoryPool>) -> Arc<TaskContext> {
        let mut config = SessionConfig::new().with_batch_size(256);
        config.options_mut().execution.sort_spill_reservation_bytes = 16 << 10;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .unwrap();
        Arc::new(
            TaskContext::default()
                .with_session_config(config)
                .with_runtime(runtime),
        )
    }

    /// The rows `plan` answers, as text in an order of their own.
    fn rows(plan: Arc<dyn ExecutionPlan>, ctx: Arc<TaskContext>) -> Vec<String> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();
        let batches: Vec<RecordBatch> =
            runtime.block_on(async { plan.execute(0, ctx).unwrap().try_collect().await.unwrap() });
        let mut out = Vec::new();
        for b in &batches {
            let options = arrow::util::display::FormatOptions::new().with_null("NULL");
            let columns: Vec<_> = b
                .columns()
                .iter()
                .map(|c| arrow::util::display::ArrayFormatter::try_new(c, &options).unwrap())
                .collect();
            for row in 0..b.num_rows() {
                let cells: Vec<_> = columns.iter().map(|c| c.value(row).to_string()).collect();
                out.push(cells.join("|"));
            }
        }
        out.sort_unstable();
        out
    }

    const JOIN_TYPES: [JoinType; 10] = [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::RightSemi,
        JoinType::LeftAnti,
        JoinType::RightAnti,
        JoinType::LeftMark,
        JoinType::RightMark,
    ];

    /// Against DataFusion's hash join over the whole inputs, for every join type: the buckets
    /// joined as they are, partitioned again, and, for the one key hashing cannot split, sorted
    /// and merged.
    #[test]
    fn answers_as_the_hash_join_does() {
        for join_type in JOIN_TYPES {
            for (hot, filtered) in [(false, false), (false, true), (true, true)] {
                let want = rows(
                    Arc::new(template(join_type, hot, filtered, None)),
                    context(Arc::new(UnboundedMemoryPool::default())),
                );
                // Room for every bucket, and room for none: 2,000 rows of one key.
                for build_bytes in [1 << 30, 2 << 10] {
                    let join = template(join_type, hot, filtered, None);
                    let grace = Arc::new(GraceHashJoinExec::new(join, build_bytes));
                    let got = rows(
                        grace.clone(),
                        context(Arc::new(UnboundedMemoryPool::default())),
                    );
                    assert_eq!(got, want, "{join_type} {hot} {filtered} {build_bytes}");
                    let spilled = grace.metrics().unwrap().spilled_bytes();
                    assert!(spilled.is_some_and(|b| b > 0), "{join_type}");
                }
            }
        }
    }

    #[test]
    fn keeps_the_hash_joins_projection() {
        for join_type in [JoinType::Inner, JoinType::LeftAnti] {
            let projection = Some(vec![2, 0]);
            let want = rows(
                Arc::new(template(join_type, true, true, projection.clone())),
                context(Arc::new(UnboundedMemoryPool::default())),
            );
            for build_bytes in [1 << 30, 2 << 10] {
                let join = template(join_type, true, true, projection.clone());
                let got = rows(
                    Arc::new(GraceHashJoinExec::new(join, build_bytes)),
                    context(Arc::new(UnboundedMemoryPool::default())),
                );
                assert_eq!(got, want, "{join_type} {build_bytes}");
            }
        }
    }

    /// A pool with no room for a hash join's table, and room for everything else.
    #[derive(Debug, Default)]
    struct NoHashTables {
        rest: UnboundedMemoryPool,
        refused: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for NoHashTables {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("no_hash_tables")
        }
    }

    impl MemoryPool for NoHashTables {
        fn name(&self) -> &str {
            "no_hash_tables"
        }
        fn grow(&self, r: &MemoryReservation, bytes: usize) {
            self.rest.grow(r, bytes);
        }
        fn shrink(&self, r: &MemoryReservation, bytes: usize) {
            self.rest.shrink(r, bytes);
        }
        fn try_grow(&self, r: &MemoryReservation, bytes: usize) -> Result<()> {
            if r.consumer().name().starts_with("HashJoinInput") {
                self.refused
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(DataFusionError::ResourcesExhausted("no room".into()));
            }
            self.rest.try_grow(r, bytes)
        }
        fn reserved(&self) -> usize {
            self.rest.reserved()
        }
    }

    /// A bucket whose hash table the pool refuses gets the sort-merge join, not an error.
    #[test]
    fn sorts_a_bucket_the_pool_refuses_to_build() {
        for join_type in JOIN_TYPES {
            let want = rows(
                Arc::new(template(join_type, true, true, None)),
                context(Arc::new(UnboundedMemoryPool::default())),
            );
            let pool = Arc::new(NoHashTables::default());
            let join = template(join_type, true, true, None);
            let got = rows(
                Arc::new(GraceHashJoinExec::new(join, 1 << 30)),
                context(pool.clone()),
            );
            assert_eq!(got, want, "{join_type}");
            assert!(pool.refused.load(std::sync::atomic::Ordering::Relaxed) > 0);
        }
    }
}
