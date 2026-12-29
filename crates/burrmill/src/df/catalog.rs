//! Nest tables as DataFusion providers: explicit file lists, sizes known, empty if unsealed.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion_catalog::{Session, TableProvider};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result as DFResult, ScalarValue};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource_parquet::source::ParquetSource;
use datafusion_datasource_parquet::{
    CachedParquetFileReaderFactory, DefaultParquetFileReaderFactory, ParquetFileReaderFactory,
};
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_expr::utils::conjunction;
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricValue,
};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::AsyncFileReader;

pub(super) fn view_schema(schema: &Schema) -> Schema {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => {
                Arc::new(Field::new(f.name(), DataType::Utf8View, f.is_nullable()))
            }
            DataType::Binary | DataType::LargeBinary => {
                Arc::new(Field::new(f.name(), DataType::BinaryView, f.is_nullable()))
            }
            _ => Arc::clone(f),
        })
        .collect();
    Schema::new(fields)
}

/// One nest table: a known list of sealed files, or empty if declared and not yet sealed.
#[derive(Debug, Clone)]
pub struct NestTable {
    pub name: String,
    pub schema: SchemaRef,
    pub files: Vec<(PathBuf, u64)>,
    pub wide: Vec<String>,
    /// `files` are keys in the store at [`NEST_STORE`], not paths on this machine.
    pub keyed: bool,
    /// Columns the host writes lower-case: nuthatch renders every `address` as `0x` and lower hex.
    pub lowercase: Vec<String>,
    /// Hive partition columns, after the files' own, and each file's values for them in `files`
    /// order. Both empty for an unpartitioned table.
    pub partitions: Vec<FieldRef>,
    pub partition_values: Vec<Vec<ScalarValue>>,
    /// The store a keyed table's files are in, where it is not [`NEST_STORE`].
    pub store_url: Option<String>,
}

impl NestTable {
    /// The files' columns and then the partition columns, as SQL sees the table.
    pub fn table_schema(&self) -> SchemaRef {
        if self.partitions.is_empty() {
            return self.schema.clone();
        }
        let mut fields: Vec<FieldRef> = self.schema.fields().iter().cloned().collect();
        fields.extend(self.partitions.iter().cloned());
        Arc::new(Schema::new(fields))
    }
}

/// Where an engine opened from an object store finds it.
pub const NEST_STORE: &str = "nest://segments";

/// Discover `<table>-<hash>.parquet` under `segments/`, last hyphen splitting table from hash. A
/// `.parquet` file with no hyphen is skipped.
pub fn discover_tables(segments: &Path) -> crate::Result<Vec<NestTable>> {
    let mut by_table: HashMap<String, Vec<(PathBuf, u64)>> = HashMap::new();
    let entries = std::fs::read_dir(segments).map_err(|e| {
        let at = segments.display();
        if e.kind() == std::io::ErrorKind::NotFound {
            crate::BurrmillError::NoSegments(format!("no segments directory at {at}"))
        } else {
            crate::BurrmillError::Substrate(format!("cannot read {at}: {e}"))
        }
    })?;
    for e in entries.flatten() {
        let p = e.path();
        let Some(stem) = p
            .file_name()
            .and_then(|f| f.to_str())
            .and_then(|f| f.strip_suffix(".parquet"))
        else {
            continue;
        };
        let Some((table, _)) = stem.rsplit_once('-') else {
            continue;
        };
        // The target's length: `DirEntry::metadata` reports a symlinked segment's link.
        let size = std::fs::metadata(&p)?.len();
        by_table
            .entry(table.to_string())
            .or_default()
            .push((p, size));
    }
    let mut tables = Vec::new();
    for (name, mut files) in by_table {
        files.sort_by(|a, b| a.0.cmp(&b.0));
        let f = std::fs::File::open(&files[0].0)?;
        let meta = ArrowReaderMetadata::load(&f, ArrowReaderOptions::new())?;
        let schema = Arc::new(view_schema(meta.schema()));
        tables.push(NestTable {
            name,
            schema,
            files,
            wide: Vec::new(),
            keyed: false,
            lowercase: Vec::new(),
            partitions: Vec::new(),
            partition_values: Vec::new(),
            store_url: None,
        });
    }
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(tables)
}

/// Apply `schema.json` declarations: unsealed tables become empty, `word16`/`word32` get `_dec`.
pub fn apply_schema_json(tables: &mut Vec<NestTable>, schema_json: &Path) -> crate::Result<()> {
    apply_schema_text(tables, &std::fs::read_to_string(schema_json)?)
}

/// [`apply_schema_json`] over a document already read, from a store rather than a directory.
pub fn apply_schema_text(tables: &mut Vec<NestTable>, raw: &str) -> crate::Result<()> {
    let doc: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| crate::BurrmillError::Substrate(format!("schema.json: {e}")))?;
    let Some(arr) = doc["tables"].as_array() else {
        return Ok(());
    };
    let mut declared: HashMap<String, Vec<(String, String)>> = HashMap::new();
    for t in arr {
        let Some(name) = t["table"].as_str() else {
            continue;
        };
        let cols = t["columns"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|c| {
                Some((
                    c["name"].as_str()?.to_string(),
                    c["storage"].as_str()?.to_string(),
                ))
            })
            .collect();
        declared.insert(name.to_string(), cols);
    }
    for (name, cols) in &declared {
        let wide: Vec<String> = cols
            .iter()
            .filter(|(_, s)| *s == "word16" || *s == "word32")
            .map(|(n, _)| n.clone())
            .collect();
        let lowercase: Vec<String> = cols
            .iter()
            .filter(|(_, s)| s == "address")
            .map(|(n, _)| n.clone())
            .collect();
        if let Some(t) = tables.iter_mut().find(|t| t.name == *name) {
            t.wide = wide;
            t.lowercase = lowercase;
            continue;
        }
        let mut fields: Vec<Field> = cols
            .iter()
            .map(|(n, s)| match s.as_str() {
                "u64" => Field::new(n, DataType::UInt64, false),
                _ => Field::new(n, DataType::Utf8View, true),
            })
            .collect();
        fields.push(Field::new("table", DataType::Utf8View, true));
        tables.push(NestTable {
            name: name.clone(),
            schema: Arc::new(Schema::new(fields)),
            files: Vec::new(),
            wide,
            keyed: false,
            lowercase,
            partitions: Vec::new(),
            partition_values: Vec::new(),
            store_url: None,
        });
    }
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(())
}

/// What a scan holds for each segment until the plan drops, beside two copies of its path: the
/// segment's place in the plan's file lists. DataFusion's per-file metrics are folded into one set
/// a partition (vendor/README.md), so opening a segment adds nothing that lasts.
/// `tests/df_scanpool.rs` measures it.
const LISTED: usize = 1_024;
const FOOTERS_IN_FLIGHT: usize = 32;

/// The bytes the segment scan under `plan` holds for listing the segments of `partition`.
pub(super) fn listed(plan: &Arc<dyn ExecutionPlan>, partition: usize) -> usize {
    // `CompactViews` wraps a scan of text columns partition for partition. Looking no further than
    // `plan` itself charged such a scan nothing.
    let mut plan = plan;
    let scan = loop {
        if let Some(d) = plan.downcast_ref::<DataSourceExec>() {
            break d;
        }
        match plan.children().as_slice() {
            [child] => plan = child,
            _ => return 0,
        }
    };
    scan.data_source()
        .downcast_ref::<FileScanConfig>()
        .and_then(|c| c.file_groups.get(partition))
        .map_or(0, |g| {
            g.iter()
                .map(|f| LISTED + 2 * f.object_meta.location.as_ref().len())
                .sum()
        })
}

/// The pool reservation of each of one scan's partitions, for its file lists.
///
/// The lists are the plan's, held once however often a partition runs, so they are charged once.
/// The charge lasts as long as this does, and the plan and every partition's reader hold it.
#[derive(Debug, Default)]
pub(super) struct Opened(
    Mutex<HashMap<usize, datafusion_execution::memory_pool::MemoryReservation>>,
);

impl Opened {
    /// The first run of `partition` charges `listed` to a new reservation from `pool`; a scan that
    /// does not fit is refused by name, rather than taking the pool past its bound.
    pub(super) fn running(
        &self,
        partition: usize,
        pool: &Arc<dyn datafusion_execution::memory_pool::MemoryPool>,
        listed: usize,
    ) -> DFResult<()> {
        let mut all = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if all.contains_key(&partition) {
            return Ok(());
        }
        let r = datafusion_execution::memory_pool::MemoryConsumer::new(format!(
            "SegmentScan[{partition}]"
        ))
        .register(pool);
        r.try_grow(listed)
            .map_err(|e| e.context("a scan's bookkeeping for its segments' file lists"))?;
        all.insert(partition, r);
        Ok(())
    }
}

/// DataFusion's reader, its per-file metrics registered into a set dropped as soon as it is made.
/// Kept, they held 4 KiB a segment until the scan ended (#86). The data bytes it reads go to the
/// scan's one counter instead, which [`crate::QueryMetrics`] reports.
#[derive(Debug)]
struct Unmetered {
    inner: Arc<dyn ParquetFileReaderFactory>,
    bytes: Count,
    /// Held so the scan's charges last as long as its readers do.
    _opened: Arc<Opened>,
}

/// The [`crate::QueryMetrics::sealed_bytes_scanned`] counter in a scan's metrics.
pub(super) const SEALED_BYTES: &str = "sealed_bytes_scanned";

impl ParquetFileReaderFactory for Unmetered {
    fn create_reader(
        &self,
        partition_index: usize,
        file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        _metrics: &ExecutionPlanMetricsSet,
    ) -> DFResult<Box<dyn AsyncFileReader + Send>> {
        let unread = ExecutionPlanMetricsSet::new();
        let held = file.extension::<OnDisk>().map(|d| Held {
            path: d.0.clone(),
            modified: file.object_meta.last_modified,
        });
        let inner = self
            .inner
            .create_reader(partition_index, file, metadata_size_hint, &unread)?;
        Ok(Box::new(Counted {
            inner,
            bytes: self.bytes.clone(),
            held,
        }))
    }
}

/// The counter a plan's segment scan or owned fold reads into, taken before it runs: holding the
/// plan itself through the statement would keep every segment's DataFusion metrics alive (#86).
/// An owned fold's counter is flagged: it reads exactly what its footers select, so it counts as both.
#[recursive::recursive]
pub(super) fn sealed_counters(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<(Count, bool)>) {
    let fold = plan.name() == "OwnedSignedFoldExec";
    for m in plan.metrics().iter().flat_map(|s| s.iter()) {
        if let MetricValue::Count { name, count } = m.value()
            && name == SEALED_BYTES
        {
            out.push((count.clone(), fold));
        }
    }
    for c in plan.children() {
        sealed_counters(c, out);
    }
}

/// One segment scan's static selection: what its footers decide it may read, taken from the plan
/// before it runs. A dynamic filter is still `true` then, so the predicate here is the static one.
pub(super) struct Selection {
    schema: SchemaRef,
    pruning: Option<Arc<datafusion_physical_optimizer::pruning::PruningPredicate>>,
    /// Hive partition columns, and the static predicate each file's values are put into before
    /// its own pruning predicate is built, as the scan's opener does.
    partitions: Vec<String>,
    predicate: Option<Arc<dyn datafusion_physical_expr::PhysicalExpr>>,
    columns: Option<HashSet<String>>,
    store: Arc<dyn object_store::ObjectStore>,
    footers: Arc<FileMetadataCache>,
    files: Vec<(object_store::ObjectMeta, Vec<ScalarValue>)>,
    /// Files on this machine, whose [`Summary`] may already be kept.
    local: bool,
    /// The columns the pruning predicate reads, whose statistics a kept summary must hold.
    pruned_by: Option<HashSet<String>>,
}

/// What a metered statement needs of a local segment's footer: each row group's row count and each
/// leaf column's compressed bytes, and for the columns predicates have named, their statistics.
/// A few hundred bytes a segment where the footer is many kilobytes, so they stay when the footer
/// cache cannot keep the footers.
struct Summary {
    descr: Arc<parquet::schema::types::SchemaDescriptor>,
    rows: Arc<[i64]>,
    /// Row group by row group, a value a leaf.
    sizes: Arc<[u64]>,
    /// By leaf, a row group at a time, for the leaves a predicate has needed.
    stats: HashMap<usize, Arc<[Option<parquet::file::statistics::Statistics>]>>,
}

impl Summary {
    fn leaves(&self) -> usize {
        self.descr.num_columns()
    }

    /// The row groups the footer held, with the statistics kept: all the pruning reads.
    fn groups(&self) -> DFResult<Vec<parquet::file::metadata::RowGroupMetaData>> {
        use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
        let n = self.leaves();
        self.rows
            .iter()
            .enumerate()
            .map(|(g, rows)| {
                let columns = (0..n)
                    .map(|i| {
                        let mut c = ColumnChunkMetaData::builder(self.descr.column(i))
                            .set_total_compressed_size(self.sizes[g * n + i] as i64);
                        if let Some(s) = self.stats.get(&i).and_then(|s| s[g].clone()) {
                            c = c.set_statistics(s);
                        }
                        c.build()
                    })
                    .collect::<parquet::errors::Result<Vec<_>>>()?;
                RowGroupMetaData::builder(Arc::clone(&self.descr))
                    .set_num_rows(*rows)
                    .set_column_metadata(columns)
                    .build()
            })
            .collect::<parquet::errors::Result<Vec<_>>>()
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))
    }
}

/// The leaves under the top-level columns `names`, in `descr`'s order.
fn leaves_of(
    descr: &parquet::schema::types::SchemaDescriptor,
    names: &HashSet<String>,
) -> Vec<usize> {
    (0..descr.num_columns())
        .filter(|&i| {
            descr
                .column(i)
                .path()
                .parts()
                .first()
                .is_some_and(|root| names.contains(root))
        })
        .collect()
}

/// [`crate::segment::file_stamp`], as a listing carries it.
pub(super) type Stamp = (u64, chrono::DateTime<chrono::Utc>);

#[derive(Default)]
struct Summaries {
    by_file: HashMap<String, (Stamp, Arc<Summary>, usize)>,
    /// One copy of each distinct footer schema.
    descrs: Vec<Arc<parquet::schema::types::SchemaDescriptor>>,
    /// About what the map holds: its keys, entries, sizes and statistics, and each distinct schema.
    bytes: usize,
}

/// What one distinct footer schema costs the map, a column at a time.
const DESCR_COLUMN_BYTES: usize = 256;

/// What an entry holds beyond its key, sizes and row counts.
const ENTRY_BYTES: usize = 170;

/// What one kept column's statistics hold beyond each row group's own.
const STATS_BYTES: usize = 173;

static SUMMARIES: std::sync::LazyLock<Mutex<Summaries>> =
    std::sync::LazyLock::new(Default::default);

/// Footers the metered pass has read, for a test that a statement run again reads none.
pub(super) static SELECTION_FOOTER_READS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// The length and change time of the local file at `path`.
pub(super) fn stamp_of(path: &Path) -> Option<Stamp> {
    crate::segment::file_stamp(path).map(|(len, time)| (len, time.into()))
}

/// What one kept statistic costs beyond its own bytes.
fn statistic_bytes(s: &Option<parquet::file::statistics::Statistics>) -> usize {
    std::mem::size_of::<Option<parquet::file::statistics::Statistics>>()
        + s.as_ref().map_or(0, |s| {
            s.min_bytes_opt().map_or(0, <[u8]>::len) + s.max_bytes_opt().map_or(0, <[u8]>::len)
        })
}

/// Keeps the summary of the local segment at `location` from its footer, with the statistics of
/// `leaves` beside any it already holds.
pub(super) fn note_summary(
    location: &str,
    stamp: Stamp,
    meta: &parquet::file::metadata::ParquetMetaData,
    leaves: &[usize],
) {
    let groups = meta.row_groups();
    let mut cache = SUMMARIES.lock().unwrap_or_else(|p| p.into_inner());
    // Full, it keeps what it has rather than starting again, and a segment it cannot keep is costed
    // from its footer as before. Emptied only when the limit has fallen below what it holds.
    let limit = super::session::local_sizes_limit();
    if cache.bytes > limit {
        *cache = Summaries::default();
    }
    let held = cache
        .by_file
        .get(location)
        .filter(|(s, ..)| *s == stamp)
        .map(|(_, sum, b)| (Arc::clone(sum), *b));
    // What a replaced entry was counted, stale or not, is given back.
    let replaced = cache.by_file.get(location).map_or(0, |(.., b)| *b);
    let mut schema = 0;
    let kept = held.is_some();
    let (base, mut bytes) = match held {
        Some((sum, b)) => (sum, b),
        None => {
            let descr = meta.file_metadata().schema_descr_ptr();
            let n = descr.num_columns();
            let descr = match cache.descrs.iter().find(|d| ***d == *descr) {
                Some(d) => Arc::clone(d),
                None => {
                    schema = DESCR_COLUMN_BYTES * n;
                    descr
                }
            };
            let sizes: Arc<[u64]> = groups
                .iter()
                .flat_map(|g| {
                    g.columns()
                        .iter()
                        .map(|c| c.compressed_size().max(0) as u64)
                })
                .collect();
            let rows: Arc<[i64]> = groups.iter().map(|g| g.num_rows()).collect();
            let sum = Arc::new(Summary {
                descr,
                rows,
                sizes,
                stats: HashMap::new(),
            });
            (sum, entry_bytes(location.len(), groups.len(), n))
        }
    };
    let missing: Vec<usize> = leaves
        .iter()
        .copied()
        .filter(|i| !base.stats.contains_key(i))
        .collect();
    if kept && missing.is_empty() {
        return;
    }
    let mut stats = base.stats.clone();
    for &i in &missing {
        let per: Arc<[_]> = groups
            .iter()
            .map(|g| g.column(i).statistics().cloned())
            .collect();
        bytes += STATS_BYTES + per.iter().map(statistic_bytes).sum::<usize>();
        stats.insert(i, per);
    }
    if cache.bytes - replaced + bytes + schema > limit {
        return;
    }
    if schema > 0 {
        cache.descrs.push(Arc::clone(&base.descr));
    }
    let sum = Arc::new(Summary {
        descr: Arc::clone(&base.descr),
        rows: Arc::clone(&base.rows),
        sizes: Arc::clone(&base.sizes),
        stats,
    });
    // A schema is counted once, when it is first kept, and stays counted while it is.
    cache.bytes = cache.bytes - replaced + bytes + schema;
    cache
        .by_file
        .insert(location.to_string(), (stamp, sum, bytes));
}

/// What an entry holds on the heap before any statistics: its key, the map's slot, the summary and
/// its sizes and row counts. Measured by `tests/df_metersizes_bytes.rs`.
fn entry_bytes(path: usize, groups: usize, leaves: usize) -> usize {
    path + 8 * groups * (leaves + 1) + ENTRY_BYTES
}

/// Keeps the summaries of the local segments at `paths` as a host's bind does, with the statistics
/// of `columns`, and returns what the map then counts.
pub(super) fn keep_summaries(paths: &[PathBuf], columns: &[&str]) -> usize {
    let names: HashSet<String> = columns.iter().map(|c| c.to_string()).collect();
    let mut parents = HashMap::new();
    for p in paths {
        let meta = std::fs::File::open(p)
            .ok()
            .and_then(|f| ArrowReaderMetadata::load(&f, ArrowReaderOptions::new()).ok());
        if let (Some(meta), Ok(loc), Some(stamp)) =
            (meta, local_location(p, &mut parents), stamp_of(p))
        {
            let leaves = leaves_of(meta.metadata().file_metadata().schema_descr(), &names);
            note_summary(loc.as_ref(), stamp, meta.metadata(), &leaves);
        }
    }
    SUMMARIES.lock().unwrap_or_else(|p| p.into_inner()).bytes
}

/// The kept summary of the segment at `location`, if it holds the statistics of `leaves`.
fn summary(location: &str, stamp: Stamp, names: Option<&HashSet<String>>) -> Option<Arc<Summary>> {
    let cache = SUMMARIES.lock().unwrap_or_else(|p| p.into_inner());
    let (_, sum, _) = cache.by_file.get(location).filter(|(s, ..)| *s == stamp)?;
    let complete = names.is_none_or(|n| {
        leaves_of(&sum.descr, n)
            .iter()
            .all(|i| sum.stats.contains_key(i))
    });
    complete.then(|| Arc::clone(sum))
}

/// The footer cache a scan of `url` reads: the process's for files on this machine, the engine's
/// for the keys of its store.
fn footers_for(
    url: &ObjectStoreUrl,
    env: &datafusion_execution::runtime_env::RuntimeEnv,
) -> Arc<FileMetadataCache> {
    if *url == ObjectStoreUrl::local_filesystem() {
        super::session::local_footers()
    } else {
        env.cache_manager.get_file_metadata_cache()
    }
}

/// Every segment scan in `plan`, owned, so the plan is not held while the bytes are summed.
pub(super) static SELECTIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(super) fn selections(
    plan: &Arc<dyn ExecutionPlan>,
    env: &datafusion_execution::runtime_env::RuntimeEnv,
) -> DFResult<Vec<Selection>> {
    use datafusion_physical_expr::utils::collect_columns;

    SELECTIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut out = Vec::new();
    let mut stack = vec![Arc::clone(plan)];
    while let Some(p) = stack.pop() {
        stack.extend(p.children().into_iter().cloned());
        let Some(c) = p
            .downcast_ref::<DataSourceExec>()
            .and_then(|d| d.data_source().downcast_ref::<FileScanConfig>())
        else {
            continue;
        };
        let Some(source) = c.file_source().downcast_ref::<ParquetSource>() else {
            continue;
        };
        let schema = Arc::clone(c.file_schema());
        let partitions: Vec<String> = c
            .table_partition_cols()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let predicate = source.filter();
        let pruning = predicate.clone().and_then(|e| prune_with(&schema, e));
        let table = Arc::clone(c.file_source().table_schema().table_schema());
        let columns = source.projection().map(|proj| {
            let mut names: HashSet<String> = proj
                .column_indices()
                .into_iter()
                .filter_map(|i| table.fields().get(i).map(|f| f.name().clone()))
                .collect();
            if let Some(e) = &predicate {
                names.extend(collect_columns(e).into_iter().map(|c| c.name().to_string()));
            }
            names
        });
        let pruned_by = pruning.as_ref().and(predicate.as_ref()).map(|e| {
            collect_columns(e)
                .into_iter()
                .map(|c| c.name().to_string())
                .filter(|n| !partitions.contains(n))
                .collect()
        });
        out.push(Selection {
            schema,
            pruning,
            predicate: (!partitions.is_empty()).then_some(predicate).flatten(),
            partitions,
            pruned_by,
            columns,
            store: env.object_store(&c.object_store_url)?,
            footers: footers_for(&c.object_store_url, env),
            local: c.object_store_url == ObjectStoreUrl::local_filesystem(),
            files: c
                .file_groups
                .iter()
                .flat_map(|g| {
                    g.iter()
                        .map(|f| (f.object_meta.clone(), f.partition_values.clone()))
                })
                .collect(),
        });
    }
    Ok(out)
}

fn prune_with(
    schema: &SchemaRef,
    e: Arc<dyn datafusion_physical_expr::PhysicalExpr>,
) -> Option<Arc<datafusion_physical_optimizer::pruning::PruningPredicate>> {
    datafusion_physical_optimizer::pruning::PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(schema))
        .build(e)
}

/// `s`'s pruning predicate for one file: the shared one, or with a partitioned table, the static
/// predicate with that file's partition values in place of their columns. `Err` when those values
/// alone exclude the file, which a pruning predicate cannot say: it keeps what has no column.
#[allow(clippy::type_complexity)]
fn pruning_for(
    s: &Selection,
    values: &[ScalarValue],
) -> Result<Option<Arc<datafusion_physical_optimizer::pruning::PruningPredicate>>, ()> {
    use datafusion_physical_expr::expressions::{Column, lit};
    use datafusion_physical_expr::split_conjunction;
    use datafusion_physical_expr::utils::collect_columns;
    let Some(e) = &s.predicate else {
        return Ok(s.pruning.clone());
    };
    let Ok(e) = Arc::clone(e).transform_down(|e| {
        if let Some(c) = e.downcast_ref::<Column>()
            && let Some(i) = s.partitions.iter().position(|p| p == c.name())
            && let Some(v) = values.get(i)
        {
            return Ok(Transformed::yes(lit(v.clone())));
        }
        Ok(Transformed::no(e))
    }) else {
        return Ok(None);
    };
    let e = e.data;
    let one_row = arrow::record_batch::RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(|_| ())?;
    for c in split_conjunction(&e) {
        if !collect_columns(c).is_empty() {
            continue;
        }
        let kept = c
            .evaluate(&one_row)
            .ok()
            .and_then(|v| v.into_array(1).ok())
            .and_then(|a| {
                a.as_any()
                    .downcast_ref::<arrow::array::BooleanArray>()
                    .map(|b| arrow::array::Array::is_valid(b, 0) && b.value(0))
            });
        if kept == Some(false) {
            return Err(());
        }
    }
    Ok(prune_with(&s.schema, e))
}

/// The bytes one segment's row groups select for `s`: what its static predicate keeps by their
/// statistics, of the leaves it projects. The footer and a kept summary are read the same way.
fn selected_in(
    s: &Selection,
    pruning: Option<&datafusion_physical_optimizer::pruning::PruningPredicate>,
    descr: &parquet::schema::types::SchemaDescriptor,
    groups: &[parquet::file::metadata::RowGroupMetaData],
    unread: &datafusion_datasource_parquet::ParquetFileMetrics,
) -> u64 {
    use datafusion_datasource_parquet::{ParquetAccessPlan, RowGroupAccessPlanFilter};
    use parquet::arrow::ProjectionMask;

    let mut keep = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(groups.len()));
    if let Some(p) = pruning {
        keep.prune_by_statistics(&s.schema, descr, groups, p, unread);
    }
    let mask = s
        .columns
        .as_ref()
        .map(|n| ProjectionMask::columns(descr, n.iter().map(String::as_str)));
    keep.row_group_indexes()
        .map(|g| {
            groups[g]
                .columns()
                .iter()
                .enumerate()
                .filter(|(i, _)| mask.as_ref().is_none_or(|m| m.leaf_included(*i)))
                .map(|(_, c)| c.compressed_size().max(0) as u64)
                .sum::<u64>()
        })
        .sum()
}

/// The data bytes the scans select: the projected and filtered column chunks of every row group
/// their row-group statistics keep, read from the footers. Unlike the bytes a scan reads, which a
/// TopK's dynamic filter or a `LIMIT` cut by how the partitions race, this repeats for the same
/// statement over the same segments.
pub(super) async fn selected_bytes(scans: Vec<Selection>) -> DFResult<u64> {
    use datafusion_datasource_parquet::ParquetFileMetrics;
    use datafusion_datasource_parquet::metadata::DFParquetMetadata;
    use futures::{StreamExt, TryStreamExt};

    let unread = Arc::new(ParquetFileMetrics::new(
        0,
        "selected",
        &ExecutionPlanMetricsSet::new(),
    ));
    let files = scans.into_iter().map(Arc::new).flat_map(|s| {
        let files = s.files.clone();
        files.into_iter().map(move |(f, v)| (Arc::clone(&s), f, v))
    });
    // Several footers in flight: a statement that stops after one segment waits on this pass.
    futures::stream::iter(files)
        .map(|(s, f, values)| {
            let unread = Arc::clone(&unread);
            async move {
                let Ok(pruning) = pruning_for(&s, &values) else {
                    return DFResult::Ok(0);
                };
                // A listing stamps each local file; one without a stamp is not kept.
                let stamp = (s.local && f.last_modified.timestamp_nanos_opt() != Some(0))
                    .then_some((f.size, f.last_modified));
                let cached =
                    stamp.and_then(|st| summary(f.location.as_ref(), st, s.pruned_by.as_ref()));
                if let Some(sum) = cached {
                    let groups = sum.groups()?;
                    return DFResult::Ok(selected_in(
                        &s,
                        pruning.as_deref(),
                        &sum.descr,
                        &groups,
                        &unread,
                    ));
                }
                SELECTION_FOOTER_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let meta = DFParquetMetadata::new(s.store.as_ref(), &f)
                    .with_file_metadata_cache(Some(Arc::clone(&s.footers)))
                    .with_page_index_policy(Some(parquet::file::metadata::PageIndexPolicy::Skip))
                    .fetch_metadata()
                    .await?;
                let descr = meta.file_metadata().schema_descr();
                if let Some(st) = stamp {
                    let leaves = s
                        .pruned_by
                        .as_ref()
                        .map_or_else(Vec::new, |n| leaves_of(descr, n));
                    note_summary(f.location.as_ref(), st, &meta, &leaves);
                }
                let bytes = selected_in(&s, pruning.as_deref(), descr, meta.row_groups(), &unread);
                DFResult::Ok(bytes)
            }
        })
        .buffer_unordered(FOOTERS_IN_FLIGHT)
        .try_fold(0u64, |total, bytes| async move { Ok(total + bytes) })
        .await
}

/// Counts the byte ranges a scan reads. Footers come through `get_metadata` and the footer cache,
/// so a warm cache and a cold one count the same.
struct Counted {
    inner: Box<dyn AsyncFileReader + Send>,
    bytes: Count,
    held: Option<Held>,
}

/// Where a listed file is on this machine.
#[derive(Debug)]
struct OnDisk(PathBuf);

/// The file a reader's footer and pruning were decided from. Each read opens the path afresh, so
/// one put there mid-statement would be read by the old footer's offsets.
#[derive(Clone)]
struct Held {
    path: PathBuf,
    modified: chrono::DateTime<chrono::Utc>,
}

impl Held {
    /// Run after a read: an unchanged stamp then means the read saw the file it expected.
    fn check(&self) -> parquet::errors::Result<()> {
        match stamp_of(&self.path) {
            Some((_, now)) if now == self.modified => Ok(()),
            _ => Err(parquet::errors::ParquetError::General(format!(
                "{} changed while the statement was reading it; run the statement again",
                self.path.display()
            ))),
        }
    }
}

impl AsyncFileReader for Counted {
    fn get_bytes(
        &mut self,
        range: std::ops::Range<u64>,
    ) -> futures::future::BoxFuture<'_, parquet::errors::Result<bytes::Bytes>> {
        self.bytes.add((range.end - range.start) as usize);
        let held = self.held.clone();
        let read = self.inner.get_bytes(range);
        Box::pin(async move {
            let read = read.await;
            held.map_or(Ok(()), |h| h.check())?;
            read
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> futures::future::BoxFuture<'_, parquet::errors::Result<Vec<bytes::Bytes>>> {
        self.bytes
            .add(ranges.iter().map(|r| (r.end - r.start) as usize).sum());
        let held = self.held.clone();
        let read = self.inner.get_byte_ranges(ranges);
        Box::pin(async move {
            let read = read.await;
            held.map_or(Ok(()), |h| h.check())?;
            read
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> futures::future::BoxFuture<
        'a,
        parquet::errors::Result<Arc<parquet::file::metadata::ParquetMetaData>>,
    > {
        // Not checked: a footer is read whole from one file, and the reads it directs are.
        self.inner.get_metadata(options)
    }
}

/// A table's segments as a scan reads them, built once for the file list it was given.
#[derive(Debug)]
pub(super) struct Listed {
    pub(super) files: Vec<(PathBuf, u64)>,
    /// Each distinct footer schema in the order the files first carry it, where a host bound them.
    pub(super) schemas: Vec<SchemaRef>,
    located: RwLock<Arc<Located>>,
    /// A replaced file changed columns, so these `schemas` must not be bound again.
    pub(super) stale: AtomicBool,
}

/// The files as last seen: a replaced one gets a new listing, so nothing kept from the old stays.
#[derive(Debug, Clone)]
pub(super) struct Located {
    pub(super) files: Vec<PartitionedFile>,
    /// Each file's stamp when last seen; none for a file in a store, or gone when bound.
    stamps: Vec<Option<Stamp>>,
}

impl Listed {
    pub(super) fn new(
        files: Vec<(PathBuf, u64)>,
        schemas: Vec<SchemaRef>,
        keyed: bool,
    ) -> crate::Result<Self> {
        // A table's segments share one or two directories; canonicalising each file walked every
        // component of its path per request (nuthatch#2669).
        let mut parents: HashMap<PathBuf, PathBuf> = HashMap::new();
        let mut stamps = Vec::with_capacity(files.len());
        let located = files
            .iter()
            .map(|(p, size)| {
                let loc = if keyed {
                    store_location(p, true)?
                } else {
                    local_location(p, &mut parents)?
                };
                let mut file = PartitionedFile::new(loc.to_string(), *size);
                let stamp = (!keyed).then(|| stamp_of(p)).flatten();
                // With its change time, a file replaced at the same path and length is not taken
                // for the one whose footer or sizes were kept.
                if let Some((_, modified)) = stamp {
                    file.object_meta.last_modified = modified;
                    file = file.with_extension(OnDisk(p.clone()));
                }
                stamps.push(stamp);
                Ok(file)
            })
            .collect::<crate::Result<Vec<_>>>()?;
        Ok(Self {
            files,
            schemas,
            located: RwLock::new(Arc::new(Located {
                files: located,
                stamps,
            })),
            stale: AtomicBool::new(false),
        })
    }

    pub(super) fn located(&self) -> Arc<Located> {
        Arc::clone(&self.located.read().unwrap_or_else(|p| p.into_inner()))
    }

    /// The files as they stand, statting each one. A replaced file must keep the columns the
    /// table was bound to: a scan would read one it lacks as NULL. A file since removed is left
    /// for its scan to refuse.
    fn current(&self, bound: &SchemaRef) -> DFResult<Arc<Located>> {
        let seen = self.located();
        let changed: Vec<(usize, Stamp)> = self
            .files
            .iter()
            .zip(&seen.stamps)
            .enumerate()
            .filter_map(|(i, ((p, _), was))| {
                let was = (*was)?;
                stamp_of(p).filter(|now| *now != was).map(|now| (i, now))
            })
            .collect();
        if changed.is_empty() {
            return Ok(seen);
        }
        let mut next = Located::clone(&seen);
        for (i, stamp) in changed {
            let path = &self.files[i].0;
            let refuse = |why: String| {
                datafusion_common::DataFusionError::Execution(format!(
                    "{} was replaced and {why}; define the table again",
                    path.display()
                ))
            };
            let meta = std::fs::File::open(path)
                .map_err(|e| e.to_string())
                .and_then(|f| {
                    ArrowReaderMetadata::load(&f, ArrowReaderOptions::new())
                        .map_err(|e| e.to_string())
                })
                .map_err(|e| refuse(format!("will not read: {e}")))?;
            let found = view_schema(meta.schema());
            let same = |s: &SchemaRef| {
                s.fields().len() == found.fields().len()
                    && s.fields()
                        .iter()
                        .zip(found.fields())
                        .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type())
            };
            let known = if self.schemas.is_empty() {
                same(bound)
            } else {
                self.schemas.iter().any(same)
            };
            if !known {
                self.stale.store(true, Ordering::Relaxed);
                return Err(refuse("its columns differ".to_string()));
            }
            let file = &mut next.files[i];
            file.object_meta.size = stamp.0;
            file.object_meta.last_modified = stamp.1;
            next.stamps[i] = Some(stamp);
        }
        let next = Arc::new(next);
        *self.located.write().unwrap_or_else(|p| p.into_inner()) = Arc::clone(&next);
        Ok(next)
    }
}

#[derive(Debug)]
pub struct SegmentTable {
    schema: SchemaRef,
    file_schema: SchemaRef,
    partitions: Vec<FieldRef>,
    listed: Arc<Listed>,
    groups: usize,
    url: ObjectStoreUrl,
    lowercase: HashSet<String>,
    seen: Mutex<Arc<Seen>>,
}

/// What has been read of one listing's footers; a new listing starts again.
#[derive(Debug)]
struct Seen {
    located: Arc<Located>,
    /// What the footers say of the whole table, read on the first scan.
    statistics: std::sync::OnceLock<datafusion_common::Statistics>,
    /// The bytes a value of each column of the file schema holds, as the footers have them; zero
    /// where they say nothing. Set with `statistics`.
    widths: std::sync::OnceLock<Vec<usize>>,
    /// A column's distinct values as its first row groups' dictionaries hold them, read for a
    /// column a filter names; `None` where a chunk is not dictionary encoded.
    distinct: std::sync::Mutex<HashMap<String, Option<usize>>>,
}

impl Seen {
    fn new(located: Arc<Located>) -> Arc<Self> {
        Arc::new(Self {
            located,
            statistics: std::sync::OnceLock::new(),
            widths: std::sync::OnceLock::new(),
            distinct: std::sync::Mutex::new(HashMap::new()),
        })
    }
}

impl SegmentTable {
    pub fn new(table: &NestTable, groups: usize) -> crate::Result<Self> {
        let mut listed = Listed::new(table.files.clone(), Vec::new(), table.keyed)?;
        if !table.partitions.is_empty() {
            let located = listed.located.get_mut().unwrap_or_else(|p| p.into_inner());
            let files = &mut Arc::make_mut(located).files;
            for (file, values) in files.iter_mut().zip(&table.partition_values) {
                file.partition_values = values.clone();
            }
        }
        Self::over(table, Arc::new(listed), groups)
    }

    /// The store the table reads and each file's place in it, as its scans list them.
    pub(super) fn located(&self) -> (&ObjectStoreUrl, Arc<Located>) {
        (&self.url, self.listed.located())
    }

    /// What is kept of the files as they stand now.
    fn seen(&self) -> DFResult<Arc<Seen>> {
        let located = self.listed.current(&self.file_schema)?;
        let mut seen = self.seen.lock().unwrap_or_else(|p| p.into_inner());
        if !Arc::ptr_eq(&seen.located, &located) {
            *seen = Seen::new(located);
        }
        Ok(Arc::clone(&seen))
    }

    /// `table` over `listed`, which was built from its files.
    pub(super) fn over(
        table: &NestTable,
        listed: Arc<Listed>,
        groups: usize,
    ) -> crate::Result<Self> {
        let seen = Mutex::new(Seen::new(listed.located()));
        Ok(Self {
            schema: table.table_schema(),
            file_schema: table.schema.clone(),
            partitions: table.partitions.clone(),
            listed,
            groups: groups.max(1),
            url: if table.keyed {
                ObjectStoreUrl::parse(table.store_url.as_deref().unwrap_or(NEST_STORE))
                    .map_err(|e| crate::BurrmillError::Substrate(e.to_string()))?
            } else {
                ObjectStoreUrl::local_filesystem()
            },
            lowercase: table.lowercase.iter().cloned().collect(),
            seen,
        })
    }

    /// The table's row count and each column's range and null count, merged over every segment's
    /// footer, which a scan reads in any case. A column is exact where every segment's footer is.
    /// `None` where a footer cannot be read, so that the scan, which will meet the same error,
    /// says so, and the plan stays as it was without statistics.
    async fn footer_statistics(
        &self,
        seen: &Seen,
        store: &Arc<dyn object_store::ObjectStore>,
        footers: &Arc<FileMetadataCache>,
    ) -> Option<datafusion_common::Statistics> {
        use datafusion_common::Statistics;
        use datafusion_common::stats::ColumnStatistics;
        use datafusion_datasource_parquet::metadata::DFParquetMetadata;
        use futures::StreamExt;

        if let Some(known) = seen.statistics.get() {
            return Some(known.clone());
        }
        let files = &seen.located.files;
        if files.is_empty() {
            return None;
        }
        let schema = &self.file_schema;
        let mut merged: Option<Statistics> = None;
        let (store, footers) = (store.as_ref(), footers);
        let metas: Vec<object_store::ObjectMeta> =
            files.iter().map(|f| f.object_meta.clone()).collect();
        let mut reads = futures::stream::iter(metas)
            .map(|meta| async move {
                let meta = DFParquetMetadata::new(store, &meta)
                    .with_file_metadata_cache(Some(Arc::clone(footers)))
                    .with_page_index_policy(Some(parquet::file::metadata::PageIndexPolicy::Skip))
                    .fetch_metadata()
                    .await?;
                let widths = super::batchrows::footer_widths(&meta, schema);
                DFParquetMetadata::statistics_from_parquet_metadata(&meta, schema)
                    .map(|statistics| (statistics, widths))
            })
            .buffer_unordered(FOOTERS_IN_FLIGHT);
        let mut widths = vec![0; schema.fields().len()];
        while let Some(read) = reads.next().await {
            let (one, of_file) = read.ok()?;
            for (w, f) in widths.iter_mut().zip(of_file) {
                *w = (*w).max(f);
            }
            // A footer may type a column as the table does not (widened integers), and a range of
            // another type would mislead whatever read it.
            let typed = one.column_statistics.len() == schema.fields().len()
                && one
                    .column_statistics
                    .iter()
                    .zip(schema.fields())
                    .all(|(c, f)| {
                        [c.min_value.get_value(), c.max_value.get_value()]
                            .into_iter()
                            .flatten()
                            .all(|v| v.is_null() || v.data_type() == *f.data_type())
                    });
            let one = if typed {
                one
            } else {
                let mut cleared = one;
                cleared.column_statistics =
                    vec![ColumnStatistics::new_unknown(); schema.fields().len()];
                cleared
            };
            // A footer's range leaves out the NaNs of a float column, which DataFusion and DuckDB
            // both order above every number, so an aggregate answered from the range would not
            // match; an inexact range is only ever read as an estimate.
            let mut one = one;
            for (c, f) in one.column_statistics.iter_mut().zip(schema.fields()) {
                if f.data_type().is_floating() {
                    c.min_value = std::mem::take(&mut c.min_value).to_inexact();
                    c.max_value = std::mem::take(&mut c.max_value).to_inexact();
                }
            }
            merged = Some(match merged {
                None => one,
                Some(acc) => Statistics::try_merge_iter([&acc, &one], schema).ok()?,
            });
        }
        let mut stats = merged?;
        // The scan's statistics cover its partition columns, whose values the footers do not hold.
        stats.column_statistics.extend(
            self.partitions
                .iter()
                .map(|_| ColumnStatistics::new_unknown()),
        );
        // Before the statistics, which tell the next scan that both are here.
        let _ = seen.widths.set(widths);
        let _ = seen.statistics.set(stats.clone());
        Some(stats)
    }

    /// Sets `distinct_count` (inexact) on each column `filters` name whose dictionaries say.
    /// A dictionary page's header holds its value count, one small range read; the largest over
    /// the first row group of the first [`DICTIONARY_FILES`] segments is a lower bound of the
    /// column's distinct values, and exact for a column of few values such as `p_type`.
    async fn with_distinct(
        &self,
        seen: &Seen,
        stats: &mut datafusion_common::Statistics,
        filters: &[Expr],
        store: &Arc<dyn object_store::ObjectStore>,
        footers: &Arc<FileMetadataCache>,
    ) {
        use datafusion_common::stats::Precision;
        use datafusion_datasource_parquet::metadata::DFParquetMetadata;

        let mut wanted: Vec<String> = Vec::new();
        for f in filters {
            for c in f.column_refs() {
                if !wanted.contains(&c.name) {
                    wanted.push(c.name.clone());
                }
            }
        }
        for name in wanted {
            let Ok(i) = self.file_schema.index_of(&name) else {
                continue;
            };
            let cached = seen
                .distinct
                .lock()
                .ok()
                .and_then(|m| m.get(&name).copied());
            let ndv = match cached {
                Some(known) => known,
                None => {
                    let mut best: Option<usize> = None;
                    let mut all = true;
                    for file in seen.located.files.iter().take(DICTIONARY_FILES) {
                        let meta = DFParquetMetadata::new(store.as_ref(), &file.object_meta)
                            .with_file_metadata_cache(Some(Arc::clone(footers)))
                            .with_page_index_policy(Some(
                                parquet::file::metadata::PageIndexPolicy::Skip,
                            ))
                            .fetch_metadata()
                            .await;
                        let chunk = meta.ok().and_then(|m| {
                            m.row_groups().first().and_then(|g| {
                                g.columns()
                                    .iter()
                                    .find(|c| c.column_path().string() == name)
                                    .cloned()
                            })
                        });
                        let n = match chunk.as_ref().and_then(|c| c.dictionary_page_offset()) {
                            Some(off) if off >= 0 => {
                                dictionary_values(store, &file.object_meta.location, off as u64)
                                    .await
                            }
                            _ => None,
                        };
                        match n {
                            Some(n) => best = Some(best.map_or(n, |b| b.max(n))),
                            None => {
                                all = false;
                                break;
                            }
                        }
                    }
                    let found = if all { best } else { None };
                    if let Ok(mut m) = seen.distinct.lock() {
                        m.insert(name.clone(), found);
                    }
                    found
                }
            };
            if let (Some(n), Some(c)) = (ndv, stats.column_statistics.get_mut(i)) {
                c.distinct_count = Precision::Inexact(n);
            }
        }
    }
}

/// How many of a table's first segments `SegmentTable::with_distinct` reads a dictionary page from.
const DICTIONARY_FILES: usize = 4;

/// The value count in the header of the dictionary page at `offset`.
async fn dictionary_values(
    store: &Arc<dyn object_store::ObjectStore>,
    path: &object_store::path::Path,
    offset: u64,
) -> Option<usize> {
    use object_store::ObjectStoreExt;
    let bytes = store.get_range(path, offset..offset + 64).await.ok()?;
    parse_dictionary_values(&bytes)
}

/// The `num_values` of a Thrift compact `PageHeader` that holds a `DictionaryPageHeader` (field 7,
/// whose field 1 it is); `None` on anything else.
fn parse_dictionary_values(b: &[u8]) -> Option<usize> {
    fn varint(b: &[u8], at: &mut usize) -> Option<u64> {
        let (mut v, mut shift) = (0u64, 0);
        loop {
            let x = *b.get(*at)?;
            *at += 1;
            v |= u64::from(x & 0x7f) << shift;
            if x & 0x80 == 0 {
                return Some(v);
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
    }
    let zigzag = |v: u64| (v >> 1) as i64 ^ -((v & 1) as i64);
    let (mut at, mut id, mut inner_id, mut inside) = (0, 0i32, 0i32, false);
    loop {
        let h = *b.get(at)?;
        at += 1;
        if h == 0 {
            return None;
        }
        let (delta, kind) = (i32::from(h >> 4), h & 0x0f);
        let field = if inside { &mut inner_id } else { &mut id };
        *field = if delta == 0 {
            zigzag(varint(b, &mut at)?) as i32
        } else {
            *field + delta
        };
        match kind {
            // i16, i32, i64: a zigzag varint.
            4..=6 => {
                let v = zigzag(varint(b, &mut at)?);
                if inside && inner_id == 1 {
                    return usize::try_from(v).ok();
                }
            }
            12 if !inside && id == 7 => inside = true,
            _ => return None,
        }
    }
}

/// `lower(c)` as `c` for a column the host writes lower-case, so the predicate the scan prunes with
/// can use the segments' statistics and bloom filters. The filter above the scan keeps `lower`.
fn unlowered(e: Expr, lowercase: &HashSet<String>) -> DFResult<Expr> {
    e.transform_up(|e| match &e {
        Expr::ScalarFunction(f) if f.func.name() == "lower" => match f.args.as_slice() {
            [Expr::Column(c)] if lowercase.contains(&c.name) => {
                Ok(Transformed::yes(Expr::Column(c.clone())))
            }
            _ => Ok(Transformed::no(e)),
        },
        _ => Ok(Transformed::no(e)),
    })
    .map(|t| t.data)
}

#[async_trait]
impl TableProvider for SegmentTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let url = self.url.clone();
        let mut opts = datafusion_common::config::TableParquetOptions {
            global: state.config_options().execution.parquet.clone(),
            ..Default::default()
        };
        opts.global.pushdown_filters = true;
        let store = state.runtime_env().object_store(&url)?;
        // A footer cache is read only through this factory; a limit on the cache manager alone
        // leaves every statement reading every footer again (burrmill#98).
        let footers = footers_for(&url, state.runtime_env());
        let seen = self.seen()?;
        let mut stats = self.footer_statistics(&seen, &store, &footers).await;
        if let Some(stats) = stats.as_mut() {
            self.with_distinct(&seen, stats, filters, &store, &footers)
                .await;
        }
        let table_schema = datafusion_datasource::TableSchema::builder(self.file_schema.clone())
            .with_table_partition_cols(self.partitions.clone())
            .build();
        let every = state
            .config()
            .get_extension::<super::session::ColumnDecodeSample>()
            .map_or(0, |s| s.every());
        let source = ParquetSource::new(table_schema)
            .with_table_parquet_options(opts)
            .with_column_decode_sample(every);
        let bytes = MetricBuilder::new(source.metrics()).global_counter(SEALED_BYTES);
        let opened = Arc::new(Opened::default());
        let mut source = source.with_parquet_file_reader_factory(Arc::new(Unmetered {
            inner: Arc::new(CachedParquetFileReaderFactory::new(store, footers)),
            bytes,
            _opened: Arc::clone(&opened),
        }));
        let filters = filters
            .iter()
            .map(|f| unlowered(f.clone(), &self.lowercase))
            .collect::<DFResult<Vec<_>>>()?;
        let filters = filters
            .into_iter()
            .filter_map(|f| super::addresses::as_text_filter(f).transpose())
            .collect::<DFResult<Vec<_>>>()?;
        if let Some(pred) = conjunction(filters) {
            let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
            source = source.with_predicate(state.create_physical_expr(pred, &df_schema)?);
        }

        let files = &seen.located.files;
        let n = self
            .groups
            .min(state.config().target_partitions().max(1))
            .min(files.len().max(1));
        let mut groups: Vec<Vec<PartitionedFile>> = vec![Vec::new(); n];
        for (i, f) in files.iter().enumerate() {
            groups[i % n].push(f.clone());
        }
        let file_source: Arc<dyn FileSource> = Arc::new(source);
        let mut cfg = FileScanConfigBuilder::new(url, file_source)
            .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
            .with_projection_indices(projection.cloned())?
            .with_limit(limit)
            .with_batch_size(Some(super::batchrows::scan_rows(
                &self.file_schema,
                seen.widths.get().map_or(&[], Vec::as_slice),
                projection,
                state.runtime_env().memory_pool.memory_limit(),
                state.config().target_partitions(),
                state.config().batch_size(),
            )));
        if let Some(stats) = stats {
            cfg = cfg.with_statistics(stats);
        }
        let cfg = cfg.build();
        Ok(super::cancel::CancelExec::wrap_scan(
            DataSourceExec::from_data_source(cfg),
            opened,
        ))
    }
}

/// [`discover_tables`] over an object store: `<root>/segments/<table>-<hash>.parquet`, each table's
/// schema from its first segment's footer, read by range and not whole.
pub async fn discover_store_tables(
    store: &Arc<dyn object_store::ObjectStore>,
    root: &object_store::path::Path,
) -> crate::Result<Vec<NestTable>> {
    use futures::TryStreamExt;
    let sub = |e: object_store::Error| crate::BurrmillError::Substrate(e.to_string());
    let listed: Vec<_> = store
        .list(Some(&root.clone().join("segments")))
        .try_collect()
        .await
        .map_err(sub)?;
    let mut by_table: HashMap<String, Vec<(PathBuf, u64)>> = HashMap::new();
    for m in listed {
        let Some(stem) = m
            .location
            .filename()
            .and_then(|f| f.strip_suffix(".parquet"))
        else {
            continue;
        };
        let Some((table, _)) = stem.rsplit_once('-') else {
            continue;
        };
        by_table
            .entry(table.to_string())
            .or_default()
            .push((PathBuf::from(m.location.as_ref()), m.size));
    }
    let mut tables = Vec::new();
    for (name, mut files) in by_table {
        files.sort_by(|a, b| a.0.cmp(&b.0));
        let (first, size) = &files[0];
        let schema = footer_schema(store, &first.to_string_lossy(), *size).await?;
        tables.push(NestTable {
            name,
            schema,
            files,
            wide: Vec::new(),
            keyed: true,
            lowercase: Vec::new(),
            partitions: Vec::new(),
            partition_values: Vec::new(),
            store_url: None,
        });
    }
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(tables)
}

/// The columns of the segment at `key`, from its footer alone, as a scan of it reads them.
pub async fn footer_schema(
    store: &Arc<dyn object_store::ObjectStore>,
    key: &str,
    size: u64,
) -> crate::Result<SchemaRef> {
    let sub =
        |e: datafusion_common::DataFusionError| crate::BurrmillError::Substrate(e.to_string());
    let file = PartitionedFile::new(store_location(Path::new(key), true)?.to_string(), size);
    let mut reader: Box<dyn AsyncFileReader> =
        DefaultParquetFileReaderFactory::new(Arc::clone(store))
            .create_reader(0, file, None, &ExecutionPlanMetricsSet::new())
            .map_err(sub)?;
    let opts = ArrowReaderOptions::new();
    let footer = reader.get_metadata(Some(&opts)).await?;
    let meta = ArrowReaderMetadata::try_new(footer, opts)?;
    Ok(Arc::new(view_schema(meta.schema())))
}

/// What `store_location` gives a local file, canonicalising its directory once per `parents`.
#[cfg(not(target_arch = "wasm32"))]
pub(super) fn local_location(
    p: &Path,
    parents: &mut HashMap<PathBuf, PathBuf>,
) -> crate::Result<object_store::path::Path> {
    let (Some(parent), Some(name)) = (p.parent(), p.file_name()) else {
        return store_location(p, false);
    };
    // A symlinked file canonicalises to its target, which the directory alone cannot say, and a
    // missing one must still fail here as canonicalising it did.
    if !std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_file()) {
        return store_location(p, false);
    }
    // A bare file name's parent is empty, which canonicalising does not take for `.`.
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let dir = match parents.get(parent) {
        Some(dir) => dir.clone(),
        None => {
            let dir = std::fs::canonicalize(parent)
                .map_err(|e| crate::BurrmillError::Substrate(format!("{}: {e}", p.display())))?;
            parents.insert(parent.to_path_buf(), dir.clone());
            dir
        }
    };
    object_store::path::Path::from_absolute_path(dir.join(name))
        .map_err(|e| crate::BurrmillError::Substrate(e.to_string()))
}

#[cfg(target_arch = "wasm32")]
pub(super) fn local_location(
    p: &Path,
    _: &mut HashMap<PathBuf, PathBuf>,
) -> crate::Result<object_store::path::Path> {
    store_location(p, false)
}

/// A segment's location: a key in the engine's store, or a file on this machine.
fn store_location(p: &Path, keyed: bool) -> crate::Result<object_store::path::Path> {
    let sub = |e: object_store::path::Error| crate::BurrmillError::Substrate(e.to_string());
    if keyed {
        return object_store::path::Path::parse(p.to_string_lossy()).map_err(sub);
    }
    #[cfg(not(target_arch = "wasm32"))]
    return object_store::path::Path::from_filesystem_path(p).map_err(sub);
    #[cfg(target_arch = "wasm32")]
    Err(crate::BurrmillError::Substrate(format!(
        "{} is a local path, and a tab has no files",
        p.display()
    )))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_local_location_is_what_canonicalising_the_file_gives() {
        let tmp = tempfile::tempdir().unwrap();
        let real = tmp.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::write(real.join("a.parquet"), b"x").unwrap();
        std::fs::write(real.join("target.parquet"), b"y").unwrap();
        std::os::unix::fs::symlink(&real, tmp.path().join("linked")).unwrap();
        std::os::unix::fs::symlink(real.join("target.parquet"), real.join("b.parquet")).unwrap();
        let mut parents = HashMap::new();
        for p in [
            real.join("a.parquet"),
            tmp.path().join("linked/a.parquet"),
            real.join("b.parquet"),
            tmp.path().join("linked/b.parquet"),
        ] {
            assert_eq!(
                local_location(&p, &mut parents).unwrap(),
                object_store::path::Path::from_filesystem_path(&p).unwrap(),
                "{}",
                p.display()
            );
        }
        assert!(local_location(&real.join("missing.parquet"), &mut parents).is_err());
    }

    #[test]
    fn a_partition_run_again_is_charged_its_lists_once() {
        use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4_000));
        let opened = Opened::default();
        for _ in 0..3 {
            opened.running(0, &pool, 1_000).unwrap();
        }
        opened.running(1, &pool, 2_000).unwrap();
        assert_eq!(pool.reserved(), 3_000);
        let e = opened.running(2, &pool, 2_000).unwrap_err();
        assert!(e.to_string().contains("a scan's bookkeeping"), "{e}");
        assert_eq!(pool.reserved(), 3_000);
        drop(opened);
        assert_eq!(pool.reserved(), 0);
    }
}

#[cfg(test)]
mod dictionary_header {
    use super::parse_dictionary_values;

    #[test]
    fn reads_num_values() {
        // type=DICTIONARY_PAGE(2), sizes, then field 7 { num_values=150, encoding=PLAIN, ... }
        let h = [
            0x15, 0x04, 0x15, 0xc8, 0x03, 0x15, 0xc8, 0x03, 0x4c, 0x15, 0xac, 0x02, 0x15, 0x00,
            0x00, 0x00,
        ];
        assert_eq!(parse_dictionary_values(&h), Some(150));
        assert_eq!(parse_dictionary_values(&[0x15, 0x00]), None);
        assert_eq!(parse_dictionary_values(&[]), None);
    }
}
