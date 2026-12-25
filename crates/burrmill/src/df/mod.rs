//! DataFusion-hosted SQL over a nest, component crates plus an owned planner (roadmap 6.0 C).
//!
//! Off unless the `datafusion` feature is enabled. The default `burrmill` graph stays free of it.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use datafusion_catalog::view::ViewTable;
use datafusion_catalog::{MemTable, Session, TableProvider};
use datafusion_sql::parser::Statement as DfStatement;
use datafusion_sql::planner::SqlToRel;
use sqlparser::ast::Statement as SqlStatement;

use crate::error::{BurrmillError, Result};

mod addresses;
mod asof;
mod batchrows;
mod blobs;
mod bound;
mod cancel;
mod catalog;
mod checked;
mod compactviews;
mod heldinput;
mod opmetrics;
pub use textfn::TextFunction;
mod coercion;
mod constants;
mod corr;
mod correlate;
mod dag;
mod depth;
mod dialect;
mod emptysets;
mod latest;
mod literals;
mod narrow;
mod nullsub;
mod onerow;
mod params;
mod trycast;
mod utility;
pub use params::Param;
mod ordering;
mod outerorder;
pub use depth::check_expr_bounds;
mod builder;
pub use builder::EngineBuilder;

/// The dialect statements parse with, for a walk that must read what the engine reads.
#[cfg(test)]
pub(crate) fn engine_parses(sql: &str) -> bool {
    dialect::parse_statements(sql).is_ok()
}

pub(crate) use dialect::parse_asof;

pub(crate) fn duck_dialect() -> dialect::Duck {
    dialect::Duck
}
mod buildside;
mod cardinality;
mod deterministic;
mod receipt;
pub use receipt::{Receipt, engine_version};
mod datebounds;
mod dictionary;
mod distinct;
mod distinctrows;
mod doubles;
mod doubletext;
mod duckfns;
pub mod encode;
mod errors;
mod exclude;
mod extreme;
mod fastcast;
mod files;
mod floatsum;
mod fold;
mod gate;
mod grouptotal;
mod havinggroups;
mod host;
mod intervals;
mod joinedgroups;
mod joinedpredicates;
mod joinfilters;
mod lastnonnull;
mod lists;
mod literalkeys;
#[cfg(unix)]
mod localfs;
mod namedwindow;
mod names;
mod nestedorder;
mod ordered_agg;
mod otherkeys;
mod prefetch;
mod printf;
mod progressive;
mod rangebounds;
mod rangejoin;
mod recursivetypes;
mod regr;
mod requirements;
mod rowcounts;
mod rule;
mod sequential;
mod session;
mod sharedscan;
mod sharing;
mod smallinputs;
mod spillingjoins;
mod staticfilters;
mod strict;
mod tables;
mod temporal;
mod textfiles;
mod textlist;
mod windowedge;
#[cfg(not(target_arch = "wasm32"))]
mod workers;
pub use tables::duckdb_type;
mod subqueries;
mod textfn;
mod tojson;
mod topkfilter;
mod topn;
mod transitivekeys;
mod unionorder;
mod usingjoins;
mod wide;
mod widecells;

mod fusedpartial;
#[path = "generated/physical_planner.rs"]
mod physical_planner;
mod running;
mod runninggroups;
#[path = "generated/schema_equivalence.rs"]
mod schema_equivalence;

use catalog::{NestTable, SegmentTable};
use session::MiniSession;

/// What one engine may use, as a host gives DuckDB `max_memory`, `threads` and `temp_directory`.
#[derive(Debug, Clone)]
pub struct Budget {
    /// Working memory of every statement and the footer cache together.
    pub memory_bytes: usize,
    /// Planning partitions, fold workers and the runtime's worker threads.
    pub threads: usize,
    /// Where operators that can spill may write, and how much. `None` refuses over the bound instead.
    pub spill: Option<(std::path::PathBuf, u64)>,
}

/// A memory pool several engines draw on, so one budget bounds their statements together rather
/// than each of them (nuthatch #1792). The footer caches stay outside it.
#[derive(Debug, Clone)]
pub struct SharedPool {
    pub(crate) pool: Arc<dyn datafusion_execution::memory_pool::MemoryPool>,
    /// Built by [`SharedPool::spilling`], for engines with a spill directory.
    pub(crate) spills: bool,
}

impl SharedPool {
    /// The pool a budget of `memory_bytes` with no spill directory gives its statements, as one
    /// budgeted engine builds.
    pub fn new(memory_bytes: usize) -> Self {
        Self {
            pool: session::budget_pool(memory_bytes, false),
            spills: false,
        }
    }

    /// As [`SharedPool::new`], for engines whose budgets have a spill directory: operators that can
    /// spill share what the others leave rather than the first taking it all.
    pub fn spilling(memory_bytes: usize) -> Self {
        Self {
            pool: session::budget_pool(memory_bytes, true),
            spills: true,
        }
    }

    /// Bytes the statements of every engine on it hold.
    pub fn reserved(&self) -> usize {
        self.pool.reserved()
    }
}

/// Statements that have computed their selection in this process, for a host's test that a statement
/// it ran unmetered paid nothing for it.
#[doc(hidden)]
pub fn selection_passes() -> u64 {
    catalog::SELECTIONS.load(std::sync::atomic::Ordering::Relaxed)
}

/// File lists built in this process, for a test that binding a table to the files it already has
/// builds none.
#[doc(hidden)]
pub fn file_lists_built() -> u64 {
    host::LISTS_BUILT.load(std::sync::atomic::Ordering::Relaxed)
}

/// CSV and JSON files read as byte ranges on several threads in this process, for a test that a
/// large file is read that way.
#[doc(hidden)]
pub fn text_range_reads() -> u64 {
    textfiles::RANGE_READS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Owned folds running in this process, for a test that a stopped statement's fold stops with it.
#[doc(hidden)]
pub fn folds_running() -> usize {
    fold::RUNNING.load(std::sync::atomic::Ordering::Relaxed)
}

/// Keeps the summaries of local segments as a bind does, with the statistics of `columns`, and
/// returns what their map counts, for a test that the count is the heap they take.
#[doc(hidden)]
pub fn keep_summaries(paths: &[std::path::PathBuf], columns: &[&str]) -> usize {
    catalog::keep_summaries(paths, columns)
}

/// Footers the metered pass has read in this process, for a test that a statement run again reads none.
#[doc(hidden)]
pub fn selection_footer_reads() -> u64 {
    catalog::SELECTION_FOOTER_READS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Local segment footers read in this process, for a test that a second engine reads none again.
#[doc(hidden)]
pub fn footer_reads() -> u64 {
    host::FOOTER_READS.load(std::sync::atomic::Ordering::Relaxed)
}

/// What one statement did once it has run (nuthatch RFC-0073 FR4).
///
/// `sealed_bytes_scanned` is the figure meant to repeat: decided from immutable footers before the
/// plan runs, it is the same for the same statement over the same segments. `sealed_bytes_read` is what
/// was fetched, which a TopK's dynamic filter or a `LIMIT` cuts by how the partitions raced. Time and
/// memory move with the machine and its load.
///
/// CPU is the scans' alone, timed around their polls by the thread clock. DataFusion's per-operator
/// `elapsed_compute` would cover the rest, but a scan registers it per segment, so reading it at the
/// end means holding that set through the scan: 7 KiB a segment outside the pool in
/// `tests/df_scanpool.rs`, against 1 KiB without (#86).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueryMetrics {
    /// Data bytes of the column chunks the plan selects: its projection and filter columns, in every
    /// row group its static predicate keeps by row-group statistics. Footers excluded.
    pub sealed_bytes_scanned: u64,
    /// Data bytes the scans and owned folds actually read, footers excluded.
    pub sealed_bytes_read: u64,
    /// Rows the statement answered with.
    pub output_rows: u64,
    /// Wall time from admission to the last batch, planning and the caller's handling of each included.
    pub exec_nanos: u64,
    /// The most the statement held against the memory pool at once.
    pub peak_memory_bytes: u64,
    /// Thread CPU the segment scans spent inside their own polls: fetching what was already read,
    /// decoding, filtering. Operators above the scans, and an owned fold, are not counted.
    pub scan_cpu_nanos: u64,
}

/// What may stop one statement besides the engine's own token.
#[derive(Debug, Clone, Default)]
pub struct Stop {
    /// Cancels this statement and no other.
    pub cancel: crate::CancelToken,
    /// Past it the statement is refused as `Timeout`, wherever it has got to.
    pub deadline: Option<std::time::Instant>,
}

/// Concrete engine: SQL in, RecordBatches out. Generics stay inside this crate.
///
/// An engine serving untrusted SQL is opened with a [`Budget`]. Without one nothing charges what a
/// statement builds to a pool, so values each under the value limit add up without bound.
pub struct Engine {
    /// Taken only by `Drop`. A tab has no runtime; its event loop drives `sql_async`.
    #[cfg(not(target_arch = "wasm32"))]
    rt: Option<tokio::runtime::Runtime>,
    session: MiniSession,
    /// Partitions for a table the host registers later (`host.rs`); the ones opened here use it too.
    threads: usize,
    /// First-come-first-served admission, as on the owned path (roadmap 5.3). Without it, 32
    /// clients sharing one runtime starved one of them outright (roadmap 6.8).
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    gate: crate::gate::Gate,
    /// Stops every statement on the engine, in flight or still to come, until the host resets it.
    /// Each statement runs under a token of its own beneath this one.
    cancel: crate::CancelToken,
    /// Whether `EXPLAIN` answers. Its plan names segment paths and the hidden registrations.
    explain: std::sync::atomic::AtomicBool,
    /// The longest statement [`Engine::set_sql_limit`] admits.
    sql_limit: std::sync::atomic::AtomicUsize,
    /// Inside a host transaction: what each name it has touched was bound to before it.
    txn: Option<HashMap<String, Option<Arc<dyn datafusion_expr::TableSource>>>>,
    /// Each store segment's columns, as `register_store_facts` read them from its footer. Sealed
    /// segments never change, so once. Local files share a process-wide cache instead.
    bound_segments: HashMap<(std::path::PathBuf, u64), arrow::datatypes::SchemaRef>,
    /// The tables the builder read from CSV and JSON files, and how a receipt names each file.
    text_inputs: Vec<receipt::TextInput>,
}

impl Engine {
    /// The store that [`Engine::register_store_facts`] reads segments from, and any table opened
    /// by [`Engine::open_store`]. Replaces an earlier one.
    pub fn attach_store(&self, store: Arc<dyn object_store::ObjectStore>) -> Result<()> {
        let url = datafusion_execution::object_store::ObjectStoreUrl::parse(catalog::NEST_STORE)
            .map_err(df_err)?;
        self.session
            .runtime_env()
            .register_object_store(url.as_ref(), store);
        Ok(())
    }

    fn store(&self) -> Result<Arc<dyn object_store::ObjectStore>> {
        let url = datafusion_execution::object_store::ObjectStoreUrl::parse(catalog::NEST_STORE)
            .map_err(df_err)?;
        self.session
            .runtime_env()
            .object_store(&url)
            .map_err(|_| BurrmillError::Substrate("no store attached".into()))
    }

    fn from_tables(
        tables: Vec<NestTable>,
        threads: usize,
        budget: Option<Budget>,
        shared: Option<&SharedPool>,
        stores: Vec<(String, Arc<dyn object_store::ObjectStore>)>,
    ) -> Result<Self> {
        let threads = budget.as_ref().map_or(threads, |b| b.threads.max(1));
        // One partition, so no operator repartitions and nothing spawns a task.
        #[cfg(target_arch = "wasm32")]
        let threads = {
            let _ = threads;
            1
        };
        #[cfg(not(target_arch = "wasm32"))]
        let rt = {
            let mut rt = tokio::runtime::Builder::new_multi_thread();
            if budget.is_some() {
                rt.worker_threads(threads);
            }
            // Partition tasks run the plan's operators, which recurse as deep as the planner's.
            rt.thread_stack_size(PLAN_STACK_BYTES);
            rt.enable_all()
                .build()
                .map_err(|e| BurrmillError::Substrate(e.to_string()))?
        };
        let mut fold_tables = std::collections::HashMap::new();
        // The owned fold opens segment files itself, so a table in a store has none; the
        // substitution then declines and DataFusion's aggregate runs instead. Under a budget that
        // may spill it declines too: that aggregate spills where the fold, held to the pool, refuses.
        let spills = budget.as_ref().is_some_and(|b| b.spill.is_some());
        for t in tables
            .iter()
            .filter(|t| !spills && !t.files.is_empty() && !t.keyed && t.partitions.is_empty())
        {
            let name = if t.wide.is_empty() {
                t.name.clone()
            } else {
                format!("{}__raw", t.name)
            };
            let files = t.files.iter().map(|(p, _)| p.clone());
            fold_tables.insert(
                name.clone(),
                crate::segment::SealedSegments::from_files(name, files),
            );
        }
        #[cfg(not(target_arch = "wasm32"))]
        let pool = Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(threads.max(1))
                .thread_name(|i| format!("burrmill-fold-{i}"))
                .build()
                .map_err(|e| BurrmillError::Substrate(e.to_string()))?,
        );
        #[cfg(target_arch = "wasm32")]
        let pool = tab_pool()?;
        let fold = fold::FoldTables {
            tables: Arc::new(fold_tables),
            pool,
        };
        let cancel = crate::CancelToken::new();
        let mut session = MiniSession::new(threads, fold, budget.as_ref(), shared, cancel.clone())
            .map_err(df_err)?;
        for (url, store) in stores {
            session.runtime_env().register_object_store(
                datafusion_execution::object_store::ObjectStoreUrl::parse(&url)
                    .map_err(df_err)?
                    .as_ref(),
                store,
            );
        }
        let groups = threads.max(1);
        for t in &tables {
            let provider: Arc<dyn TableProvider> = if t.files.is_empty() {
                Arc::new(MemTable::try_new(t.schema.clone(), vec![vec![]]).map_err(df_err)?)
            } else {
                Arc::new(SegmentTable::new(t, groups)?)
            };
            if t.wide.is_empty() {
                session.note_addresses(&t.name, t.lowercase.iter().cloned());
                session.register_table(&t.name, provider);
            } else {
                let raw = format!("{}__raw", t.name);
                session.note_addresses(&raw, t.lowercase.iter().cloned());
                session.register_table(&raw, provider);
                let dec: String = t
                    .wide
                    .iter()
                    .map(|c| {
                        format!(
                            ", TRY_CAST(\"{c}\" AS DECIMAL(38,0)) AS \"{c}_dec\", \
                             (\"{c}\" IS NOT NULL AND TRY_CAST(\"{c}\" AS DECIMAL(38,0)) IS NULL) \
                             AS \"{c}_overflow\""
                        )
                    })
                    .collect();
                let sql = format!("SELECT *{dec} FROM \"{raw}\"");
                let logical = plan_query(&session, &sql, &crate::CancelToken::new())?;
                session.register_table(&t.name, Arc::new(ViewTable::new(logical, Some(sql))));
            }
        }
        session
            .build_information_schema(|n| n.ends_with("__raw"))
            .map_err(df_err)?;
        let gate = crate::gate::Gate::new(crate::default_width(threads.max(1)));
        Ok(Self {
            #[cfg(not(target_arch = "wasm32"))]
            rt: Some(rt),
            session,
            threads: threads.max(1),
            gate,
            cancel,
            explain: std::sync::atomic::AtomicBool::new(true),
            sql_limit: std::sync::atomic::AtomicUsize::new(SQL_LIMIT),
            txn: None,
            bound_segments: Default::default(),
            text_inputs: Vec::new(),
        })
    }

    /// Define a view over the nest's tables and earlier views, as nuthatch defines its authored
    /// ones: `body` is the query after `AS`.
    pub fn register_view(&mut self, name: &str, body: &str) -> Result<()> {
        self.refuse_replacing_a_table(name)?;
        let logical = plan_query(&self.session, body, &crate::CancelToken::new())?;
        self.session.register_table(
            name,
            Arc::new(ViewTable::new(logical, Some(body.to_string()))),
        );
        self.session
            .build_information_schema(|n| n.ends_with("__raw"))
            .map_err(df_err)
    }

    /// A view replaces a view, as `CREATE OR REPLACE VIEW` does, but not a table: DuckDB refuses that,
    /// and a host that degrades the one view rather than lose the table depends on the refusal.
    fn refuse_replacing_a_table(&self, name: &str) -> Result<()> {
        use datafusion_catalog::default_table_source::source_as_provider;
        let table = self
            .session
            .table_source(name)
            .and_then(|s| source_as_provider(&s).ok())
            .is_some_and(|p| p.is::<datafusion_catalog::MemTable>());
        if table {
            return Err(BurrmillError::Plan(format!(
                "Catalog Error: Existing object {name} is of type Table, trying to replace with type View"
            )));
        }
        Ok(())
    }

    /// A host's own scalar function, as nuthatch registers `nuthatch_abi_tuple` and its kind into
    /// DuckDB. It is the host's to audit (`df_functions` covers only what Burrmill registers), and a
    /// function returning an integer or decimal type is refused by the checked rule unless it can
    /// be shown not to overflow, so hosts return text or check their own arithmetic.
    pub fn register_scalar_udf(&mut self, f: Arc<datafusion_expr::ScalarUDF>) {
        self.session.register_udf(f);
    }

    /// A host's text function under `name`: `arity` text arguments, one text result, NULL in any
    /// argument gives NULL, and `f`'s error refuses the statement.
    pub fn register_text_function(&mut self, name: &str, arity: usize, f: TextFunction) {
        self.session
            .register_udf(textfn::TextFn::udf(name, arity, f));
    }

    /// Every scalar, aggregate and window function a statement can call, sorted.
    pub fn function_names(&self) -> Vec<String> {
        self.session.function_names()
    }

    /// The DuckDB spellings the dialect rewrites to a registered function, so are not in
    /// [`Engine::function_names`] but are answered.
    pub fn duckdb_spellings() -> &'static [&'static str] {
        dialect::DUCKDB_SPELLINGS
    }

    /// Every registered name, the `__raw`, `__hot` and `__union` parts a statement may not name
    /// included. [`Engine::visible_tables`] is the listing a host serves.
    pub fn tables(&self) -> Vec<String> {
        self.session.table_names()
    }

    /// Run a query. DDL, DML, COPY, and table functions are refused before they plan.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sql(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        self.sql_for_each(sql, |b| {
            out.push(b);
            Ok(())
        })?;
        if self.is_deterministic() {
            let schema = match out.first() {
                Some(b) => b.schema(),
                None => self.result_schema(sql)?,
            };
            return deterministic::canonical(&schema, &out).map_err(df_err);
        }
        Ok(out)
    }

    /// Deterministic mode, off by default: the same statement over the same rows answers the same
    /// bytes from [`Engine::sql`], [`Engine::sql_async`] and [`Engine::sql_ipc`] at any thread count and over any split of
    /// the rows into segments. Rows the statement leaves unordered come in a canonical order, ties
    /// in every ORDER BY a LIMIT or a window reads are broken by every column, and float variance,
    /// correlation and regression, approximate percentiles, and volatile and clock functions are
    /// refused. A batch streamed by `sql_for_each` is not cut canonically.
    pub fn set_deterministic(&self, on: bool) {
        self.session
            .deterministic()
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// `sql`'s answer and its receipt: the statement normalised, the engine and its settings, the
    /// content of every input it reads and the answer's hash, for anyone holding the same inputs
    /// to re-check with [`Engine::verify_receipt`]. Needs deterministic mode. Every input file is
    /// read whole to hash it.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sql_receipt(&self, sql: &str) -> Result<(Vec<RecordBatch>, Receipt)> {
        self.refuse_without_determinism()?;
        let statement = receipt::normalised(sql);
        let logical = plan_query(&self.session, &statement, &self.cancel)?;
        let env = self.session.runtime_env();
        let inputs = self.block_on(async {
            let inputs = receipt::inputs_of(&logical, &self.text_inputs).await?;
            receipt::hash_inputs(inputs, env).await
        })?;
        let batches = self.sql(&statement)?;
        let answer = receipt::answer_hash(&batches[0].schema(), &batches)?;
        Ok((batches, self.receipt_of(statement, inputs, answer)))
    }

    /// Whether this engine and the inputs it holds reproduce `receipt`: the same engine and
    /// settings, inputs of the same content, and the same answer. `Unverified` names the first
    /// field that differs.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn verify_receipt(&self, receipt: &Receipt) -> Result<()> {
        self.refuse_unmatched_settings(receipt)?;
        let (_, got) = self.sql_receipt(&receipt.statement)?;
        match receipt::mismatch(receipt, &got) {
            Some(why) => Err(BurrmillError::Unverified(why)),
            None => Ok(()),
        }
    }

    /// [`Engine::sql_receipt`] on the caller's event loop, in a tab.
    #[cfg(target_arch = "wasm32")]
    pub async fn sql_receipt_async(&self, sql: &str) -> Result<(Vec<RecordBatch>, Receipt)> {
        self.refuse_without_determinism()?;
        let statement = receipt::normalised(sql);
        let logical = plan_query(&self.session, &statement, &self.cancel)?;
        let inputs = receipt::inputs_of(&logical, &self.text_inputs).await?;
        let inputs = receipt::hash_inputs(inputs, self.session.runtime_env()).await?;
        let batches = self.sql_async(&statement).await?;
        let schema = match batches.first() {
            Some(b) => b.schema(),
            None => self.result_schema(&statement)?,
        };
        let answer = receipt::answer_hash(&schema, &batches)?;
        Ok((batches, self.receipt_of(statement, inputs, answer)))
    }

    /// [`Engine::verify_receipt`] on the caller's event loop, in a tab.
    #[cfg(target_arch = "wasm32")]
    pub async fn verify_receipt_async(&self, receipt: &Receipt) -> Result<()> {
        self.refuse_unmatched_settings(receipt)?;
        let (_, got) = self.sql_receipt_async(&receipt.statement).await?;
        match receipt::mismatch(receipt, &got) {
            Some(why) => Err(BurrmillError::Unverified(why)),
            None => Ok(()),
        }
    }

    fn receipt_of(&self, statement: String, inputs: Vec<String>, answer: String) -> Receipt {
        Receipt {
            engine: receipt::engine_version(),
            strict_decimals: self
                .session
                .strict()
                .load(std::sync::atomic::Ordering::Relaxed),
            statement,
            inputs,
            answer,
        }
    }

    fn refuse_without_determinism(&self) -> Result<()> {
        if self.is_deterministic() {
            return Ok(());
        }
        Err(BurrmillError::Config(
            "a receipt needs deterministic mode: set_deterministic(true)".into(),
        ))
    }

    fn refuse_unmatched_settings(&self, receipt: &Receipt) -> Result<()> {
        let here = self.receipt_of(String::new(), Vec::new(), String::new());
        if here.engine != receipt.engine || here.strict_decimals != receipt.strict_decimals {
            let why = receipt::mismatch(receipt, &here).unwrap_or_default();
            return Err(BurrmillError::Unverified(why));
        }
        Ok(())
    }

    /// `f` to completion on the engine's runtime, from a thread of its own when the caller is
    /// already inside one.
    #[cfg(not(target_arch = "wasm32"))]
    fn block_on<T: Send>(&self, f: impl std::future::Future<Output = T> + Send) -> T {
        if tokio::runtime::Handle::try_current().is_err() {
            return self.runtime().block_on(f);
        }
        std::thread::scope(|s| {
            s.spawn(|| self.runtime().block_on(f))
                .join()
                .expect("a receipt's hashing thread")
        })
    }

    fn is_deterministic(&self) -> bool {
        self.session
            .deterministic()
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A handle that stops every statement on the engine, from any thread, at its next batch
    /// boundary, and refuses each later one until the host calls [`crate::CancelToken::reset`].
    /// To stop one statement alone, run it with [`Engine::sql_for_each_stoppable`].
    /// A DataFusion join does not yield inside itself (apache/datafusion#19358), so the delay is
    /// bounded by one operator's work, not by one batch; the caller's deadline still stands.
    pub fn cancel_token(&self) -> crate::CancelToken {
        self.cancel.clone()
    }

    /// Bytes the statements in flight hold against the engine's memory pool.
    pub fn memory_reserved(&self) -> usize {
        self.session.runtime_env().memory_pool.reserved()
    }

    /// The longest statement, in bytes, the engine parses. Past it the statement is refused before it
    /// is tokenized. 1 MiB unless set; a view the host registers is not held to it.
    pub fn set_sql_limit(&self, bytes: usize) {
        self.sql_limit
            .store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    fn refuse_long_sql(&self, sql: &str) -> Result<()> {
        let limit = self.sql_limit.load(std::sync::atomic::Ordering::Relaxed);
        if sql.len() > limit {
            return Err(BurrmillError::NotAllowed(format!(
                "a statement of {} bytes is longer than the {limit} this surface parses",
                sql.len()
            )));
        }
        Ok(())
    }

    /// The most one value a statement builds may hold: a function's result, a `||`, a
    /// `string_agg`, a literal repeated per row. Past it the statement is refused. 16 MiB unless set.
    pub fn set_value_limit(&self, bytes: usize) {
        self.session.limits().set_value_limit(bytes);
    }

    /// Strict decimals, off by default: a DECIMAL answer is exact at its declared scale or refused.
    /// `/` over integers and DECIMALs, AVG over a DECIMAL and every implicit DECIMAL to DOUBLE are
    /// refused, `div(a, b, scale, mode)` divides at a named scale and rounding, and a cast that would
    /// drop nonzero digits fails where DuckDB rounds. A written cast to DOUBLE stands.
    pub fn set_strict_decimals(&self, on: bool) {
        self.session
            .strict()
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// A statement whose tables hold fewer bytes than this, 4 MiB unless set, is planned in one
    /// partition: no repartition, merge or partition task for a few rows. Zero plans every
    /// statement across the engine's threads.
    pub fn set_small_statement_bytes(&self, bytes: u64) {
        self.session.set_small_bytes(bytes);
    }

    /// Makes a Parquet scan decode one row group in `every` one column at a time, so `EXPLAIN
    /// ANALYZE` shows `sample_decode_time[column]` and `sample_rows[column]` for each column the
    /// scan reads, beside the `decode_time`, `compressed_bytes[column]` and
    /// `uncompressed_bytes[column]` it always shows. The sample reads and decodes those row
    /// groups a second time, so it is off (0) unless set here or by `BURRMILL_COLUMN_DECODE_SAMPLE`.
    pub fn set_column_decode_sample(&self, every: usize) {
        self.session.set_column_decode_sample(every);
    }

    /// Whether `EXPLAIN` and `EXPLAIN ANALYZE` answer or are refused. A host serving untrusted SQL
    /// refuses them: a plan shows the server's segment paths and the `__raw`, `__hot` and `__union`
    /// registrations the surface otherwise hides.
    pub fn set_explain(&self, allowed: bool) {
        self.explain
            .store(allowed, std::sync::atomic::Ordering::Relaxed);
    }

    fn refuse_explain(&self, plan: &datafusion_expr::LogicalPlan) -> Result<()> {
        use datafusion_expr::LogicalPlan;
        if matches!(plan, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_))
            && !self.explain.load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(BurrmillError::NotAllowed(
                "EXPLAIN is not served on this surface".into(),
            ));
        }
        Ok(())
    }

    /// Bytes of Parquet footers kept between statements, outside the pool: the engine's own for a
    /// store's segments and the process's for local ones, which every engine reads. Each is held
    /// to an eighth of a budget, which the pool was sized without.
    pub fn footer_cache_bytes(&self) -> usize {
        self.session.footer_bytes()
    }

    /// Tasks alive on the engine's runtime. A cancelled or refused statement returns before its
    /// partition tasks stop, each at its next yield, and its memory goes back as they do: zero here
    /// is when it has.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn tasks_alive(&self) -> usize {
        self.runtime().metrics().num_alive_tasks()
    }

    /// The most the statements have held against a budgeted engine's pool since the last call, and
    /// zero without a budget.
    pub fn take_memory_peak(&self) -> usize {
        let pool = &self.session.runtime_env().memory_pool;
        match datafusion_execution::memory_pool::PeakRecordingPool::from_pool(pool.as_ref()) {
            Some(p) => {
                let peak = p.peak_reserved();
                p.reset_peak();
                peak
            }
            None => 0,
        }
    }
}

impl Engine {
    /// Run a query and hand each batch to `f` as it is produced, holding none of them.
    ///
    /// `sql` collects; a million-row answer is then a million rows live at once, which is the
    /// caller's memory and not the engine's. An encoder writing to a socket wants this instead.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sql_for_each(&self, sql: &str, f: impl FnMut(RecordBatch) -> Result<()>) -> Result<()> {
        self.sql_for_each_metered(sql, None, f)
    }

    /// As [`Engine::sql_for_each`], adding what the statement did to `metrics`: as far as it got, so a
    /// statement `f` stopped or the engine refused still reports what it read. The selection is a
    /// footer pass over every segment the plan scans, which `None` does not pay: it runs exactly as
    /// [`Engine::sql_for_each`] does.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sql_for_each_metered(
        &self,
        sql: &str,
        metrics: Option<&mut QueryMetrics>,
        f: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.sql_for_each_with_params(sql, &[], metrics, f)
    }

    /// As [`Engine::sql_for_each_metered`], with `params` bound to `$1`, `$2` and on once the
    /// statement has been refused or planned as any other is.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sql_for_each_with_params(
        &self,
        sql: &str,
        params: &[Param],
        metrics: Option<&mut QueryMetrics>,
        f: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.sql_for_each_stoppable(sql, params, &Stop::default(), metrics, f)
    }

    /// As [`Engine::sql_for_each_with_params`], stopped by `stop` as well as by the engine's token:
    /// `Cancelled` when its token or the engine's is cancelled, `Timeout` once its deadline passes.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sql_for_each_stoppable(
        &self,
        sql: &str,
        params: &[Param],
        stop: &Stop,
        metrics: Option<&mut QueryMetrics>,
        f: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        let token = crate::CancelToken::under(&[&self.cancel, &stop.cancel], stop.deadline);
        match self.run_statement(sql, params, &token, metrics, f) {
            Err(BurrmillError::Cancelled)
                if token.timed_out()
                    && !self.cancel.is_cancelled()
                    && !stop.cancel.is_cancelled() =>
            {
                Err(BurrmillError::Timeout)
            }
            r => self.with_spill_hint(r),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn run_statement(
        &self,
        sql: &str,
        params: &[Param],
        token: &crate::CancelToken,
        mut metrics: Option<&mut QueryMetrics>,
        mut f: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        // Parsed first, so malformed SQL is a syntax error as DuckDB reports it, not a refusal.
        self.refuse_long_sql(sql)?;
        let cached = self.cached_plan(sql, params);
        let admitted = std::sync::OnceLock::new();
        // The statement is planned and runs on a thread of its own, its batches come back here,
        // and `f` stays on the caller's. A host runtime will not be blocked; and without one,
        // planning and execution ran on the caller's stack, which a 1 MiB thread could not hold
        // in debug (#168).
        let held = metrics.as_deref_mut();
        let r = workers::scope(|s| {
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let (done, waited) = std::sync::mpsc::sync_channel(1);
            let admitted = &admitted;
            let run = s
                .spawn(move || {
                    let planned = match cached {
                        Some(p) => Planned::Optimized(p),
                        None => Planned::Fresh(self.plan_fresh(sql, params, token)?),
                    };
                    // The host arms the engine's token and clears it. Clearing it here would run a
                    // statement whose cancel arrived before it, or while it was still being planned.
                    if token.is_cancelled() {
                        return Err(BurrmillError::Cancelled);
                    }
                    // A cancel also frees a statement queued behind slow ones.
                    let _pass = self
                        .gate
                        .enter_cancellable(token)
                        .ok_or(BurrmillError::Cancelled)?;
                    let _ = admitted.set(std::time::Instant::now());
                    // Not `Cancelled`: the caller's `f` refused, and what was read still counts.
                    let gone = || BurrmillError::Substrate("the caller stopped reading".into());
                    let mut send = |b: RecordBatch| {
                        let wide = b.get_array_memory_size() > READ_AHEAD_BYTES;
                        tx.send((b, wide)).map_err(|_| gone())?;
                        if wide {
                            waited.recv().map_err(|_| gone())?;
                        }
                        Ok(())
                    };
                    cancel::planning(token, || {
                        self.runtime()
                            .block_on(self.stream(planned, sql, params, token, &mut send, held))
                    })
                })
                .map_err(|e| BurrmillError::Substrate(format!("statement thread: {e}")))?;
            // Refused by `f`: `rx` goes with the loop, the next send fails and the statement ends.
            // `done` goes with it too, or a statement waiting on a wide batch would wait for ever.
            let f = &mut f;
            let taken = rx.into_iter().try_for_each(move |(b, wide)| {
                f(b)?;
                if wide {
                    let _ = done.send(());
                }
                Ok(())
            });
            let run = run.join().unwrap_or_else(|p| Err(panicked(p)));
            taken.and(run)
        });
        if let (Some(m), Some(started)) = (metrics, admitted.get()) {
            m.exec_nanos += started.elapsed().as_nanos() as u64;
        }
        r
    }

    /// A pool refusal on an engine with no spill directory says that one would help.
    #[cfg(not(target_arch = "wasm32"))]
    fn with_spill_hint(&self, r: Result<()>) -> Result<()> {
        match r {
            Err(BurrmillError::LimitExceeded(m))
                if m.starts_with(errors::POOL_EXHAUSTED)
                    && !self.session.runtime_env().disk_manager.tmp_files_enabled() =>
            {
                Err(BurrmillError::LimitExceeded(errors::with_spill_hint(&m)))
            }
            r => r,
        }
    }

    /// Run a query on the caller's event loop, for a host with one thread and no runtime: a
    /// browser tab. The plan runs in one partition, so nothing in it spawns a task.
    #[cfg(target_arch = "wasm32")]
    pub async fn sql_async(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        self.sql_async_for_each(sql, |b| {
            out.push(b);
            Ok(())
        })
        .await?;
        match out.first() {
            Some(b) if self.is_deterministic() => {
                deterministic::canonical(&b.schema(), &out).map_err(df_err)
            }
            // However many empty batches the plan made, none.
            None if self.is_deterministic() => Ok(Vec::new()),
            _ => Ok(out),
        }
    }

    /// As [`Engine::sql_for_each`], on the caller's event loop: each batch to `f` as it is made, so
    /// a tab holding a million-row answer holds it once, in whatever `f` makes of it.
    #[cfg(target_arch = "wasm32")]
    pub async fn sql_async_for_each(
        &self,
        sql: &str,
        f: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.sql_async_for_each_with_params(sql, &[], f).await
    }

    /// As [`Engine::sql_async_for_each`], with `params` bound to `$1`, `$2` and on.
    #[cfg(target_arch = "wasm32")]
    pub async fn sql_async_for_each_with_params(
        &self,
        sql: &str,
        params: &[Param],
        mut f: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.refuse_long_sql(sql)?;
        let token = crate::CancelToken::under(&[&self.cancel], None);
        let planned = match self.cached_plan(sql, params) {
            Some(p) => Planned::Optimized(p),
            None => Planned::Fresh(self.plan_fresh(sql, params, &token)?),
        };
        if token.is_cancelled() {
            return Err(BurrmillError::Cancelled);
        }
        self.stream(planned, sql, params, &token, &mut f, None)
            .await
    }

    /// A statement run before, under the same catalogue and settings, is not planned again.
    fn cached_plan(
        &self,
        sql: &str,
        params: &[Param],
    ) -> Option<Arc<datafusion_expr::LogicalPlan>> {
        if !params.is_empty() {
            return None;
        }
        self.session.cached_plan(sql)
    }

    /// `sql` parsed, refused or planned, and bound to `params`. On the statement's own thread.
    fn plan_fresh(
        &self,
        sql: &str,
        params: &[Param],
        token: &crate::CancelToken,
    ) -> Result<datafusion_expr::LogicalPlan> {
        let logical = plan_on_stack(&self.session, sql, token, true)?;
        refuse_non_query(sql)?;
        self.refuse_explain(&logical)?;
        params::bind(logical, params)
    }

    /// Addresses are read as fixed binary while every value in an address column is one. The
    /// first that is not refuses the statement, and if no batch has reached `f` yet the engine
    /// reads addresses as text from then on and runs the statement again.
    async fn stream(
        &self,
        planned: Planned,
        sql: &str,
        params: &[Param],
        token: &crate::CancelToken,
        f: &mut impl FnMut(RecordBatch) -> Result<()>,
        mut metrics: Option<&mut QueryMetrics>,
    ) -> Result<()> {
        let mut sent = 0usize;
        let r = self
            .stream_once(
                planned,
                sql,
                params,
                token,
                &mut |b| {
                    sent += 1;
                    f(b)
                },
                metrics.as_deref_mut(),
            )
            .await;
        match r {
            Err(BurrmillError::Substrate(ref m))
                if sent == 0
                    && m.contains(addresses::NOT_AN_ADDRESS)
                    && self.session.address_refused()
                    && self.session.addresses_off() =>
            {
                log::warn!("{m}: addresses are read as text from now on");
                // Planned afresh: the plan that refused holds what its shared subqueries ran.
                let fresh = params::bind(plan_query(&self.session, sql, token)?, params)?;
                self.stream_once(Planned::Fresh(fresh), sql, params, token, f, metrics)
                    .await
            }
            r => r,
        }
    }

    async fn stream_once(
        &self,
        planned: Planned,
        sql: &str,
        params: &[Param],
        token: &crate::CancelToken,
        f: &mut impl FnMut(RecordBatch) -> Result<()>,
        metrics: Option<&mut QueryMetrics>,
    ) -> Result<()> {
        let optimized = match planned {
            Planned::Optimized(p) => p,
            Planned::Fresh(logical) => {
                let stamp = self.session.stamp();
                let keep = params.is_empty() && self.session.may_keep(sql, &logical);
                let optimized = self
                    .session
                    .optimize_owned(logical)
                    .map_err(|e| planning_err(token, e))?;
                let optimized = Arc::new(optimized);
                if keep {
                    self.session.keep_plan(sql, stamp, &optimized);
                }
                optimized
            }
        };
        let physical = self
            .session
            .physical_plan(&optimized)
            .await
            .map_err(|e| planning_err(token, e))?;
        // A host sees an address as the text it wrote.
        let physical = addresses::rendered(physical, &self.session).map_err(df_err)?;
        // The plan's operators find the statement's token in the context it runs under.
        let ctx = self.session.statement_ctx();
        let config = ctx
            .session_config()
            .clone()
            .with_extension(Arc::new(token.clone()));
        let ctx = ctx.with_session_config(config);
        let Some(metrics) = metrics else {
            let stream = sequential::execute_stream(physical, Arc::new(ctx)).map_err(run_err)?;
            return self.drain(stream, token, f, &mut 0).await;
        };
        // Its own recorder over the engine's pool, so a peak is this statement's and not a neighbour's.
        let pool = Arc::new(datafusion_execution::memory_pool::PeakRecordingPool::new(
            Arc::clone(&self.session.runtime_env().memory_pool),
        ));
        let runtime = datafusion_execution::runtime_env::RuntimeEnvBuilder::from_runtime_env(
            self.session.runtime_env(),
        )
        .with_memory_pool(Arc::clone(&pool) as _)
        .build_arc()
        .map_err(df_err)?;
        let ctx = Arc::new(ctx.with_runtime(runtime));
        let selecting = catalog::selected_bytes(
            catalog::selections(&physical, ctx.runtime_env().as_ref()).map_err(df_err)?,
        );
        // Beside the statement rather than before it: a footer pass over every segment is not free.
        #[cfg(not(target_arch = "wasm32"))]
        let mut selecting = Abort(tokio::spawn(selecting));
        let mut counters = Vec::new();
        catalog::sealed_counters(&physical, &mut counters);
        let mut cpu = Vec::new();
        cancel::arm_scan_cpu(&physical, &mut cpu);
        let stream = sequential::execute_stream(physical, ctx).map_err(run_err)?;
        let mut rows = 0u64;
        let r = self.drain(stream, token, f, &mut rows).await;
        #[cfg(not(target_arch = "wasm32"))]
        let selected = match &r {
            Err(BurrmillError::Cancelled) => Ok(0),
            _ => (&mut selecting.0)
                .await
                .map_err(|e| BurrmillError::Substrate(e.to_string()))?,
        };
        #[cfg(target_arch = "wasm32")]
        let selected = selecting.await;
        let selected = selected.map_err(df_err)?;
        let folded: u64 = counters
            .iter()
            .filter(|c| c.1)
            .map(|c| c.0.value() as u64)
            .sum();
        metrics.sealed_bytes_scanned += selected + folded;
        metrics.sealed_bytes_read += counters.iter().map(|c| c.0.value() as u64).sum::<u64>();
        metrics.output_rows += rows;
        metrics.peak_memory_bytes = metrics.peak_memory_bytes.max(pool.max_reserved() as u64);
        metrics.scan_cpu_nanos += cpu.iter().map(|c| c.value() as u64).sum::<u64>();
        r
    }

    /// Each batch of `stream` to `f`, counted into `rows`, until it ends, `f` refuses or the token
    /// stops it. The stream is dropped on return, which aborts the partition tasks under it.
    async fn drain(
        &self,
        mut stream: datafusion_execution::SendableRecordBatchStream,
        token: &crate::CancelToken,
        f: &mut impl FnMut(RecordBatch) -> Result<()>,
        rows: &mut u64,
    ) -> Result<()> {
        {
            use futures::StreamExt;
            // A plan with no nest scan (`range`, a recursive CTE) never meets `CancelExec`, so the
            // token is also raced here; dropping the stream aborts the partition tasks under it.
            // A tab has no timer to poll it on; there the token is seen at each batch instead.
            #[cfg(not(target_arch = "wasm32"))]
            let mut stopped = std::pin::pin!(async {
                while !token.is_cancelled() {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
            });
            #[cfg(target_arch = "wasm32")]
            let mut stopped = std::pin::pin!(futures::future::pending::<()>());
            loop {
                let b = match futures::future::select(stream.next(), stopped.as_mut()).await {
                    futures::future::Either::Left((Some(b), _)) => b,
                    futures::future::Either::Left((None, _)) => break,
                    futures::future::Either::Right(_) => return Err(BurrmillError::Cancelled),
                };
                if token.is_cancelled() {
                    return Err(BurrmillError::Cancelled);
                }
                let b = match b {
                    Ok(b) => b,
                    // A scan stopped by the token surfaces here as its error; say what it was.
                    Err(_) if token.is_cancelled() => return Err(BurrmillError::Cancelled),
                    Err(e) => return Err(run_err(e)),
                };
                *rows += b.num_rows() as u64;
                f(dialect::strip_dup_suffix(b))?;
            }
            Ok(())
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn runtime(&self) -> &tokio::runtime::Runtime {
        self.rt.as_ref().expect("taken only by drop")
    }
}

/// A statement's logical plan as parsed and bound, or as optimized by an earlier run of it.
enum Planned {
    Fresh(datafusion_expr::LogicalPlan),
    Optimized(Arc<datafusion_expr::LogicalPlan>),
}

/// A task stopped with the statement that spawned it, refused or cancelled.
#[cfg(not(target_arch = "wasm32"))]
struct Abort<T>(tokio::task::JoinHandle<T>);

#[cfg(not(target_arch = "wasm32"))]
impl<T> Drop for Abort<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for Engine {
    fn drop(&mut self) {
        // From a thread a host's runtime drives, tokio refuses to wait for our workers to stop.
        if let Some(rt) = self.rt.take()
            && tokio::runtime::Handle::try_current().is_ok()
        {
            rt.shutdown_background();
        }
    }
}

impl Engine {
    /// Parquet scans in the statement's physical plan, for a host's admission bound (nuthatch
    /// RFC-0048). An operator not listed refuses, and so does any that can run its input more than
    /// once: a nested-loop join, and a recursive query, which has no static scan count at all.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn parquet_scans(&self, sql: &str) -> Result<u64> {
        self.parquet_scans_with_params(sql, &[])
    }

    /// As [`Engine::parquet_scans`], for the statement `params` complete.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn parquet_scans_with_params(&self, sql: &str, params: &[Param]) -> Result<u64> {
        self.refuse_long_sql(sql)?;
        // Refused from the plan's own parse, as `sql` refuses: a host asks this of every
        // statement, and a parse of its own doubled that work.
        let logical = plan_served(&self.session, sql, &self.cancel)?;
        refuse_non_query(sql)?;
        self.refuse_explain(&logical)?;
        let logical = params::bind(logical, params)?;
        let plan = || {
            cancel::planning(&self.cancel, || {
                self.runtime()
                    .block_on(self.session.create_physical_plan(&logical))
            })
        };
        let physical = if tokio::runtime::Handle::try_current().is_err() {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(plan)).map_err(panicked)?
        } else {
            std::thread::scope(|s| {
                let handle = std::thread::Builder::new()
                    .name("burrmill-plan".into())
                    .stack_size(PLAN_STACK_BYTES)
                    .spawn_scoped(s, plan)
                    .map_err(|e| BurrmillError::Substrate(format!("planner thread: {e}")))?;
                handle.join().map_err(panicked)
            })?
        }
        .map_err(|e| planning_err(&self.cancel, e))?;
        scans(&physical)
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[recursive::recursive]
fn scans(p: &Arc<dyn datafusion_physical_plan::ExecutionPlan>) -> Result<u64> {
    use datafusion_datasource::file_scan_config::FileScanConfig;
    use datafusion_datasource::source::DataSourceExec;
    // `SortExec(TopK)` is a sort with a fetch: the name carries a mode after the operator.
    let own = match p.name().split('(').next().unwrap_or_default() {
        "DataSourceExec" => u64::from(
            p.downcast_ref::<DataSourceExec>()
                .is_some_and(|d| d.data_source().downcast_ref::<FileScanConfig>().is_some()),
        ),
        "OwnedSignedFoldExec" => 1,
        "ProjectionExec"
        | "WideProjectionExec"
        | "FilterExec"
        | "ProgressiveFilterExec"
        | "HashJoinExec"
        | "SortMergeJoinExec"
        | "CrossJoinExec"
        | "AggregateExec"
        | "SortExec"
        | "SortPreservingMergeExec"
        | "GlobalLimitExec"
        | "LocalLimitExec"
        | "UnionExec"
        | "OrderedUnionExec"
        | "InterleaveExec"
        | "BoundedWindowAggExec"
        | "WindowAggExec"
        | "CoalesceBatchesExec"
        | "CoalescePartitionsExec"
        | "RepartitionExec"
        | "UnnestExec"
        | "EmptyExec"
        | "PlaceholderRowExec"
        | "ScalarSubqueryExec"
        | "CancelExec"
        | "CompactViewsExec"
        | "CompactHeldExec"
        | "CastViewsExec"
        | "ChargedWindowExec"
        | "CoalesceExec"
        | "GatherExec"
        | "RangeJoinExec"
        | "SharedExec"
        | "SharedDefsExec" => 0,
        other => {
            return Err(BurrmillError::NotAllowed(format!(
                "cannot bound physical plan operator {other:?}"
            )));
        }
    };
    p.children()
        .into_iter()
        .try_fold(own, |n, c| Ok(n.saturating_add(scans(c)?)))
}

/// A statement past it is refused before it is parsed, whatever the host caps.
const SQL_LIMIT: usize = 1 << 20;

/// An error's text past it is cut: a function's error can quote a whole input.
const ERROR_TEXT_LIMIT: usize = 4 << 10;

/// `s`, cut at a character boundary at or under [`ERROR_TEXT_LIMIT`] bytes, saying how much went.
fn clipped(s: String) -> String {
    if s.len() <= ERROR_TEXT_LIMIT {
        return s;
    }
    let mut end = ERROR_TEXT_LIMIT;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... ({} bytes cut)", &s[..end], s.len() - end)
}

/// A batch over this is the caller's alone: the statement builds nothing more until `f` has
/// returned from it. A batch is in no pool, and read ahead two of them waited behind the caller's
/// whatever their size (nuthatch #1650).
#[cfg(not(target_arch = "wasm32"))]
const READ_AHEAD_BYTES: usize = 4 << 20;

/// The planner recurses, and so does executing what it planned. The caller's stack is whatever the
/// host gave its worker, and a stack overflow aborts the process, so each thread this module starts
/// for a statement gets a stack of a known size (nuthatch#2460: 2 MiB overflowed in a debug build).
#[cfg(not(target_arch = "wasm32"))]
const PLAN_STACK_BYTES: usize = 8 * 1024 * 1024;

/// A tab has no second thread; its one stack is sized when the module links, to at least this.
#[cfg(target_arch = "wasm32")]
fn plan_query(
    session: &MiniSession,
    sql: &str,
    cancel: &crate::CancelToken,
) -> Result<datafusion_expr::LogicalPlan> {
    plan_query_on_stack(session, sql, cancel)
}

#[cfg(not(target_arch = "wasm32"))]
fn plan_query(
    session: &MiniSession,
    sql: &str,
    cancel: &crate::CancelToken,
) -> Result<datafusion_expr::LogicalPlan> {
    plan_on_thread(session, sql, cancel, false)
}

/// As [`plan_query`], refusing what the SQL surface does not serve.
#[cfg(not(target_arch = "wasm32"))]
fn plan_served(
    session: &MiniSession,
    sql: &str,
    cancel: &crate::CancelToken,
) -> Result<datafusion_expr::LogicalPlan> {
    plan_on_thread(session, sql, cancel, true)
}

#[cfg(not(target_arch = "wasm32"))]
fn plan_on_thread(
    session: &MiniSession,
    sql: &str,
    cancel: &crate::CancelToken,
    served: bool,
) -> Result<datafusion_expr::LogicalPlan> {
    std::thread::scope(|scope| {
        let handle = std::thread::Builder::new()
            .name("burrmill-plan".into())
            .stack_size(PLAN_STACK_BYTES)
            .spawn_scoped(scope, || plan_on_stack(session, sql, cancel, served))
            .map_err(|e| BurrmillError::Substrate(format!("planner thread: {e}")))?;
        handle.join().unwrap_or_else(|p| Err(panicked(p)))
    })
}

/// A panic on a statement's thread, as the error the caller gets instead of unwinding.
#[cfg(not(target_arch = "wasm32"))]
fn panicked(payload: Box<dyn std::any::Any + Send>) -> BurrmillError {
    let m = payload
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".into());
    BurrmillError::Internal(format!("the engine panicked: {}", clipped(m)))
}

#[cfg(target_arch = "wasm32")]
fn plan_query_on_stack(
    session: &MiniSession,
    sql: &str,
    cancel: &crate::CancelToken,
) -> Result<datafusion_expr::LogicalPlan> {
    plan_on_stack(session, sql, cancel, false)
}

/// `served` refuses, from the same parse, what the SQL surface does not serve.
fn plan_on_stack(
    session: &MiniSession,
    sql: &str,
    cancel: &crate::CancelToken,
    served: bool,
) -> Result<datafusion_expr::LogicalPlan> {
    #[cfg(not(target_arch = "wasm32"))]
    debug_assert!(matches!(
        std::thread::current().name(),
        Some("burrmill-plan" | "burrmill-statement")
    ));
    if let Some(expanded) = utility::expand(session, sql, cancel, served)? {
        return plan_on_stack(session, &expanded, cancel, served);
    }
    let (stmt, names) = dialect::parse(sql, &session.known_names(), served, cancel)?;
    refuse_df_statement(&stmt)?;
    refuse_wide_literals(&stmt)?;
    if cancel.is_cancelled() {
        return Err(BurrmillError::Cancelled);
    }
    let plan = SqlToRel::new(session)
        .statement_to_plan(stmt)
        .map_err(plan_err)?;
    if cancel.is_cancelled() {
        return Err(BurrmillError::Cancelled);
    }
    rename(plan, &names)
}

/// DuckDB's default names on the unaliased columns, by position, and the private suffixes of
/// `dialect` taken off wherever the plain name is unique. A name that stays repeated keeps its
/// suffix until the result batches, which may repeat names where a plan may not.
fn rename(
    plan: datafusion_expr::LogicalPlan,
    names: &[Option<String>],
) -> Result<datafusion_expr::LogicalPlan> {
    use datafusion_expr::{Expr, LogicalPlanBuilder};
    let schema = plan.schema().clone();
    let n = schema.fields().len();
    let by_position = names.len() == n;
    let suffixed = schema
        .fields()
        .iter()
        .any(|f| f.name().contains(dialect::DUP) || f.name().ends_with(']'));
    if !suffixed && (!by_position || names.iter().all(Option::is_none)) {
        return Ok(plan);
    }
    // DataFusion names a struct field `s[a]` (`s[n][k]` nested); DuckDB names it `a` (`k`).
    let field_access = |name: &str| {
        name.strip_suffix(']')
            .and_then(|n| n.rfind('[').map(|i| n[i + 1..].to_string()))
            .filter(|k| !k.is_empty())
    };
    let wanted: Vec<String> = (0..n)
        .map(|i| match names.get(i).filter(|_| by_position) {
            Some(Some(name)) => name.clone(),
            _ => {
                let own = schema.field(i).name();
                field_access(own).unwrap_or_else(|| own.clone())
            }
        })
        .collect();
    let base = |s: &str| s.split_once(dialect::DUP).map_or(s, |(b, _)| b).to_string();
    let finals: Vec<String> = wanted
        .iter()
        .map(|w| {
            let b = base(w);
            let clash = wanted.iter().filter(|o| base(o) == b).count() > 1;
            if clash { w.clone() } else { b }
        })
        .collect();
    let mut seen = std::collections::HashSet::new();
    if !finals.iter().all(|f| seen.insert(f.as_str())) {
        return Ok(plan);
    }
    if (0..n).all(|i| finals[i] == *schema.field(i).name()) {
        return Ok(plan);
    }
    let exprs: Vec<Expr> = (0..n)
        .map(|i| {
            let col = Expr::Column(datafusion_common::Column::from(schema.qualified_field(i)));
            if finals[i] == *schema.field(i).name() {
                col
            } else {
                col.alias(finals[i].as_str())
            }
        })
        .collect();
    LogicalPlanBuilder::from(plan)
        .project(exprs)
        .and_then(|b| b.build())
        .map_err(df_err)
}

/// The first keyword, past whitespace, opening parentheses and comments: `(SELECT ...) UNION ...`
/// and a statement opening with `-- note` are queries too.
pub(super) fn leading_keyword(sql: &str) -> &str {
    let mut s = sql;
    loop {
        let t = s.trim_start_matches(|c: char| c.is_whitespace() || c == '(');
        if let Some(rest) = t.strip_prefix("--") {
            s = rest.split_once('\n').map_or("", |(_, r)| r);
        } else if let Some(rest) = t.strip_prefix("/*") {
            s = rest.split_once("*/").map_or("", |(_, r)| r);
        } else {
            return t;
        }
    }
}

/// `__raw`, `__hot` and `__union` are refused when the walk can see them. A statement it cannot
/// parse is left to the engine parser, which accepts more of DuckDB than the walk does (#10).
#[cfg(not(target_arch = "wasm32"))]
fn refuse_non_query(sql: &str) -> Result<()> {
    let trimmed = leading_keyword(sql);
    let head = trimmed
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == '_')
        .collect::<String>()
        .to_ascii_uppercase();
    match head.as_str() {
        "SELECT" | "WITH" | "VALUES" | "EXPLAIN" | "FROM" | "DESCRIBE" | "SUMMARIZE" => Ok(()),
        other => Err(BurrmillError::NotAllowed(format!(
            "only SELECT/WITH is admitted, not `{other}`"
        ))),
    }
}

fn refuse_df_statement(stmt: &DfStatement) -> Result<()> {
    match stmt {
        DfStatement::Statement(s) => refuse_sql_statement(s),
        DfStatement::CreateExternalTable(_) => Err(BurrmillError::NotAllowed(
            "CREATE EXTERNAL TABLE is not in the grammar we expose".into(),
        )),
        DfStatement::CopyTo(_) => Err(BurrmillError::NotAllowed(
            "COPY is not in the grammar we expose".into(),
        )),
        DfStatement::Explain(e) => refuse_df_statement(&e.statement),
        DfStatement::Reset(_) => Err(BurrmillError::NotAllowed(
            "RESET is not in the grammar we expose".into(),
        )),
    }
}

fn refuse_sql_statement(stmt: &SqlStatement) -> Result<()> {
    match stmt {
        SqlStatement::Query(_) => Ok(()),
        SqlStatement::Explain { statement, .. } => refuse_sql_statement(statement),
        other => Err(BurrmillError::NotAllowed(format!(
            "statement not admitted: {}",
            stmt_kind(other)
        ))),
    }
}

/// An integer literal past u64 parses as Float64 before any plan rule can see it, and a float
/// cannot hold it exactly.
fn refuse_wide_literals(stmt: &DfStatement) -> Result<()> {
    use sqlparser::ast::{Expr as SqlExpr, Value};
    use std::ops::ControlFlow;
    let s = match stmt {
        DfStatement::Statement(s) => s,
        DfStatement::Explain(e) => return refuse_wide_literals(&e.statement),
        _ => return Ok(()),
    };
    let mut found = None;
    let _ = crate::walk::exprs(s.as_ref(), |e| {
        if let SqlExpr::Value(v) = e
            && let Value::Number(n, _) = &v.value
            && n.bytes().all(|b| b.is_ascii_digit())
            && n.parse::<u64>().is_err()
        {
            found = Some(n.clone());
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    match found {
        Some(n) => Err(BurrmillError::NotAllowed(format!(
            "integer literal {n} is wider than 64 bits and would be read as a float; \
             write CAST('{n}' AS DECIMAL(38,0))"
        ))),
        None => Ok(()),
    }
}

fn stmt_kind(s: &SqlStatement) -> &'static str {
    match s {
        SqlStatement::Insert { .. } => "INSERT",
        SqlStatement::CreateTable { .. } => "CREATE TABLE",
        SqlStatement::CreateView { .. } => "CREATE VIEW",
        SqlStatement::Copy { .. } => "COPY",
        SqlStatement::Delete { .. } => "DELETE",
        SqlStatement::Update { .. } => "UPDATE",
        SqlStatement::Drop { .. } => "DROP",
        _ => "non-query",
    }
}

/// A planning rule that stopped at the token says only that it was cancelled.
fn planning_err(
    token: &crate::CancelToken,
    e: datafusion_common::DataFusionError,
) -> BurrmillError {
    if token.is_cancelled() {
        BurrmillError::Cancelled
    } else {
        plan_err(e)
    }
}

/// `df_err` for a failure before execution: what would be a substrate error is the plan's.
fn plan_err(e: datafusion_common::DataFusionError) -> BurrmillError {
    match df_err(e) {
        BurrmillError::Substrate(s) => BurrmillError::Plan(s),
        e => e,
    }
}

/// `df_err` for a failure while running: its text can be built from cells (`error(text)`), so it
/// never chooses a variant that says the statement read no row.
fn run_err(e: datafusion_common::DataFusionError) -> BurrmillError {
    let s = clipped(errors::restate(e.to_string()));
    errors::typed(&e, &s).unwrap_or(BurrmillError::Substrate(s))
}

fn df_err(e: datafusion_common::DataFusionError) -> BurrmillError {
    let s = clipped(errors::restate(e.to_string()));
    if let Some(typed) = errors::typed(&e, &s) {
        typed
    } else if s.contains("not yet implemented")
        || (s.contains("table function ") && s.contains("is not supported here"))
    {
        BurrmillError::NotAllowed(s)
    } else if s.contains("no table") {
        BurrmillError::NoSegments(s)
    } else {
        BurrmillError::Substrate(s)
    }
}

/// A tab cannot spawn a thread, so the one it has is the pool, and rayon lets a thread join only
/// one: every engine in the tab shares it.
#[cfg(target_arch = "wasm32")]
fn tab_pool() -> Result<Arc<rayon::ThreadPool>> {
    thread_local! {
        static POOL: std::cell::OnceCell<Arc<rayon::ThreadPool>> = const { std::cell::OnceCell::new() };
    }
    POOL.with(|p| {
        if let Some(pool) = p.get() {
            return Ok(Arc::clone(pool));
        }
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .use_current_thread()
            .build()
            .map_err(|e| BurrmillError::Substrate(e.to_string()))?;
        Ok(Arc::clone(p.get_or_init(|| Arc::new(pool))))
    })
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::Engine;

    /// A statement run again takes its plan from the cache by reference, not as a copy of the tree.
    #[test]
    fn a_kept_plan_is_shared_not_copied() {
        let engine = Engine::open_empty().unwrap();
        let sql = "SELECT CASE WHEN x = 1 THEN 'a' ELSE 'b' END FROM (VALUES (1), (2)) t(x)";
        let first = engine.sql(sql).unwrap();
        let kept = engine.session.cached_plan(sql).expect("plan kept");
        assert_eq!(engine.sql(sql).unwrap(), first);
        let again = engine.session.cached_plan(sql).expect("plan kept");
        assert!(std::sync::Arc::ptr_eq(&kept, &again));
    }
}
