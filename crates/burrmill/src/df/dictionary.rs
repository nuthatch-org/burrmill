//! `DictionaryFilters`: a Parquet string column that a filter only compares stays a dictionary
//! through that filter, and is decoded to values for the rows the filter keeps.
//!
//! A Parquet reader asked for `Utf8View` writes one view per row, 60M of them for TPC-H Q12's
//! `l_shipmode`, to compare each against `'MAIL'` and `'SHIP'` and then drop nine in ten. A
//! dictionary-encoded column chunk is already its distinct values (seven of them) and one key
//! per row. Read as `Dictionary(Int32, Utf8)`, the reader copies keys and shares the chunk's
//! dictionary. The filter then evaluates its conjunct on the dictionary's values, once per
//! entry, and takes the answers by key. A cast back to `Utf8View` above the filter gathers the
//! values of the rows that are left.
//!
//! A column qualifies when every conjunct of the `FilterExec` that reads it reads nothing else
//! and holds only comparisons, `IN`, `IS NULL`, `NOT`, `AND`, `OR` and a `LIKE` whose pattern
//! does not start with a wildcard, over literals. (A pattern that starts with one is the cost
//! of a search through values, and such a column is likelier to be unique per row, which a
//! dictionary encoding spills out of.) The scan must not hold a predicate that reads the column
//! other than those same conjuncts, which the filter above enforces whether or not the scan
//! does: a join's dynamic filter on it keeps it a view. The scan then drops those conjuncts, so
//! its predicate is not asked to compare a dictionary with a string.
//!
//! The rule is only as good as the file's encoding. A column chunk the writer fell back from
//! dictionary encoding on is read by hashing every value into a dictionary, which costs more
//! than a view. The writers of TPC-H's Parquet do not fall back on the low-cardinality columns
//! that these filters are on.

use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int32Array, new_null_array};
use arrow::compute::{cast, concat, take};
use arrow::datatypes::{DataType, Field, FieldRef, Int32Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource_parquet::source::ParquetSource;
use datafusion_expr::{ColumnarValue, Operator};
use datafusion_physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr,
};
use datafusion_physical_expr::utils::{collect_columns, reassign_expr_columns, split_conjunction};
use datafusion_physical_expr::{PhysicalExpr, conjunction};
use datafusion_physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion_physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_plan::{ExecutionPlan, replace_children_if_necessary};
use datafusion_session::PhysicalOptimizerRule;

use super::cancel::CancelExec;

#[derive(Debug, Default)]
pub struct DictionaryFilters;

/// One conjunct that reads one string column, evaluated once per entry of the column's
/// dictionary. `inner` is the conjunct as it was, over `Utf8View`, and stays this expression's
/// child, so a rule that renumbers columns reaches it.
#[derive(Debug)]
pub(super) struct DictionaryConjunct {
    inner: Arc<dyn PhysicalExpr>,
    /// Where `inner` reads its column.
    index: usize,
    /// `inner` over a batch of that column alone.
    local: Arc<dyn PhysicalExpr>,
    local_schema: SchemaRef,
    /// Whether the answer can be null, as `inner` said over the strings.
    nullable: bool,
}

impl DictionaryConjunct {
    fn new(inner: Arc<dyn PhysicalExpr>) -> Result<Self> {
        let columns = collect_columns(&inner);
        let column = columns
            .iter()
            .next()
            .filter(|_| columns.len() == 1)
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "a dictionary conjunct reads one column".into(),
                )
            })?;
        let local_schema = Arc::new(Schema::new(vec![Field::new(
            column.name(),
            DataType::Utf8View,
            true,
        )]));
        let local = reassign_expr_columns(Arc::clone(&inner), &local_schema)?;
        Ok(Self {
            index: column.index(),
            inner,
            local,
            local_schema,
            nullable: true,
        })
    }

    fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    fn on(&self, values: ArrayRef) -> Result<ArrayRef> {
        let rows = values.len();
        let batch = RecordBatch::try_new(Arc::clone(&self.local_schema), vec![values])?;
        self.local.evaluate(&batch)?.into_array(rows)
    }
}

impl PartialEq for DictionaryConjunct {
    fn eq(&self, other: &Self) -> bool {
        self.inner.eq(&other.inner)
    }
}

impl Eq for DictionaryConjunct {}

impl std::hash::Hash for DictionaryConjunct {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.inner.hash(state);
    }
}

impl fmt::Display for DictionaryConjunct {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "dictionary({})", self.inner)
    }
}

impl PhysicalExpr for DictionaryConjunct {
    fn return_field(&self, _input_schema: &Schema) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            "dictionary_conjunct",
            DataType::Boolean,
            self.nullable,
        )))
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let column = batch.column(self.index);
        let out = match column.data_type() {
            DataType::Dictionary(k, v) if **k == DataType::Int32 && **v == DataType::Utf8 => {
                let d = column.as_dictionary::<Int32Type>();
                if d.values().len() <= d.len() {
                    // One entry more than the dictionary has, for a null: `IS NULL` is true of it.
                    let values = cast(d.values(), &DataType::Utf8View)?;
                    let entries = self.on(concat(&[
                        values.as_ref(),
                        new_null_array(&DataType::Utf8View, 1).as_ref(),
                    ])?)?;
                    if d.keys().null_count() == 0 {
                        take(&entries, d.keys(), None)?
                    } else {
                        let null = d.values().len() as i32;
                        let keys = Int32Array::from_iter_values(
                            d.keys().iter().map(|k| k.unwrap_or(null)),
                        );
                        take(&entries, &keys, None)?
                    }
                } else {
                    // Fewer rows than entries: a batch cut down from a larger dictionary.
                    self.on(cast(column, &DataType::Utf8View)?)?
                }
            }
            DataType::Utf8View => self.on(Arc::clone(column))?,
            _ => self.on(cast(column, &DataType::Utf8View)?)?,
        };
        Ok(ColumnarValue::Array(out))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(
            Self::new(children.pop().expect("one child"))?.with_nullable(self.nullable),
        ))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt_sql(f)
    }
}

fn text(e: &Arc<dyn PhysicalExpr>) -> Option<String> {
    match e.as_ref().downcast_ref::<Literal>()?.value() {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::Utf8View(Some(s))
        | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
        _ => None,
    }
}

/// Whether `e` is made only of what a dictionary's entries can answer for every row alike.
fn per_entry(e: &Arc<dyn PhysicalExpr>) -> bool {
    let x = e.as_ref();
    if x.downcast_ref::<Column>().is_some() || x.downcast_ref::<Literal>().is_some() {
        return true;
    }
    let ok = |c: &Arc<dyn PhysicalExpr>| per_entry(c);
    if let Some(b) = x.downcast_ref::<BinaryExpr>() {
        return matches!(
            b.op(),
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::And
                | Operator::Or
        ) && ok(b.left())
            && ok(b.right());
    }
    if let Some(i) = x.downcast_ref::<InListExpr>() {
        return ok(i.expr()) && i.list().iter().all(|l| l.as_ref().is::<Literal>());
    }
    if let Some(l) = x.downcast_ref::<LikeExpr>() {
        return ok(l.expr()) && text(l.pattern()).is_some_and(|p| !p.starts_with(['%', '_']));
    }
    if let Some(n) = x.downcast_ref::<NotExpr>() {
        return ok(n.arg());
    }
    if let Some(n) = x.downcast_ref::<IsNullExpr>() {
        return ok(n.arg());
    }
    if let Some(n) = x.downcast_ref::<IsNotNullExpr>() {
        return ok(n.arg());
    }
    false
}

/// The names of the columns `e` reads. A scan's predicate numbers its columns in the table,
/// and the filter above numbers them in what the scan returns.
fn names(e: &Arc<dyn PhysicalExpr>) -> Vec<String> {
    let mut v: Vec<String> = collect_columns(e)
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    v.sort_unstable();
    v.dedup();
    v
}

fn reads(e: &Arc<dyn PhysicalExpr>) -> Vec<usize> {
    let mut v: Vec<usize> = collect_columns(e).iter().map(|c| c.index()).collect();
    v.sort_unstable();
    v.dedup();
    v
}

/// The `Utf8View` columns of `filter`'s input that it only compares, as they are named.
fn dictionary_columns(
    schema: &Schema,
    conjuncts: &[&Arc<dyn PhysicalExpr>],
    held: &[&Arc<dyn PhysicalExpr>],
    row_filter: bool,
) -> Vec<usize> {
    (0..schema.fields().len())
        .filter(|&i| {
            let name = schema.field(i).name();
            if *schema.field(i).data_type() != DataType::Utf8View {
                return false;
            }
            let mine: Vec<_> = conjuncts.iter().filter(|c| reads(c).contains(&i)).collect();
            !mine.is_empty()
                && mine.iter().all(|c| reads(c) == [i] && per_entry(c))
                // A reader's row filter compares the column as the reader returns it, which is no
                // longer a string, so what the scan holds on the column is not for it to hold.
                && (!row_filter || !held.iter().any(|h| names(h).contains(name)))
                // What the scan holds on the column, the filter holds too.
                && held
                    .iter()
                    .filter(|h| names(h).contains(name))
                    .all(|h| {
                        reassign_expr_columns(Arc::clone(h), schema)
                            .is_ok_and(|h| mine.iter().any(|c| PartialEq::eq(&***c, &h)))
                    })
        })
        .collect()
}

impl PhysicalOptimizerRule for DictionaryFilters {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(plan.transform_up(rewrite)?.data)
    }

    fn name(&self) -> &str {
        "dictionary_filters"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A scan, the `CancelExec` it is in if any, its file config and its Parquet source.
type Scan<'a> = (
    Option<&'a Arc<dyn ExecutionPlan>>,
    &'a FileScanConfig,
    &'a ParquetSource,
);

/// The scan under `p`, through the catalogue's `CancelExec`, with its file config and source.
fn parquet_scan(input: &Arc<dyn ExecutionPlan>) -> Option<Scan<'_>> {
    // The catalogue wraps a scan in a `CancelExec`, which the new scan goes back into.
    let wrapper = input.is::<CancelExec>().then(|| input.children()[0]);
    let scan = wrapper.unwrap_or(input).downcast_ref::<DataSourceExec>()?;
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    let source = config.file_source().downcast_ref::<ParquetSource>()?;
    Some((wrapper.map(|_| input), config, source))
}

/// `config` reading `columns` of `source` as dictionaries, back in its `CancelExec`.
fn dictionary_scan(
    wrapper: Option<&Arc<dyn ExecutionPlan>>,
    config: &FileScanConfig,
    source: &ParquetSource,
    columns: &[&str],
) -> Result<Arc<dyn ExecutionPlan>> {
    // The scan keeps its predicate, for the statistics and bloom filters of the row groups.
    let source = source.with_dictionary_strings(columns, source.filter());
    let new_scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
        FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(source))
            .build(),
    );
    Ok(match wrapper {
        Some(w) => replace_children_if_necessary(Arc::clone(w), vec![new_scan])?,
        None => new_scan,
    })
}

/// A projection straight over a scan that computes only predicates of a string column, as
/// `JoinedPredicates` leaves one below a join, answers them once per dictionary entry. The
/// column must be read by nothing else there, and the scan must hold no predicate on it.
fn rewrite_projection(p: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(projection) = p.downcast_ref::<ProjectionExec>() else {
        return Ok(Transformed::no(p));
    };
    let Some((wrapper, config, source)) = parquet_scan(projection.input()) else {
        return Ok(Transformed::no(p));
    };
    let schema = projection.input().schema();
    let exprs: Vec<&ProjectionExpr> = projection.expr().iter().collect();
    let held_predicate = source.filter();
    let held = held_predicate
        .as_ref()
        .map(split_conjunction)
        .unwrap_or_default();
    let columns: Vec<usize> = (0..schema.fields().len())
        .filter(|&i| {
            if *schema.field(i).data_type() != DataType::Utf8View {
                return false;
            }
            let name = schema.field(i).name();
            let mine: Vec<_> = exprs
                .iter()
                .filter(|e| reads(&e.expr).contains(&i))
                .collect();
            !mine.is_empty()
                && mine.iter().all(|e| {
                    reads(&e.expr) == [i]
                        && !e.expr.as_ref().is::<Column>()
                        && per_entry(&e.expr)
                        && e.expr.data_type(&schema).ok() == Some(DataType::Boolean)
                })
                && !held.iter().any(|h| names(h).contains(name))
        })
        .collect();
    if columns.is_empty() {
        return Ok(Transformed::no(p));
    }
    let dictionary_names: Vec<&str> = columns
        .iter()
        .map(|&i| schema.field(i).name().as_str())
        .collect();
    let new_scan = dictionary_scan(wrapper, config, source, &dictionary_names)?;
    let new_exprs = exprs
        .iter()
        .map(|e| {
            Ok(if reads(&e.expr).iter().any(|i| columns.contains(i)) {
                ProjectionExpr::new(
                    Arc::new(
                        DictionaryConjunct::new(Arc::clone(&e.expr))?
                            .with_nullable(e.expr.nullable(&schema)?),
                    ) as _,
                    e.alias.clone(),
                )
            } else {
                (*e).clone()
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Transformed::yes(
        Arc::new(ProjectionExec::try_new(new_exprs, new_scan)?) as _,
    ))
}

fn rewrite(p: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let no = |p| Ok(Transformed::no(p));
    if p.is::<ProjectionExec>() {
        return rewrite_projection(p);
    }
    let Some(filter) = p.downcast_ref::<FilterExec>() else {
        return no(p);
    };
    if filter.fetch().is_some() {
        return no(p);
    }
    // The catalogue wraps a scan in a `CancelExec`, which the new scan goes back into.
    let wrapper = filter
        .input()
        .is::<CancelExec>()
        .then(|| filter.input().children()[0]);
    let Some(scan) = wrapper
        .unwrap_or(filter.input())
        .downcast_ref::<DataSourceExec>()
    else {
        return no(p);
    };
    let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
        return no(p);
    };
    let Some(source) = config.file_source().downcast_ref::<ParquetSource>() else {
        return no(p);
    };
    let schema = filter.input().schema();
    let conjuncts = split_conjunction(filter.predicate());
    let held_predicate = source.filter();
    let held = held_predicate
        .as_ref()
        .map(split_conjunction)
        .unwrap_or_default();
    // Keep the original predicate above the scan as the exact residual. The
    // reader checks encoding statistics separately for each file.
    if !source.pushdown_filters()
        && !held.is_empty()
        && held.iter().all(|expr| {
            let columns = collect_columns(expr);
            let Some(column) = columns.iter().next().filter(|_| columns.len() == 1) else {
                return false;
            };
            let Ok(field) = schema.field_with_name(column.name()) else {
                return false;
            };
            let ty = field.data_type();
            matches!(
                ty,
                DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::Decimal128(_, _)
            ) && per_entry(expr)
                && !expr
                    .exists(|node| {
                        Ok(node
                            .downcast_ref::<Literal>()
                            .is_some_and(|lit| lit.value().data_type() != *ty))
                    })
                    .unwrap_or(true)
                && reassign_expr_columns(Arc::clone(expr), &schema)
                    .is_ok_and(|local| conjuncts.iter().any(|c| PartialEq::eq(*c, &local)))
        })
    {
        let config = FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(source.clone().with_pushdown_filters(true)))
            .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let input = match wrapper {
            Some(_) => replace_children_if_necessary(Arc::clone(filter.input()), vec![scan])?,
            None => scan,
        };
        return Ok(Transformed::yes(replace_children_if_necessary(
            Arc::clone(&p),
            vec![input],
        )?));
    }
    let columns = dictionary_columns(&schema, &conjuncts, &held, source.pushdown_filters());
    if columns.is_empty() {
        return no(p);
    }
    let dictionary_names: Vec<&str> = columns
        .iter()
        .map(|&i| schema.field(i).name().as_str())
        .collect();
    let on_dictionary = |e: &&Arc<dyn PhysicalExpr>| reads(e).iter().any(|i| columns.contains(i));

    // The scan keeps its predicate, for the statistics and bloom filters of the row groups.
    let source = source.with_dictionary_strings(&dictionary_names, held_predicate.clone());
    let new_scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
        FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(source))
            .build(),
    );
    let new_scan = match wrapper {
        Some(_) => replace_children_if_necessary(Arc::clone(filter.input()), vec![new_scan])?,
        None => new_scan,
    };

    let mut rebuilt = Vec::with_capacity(conjuncts.len());
    for c in &conjuncts {
        rebuilt.push(if on_dictionary(c) {
            Arc::new(DictionaryConjunct::new(Arc::clone(c))?) as Arc<dyn PhysicalExpr>
        } else {
            Arc::clone(c)
        });
    }
    let projection: Option<Vec<usize>> = filter.projection().as_ref().map(|p| p.to_vec());
    let new_filter = FilterExecBuilder::new(conjunction(rebuilt), new_scan)
        .with_default_selectivity(filter.default_selectivity())
        .with_batch_size(filter.batch_size())
        .apply_projection(projection.clone())?
        .build()?;
    // What the filter returns, as the columns of its input that it returns.
    let returned: Vec<usize> = projection.unwrap_or_else(|| (0..schema.fields().len()).collect());
    if !returned.iter().any(|i| columns.contains(i)) {
        return Ok(Transformed::yes(Arc::new(new_filter) as _));
    }
    let exprs = returned
        .iter()
        .enumerate()
        .map(|(j, &i)| {
            let name = schema.field(i).name();
            let column = Arc::new(Column::new(name, j)) as Arc<dyn PhysicalExpr>;
            let expr = if columns.contains(&i) {
                Arc::new(CastExpr::new(column, DataType::Utf8View, None)) as Arc<dyn PhysicalExpr>
            } else {
                column
            };
            ProjectionExpr::new(expr, name.clone())
        })
        .collect::<Vec<_>>();
    Ok(Transformed::new(
        Arc::new(ProjectionExec::try_new(exprs, Arc::new(new_filter))?) as _,
        true,
        TreeNodeRecursion::Jump,
    ))
}
