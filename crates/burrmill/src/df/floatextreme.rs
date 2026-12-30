//! `min` and `max` of floats in DuckDB's order, where every NaN is one value above infinity.
//!
//! DataFusion's grouped path starts a group at the largest finite float, so a group of infinities
//! answered that, and takes a NaN by `partial_cmp`, so the answer depended on which came first.
//! Its ungrouped and window paths use Arrow's total order, which puts a negative NaN, as x86
//! writes `0.0 / 0.0`, below every number.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{ArrowPrimitiveType, DataType, FieldRef, Float16Type};
use arrow::datatypes::{Float32Type, Float64Type};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::AggregateOrderSensitivity;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, Expr, GroupsAccumulator,
    ReversedUDAF, SetMonotonicity, Signature, StatisticsArgs,
};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::prim_op::PrimitiveGroupsAccumulator;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::aggregates::AggregateExec;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DuckExtreme {
    inner: Arc<AggregateUDF>,
    max: bool,
}

impl DuckExtreme {
    pub fn udaf(inner: Arc<AggregateUDF>) -> Arc<AggregateUDF> {
        let max = inner.name() == "max";
        Arc::new(AggregateUDF::from(Self { inner, max }))
    }
}

/// `min(e)` for a plan burrmill builds itself.
pub fn min(e: Expr) -> Expr {
    DuckExtreme::udaf(datafusion_functions_aggregate::min_max::min_udaf()).call(vec![e])
}

/// `max(e)` for a plan burrmill builds itself.
pub fn max(e: Expr) -> Expr {
    DuckExtreme::udaf(datafusion_functions_aggregate::min_max::max_udaf()).call(vec![e])
}

/// The grouped accumulator of one float type. A NaN is kept as the positive one.
macro_rules! groups {
    ($t:ty, $data_type:expr, $max:expr) => {{
        type Native = <$t as ArrowPrimitiveType>::Native;
        if $max {
            let take = |held: &mut Native, new: Native| {
                if new.is_nan() {
                    *held = Native::NAN;
                } else if new > *held {
                    *held = new;
                }
            };
            Box::new(
                PrimitiveGroupsAccumulator::<$t, _>::new($data_type, take)
                    .with_starting_value(Native::NEG_INFINITY),
            )
        } else {
            let take = |held: &mut Native, new: Native| {
                if new < *held || (held.is_nan() && !new.is_nan()) {
                    *held = new;
                }
            };
            Box::new(
                PrimitiveGroupsAccumulator::<$t, _>::new($data_type, take)
                    .with_starting_value(Native::NAN),
            )
        }
    }};
}

fn one_nan_of<T: ArrowPrimitiveType>(
    a: &ArrayRef,
    is_nan: fn(T::Native) -> bool,
    nan: T::Native,
) -> ArrayRef {
    let values = a.as_primitive::<T>();
    if !values.values().iter().any(|&v| is_nan(v)) {
        return Arc::clone(a);
    }
    Arc::new(values.unary::<_, T>(|v| if is_nan(v) { nan } else { v }))
}

/// Every NaN as the positive one, which Arrow's total order puts where DuckDB does.
fn one_nan(a: &ArrayRef) -> ArrayRef {
    type F16 = <Float16Type as ArrowPrimitiveType>::Native;
    match a.data_type() {
        DataType::Float16 => one_nan_of::<Float16Type>(a, F16::is_nan, F16::NAN),
        DataType::Float32 => one_nan_of::<Float32Type>(a, f32::is_nan, f32::NAN),
        DataType::Float64 => one_nan_of::<Float64Type>(a, f64::is_nan, f64::NAN),
        _ => Arc::clone(a),
    }
}

/// DataFusion's ungrouped or sliding accumulator, handed one kind of NaN.
#[derive(Debug)]
struct OneNan(Box<dyn Accumulator>);

fn one_nans(values: &[ArrayRef]) -> Vec<ArrayRef> {
    values.iter().map(one_nan).collect()
}

impl Accumulator for OneNan {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0.update_batch(&one_nans(values))
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0.retract_batch(&one_nans(values))
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.0.merge_batch(&one_nans(states))
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.0.state()
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.0.evaluate()
    }
    fn supports_retract_batch(&self) -> bool {
        self.0.supports_retract_batch()
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.0.size()
    }
}

impl AggregateUDFImpl for DuckExtreme {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }
    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let float = args.return_field.data_type().is_floating();
        let inner = self.inner.accumulator(args)?;
        Ok(if float {
            Box::new(OneNan(inner))
        } else {
            inner
        })
    }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let float = args.return_field.data_type().is_floating();
        let inner = self.inner.create_sliding_accumulator(args)?;
        Ok(if float {
            Box::new(OneNan(inner))
        } else {
            inner
        })
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let data_type = args.return_field.data_type();
        Ok(match data_type {
            DataType::Float16 => groups!(Float16Type, data_type, self.max),
            DataType::Float32 => groups!(Float32Type, data_type, self.max),
            DataType::Float64 => groups!(Float64Type, data_type, self.max),
            _ => return self.inner.create_groups_accumulator(args),
        })
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }
    fn reverse_expr(&self) -> ReversedUDAF {
        self.inner.inner().reverse_expr()
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }
    fn is_descending(&self) -> Option<bool> {
        self.inner.inner().is_descending()
    }
    fn value_from_stats(&self, args: &StatisticsArgs) -> Option<ScalarValue> {
        // A float column's statistics leave its NaNs out.
        if args.return_type.is_floating() {
            return None;
        }
        self.inner.value_from_stats(args)
    }
    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.default_value(data_type)
    }
    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(data_type)
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// Takes DataFusion's top-k aggregation back off a float: its heap compares with `<`, which a NaN
/// answers false both ways, so `ORDER BY max(v) DESC LIMIT 1` let a number displace it.
#[derive(Debug)]
pub struct NoFloatTopK;

impl PhysicalOptimizerRule for NoFloatTopK {
    fn name(&self) -> &str {
        "no_float_topk"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let Some(a) = p.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(p));
            };
            if a.limit_options().and_then(|l| l.descending()).is_none() {
                return Ok(Transformed::no(p));
            }
            // What the heap orders: the extreme, or the key where there is no aggregate.
            let ordered = match (a.get_minmax_desc(), a.group_expr().expr()) {
                (Some((field, _)), _) => field.data_type().clone(),
                (None, [(key, _), ..]) => key.data_type(&a.input().schema())?,
                (None, []) => return Ok(Transformed::no(p)),
            };
            Ok(if ordered.is_floating() {
                Transformed::yes(Arc::new(a.with_new_limit_options(None)))
            } else {
                Transformed::no(p)
            })
        })
        .map(|t| t.data)
    }
}

/// DataFusion's filter pushdown, without the running bound of an ungrouped float `max`: it skips
/// row groups whose footer range ends below the bound, and a footer range leaves out NaN.
#[derive(Debug)]
pub struct NoFloatMaxBound(pub Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl PhysicalOptimizerRule for NoFloatMaxBound {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut float_max = false;
        plan.apply(|p| {
            float_max |= p.downcast_ref::<AggregateExec>().is_some_and(|a| {
                a.group_expr().expr().is_empty()
                    && a.aggr_expr()
                        .iter()
                        .any(|e| e.fun().name() == "max" && e.field().data_type().is_floating())
            });
            Ok(if float_max {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if !float_max {
            return self.0.optimize(plan, config);
        }
        let mut config = config.clone();
        config.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        self.0.optimize(plan, &config)
    }
}
