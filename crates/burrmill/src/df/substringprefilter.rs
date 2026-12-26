//! Rewrites case-sensitive `LIKE '%literal%'` and `contains(col, 'literal')` to a kernel that
//! filters candidate start positions with SIMD before confirming matches.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use arrow::compute::{cast, take};
use arrow::datatypes::{DataType, Int32Type};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{
    ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

use crate::exec::contains_bytes;

const NAME: &str = "burrmill_substring_contains";

#[derive(Debug)]
pub struct SubstringPrefilter {
    udf: Arc<ScalarUDF>,
    udf_negated: Arc<ScalarUDF>,
}

impl Default for SubstringPrefilter {
    fn default() -> Self {
        Self {
            udf: Arc::new(ScalarUDF::from(ContainsKernel::new(false))),
            udf_negated: Arc::new(ScalarUDF::from(ContainsKernel::new(true))),
        }
    }
}

impl AnalyzerRule for SubstringPrefilter {
    fn name(&self) -> &str {
        "substring_prefilter"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            if !super::dag::holds(&p, might_rewrite) {
                return Ok(Transformed::no(p));
            }
            let names_matter = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            let t = p.map_expressions(|e| {
                if !e.exists(|x| Ok(might_rewrite(x)))? {
                    return Ok(Transformed::no(e));
                }
                let was = e.clone();
                let t = e.transform_up(|e| rewrite_up(self, e))?;
                if t.transformed && names_matter {
                    Ok(Transformed::yes(super::dag::alias_back(&was, t.data)))
                } else {
                    Ok(t)
                }
            })?;
            if t.transformed {
                Ok(Transformed::yes(t.data.recompute_schema()?))
            } else {
                Ok(t)
            }
        })
        .map(|t| t.data)
    }
}

fn might_rewrite(e: &Expr) -> bool {
    match e {
        Expr::Like(like) => {
            !like.case_insensitive
                && like.escape_char.is_none()
                && literal_utf8(&like.pattern).is_some_and(|p| percent_literal(p).is_some())
        }
        Expr::ScalarFunction(f) => {
            f.func.name() == "contains"
                && f.args.len() == 2
                && literal_utf8(&f.args[1]).is_some_and(|s| !s.is_empty())
        }
        _ => false,
    }
}

fn rewrite_up(rule: &SubstringPrefilter, e: Expr) -> Result<Transformed<Expr>> {
    if let Some((haystack, needle, negated)) = rewrite_expr(&e)? {
        return Ok(Transformed::yes(call(
            &rule.udf,
            &rule.udf_negated,
            needle,
            negated,
            haystack,
        )));
    }
    Ok(Transformed::no(e))
}

fn call(
    udf: &Arc<ScalarUDF>,
    udf_negated: &Arc<ScalarUDF>,
    needle: String,
    negated: bool,
    haystack: Expr,
) -> Expr {
    let f = if negated { udf_negated } else { udf };
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::clone(f),
        vec![
            haystack,
            Expr::Literal(ScalarValue::Utf8(Some(needle)), None),
        ],
    ))
}

fn rewrite_expr(e: &Expr) -> Result<Option<(Expr, String, bool)>> {
    if let Expr::Like(like) = e {
        if like.case_insensitive || like.escape_char.is_some() {
            return Ok(None);
        }
        let Some(pattern) = literal_utf8(&like.pattern) else {
            return Ok(None);
        };
        let Some(needle) = percent_literal(pattern) else {
            return Ok(None);
        };
        return Ok(Some((*like.expr.clone(), needle, like.negated)));
    }
    if let Expr::ScalarFunction(f) = e {
        if f.func.name() != "contains" {
            return Ok(None);
        }
        if f.args.len() != 2 {
            return Ok(None);
        }
        let Some(needle) = literal_utf8(&f.args[1]).map(str::to_string) else {
            return Ok(None);
        };
        if needle.is_empty() {
            return Ok(None);
        }
        return Ok(Some((f.args[0].clone(), needle, false)));
    }
    Ok(None)
}

fn percent_literal(pattern: &str) -> Option<String> {
    if pattern == "%" {
        return None;
    }
    if pattern.len() < 2 || !pattern.starts_with('%') || !pattern.ends_with('%') {
        return None;
    }
    let inner = &pattern[1..pattern.len() - 1];
    if contains_like_metachar(inner) {
        return None;
    }
    Some(inner.to_string())
}

fn contains_like_metachar(s: &str) -> bool {
    memchr::memchr3(b'%', b'_', b'\\', s.as_bytes()).is_some()
}

fn literal_utf8(e: &Expr) -> Option<&str> {
    match e {
        Expr::Literal(
            ScalarValue::Utf8(Some(s))
            | ScalarValue::Utf8View(Some(s))
            | ScalarValue::LargeUtf8(Some(s)),
            _,
        ) => Some(s.as_str()),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ContainsKernel {
    negated: bool,
    sig: Signature,
}

impl ContainsKernel {
    fn new(negated: bool) -> Self {
        let text = [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8];
        Self {
            negated,
            sig: Signature::one_of(
                vec![TypeSignature::Uniform(2, text.to_vec())],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ContainsKernel {
    fn name(&self) -> &str {
        NAME
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return exec_err!("{NAME} takes two string arguments");
        }
        let needle = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(s)))
            | ColumnarValue::Scalar(ScalarValue::Utf8View(Some(s)))
            | ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(s))) => s.as_bytes(),
            ColumnarValue::Scalar(
                ScalarValue::Utf8(None)
                | ScalarValue::Utf8View(None)
                | ScalarValue::LargeUtf8(None),
            ) => {
                return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
            }
            _ => return exec_err!("{NAME} needs a constant needle"),
        };
        let rows = args.number_rows;
        let negate = self.negated;
        let hay = args.args[0].clone();
        if matches!(hay.data_type(), DataType::Dictionary(_, _)) {
            let arr = hay.to_array(rows)?;
            let out = eval_dictionary(&arr, needle, negate)?;
            return Ok(ColumnarValue::Array(out));
        }
        let arr = cast(&hay.to_array(rows)?, &DataType::Utf8)?;
        let out = eval_utf8(arr, needle, negate)?;
        Ok(match hay {
            ColumnarValue::Scalar(_) => {
                if rows != 1 {
                    return Ok(ColumnarValue::Array(out));
                }
                let b = out.as_boolean();
                let v = b.value(0);
                ColumnarValue::Scalar(ScalarValue::Boolean(b.is_null(0).then_some(v)))
            }
            ColumnarValue::Array(_) => ColumnarValue::Array(out),
        })
    }
}

fn eval_dictionary(col: &ArrayRef, needle: &[u8], negate: bool) -> Result<ArrayRef> {
    let (keys, values) = match col.data_type() {
        DataType::Dictionary(_, v) if **v == DataType::Utf8 => {
            let d = col.as_dictionary::<Int32Type>();
            (d.keys().clone(), d.values().clone())
        }
        _ => {
            let utf8 = cast(col, &DataType::Utf8)?;
            return eval_utf8(utf8, needle, negate);
        }
    };
    let on_values = eval_utf8(values, needle, negate)?;
    let taken = take(&on_values, &keys, None)?;
    Ok(taken)
}

fn eval_utf8(col: ArrayRef, needle: &[u8], negate: bool) -> Result<ArrayRef> {
    let rows = col.len();
    let mut builder = BooleanArray::builder(rows);
    if let DataType::Utf8 = col.data_type() {
        let a = col.as_string::<i32>();
        for i in 0..rows {
            if a.is_null(i) {
                builder.append_null();
            } else {
                let h = a.value(i).as_bytes();
                let m = contains_bytes(h, needle);
                builder.append_value(if negate { !m } else { m });
            }
        }
    } else {
        let a = cast(&col, &DataType::Utf8)?;
        let a = a.as_string::<i32>();
        for i in 0..rows {
            if a.is_null(i) {
                builder.append_null();
            } else {
                let h = a.value(i).as_bytes();
                let m = contains_bytes(h, needle);
                builder.append_value(if negate { !m } else { m });
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

pub(crate) fn register_udf(scalar: &mut std::collections::HashMap<String, Arc<ScalarUDF>>) {
    let rule = SubstringPrefilter::default();
    scalar.insert(NAME.to_string(), Arc::clone(&rule.udf));
}

#[cfg(test)]
mod arrow_parity {
    use arrow::array::StringArray;
    use arrow::compute::{contains as arrow_contains, like};

    use super::*;

    #[test]
    fn like_percent_literal_matches_arrow() {
        let values = StringArray::from(vec!["aaa", "google", "g", ""]);
        let pattern = StringArray::from(vec!["%aa%", "%google%", "%a%", "%%"]);
        let arrow = like(&values, &pattern).unwrap();
        let cases: [(&[u8], usize); 4] = [(b"aa", 0), (b"google", 1), (b"a", 2), (b"", 3)];
        for (needle, i) in cases {
            assert_eq!(
                arrow.value(i),
                contains_bytes(values.value(i).as_bytes(), needle)
            );
        }
    }

    #[test]
    fn contains_matches_arrow_compute() {
        let left = StringArray::from(vec!["arrow-rs", "Parquet", "x"]);
        let right = StringArray::from(vec!["row", "quet", "y"]);
        let expected = arrow_contains(&left, &right).unwrap();
        for i in 0..left.len() {
            let m = contains_bytes(left.value(i).as_bytes(), right.value(i).as_bytes());
            assert_eq!(expected.value(i), m);
        }
    }
}
