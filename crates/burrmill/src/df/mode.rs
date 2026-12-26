//! `mode(x)`: the most frequent value, NULLs ignored, as DuckDB's aggregate.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, ListArray, UInt64Array};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Mode {
    sig: Signature,
}

impl Mode {
    pub fn udaf() -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::from(Self {
            sig: Signature::any(1, Volatility::Immutable),
        }))
    }
}

impl AggregateUDFImpl for Mode {
    fn name(&self) -> &str {
        "mode"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn is_nullable(&self) -> bool {
        true
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let item = Arc::new(Field::new("item", args.input_fields[0].data_type().clone(), true));
        let count = Arc::new(Field::new("item", DataType::UInt64, true));
        Ok(vec![
            Arc::new(
                Field::new(format!("{}[values]", args.name), DataType::List(Arc::clone(&item)), true),
            ),
            Arc::new(
                Field::new(format!("{}[counts]", args.name), DataType::List(count), true),
            ),
        ])
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(ModeAcc {
            value_type: args.return_field.data_type().clone(),
            counts: Vec::new(),
            index: HashMap::new(),
        }))
    }
}

fn list_scalar(values: Vec<ScalarValue>, item: &DataType) -> Result<ScalarValue> {
    let arr: ArrayRef = if values.is_empty() {
        arrow::array::new_empty_array(item)
    } else {
        ScalarValue::iter_to_array(values)?
    };
    let field = Arc::new(Field::new("item", item.clone(), true));
    let offsets = OffsetBuffer::new(vec![0i32, arr.len() as i32].into());
    Ok(ScalarValue::List(Arc::new(ListArray::new(field, offsets, arr, None))))
}

#[derive(Debug)]
struct ModeAcc {
    value_type: DataType,
    counts: Vec<(ScalarValue, u64)>,
    index: HashMap<ScalarValue, usize>,
}

impl ModeAcc {
    fn add(&mut self, v: ScalarValue) {
        if let Some(&i) = self.index.get(&v) {
            self.counts[i].1 += 1;
        } else {
            self.index.insert(v.clone(), self.counts.len());
            self.counts.push((v, 1));
        }
    }
}

impl Accumulator for ModeAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let a = &values[0];
        for i in 0..a.len() {
            if a.is_valid(i) {
                self.add(ScalarValue::try_from_array(a, i)?);
            }
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let vals = states[0].as_list::<i32>();
        let cnts = states[1].as_list::<i32>();
        for i in 0..vals.len() {
            if vals.is_null(i) || cnts.is_null(i) {
                continue;
            }
            let v = vals.value(i);
            let c = cnts.value(i);
            let c = c.as_primitive::<arrow::datatypes::UInt64Type>();
            for j in 0..v.len() {
                if v.is_valid(j) {
                    let sv = ScalarValue::try_from_array(&v, j)?;
                    let n = c.value(j);
                    if n == 0 {
                        continue;
                    }
                    if let Some(&k) = self.index.get(&sv) {
                        self.counts[k].1 += n;
                    } else {
                        self.index.insert(sv.clone(), self.counts.len());
                        self.counts.push((sv, n));
                    }
                }
            }
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let vals = self.counts.iter().map(|(v, _)| v.clone()).collect();
        let cnts = self
            .counts
            .iter()
            .map(|(_, n)| ScalarValue::UInt64(Some(*n)))
            .collect();
        Ok(vec![
            list_scalar(vals, &self.value_type)?,
            list_scalar(cnts, &DataType::UInt64)?,
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut best: Option<(&ScalarValue, u64, String)> = None;
        for (v, n) in &self.counts {
            let tie = format!("{v:?}");
            match &best {
                None => best = Some((v, *n, tie)),
                Some((_, bn, bt)) if *n > *bn || (*n == *bn && tie < *bt) => {
                    best = Some((v, *n, tie))
                }
                _ => {}
            }
        }
        Ok(match best {
            Some((v, _, _)) => v.clone(),
            None => ScalarValue::try_from(&self.value_type)?,
        })
    }
    fn size(&self) -> usize {
        self.counts.len() * (size_of::<(ScalarValue, u64)>() + 16)
    }
}
