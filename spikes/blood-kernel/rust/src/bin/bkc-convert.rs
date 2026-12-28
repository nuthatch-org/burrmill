//! Converts chosen columns of Parquet files to one BKC1 file, ahead of any timed run.
//! usage: bkc-convert OUT.bkc COLUMN[,COLUMN...] CHAR1[,...]|- IN.parquet|DIR...

use arrow::array::*;
use arrow::datatypes::DataType;
use bkspike::*;
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use std::error::Error;
use std::fs::File;
use std::io::{BufWriter, Write};

struct Col {
    name: String,
    ty: u8,
    scale: u8,
    valid: Vec<u8>,
    data: Vec<u8>,
    offsets: Vec<u64>,
    nulls: bool,
}

fn push(c: &mut Col, a: &dyn Array) -> Result<(), Box<dyn Error>> {
    for i in 0..a.len() {
        let null = a.is_null(i);
        c.nulls |= null;
        c.valid.push(u8::from(!null));
        macro_rules! val {
            ($t:ty) => {
                a.as_any()
                    .downcast_ref::<$t>()
                    .ok_or("type changed between files")?
            };
        }
        match (c.ty, a.data_type()) {
            (I64, DataType::Decimal128(..)) => {
                let v = if null {
                    0
                } else {
                    val!(Decimal128Array).value(i)
                };
                c.data.extend(i64::try_from(v)?.to_le_bytes());
            }
            (I64, DataType::Int64) => {
                let v = if null { 0 } else { val!(Int64Array).value(i) };
                c.data.extend(v.to_le_bytes());
            }
            (DATE, DataType::Date32) => {
                let v = if null { 0 } else { val!(Date32Array).value(i) };
                c.data.extend(v.to_le_bytes());
            }
            (F64, DataType::Float64) => {
                let v = if null {
                    0.0
                } else {
                    val!(Float64Array).value(i)
                };
                c.data.extend(v.to_bits().to_le_bytes());
            }
            (STR | CHAR1, t) => {
                let v = match t {
                    _ if null => "",
                    DataType::Utf8 => val!(StringArray).value(i),
                    DataType::LargeUtf8 => val!(LargeStringArray).value(i),
                    DataType::Utf8View => val!(StringViewArray).value(i),
                    _ => return Err("unsupported string type".into()),
                };
                if c.ty == CHAR1 {
                    let b = v.as_bytes();
                    if !null && b.len() != 1 {
                        return Err(format!("{}: {v:?} is not one byte", c.name).into());
                    }
                    c.data.push(b.first().copied().unwrap_or(0));
                } else {
                    c.data.extend(v.as_bytes());
                    c.offsets.push(c.data.len() as u64);
                }
            }
            (_, t) => return Err(format!("{}: unsupported type {t}", c.name).into()),
        }
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [out, columns, char1, inputs @ ..] = args.as_slice() else {
        return Err("usage: bkc-convert OUT COLUMNS CHAR1|- PARQUET...".into());
    };
    let mut files = Vec::new();
    for p in inputs {
        if std::path::Path::new(p).is_dir() {
            for e in std::fs::read_dir(p)? {
                let e = e?.path();
                if e.extension().is_some_and(|x| x == "parquet") {
                    files.push(e);
                }
            }
        } else {
            files.push(p.into());
        }
    }
    files.sort();
    let names: Vec<&str> = columns.split(',').collect();
    let mut cols: Vec<Col> = Vec::new();
    let mut rows = 0u64;
    for f in &files {
        let b = ParquetRecordBatchReaderBuilder::try_new(File::open(f)?)?;
        let schema = b.schema().clone();
        let roots: Vec<usize> = names
            .iter()
            .map(|n| schema.index_of(n))
            .collect::<Result<_, _>>()?;
        if cols.is_empty() {
            for (n, &i) in names.iter().zip(&roots) {
                let (ty, scale) = match schema.field(i).data_type() {
                    DataType::Decimal128(p, s) if *p <= 18 => (I64, u8::try_from(*s)?),
                    DataType::Int64 => (I64, 0),
                    DataType::Date32 => (DATE, 0),
                    DataType::Float64 => (F64, 0),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (
                        if char1.split(',').any(|c| c == *n) {
                            CHAR1
                        } else {
                            STR
                        },
                        0,
                    ),
                    t => return Err(format!("{n}: unsupported type {t}").into()),
                };
                cols.push(Col {
                    name: (*n).to_string(),
                    ty,
                    scale,
                    valid: Vec::new(),
                    data: Vec::new(),
                    offsets: vec![0],
                    nulls: false,
                });
            }
        }
        let mask = ProjectionMask::roots(b.parquet_schema(), roots.iter().copied());
        for batch in b.with_projection(mask).build()? {
            let batch = batch?;
            rows += batch.num_rows() as u64;
            for c in &mut cols {
                let a = batch.column_by_name(&c.name).ok_or("missing column")?;
                push(c, a.as_ref())?;
            }
        }
    }
    let mut w = BufWriter::new(File::create(out)?);
    w.write_all(MAGIC)?;
    w.write_all(&u32::try_from(cols.len())?.to_le_bytes())?;
    w.write_all(&rows.to_le_bytes())?;
    for c in cols {
        let mut payload = Vec::new();
        if c.nulls {
            payload.extend(&c.valid);
        }
        if c.ty == STR {
            for o in &c.offsets {
                payload.extend(o.to_le_bytes());
            }
        }
        payload.extend(&c.data);
        let mut head = vec![
            c.ty,
            u8::from(c.nulls),
            c.scale,
            u8::try_from(c.name.len())?,
        ];
        head.extend(c.name.as_bytes());
        w.write_all(&head)?;
        w.write_all(&(payload.len() as u64).to_le_bytes())?;
        w.write_all(&column_checksum(&payload, &head, rows).to_le_bytes())?;
        w.write_all(&payload)?;
    }
    w.flush()?;
    eprintln!("wrote {out}: {rows} rows from {} files", files.len());
    Ok(())
}
