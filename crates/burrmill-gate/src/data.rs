//! The fixed inputs, `burrmill-gate data`. They are committed, so this runs only to change them,
//! after which the reference, the baseline and the receipts are all made again.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array, Int32Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

const PARTS: u64 = 4;
const PART_ROWS: u64 = 40_000;
const ACCOUNTS: u64 = 5_000;
const KINDS: [&str; 8] = [
    "transfer", "mint", "burn", "swap", "deposit", "withdraw", "approve", "claim",
];

/// splitmix64: the same values on every machine, with no dependency to change them.
fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn write(path: &Path, columns: Vec<(&str, ArrayRef)>) -> anyhow::Result<()> {
    let batch = RecordBatch::try_from_iter(columns)?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(10_000))
        .build();
    let file = std::fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

pub fn generate(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir.join("events"))?;
    for part in 0..PARTS {
        let ids = part * PART_ROWS..(part + 1) * PART_ROWS;
        let r = |i: u64, column: u64| mix(i * 8 + column);
        // The smaller of two draws, so some accounts are much busier than others.
        let account = |i: u64| (r(i, 1) % ACCOUNTS).min(r(i, 2) % ACCOUNTS) as i32;
        let price =
            Decimal128Array::from_iter_values(ids.clone().map(|i| (r(i, 5) % 5_000_000) as i128))
                .with_precision_and_scale(18, 4)?;
        write(
            &dir.join(format!("events/part-{part}.parquet")),
            vec![
                (
                    "id",
                    Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i as i64)))
                        as ArrayRef,
                ),
                (
                    "day",
                    Arc::new(Int32Array::from_iter_values(
                        ids.clone().map(|i| (i / 500) as i32),
                    )),
                ),
                (
                    "account",
                    Arc::new(Int32Array::from_iter_values(ids.clone().map(account))),
                ),
                (
                    "kind",
                    Arc::new(StringArray::from_iter_values(
                        ids.clone().map(|i| KINDS[(r(i, 3) % 8) as usize]),
                    )),
                ),
                (
                    "amount",
                    Arc::new(Int64Array::from_iter_values(
                        ids.clone().map(|i| (r(i, 4) % 1_000_000) as i64),
                    )),
                ),
                ("price", Arc::new(price)),
                (
                    "memo",
                    Arc::new(StringArray::from_iter_values(
                        ids.clone().map(|i| format!("note-{:03}", r(i, 6) % 700)),
                    )),
                ),
            ],
        )?;
    }
    let accounts = 0..ACCOUNTS;
    write(
        &dir.join("accounts.parquet"),
        vec![
            (
                "account",
                Arc::new(Int32Array::from_iter_values(
                    accounts.clone().map(|a| a as i32),
                )) as ArrayRef,
            ),
            (
                "region",
                Arc::new(StringArray::from_iter_values(
                    accounts.clone().map(|a| format!("region-{}", mix(a) % 12)),
                )),
            ),
            (
                "tier",
                Arc::new(Int32Array::from_iter_values(
                    accounts.clone().map(|a| (mix(a + ACCOUNTS) % 5) as i32),
                )),
            ),
            (
                "parent",
                Arc::new(Int32Array::from_iter_values(
                    accounts.map(|a| (mix(a + 2 * ACCOUNTS) % ACCOUNTS) as i32),
                )),
            ),
        ],
    )?;
    Ok(())
}
