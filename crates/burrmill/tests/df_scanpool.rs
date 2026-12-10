//! burrmill#86: what a scan holds for its segments is charged to the pool, so a statement's heap less
//! what the pool holds stays small however many segments it reads. With DataFusion's per-file
//! metrics folded into one set a partition (vendor/README.md), what is left is the plan's file lists,
//! about 1.4 KB a segment, held from the start. The live heap is counted by this binary's allocator,
//! so the file holds one test.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;
use parquet::file::properties::WriterProperties;

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
/// The most `LIVE` has been since it was last reset to it: a sample taken in a batch callback can
/// land after the scan has dropped what it held, so a statement is measured at its peak.
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let now = LIVE.fetch_add(l.size(), Ordering::Relaxed) + l.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, new) };
        if !q.is_null() {
            let now = LIVE.fetch_add(new, Ordering::Relaxed) + new;
            PEAK.fetch_max(now, Ordering::Relaxed);
            LIVE.fetch_sub(l.size(), Ordering::Relaxed);
        }
        q
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// As many as a QoS table holds is slow to write; the cost is per segment, so fewer show it.
const SEGMENTS: u64 = 1_500;

/// Segments as nuthatch seals them: a long path, two rows each, a bloom filter on the address.
fn segments() -> Vec<(PathBuf, u64)> {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("df_scanpool/data/0123456789abcdef0123456789abcdef/segments");
    std::fs::create_dir_all(&dir).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("block_number", DataType::UInt64, false),
        Field::new("who", DataType::Utf8, false),
        Field::new("amount", DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_column_bloom_filter_enabled("who".into(), true)
        .build();
    (0..SEGMENTS)
        .map(|n| {
            let path = dir.join(format!("transfer_events-{n:064x}.parquet"));
            if !path.exists() {
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(UInt64Array::from(vec![2 * n, 2 * n + 1])),
                        Arc::new(StringArray::from(vec![
                            format!("0x{:040x}", 2 * n),
                            format!("0x{:040x}", 2 * n + 1),
                        ])),
                        Arc::new(StringArray::from(vec!["1", "2"])),
                    ],
                )
                .unwrap();
                let tmp = dir.join(format!("{n}.{}.tmp", std::process::id()));
                let f = std::fs::File::create(&tmp).unwrap();
                let mut w =
                    parquet::arrow::ArrowWriter::try_new(f, schema.clone(), Some(props.clone()))
                        .unwrap();
                w.write(&batch).unwrap();
                w.close().unwrap();
                std::fs::rename(&tmp, &path).unwrap();
            }
            let len = std::fs::metadata(&path).unwrap().len();
            (path, len)
        })
        .collect()
}

/// The heap a statement may hold beyond what the pool counts, over all its segments.
const OUTSIDE: usize = 2 << 20;

#[test]
fn a_scan_holds_its_segments_bookkeeping_inside_the_pool() {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 1,
        spill: None,
    })
    .unwrap();
    let declared = vec![
        ("block_number".into(), "u64".into()),
        ("who".into(), "address".into()),
        ("amount".into(), "string".into()),
    ];
    e.register_facts("t", &declared, segments(), &[], (None, None))
        .unwrap();
    let base = LIVE.load(Ordering::Relaxed);
    // One row from each segment, so batches come out while the scan is still opening segments.
    let (mut outside, mut held_then, mut rows) = (0usize, 0usize, 0usize);
    e.sql_for_each(
        "SELECT block_number FROM t WHERE block_number % 2 = 0",
        |b| {
            // Footers stay cached outside the pool by design, in the eighth it was sized without.
            let live = LIVE
                .load(Ordering::Relaxed)
                .saturating_sub(base)
                .saturating_sub(e.footer_cache_bytes());
            let held = e.memory_reserved();
            if live.saturating_sub(held) > outside {
                (outside, held_then) = (live.saturating_sub(held), held);
            }
            rows += b.num_rows();
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(rows, SEGMENTS as usize);
    eprintln!(
        "{SEGMENTS} segments: at most {outside} outside the pool ({} per segment), pool {held_then}",
        outside / SEGMENTS as usize
    );
    assert!(
        outside < OUTSIDE,
        "{outside} bytes outside the pool during a scan of {SEGMENTS} segments (pool held {held_then})"
    );

    // A batch per segment here, so the pool is read while the scan is part-way through the table.
    // A text column puts `CompactViews` between the scan and its wrapper, which once left such a
    // scan charged nothing.
    let mut held = Vec::new();
    e.sql_for_each("SELECT block_number, who FROM t", |_| {
        let live = LIVE
            .load(Ordering::Relaxed)
            .saturating_sub(base)
            .saturating_sub(e.footer_cache_bytes());
        // The plan lists every segment before it opens one, and that is held from the start.
        if held.is_empty() {
            assert!(live.saturating_sub(e.memory_reserved()) < OUTSIDE / 2);
        }
        held.push(e.memory_reserved());
        Ok(())
    })
    .unwrap();
    // The last batch can arrive after the scan has dropped its lists, so the whole is the most held.
    let whole = *held.iter().max().unwrap();
    assert!(whole > SEGMENTS as usize * 1_024, "{whole}");
    // Opening a segment adds nothing that lasts: about 4.6 KB a segment before the fold.
    assert!(
        whole < SEGMENTS as usize * 2_048,
        "{whole} held for {SEGMENTS} segments"
    );
    assert_eq!(
        held[0], whole,
        "the plan's file lists are held from the start"
    );
    // Two scans of the table, each with its own lists in the plan until it drops.
    e.take_memory_peak();
    e.sql("SELECT count(*) FROM t a JOIN t b ON a.block_number = b.block_number")
        .unwrap();
    let peak = e.take_memory_peak();
    assert!(
        peak < 2 * whole + whole / 4,
        "{peak} against {whole} a scan"
    );

    // Four partitions, each ending in its own time, over one scan and over three, one of them a
    // join's build side that ends before the rest. A scan's metrics live until its last reader goes,
    // so the charge must too: the heap beside the pool stays small whether the statement fits the
    // budget or is refused for its scans' bookkeeping.
    let statements = [
        "SELECT block_number, who FROM t",
        "SELECT a.block_number, b.who FROM t a JOIN t b ON a.block_number = b.block_number \
         UNION ALL SELECT block_number, who FROM t",
    ];
    let four = |memory_bytes| {
        let mut e = Engine::open_empty_budgeted(burrmill::Budget {
            memory_bytes,
            threads: 4,
            spill: None,
        })
        .unwrap();
        e.set_small_statement_bytes(0);
        e.register_facts("t", &declared, segments(), &[], (None, None))
            .unwrap();
        e
    };
    for memory_bytes in [8 << 20, 64 << 20] {
        let e = four(memory_bytes);
        for sql in statements {
            let base = LIVE.load(Ordering::Relaxed);
            let mut outside = 0usize;
            let r = e.sql_for_each(sql, |_| {
                let live = LIVE
                    .load(Ordering::Relaxed)
                    .saturating_sub(base)
                    .saturating_sub(e.footer_cache_bytes());
                outside = outside.max(live.saturating_sub(e.memory_reserved()));
                Ok(())
            });
            if let Err(err) = r {
                assert!(err.to_string().contains("a scan's bookkeeping"), "{err}");
            }
            assert!(
                outside < OUTSIDE,
                "{outside} bytes outside the pool at {memory_bytes}: {sql}"
            );
        }
    }

    // A recursive statement runs its scan again at every step. A run adds no file list and, with
    // its metrics folded into the partition's, nothing else that lasts, and is charged nothing more.
    let recursive = |steps: usize| {
        let e = four(256 << 20);
        let base = LIVE.load(Ordering::Relaxed);
        e.take_memory_peak();
        PEAK.store(base, Ordering::Relaxed);
        e.sql_for_each(
            &format!(
                "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r, \
                 (SELECT count(*) AS c FROM t) s WHERE r.n < {steps} AND s.c > 0) \
                 SELECT max(n) AS m FROM r"
            ),
            |_| Ok(()),
        )
        .unwrap();
        let held = e.take_memory_peak();
        let live = PEAK
            .load(Ordering::Relaxed)
            .saturating_sub(base)
            .saturating_sub(e.footer_cache_bytes());
        (live, held)
    };
    let ((live2, held2), (live12, held12)) = (recursive(2), recursive(12));
    let (live, held) = (live12.abs_diff(live2), held12.abs_diff(held2));
    assert!(
        held.abs_diff(live) < OUTSIDE,
        "ten more steps charged {held} for {live} they held"
    );
}
