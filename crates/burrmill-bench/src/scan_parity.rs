//! `scan-parity <nest>`: nuthatch's RFC-0048 admission count, DuckDB's `EXPLAIN (FORMAT JSON)` walk
//! (`physical_parquet_scans` in `engine_duck.rs` at nuthatch 711ae88, copied), against
//! `Engine::parquet_scans`, view by view.

use std::path::Path;

use serde_json::Value;

fn duck_scans(plan: &Value) -> Result<u64, String> {
    let nodes = plan.as_array().ok_or("not an operator list")?;
    let mut scans = 0u64;
    for node in nodes {
        let name = node
            .get("name")
            .and_then(Value::as_str)
            .ok_or("no name")?
            .trim();
        match name {
            "READ_PARQUET"
            | "SEQ_SCAN"
            | "COLUMN_DATA_SCAN"
            | "DUMMY_SCAN"
            | "EMPTY_RESULT"
            | "RANGE"
            | "GENERATE_SERIES"
            | "UNNEST"
            | "PROJECTION"
            | "FILTER"
            | "HASH_JOIN"
            | "CROSS_PRODUCT"
            | "PIECEWISE_MERGE_JOIN"
            | "HASH_GROUP_BY"
            | "PERFECT_HASH_GROUP_BY"
            | "UNGROUPED_AGGREGATE"
            | "SIMPLE_AGGREGATE"
            | "ORDER_BY"
            | "TOP_N"
            | "LIMIT"
            | "STREAMING_LIMIT"
            | "LIMIT_PERCENT"
            | "UNION"
            | "WINDOW"
            | "STREAMING_WINDOW"
            | "CTE"
            | "CTE_SCAN"
            | "RESERVOIR_SAMPLE"
            | "STREAMING_SAMPLE" => {}
            other => return Err(format!("cannot bound {other:?}")),
        }
        scans += duck_scans(node.get("children").ok_or("no children")?)?
            + u64::from(name == "READ_PARQUET");
    }
    Ok(scans)
}

pub fn run(root: &str) -> anyhow::Result<()> {
    let nest = crate::df_views::load_nest(Path::new(root))?;
    let conn = crate::engine_views::duck(&nest)?;
    for v in &nest.views {
        let _ = conn.execute_batch(&v.text);
    }
    // The engine blocks on a runtime of its own, so it cannot run on the bench's.
    let root_owned = Path::new(root).to_path_buf();
    let views: Vec<(String, String)> = nest
        .views
        .iter()
        .map(|v| (v.name.clone(), v.body.clone()))
        .collect();
    let burr: Vec<Result<u64, String>> = std::thread::spawn(move || -> anyhow::Result<_> {
        let mut engine = burrmill::Engine::open_nest(&root_owned)?;
        for (n, b) in &views {
            let _ = engine.register_view(n, b);
        }
        let out = views
            .iter()
            .map(|(n, _)| {
                engine
                    .parquet_scans(&format!("SELECT * FROM \"{n}\""))
                    .map_err(|e| e.to_string())
            })
            .collect();
        std::thread::spawn(move || drop(engine))
            .join()
            .expect("drop");
        Ok(out)
    })
    .join()
    .expect("engine thread")?;
    let (mut same, mut stricter, mut looser, mut both) = (0, 0, 0, 0);
    for (v, b) in nest.views.iter().zip(burr) {
        let sql = format!("SELECT * FROM \"{}\"", v.name);
        let d = conn
            .query_row(&format!("EXPLAIN (FORMAT JSON) {sql}"), [], |r| {
                r.get::<_, String>(1)
            })
            .map_err(|e| e.to_string())
            .and_then(|p| serde_json::from_str::<Value>(&p).map_err(|e| e.to_string()))
            .and_then(|p| duck_scans(&p));
        let tag = match (&d, &b) {
            (Ok(x), Ok(y)) if x == y => {
                same += 1;
                "SAME    "
            }
            (Ok(x), Ok(y)) if y > x => {
                stricter += 1;
                "MORE    "
            }
            (Ok(_), Ok(_)) => {
                looser += 1;
                "FEWER   "
            }
            (Ok(_), Err(_)) => {
                stricter += 1;
                "REFUSES "
            }
            (Err(_), Ok(_)) => {
                looser += 1;
                "ADMITS  "
            }
            (Err(_), Err(_)) => {
                both += 1;
                "BOTH-REF"
            }
        };
        println!("{tag} {:<36} duckdb={d:?} burrmill={b:?}", v.name);
    }
    println!(
        "SCANS\tviews={}\tsame={same}\tstricter={stricter}\tlooser={looser}\tboth_refuse={both}",
        nest.views.len()
    );
    Ok(())
}

/// Exact bags preserve duplicate multiplicity while ignoring physical row order.
fn exact_bag(mut want: Vec<String>, mut got: Vec<String>) -> anyhow::Result<()> {
    want.sort();
    got.sort();
    anyhow::ensure!(want == got, "scan answers differ (rows or multiplicity)");
    Ok(())
}

pub fn benchmark() -> anyhow::Result<()> {
    use arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use serde_json::json;
    use std::{sync::Arc, time::Instant};
    let bin = std::env::var("DUCKDB")?;
    let version = crate::duckcli::pinned_version(&bin)?;
    let rounds = crate::env_usize("ROUNDS", 5);
    anyhow::ensure!(rounds >= 5, "at least five measured rounds required");
    let dir = Path::new("docs/bench/parquet-scan-fixtures");
    std::fs::create_dir_all(dir)?;
    let mut results = Vec::new();
    let mut markdown = String::from("# Parquet scan measurements\n\nWarm query latency; DuckDB CLI timer versus Burrmill materialisation. RSS is process high-water MiB (Burrmill cumulative, DuckDB fresh session). No cache eviction. Ratio above one is a Burrmill loss.\n\n| Case | Burrmill ms | DuckDB ms | Ratio |\n|---|---:|---:|---:|\n");
    for (name, predicate) in [
        ("full", ""),
        ("equality", " WHERE id = 100"),
        ("range", " WHERE id BETWEEN 100 AND 200"),
        ("row-group-skipping", " WHERE id >= 30000"),
    ] {
        let path = dir.join(format!("{name}.parquet"));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let props = WriterProperties::builder()
            .set_max_row_group_size(4096)
            .build();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path)?, schema.clone(), Some(props))?;
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(
                (0..65536).map(|i| i / 2),
            ))],
        )?;
        writer.write(&batch)?;
        writer.close()?;
        let engine = burrmill::Engine::builder()
            .budget(burrmill::Budget {
                memory_bytes: 2 << 30,
                threads: 1,
                spill: None,
            })
            .parquet(&path, "t")
            .open()?;
        let sql = format!("SELECT id FROM t{predicate}");
        let setup = format!(
            "SET threads=1; CREATE VIEW t AS SELECT * FROM read_parquet('{}');",
            path.display()
        );
        let want = crate::duckcli::rows(&bin, &setup, &sql).map_err(anyhow::Error::msg)?;
        let mut got = crate::fuzz::burrmill_rows(&engine, &sql).map_err(anyhow::Error::msg)?;
        if crate::env_flag("BREAK_PARITY") {
            got.pop();
        }
        exact_bag(want, got)?;
        let mut times = [Vec::new(), Vec::new()];
        let mut rss = [0u64; 2];
        for round in 0..rounds {
            for e in if round % 2 == 0 { [0, 1] } else { [1, 0] } {
                if e == 0 {
                    std::hint::black_box(engine.sql(&sql)?);
                    let at = Instant::now();
                    std::hint::black_box(engine.sql(&sql)?);
                    times[e].push(at.elapsed().as_secs_f64() * 1000.0);
                    // SAFETY: valid output storage for this process's resource usage.
                    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
                    anyhow::ensure!(
                        unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } == 0,
                        "getrusage failed"
                    );
                    rss[e] = crate::duckcli::rss_mib(usage.ru_maxrss);
                } else {
                    let (time, peak) = crate::duckcli::warm_sample(&bin, &setup, &sql)
                        .map_err(anyhow::Error::msg)?;
                    times[e].push(time.as_secs_f64() * 1000.0);
                    rss[e] = rss[e].max(peak);
                }
            }
        }
        let median = |v: &Vec<f64>| {
            let mut v = v.clone();
            v.sort_by(f64::total_cmp);
            (v[(v.len() - 1) / 2] + v[v.len() / 2]) / 2.0
        };
        let medians = [median(&times[0]), median(&times[1])];
        let ratio = medians[0] / medians[1];
        markdown += &format!(
            "| {name} | {:.6} | {:.6} | {ratio:.3} |\n",
            medians[0], medians[1]
        );
        results.push(json!({"case": name, "fixture": path, "fixture_bytes": std::fs::metadata(&path)?.len(), "sql": sql, "samples_ms": times, "median_ms": medians, "peak_rss_mib": rss, "burrmill_over_duckdb": ratio}));
    }
    let metadata = json!({"burrmill": burrmill::ENGINE, "duckdb": version, "engine_order": ["burrmill", "duckdb"], "rounds": rounds, "binary_bytes": [std::fs::metadata(std::env::current_exe()?)?.len(), std::fs::metadata(&bin)?.len()], "results": results});
    markdown += &format!(
        "\n```json\n{}\n```\n",
        serde_json::to_string_pretty(&metadata)?
    );
    std::fs::write(
        "docs/bench/parquet-scan-results.json",
        serde_json::to_vec_pretty(&metadata)?,
    )?;
    std::fs::write("docs/bench/parquet-scan-results.md", markdown)?;
    Ok(())
}

#[cfg(test)]
mod benchmark_tests {
    use super::exact_bag;
    fn rows(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }
    #[test]
    fn parity_refuses_values_and_duplicate_changes() {
        assert!(exact_bag(rows(&["1", "1", "2"]), rows(&["2", "1", "1"])).is_ok());
        assert!(exact_bag(rows(&["1", "1", "2"]), rows(&["1", "2", "2"])).is_err());
        assert!(exact_bag(rows(&["1", "1"]), rows(&["1"])).is_err());
        assert!(exact_bag(rows(&["1"]), rows(&["2"])).is_err());
    }
}
