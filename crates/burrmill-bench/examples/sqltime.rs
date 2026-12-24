//! TEMPORARY, not committed: `sqltime <threads> <runs> <file of label|sql lines> name=path...`
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let (threads, runs) = (a[0].parse().unwrap(), a[1].parse::<usize>().unwrap());
    let lines = std::fs::read_to_string(&a[2]).unwrap();
    let mut b = burrmill::Engine::builder().budget(burrmill::Budget {
        memory_bytes: 4 << 30,
        threads,
        spill: None,
    });
    for t in &a[3..] {
        let (n, p) = t.split_once('=').unwrap();
        b = b.parquet(std::path::Path::new(p), n);
    }
    let e = b.open().unwrap();
    for l in lines.lines().filter(|l| !l.is_empty()) {
        let (label, sql) = l.split_once('|').unwrap();
        let mut ms = vec![];
        let mut last = vec![];
        for _ in 0..runs + 1 {
            let t = std::time::Instant::now();
            last = e.sql(sql).unwrap();
            ms.push(t.elapsed().as_secs_f64() * 1e3);
        }
        ms.remove(0);
        ms.sort_by(f64::total_cmp);
        let mut out = vec![];
        for b in &last {
            for r in burrmill::df::encode::rows(b).unwrap() {
                out.push(r.to_string());
            }
        }
        out.sort();
        let shown = if out.len() == 1 {
            out[0].clone()
        } else {
            format!("{} rows", out.len())
        };
        println!("{label}|{:.1}|{:.1}|{shown}", ms[0], ms[ms.len() / 2]);
    }
}
