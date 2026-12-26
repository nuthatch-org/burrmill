//! Microbenchmark of the substring prefilter kernel. Run with:
//! `cargo test -p burrmill --release substring_prefilter_bench -- --nocapture --ignored`

use std::time::Instant;

use burrmill::contains_bytes;
use memchr::memmem::Finder;

fn median_ns(mut samples: Vec<u128>) -> u128 {
    samples.sort_unstable();
    samples[samples.len() / 2]
}

fn bench<F: Fn()>(warm: usize, n: usize, f: F) -> u128 {
    for _ in 0..warm {
        f();
    }
    let mut samples = Vec::with_capacity(n);
    for _ in 0..n {
        let t = Instant::now();
        f();
        samples.push(t.elapsed().as_nanos());
    }
    median_ns(samples)
}

#[test]
#[ignore]
fn substring_prefilter_bench() {
    let hay_long = "the quick brown fox jumps over the lazy dog and repeats "
        .repeat(40);
    let hay_long = hay_long.as_bytes();
    let needle = b"row";
    let hay_short = b"abcdef";
    let cases: &[(&[u8], &[u8], &str)] = &[
        (hay_short, needle, "short_frequent"),
        (hay_long, needle, "long_frequent"),
        (hay_long, b"qz9", "long_rare"),
    ];
    println!(
        "host={} arch={}",
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    println!("median_nanos,warm=3,iter=200,label,kernel");
    for (hay, needle, label) in cases {
        let finder = Finder::new(needle);
        let mem = bench(3, 200, || {
            std::hint::black_box(finder.find(hay).is_some());
        });
        let simd = bench(3, 200, || {
            std::hint::black_box(contains_bytes(hay, needle));
        });
        println!("{mem},{label},memmem");
        println!("{simd},{label},burrmill_prefilter");
    }
}