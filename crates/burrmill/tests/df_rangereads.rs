//! A large CSV is read from its file as byte ranges on several threads, and reads as the same
//! bytes (the count of ranged reads is the process's, so the file holds one test): one receipt and one answer at any thread count, over CRLF line ends, quoted line ends
//! (also `\r\n` inside quotes) and a last line empty or cut short.

use std::path::Path;

use burrmill::{Budget, Engine};
use sha2::{Digest, Sha256};

fn budget(threads: usize) -> Budget {
    Budget {
        memory_bytes: 2 << 30,
        threads,
        spill: None,
    }
}

/// Over 20 MiB, so it is read in ranges, with a quoted line end in every 53rd row, which puts
/// some across each range's start; `end` is what follows the last row.
fn csv(eol: &str, end: &str) -> (String, u64, u64) {
    let mut s = format!("id,n,who{eol}");
    let (mut row, mut quoted, mut sum) = (0u64, 0u64, 0u64);
    while s.len() < 20 << 20 {
        row += 1;
        let who = if row % 53 == 0 {
            quoted += 1;
            format!("\"two{eol}lines {row}\"")
        } else {
            format!("w{}", row % 7)
        };
        sum += row % 1000;
        s.push_str(&format!("{row},{},{who}", row % 1000));
        s.push_str(if s.len() >= 20 << 20 { end } else { eol });
    }
    (s, quoted, sum)
}

fn rows_sum_quoted(dir: &Path, text: &str, threads: usize) -> (String, Vec<String>) {
    let p = dir.join("big.csv");
    std::fs::write(&p, text).unwrap();
    let e = Engine::builder()
        .csv(&p, "data")
        .budget(budget(threads))
        .open()
        .unwrap();
    e.set_deterministic(true);
    let (got, r) = e
        .sql_receipt(
            "SELECT COUNT(*), SUM(n), SUM(CASE WHEN who LIKE 'two%' THEN 1 ELSE 0 END) FROM data",
        )
        .unwrap();
    let shown = arrow::util::pretty::pretty_format_batches(&got)
        .unwrap()
        .to_string();
    (shown, r.inputs)
}

#[test]
fn a_large_csv_read_in_ranges_is_the_file_read_whole() {
    let t = tempfile::tempdir().unwrap();
    for (eol, end) in [
        ("\n", "\n"),
        ("\r\n", "\r\n"),
        ("\n", ""),
        ("\r\n", "\r\n\r\n"),
        ("\n", "\n\n"),
    ] {
        let (text, quoted, sum) = csv(eol, end);
        let want_receipt = format!("csv:{}:{}", hex(&Sha256::digest(&text)), text.len());
        let before = burrmill::df::text_range_reads();
        let (one, one_inputs) = rows_sum_quoted(t.path(), &text, 1);
        assert_eq!(
            burrmill::df::text_range_reads(),
            before,
            "one thread reads the file whole"
        );
        let (eight, eight_inputs) = rows_sum_quoted(t.path(), &text, 8);
        assert_eq!(
            burrmill::df::text_range_reads(),
            before + 1,
            "eight threads read a large file in ranges"
        );
        assert_eq!(one, eight, "{eol:?} {end:?}");
        assert_eq!(one_inputs, vec![want_receipt.clone()]);
        assert_eq!(eight_inputs, vec![want_receipt]);
        let id_rows = text
            .split(eol)
            .filter(|l| {
                l.split(',')
                    .next()
                    .is_some_and(|f| f.parse::<u64>().is_ok())
            })
            .count();
        assert!(one.contains(&format!("{id_rows} ")), "{one}");
        assert!(one.contains(&format!(" {sum} ")), "{one}");
        assert!(one.contains(&format!(" {quoted} ")), "{one}");
    }
    // A small file is read whole at any thread count.
    let before = burrmill::df::text_range_reads();
    let (shown, _) = rows_sum_quoted(t.path(), "id,n,who\n1,2,a\n3,4,b\n", 8);
    assert!(shown.contains("| 2 "), "{shown}");
    assert_eq!(burrmill::df::text_range_reads(), before);
}

fn hex(d: &[u8]) -> String {
    d.iter().map(|b| format!("{b:02x}")).collect()
}
