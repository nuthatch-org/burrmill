# Large CSV `count(*)`: where the time goes after #608 (2026-12-13)

Follow-up to `csv-projection-2026-12-12.md`. Raw runs are in `csv-count-split-2026-12-13/runs-split.txt`;
`timers.patch` is the throwaway instrumentation (wall timers printed to stderr) on main at 81d6ad5,
not part of any build.

## Setup

Same files as before (`lineitem` first 8,000,000 and 40,000,000 rows, 1,051,131,932 and 5,268,913,566
bytes), release build, `--memory` 12 GB and 40 GB, files in the page cache (the first run of each
file below is the cold read and is shown, not used). Machine: 32-thread i9-13980HX with other jobs
running: **load1 was 10.6 to 12.8 during these runs**. The CPU has SHA-NI. Measured, one process each.

## The split, `count(*)` at 1 GB (typical of runs 2 and 3, seconds)

| step | time | notes |
|---|---:|---|
| read the file (4 range reads) | 0.085 | cold: 0.63 |
| UTF-8 check and dialect sniff | 0.07 | serial |
| first chunk (4 MiB) | 0.02 | serial, inside the parse below |
| line scan plus decimal-mark vote, all chunks | 0.55 to 0.59 | 31 threads; `count(*)` reads no column, so there is no second pass |
| SHA-256 of the bytes, on its own thread beside the parse | 0.60 to 0.63 | one thread, SHA-NI, about 1.7 GB/s |
| parse and hash joined | 0.63 to 0.65 | wall 0.73 to 0.75 |

The line scan and the hash run side by side and end together (parse 0.63 to 0.65 including the
UTF-8 check, hash 0.60 to 0.63). The line scan and the decimal-mark vote are one pass over the
cells (`count` in `csv.rs`); they are not separately timed, and the vote's cost is inside the 0.55
to 0.59.

At 5 GB, `count(*)`: read 0.51 to 0.53 (cold 3.2), UTF-8 check 0.35, parse 3.23 with the scan
itself 2.86, hash 3.26. Wall 3.91 (runs 2, 3).

## Group by and range at 1 GB

Q2 (group by `l_returnflag, l_linestatus`, 3 runs): scan 0.57 to 0.59, hash 0.60 to 0.64, then the
second pass takes the parse to 1.05 to 1.06; wall 1.20 to 1.24. Q3 (shipdate range, 3 runs): scan
0.59 to 0.61, hash 0.60 to 0.62, parse 1.095; wall 1.22 to 1.25. So for these the hash is hidden
behind the second pass and the cost is the building of the read columns, not the hash.

## DuckDB 2.0.1, same session

`count(*)` at 1 GB: 0.796 (cold), 0.469, 0.509. `sha256sum` of the file: 0.769.

## What this says

For `count(*)` the SHA-256 of the file's bytes is the floor: 0.60 to 0.63 s at 1 GB and 3.26 s at
5 GB, against a whole wall of 0.73 to 0.75 and 3.9. SHA-256 is a serial chain over the blocks, and
the receipt string (`csv:<sha256>:<bytes>`) must keep naming the same digest, so the hash cannot be
split across threads or sampled. It already runs on its own thread beside the parse. Cutting the
line scan or the decimal-mark vote (by memchr-style splitting or by voting on a sample) would lower
the parse from about 0.64 s to something less but leave the hash, so the wall would drop by at most
the 0.1 s of read plus the gap between hash and parse: about 0.03 s at 1 GB, and at 5 GB the parse
(3.23) and the hash (3.26) are level. No change to the reader is proposed: it could not move
`count(*)` by more than a few per cent, and a vote from a sample risks a changed column type.
DuckDB, which writes no receipt, is ahead by the hash alone. No claim of being faster is made.

Not measured: the same split with the receipt hash dropped, which would show what the scan would
cost alone (UNVERIFIED; the scan timers above say 0.55 to 0.59 s at 1 GB and 2.86 s at 5 GB).
