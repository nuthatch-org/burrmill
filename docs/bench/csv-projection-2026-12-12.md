# Large CSV, only the columns a statement names (2026-12-12)

Follow-up to `csv-large-2026-12-11.md` (#596). `burrmill q` now tells the CSV reader which columns
the statement names; a cell of any other column is still scanned for its row's length and quotes
but is not typed or built. Raw runs, the script and the CPU runs are in `csv-projection-2026-12-12/`.

## What is and is not skipped

- The columns the statement names are read and typed exactly as before (the file's decimal mark
  is still voted on by every column's cells, and a header found from the columns read).
- An unread column is a `Null`-typed column in the table. A statement that reads one is refused
  (`column X was not read`), so a statement the file was not opened for never gets nulls. A
  statement that cannot say its columns (`SELECT *`, `DESCRIBE`, `COLUMNS(..)`, `#1`, a comment)
  reads the file whole, with every column typed and every cell checked.
- A cell of an unread column that does not fit its type is therefore not refused; a ragged row or
  an unclosed quote still is.
- Not reached: `--no-header`, a file under 4 MiB, and a file whose header is not found from the
  columns read; those are read whole.

## Setup

Machine: 32-thread ThinkPad (i9-13980HX, 62 GiB) with other jobs running: **load1 was 12 to 17
at 1 GB and 12 to 19 at 5 GB**, so every wall time is noisy. DuckDB is the release 2.0.1 CLI.
`main` is d0038cc (release build); the branch is this PR's head. Files as in
`csv-large-2026-12-11.md` (`lineitem` first 8,000,000 and 40,000,000 rows, 1,051,131,932 and
5,268,913,566 bytes), same Q1 `count(*)`, Q2 group by `l_returnflag, l_linestatus`, Q3
`l_shipdate` range. Best of 5, one run of main, branch and DuckDB in turn, repeated
(`run.sh`); `--memory` 12 GB and 40 GB.

Answers: `main` and the branch print byte-identical output on all three statements at 1 GB
(`cmp`); DuckDB's counts and groups are the same (its sums are DOUBLE).

## Results, wall seconds, best of 5

| | main | branch | DuckDB 2.0.1 | load1 |
|---|---:|---:|---:|---|
| 1 GB Q1 | 1.702 | 1.104 | 0.682 | 16.3 to 17.2 |
| 1 GB Q2 | 1.600 | 1.323 | 0.552 | 14.2 to 16.3 |
| 1 GB Q3 | 1.587 | 1.188 | 0.529 | 13.8 to 14.3 |
| 5 GB Q1 | 7.856 | 6.593 | 1.844 | 12.1 to 14.7 |
| 5 GB Q2 | 8.936 | 10.469 | 2.745 | 14.4 to 18.0 |
| 5 GB Q3 | 8.599 | 10.260 | 2.151 | 14.7 to 18.6 |

At 1 GB the branch is faster in every run of every statement (15 of 15). At 5 GB Q2 and Q3 the
branch's best is slower than main's, as in the 2026-12-11 note: the branch runs straight after main
in each trio, and a process that starts after one that held 10 GB seems to pay for it. Wall time
there follows the order and the load. Q2 at 5 GB with the order alternated (`cpu-5g-q2.txt`,
load1 16.5 to 18.7, user + sys CPU seconds):

| run | first | second |
|---|---|---|
| 1 | branch 7.2 s wall, 46.7 CPU | main 10.3 s, 62.6 |
| 2 | main 13.4 s, 64.9 | branch 11.5 s, 58.3 |
| 3 | branch 11.2 s, 69.5 | main 18.2 s, 115.8 |
| 4 | main 18.7 s, 99.2 | branch 9.8 s, 48.2 |

The branch took less CPU than main in all four pairs. Five best-of-5 wall times at this load do not
settle the 5 GB Q2 and Q3 wall times either way (UNVERIFIED beyond the CPU pairs above).

## Where it stands

DuckDB is still ahead in every row above: `count(*)` costs Burrmill the line scan of the file, the
decimal-mark vote of the numeric columns and the hash of the file's bytes. No claim of being
faster is made.
