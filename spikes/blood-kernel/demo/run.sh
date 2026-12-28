#!/usr/bin/env bash
# What the clip runs. Versions and the two Q6 answers are live; the parity run and the
# benchmark take minutes, so their recorded receipts are printed and labelled as recorded.
cd "$(dirname "$0")/.." || exit 1
D=${DUCKDB:-$HOME/orchestra/cargo-target/burrmill/duckdb-2.0.1/duckdb}
data=${TPCH:-$HOME/burrmill-orchestra/data/tpch}/sf1/lineitem
bkc=${BK_DATA:-$HOME/.cache/bkspike-data}/sf1/q6.bkc
say() { printf '\n\033[1;36m$ %s\033[0m\n' "$1"; }
clear
say "versions"
$HOME/.blood/bin/blood --version
"$D" -no-agent --version
rustc --version
echo "burrmill $(git rev-parse --short origin/main)"
sleep 3
clear
say "harness/differential.py    # recorded run, receipts/parity.json"
python3 demo/table.py parity
sleep 6
clear
say "duckdb: Q6 over SF1 Parquet"
"$D" -no-agent -csv -c "set threads=1; select sum(l_extendedprice*l_discount) revenue from '$data/*.parquet' where l_shipdate >= date '1994-01-01' and l_shipdate < date '1995-01-01' and l_discount between 0.05 and 0.07 and l_quantity < 24"
say "burrmill-blood q6 sf1.bkc    # scaled integer, 4 decimal places"
build/burrmill-blood q6 "$bkc"
sleep 4
clear
say "harness/bench.py --sf 10    # recorded run, receipts/bench-sf10.json"
python3 demo/table.py bench 10
sleep 10
