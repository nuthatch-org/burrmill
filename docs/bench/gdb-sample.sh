#!/bin/bash
# Build with cargo build --locked --profile cli -p burrmill-bench
# usage: sample.sh <query> <samples> <out-prefix>
# Runs burrmill alone in a loop of RUNS and samples all thread stacks with gdb.
cd "$(git rev-parse --show-toplevel)"
export TMPDIR=/tmp
Q=$1; N=$2; OUT=$3
DIR=${DIR:?SF10 parquet dir} ENGINE=burrmill QUERIES=$Q RUNS=40 ./target/cli/burrmill-bench tpch > $OUT.run 2>&1 &
sleep 8
PID=$(pgrep -x -u "$USER" burrmill-bench | head -1)
: > $OUT.raw
for i in $(seq $N); do
  gdb -p $PID -batch -ex "set print frame-arguments none" -ex "thread apply all bt 12" 2>/dev/null >> $OUT.raw
  sleep 0.2
done
kill $PID
