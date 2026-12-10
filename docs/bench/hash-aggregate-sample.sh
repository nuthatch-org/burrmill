#!/bin/bash
# usage: Q N OUT BIN
Q=$1; N=$2; OUT=$3; BIN=${4:-/tmp/hashagg-base-bench}
export TMPDIR=/tmp
DIR=/tmp/hashagg-data/dir ENGINE=burrmill QUERIES=$Q RUNS=80 $BIN tpch > $OUT.run 2>&1 &
PID=$!
sleep 6
: > $OUT.raw
for i in $(seq $N); do
  gdb -p $PID -batch -ex "set print frame-arguments none" -ex "thread apply all bt 14" 2>/dev/null >> $OUT.raw
  sleep 0.1
done
kill $PID
