#!/bin/bash
# usage: run.sh FILE MEM RUNS OUT   -- interleaved main, branch, duckdb per query, wall secs
F=$1; MEM=$2; RUNS=$3; OUT=$4
MAIN=/home/grokbot/csvproj-main-target/release/burrmill
BR=/home/grokbot/orchestra/cargo-target/burrmill/release/burrmill
D=/home/grokbot/burrmill-orchestra/bin/duckdb-2.0.1/duckdb
Q1="SELECT count(*) FROM li"
Q2="SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), sum(l_extendedprice*(1-l_discount)), count(*) FROM li GROUP BY 1,2 ORDER BY 1,2"
Q3="SELECT count(*), sum(l_extendedprice) FROM li WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'"
: > $OUT
t() { local s=$(date +%s%N); "$@" > /tmp/csvproj-out.$$ 2>&1 || echo "FAILED $*" >> $OUT; local e=$(date +%s%N); local ms=$(( (e - s) / 1000000 )); printf "%d.%03d\n" $((ms/1000)) $((ms%1000)); }
for q in 1 2 3; do
  eval SQL=\$Q$q
  for r in $(seq $RUNS); do
    a=$(t $MAIN q "$SQL" li=$F --memory $MEM --format csv); la=$(cut -d' ' -f1 /proc/loadavg)
    b=$(t $BR q "$SQL" li=$F --memory $MEM --format csv); lb=$(cut -d' ' -f1 /proc/loadavg)
    c=$(t $D -no-agent -csv -c "CREATE VIEW li AS SELECT * FROM read_csv('$F'); $SQL"); lc=$(cut -d' ' -f1 /proc/loadavg)
    echo "Q$q run$r main=$a branch=$b duckdb=$c load1=$la,$lb,$lc" >> $OUT
  done
done
