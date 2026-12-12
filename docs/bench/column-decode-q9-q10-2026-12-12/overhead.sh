#!/bin/bash
# Alternates the main and branch binaries, Q6 and Q9, best of 5 each, 4 rounds, order flipped each round.
export DIR=$HOME/burrmill-orchestra/data/tpch/sf10 THREADS=8 BUDGET=2147483648 RUNS=5 QUERIES=6,9 ENGINE=burrmill
cd "$(dirname "$0")"
for round in 1 2 3 4; do
  if [ $((round % 2)) = 1 ]; then order="main branch"; else order="branch main"; fi
  for which in $order; do
    echo "round $round $which load_before=$(cut -d' ' -f1-3 /proc/loadavg)"
    ./bench-$which tpch 2>&1 | grep -E '^\| (6|9) \|' | awk -F'|' -v w=$which -v r=$round '{print "round " r, w, "Q" $2, "burrmill_ms=" $5}'
  done
done
echo "load_after=$(cut -d' ' -f1-3 /proc/loadavg)"
