#!/bin/sh
# The report's minimal reproducers, each on burrmill and then on DuckDB.
# repro.sh BURRMILL DUCKDB [DIR [RUNNER]]
# DIR keeps the data (a new temporary directory unless given). N1 needs a spill directory, which the
# CLI does not have, so it runs only when RUNNER, the sweep_runner example, is given.
set -u
B=$(realpath "$1")
D=$(realpath "$2")
R=${4:+$(realpath "$4")}
dir=${3:-$(mktemp -d)}
mkdir -p "$dir" && cd "$dir" || exit 1
echo "data in $dir"

gen() { "$D" -no-agent -bail -c "$1" >/dev/null || exit 1; }
# t: four rows over two files.
gen "COPY (SELECT * FROM (VALUES (1,'a',1),(2,'a',2)) x(k,g,v)) TO 's1.parquet';
     COPY (SELECT * FROM (VALUES (3,'b',3),(NULL,NULL,4)) x(k,g,v)) TO 's2.parquet'"
gen "COPY (SELECT * FROM (VALUES (1,5),(2,6),(NULL,7)) x(k,v)) TO 'm.parquet'"
# Two files of about 7 MB, past the 4 MiB under which a statement runs on one partition.
for i in 1 2; do
    gen "COPY (SELECT (range%5)::VARCHAR g, range v, sha256(range::VARCHAR) pad
         FROM range($i*100000, $i*100000+100000)) TO 'b$i.parquet'"
done
gen "COPY (SELECT CASE WHEN range < 10 THEN range END k FROM range(10000)) TO 'n.parquet'"
gen "COPY (SELECT (range%7)::VARCHAR g, range id FROM range(50000)) TO 'h50.parquet';
     COPY (SELECT (range%7)::VARCHAR g, range id FROM range(100000)) TO 'h100.parquet'"

# run TITLE FILES 'SQL' [burrmill flags]
run() {
    title=$1 files=$2 sql=$3
    shift 3
    printf '\n## %s\n%s   [t = %s] %s\n-- burrmill\n' "$title" "$sql" "$files" "$*"
    "$B" q "$sql" "t=$files" "$@" 2>&1 | grep -v -e '^note:' -e '^thread ' -e '^$' | head -8
    echo '-- duckdb'
    "$D" -no-agent -csv -c "CREATE VIEW t AS SELECT * FROM read_parquet('$files'); $sql" | head -8
}

if [ -n "$R" ]; then
    gen "COPY (SELECT (range*7919)%400000 v, sha256(range::VARCHAR) pad FROM range(400000))
         TO 'st.parquet';
         COPY (SELECT ((range*7919)%200000)*2 v, sha256(range::VARCHAR) pad FROM range(200000))
         TO 'su.parquet'"
    mkdir -p spill
    for sql in "SELECT v FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.v = t.v)" \
        "SELECT v FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.v = t.v)" \
        "SELECT v FROM t EXCEPT SELECT v FROM u"; do
        sql="$sql ORDER BY v NULLS FIRST LIMIT 3"
        printf '\n## N1 a spilling sort-merge join under LIMIT loses rows\n%s\n-- burrmill\n' "$sql"
        printf 'default\t2\t16777216\tspill\t\t%s\n' "$sql" | "$R" t=st.parquet u=su.parquet
        echo '-- duckdb'
        "$D" -no-agent -csv -noheader -c "CREATE VIEW t AS SELECT * FROM 'st.parquet';
            CREATE VIEW u AS SELECT * FROM 'su.parquet'; $sql"
    done
fi

run "N2 correlated NOT IN returns no rows" m.parquet \
    "SELECT k, v FROM t WHERE k NOT IN (SELECT c.k FROM t AS c WHERE c.k = t.k AND c.v > t.v) ORDER BY k"
run "N3 DISTINCT ON with a repeated sort key panics" 's*.parquet' \
    "SELECT DISTINCT ON (g) g, v FROM t ORDER BY g, g, v"
run "N4 EXCEPT ALL fails at 8 threads" 'b*.parquet' \
    "SELECT count(*) FROM (SELECT g FROM t EXCEPT ALL SELECT g FROM t WHERE g = '1') AS s" --threads 8
run "N5 sum over avg is refused" 's*.parquet' \
    "SELECT sum(x) FROM (SELECT avg(v) AS x FROM t) AS s"
run "N6 a scalar subquery beside an unaliased aggregate" 's*.parquet' \
    "SELECT (SELECT count(*) FROM t), count(*) FROM t"
run "N7 a second USING join on the same key" 's*.parquet' \
    "SELECT k FROM t AS a JOIN t AS b USING (k) JOIN t AS c USING (k)"
run "N8 a frame that ends before it starts" 's*.parquet' \
    "SELECT sum(v) OVER (ORDER BY k ROWS BETWEEN 0 PRECEDING AND 1 PRECEDING) AS s FROM t"
run "N9 NOT IN correlated on a second column" m.parquet \
    "SELECT k FROM t WHERE k NOT IN (SELECT c.k FROM t AS c WHERE c.v = t.v AND c.v < 6) ORDER BY k"

run "K1 (#689) deterministic ORDER BY an unselected column" 's*.parquet' \
    "SELECT g FROM t ORDER BY v LIMIT 2" --deterministic
run "K2 (#685) a shared scan reads rows twice" 'b*.parquet' \
    "SELECT count(*) FROM (SELECT v FROM t WHERE g = '1' UNION ALL SELECT v FROM t WHERE g = '1') AS s" \
    --threads 8
run "K3 (#652) a RANGE frame over a large NULL peer group" n.parquet \
    "SELECT sum(w) FROM (SELECT count(*) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS w FROM t) AS s"

# S1: time, not answers. One thread.
printf '\n## S1 IN over a key with 7 values takes quadratic time\n'
for n in 50 100; do
    sql="SELECT count(*) FROM t WHERE g IN (SELECT g FROM t)"
    start=$(date +%s.%N)
    "$B" q "$sql" "t=h$n.parquet" --threads 1 | tail -1
    mid=$(date +%s.%N)
    "$D" -no-agent -csv -noheader -c "SET threads=1; CREATE VIEW t AS SELECT * FROM 'h$n.parquet'; $sql"
    stop=$(date +%s.%N)
    awk "BEGIN { printf \"${n},000 rows: burrmill %.2f s, duckdb %.2f s\\n\", $mid - $start, $stop - $mid }"
done
