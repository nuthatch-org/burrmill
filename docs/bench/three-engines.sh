#!/usr/bin/env bash
# The probes behind three-engines.md (#394): one statement, three CLIs, what each does.
#
#   BURRMILL=... DUCKDB=... DFCLI=... docs/bench/three-engines.sh > docs/bench/three-engines.txt
#
# Every file a probe reads or writes is made here, in a temporary directory. CSV_ROWS sets the
# size of the timed CSV (0 skips it).
set -u
: "${BURRMILL:?path to burrmill}" "${DUCKDB:?path to the DuckDB CLI}" "${DFCLI:?path to datafusion-cli}"
BURRMILL=$(realpath "$BURRMILL") DUCKDB=$(realpath "$DUCKDB") DFCLI=$(realpath "$DFCLI")
rows=${CSV_ROWS:-22000000}
work=$(mktemp -d)
trap 'rm -rf "${work:?}"' EXIT
cd "$work" || exit 1

duck() { "$DUCKDB" -no-agent -csv "$@" 2>&1; }
df() { "$DFCLI" -q --format csv "$@" 2>&1; }
# Output and exit status, long lines cut so an error stays readable.
show() {
  local name=$1 out rc
  shift
  out=$("$@" 2>&1); rc=$?
  out=${out//"$work"/\$work}
  printf -- '--- %s (exit %s)\n%s\n' "$name" "$rc" "$(printf '%s\n' "$out" | head -6 | cut -c1-240)"
}
section() { printf '\n=== %s\n' "$1"; }

printf 'date: %s\nburrmill: %s\nduckdb: %s\ndatafusion-cli: %s\n' "$(date -u +%Y-%m-%d)" \
  "$("$BURRMILL" --version)" "$("$DUCKDB" -no-agent --version)" "$("$DFCLI" --version)"
printf 'host: %s CPUs, load %s\n' "$(nproc)" "$(cut -d' ' -f1-3 /proc/loadavg)"

# burrmill's q needs a file named; `one` is it for statements that read none.
duck -c "COPY (SELECT 1 AS one) TO 'one.parquet'" >/dev/null

# probe NAME SQL [burrmill flags]: the same statement to all three.
probe() {
  local title=$1 sql=$2
  shift 2
  section "$title"
  printf 'sql: %s\n' "${sql//"$work"/\$work}"
  show "burrmill${*:+ $*}" "$BURRMILL" q "$sql" one.parquet "$@"
  show duckdb duck -c "$sql"
  show datafusion-cli df -c "$sql"
}

probe overflow-multiply 'SELECT 10000000000 * 10000000000 AS x'
probe overflow-sum 'SELECT SUM(x) AS s FROM (VALUES (9223372036854775807), (1)) t(x)'
probe decimal-divide 'SELECT CAST(1 AS DECIMAL(18,2)) / CAST(3 AS DECIMAL(18,2)) AS q' --strict
probe hugeint-max "SELECT CAST('170141183460469231731687303715884105727' AS HUGEINT) AS x"

printf 'who,amount\nann,10\n' > outside.csv
probe read-a-file "SELECT * FROM '$work/outside.csv'"
section read-a-file-locked-down
show "duckdb, enable_external_access=false" duck -c "SET enable_external_access=false" \
  -c "SELECT * FROM '$work/outside.csv'"

section write-a-file
sql="COPY (SELECT 1 AS x) TO '$work/written.csv'"
printf 'sql: %s\n' "${sql//"$work"/\$work}"
for engine in burrmill duckdb datafusion-cli; do
  rm -f written.csv
  case $engine in
    burrmill) show $engine "$BURRMILL" q "$sql" one.parquet ;;
    duckdb) show $engine duck -c "$sql" ;;
    *) show $engine df -c "$sql STORED AS CSV" ;;
  esac
  if [ -f written.csv ]; then echo 'written.csv: exists'; else echo 'written.csv: not there'; fi
done

probe create-table 'CREATE TABLE made (x INT)'

# 2,000,000 doubles of very different magnitudes, as one file and as sixteen in another order.
section determinism
mkdir one many
gen="SELECT i, (hash(i) % 1000003)::DOUBLE * pow(10, (hash(i + 1) % 25)::INT - 12) AS x FROM range(2000000) t(i)"
duck -c "COPY ($gen) TO 'one/p.parquet'" >/dev/null
for p in $(seq 0 15); do
  duck -c "COPY (SELECT * FROM ($gen) WHERE i % 16 = $p ORDER BY hash(i)) TO 'many/p$p.parquet'" >/dev/null
done
sql='SELECT SUM(x) AS s, AVG(x) AS a FROM t'
printf 'sql: %s\nlayouts: one file, sixteen files; threads 1 2 4 8 16; 3 runs each, 30 runs\n' "$sql"
run() { # engine layout threads
  case $1 in
    burrmill) "$BURRMILL" q "$sql" "t=$work/$2/*.parquet" --threads "$3" ;;
    burrmill-deterministic) "$BURRMILL" q "$sql" "t=$work/$2/*.parquet" --threads "$3" --deterministic ;;
    duckdb) duck -c "SET threads=$3" -c "${sql/FROM t/FROM read_parquet(\'$2/*.parquet\') t}" ;;
    datafusion-cli) DATAFUSION_EXECUTION_TARGET_PARTITIONS=$3 df -c "${sql/FROM t/FROM \'$work/$2/\' t}" ;;
  esac
}
for engine in burrmill burrmill-deterministic duckdb datafusion-cli; do
  : > answers
  failed=0
  for layout in one many; do
    for threads in 1 2 4 8 16; do
      for _ in 1 2 3; do
        out=$(run $engine $layout $threads 2>&1) || failed=$((failed + 1))
        printf '%s\n' "$out" | tail -1 >> answers
      done
    done
  done
  printf -- '--- %s: %s distinct answers, %s failed runs\n' $engine "$(sort -u answers | wc -l)" $failed
  sort answers | uniq -c | sort -rn | head -4
done

section receipt
cp one/p.parquet r.parquet
show "burrmill q --receipt" "$BURRMILL" q 'SELECT COUNT(*) AS n FROM r' r.parquet --receipt r.json
show "burrmill verify" "$BURRMILL" verify r.json r.parquet
cp many/p0.parquet r.parquet
show "burrmill verify, the file changed" "$BURRMILL" verify r.json r.parquet
for bin in "$DUCKDB" "$DFCLI"; do
  help=$("$bin" --help 2>&1; "$bin" -help 2>&1)
  printf -- '--- %s: lines of --help naming "receipt" or "verify": %s\n' "$(basename "$bin")" \
    "$(printf '%s\n' "$help" | grep -c -i -E 'receipt|verify')"
  printf '%s\n' "$help" | grep -i -E 'receipt|verify' | head -5
done

if [ "$rows" -gt 0 ]; then
  section csv-read
  duck -c "COPY (SELECT i AS id, ((i * 7919) % 10000000 / 100.0)::DECIMAL(7,2) AS amount,
      DATE '2024-01-01' + (i % 365)::INT AS day, 'w' || (i % 1000) AS who, i % 1000000 AS qty,
      i % 3 = 0 AS ok FROM range($rows) t(i)) TO 'big.csv' (HEADER)" >/dev/null
  sql='SELECT COUNT(*) AS n, SUM(qty) AS q, MAX(who) AS w FROM big'
  printf 'sql: %s\nbytes: %s; 8 threads; one warm-up, then 3 timed runs, wall milliseconds\n' "$sql" "$(stat -c %s big.csv)"
  timed() {
    case $1 in
      burrmill) "$BURRMILL" q "$sql" big.csv --threads 8 ;;
      duckdb) duck -c 'SET threads=8' -c "${sql/FROM big/FROM \'big.csv\'}" ;;
      datafusion-cli) DATAFUSION_EXECUTION_TARGET_PARTITIONS=8 df -c "${sql/FROM big/FROM \'$work\/big.csv\'}" ;;
    esac
  }
  for engine in burrmill duckdb datafusion-cli; do
    answer=$(timed $engine 2>&1 | tail -1)
    ms=
    for _ in 1 2 3; do
      a=$(date +%s%N); timed $engine >/dev/null 2>&1 || echo 'run failed'; b=$(date +%s%N)
      ms="$ms $(((b - a) / 1000000))"
    done
    printf -- '--- %s: answer %s; ms%s\n' $engine "$answer" "$ms"
  done
  printf 'load after: %s\n' "$(cut -d' ' -f1-3 /proc/loadavg)"
fi
