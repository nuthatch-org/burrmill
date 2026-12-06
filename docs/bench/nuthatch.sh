#!/usr/bin/env bash
# The #517 benchmark in one command: Nuthatch's query shapes, Burrmill against the pinned DuckDB
# 2.0.1 CLI, cold and warm. Fetches the CLI's release archive, refuses it unless its sha256 is the
# one below, checks `duckdb --version`, builds the bench, generates the fixture and runs. Raw output
# lands in docs/bench/nuthatch-517/. See crates/burrmill-bench/src/nuthatch.rs for what cold and
# warm mean and for the knobs (THREADS, ROUNDS, LOAD_MAX, ...).
#
#   docs/bench/nuthatch.sh                  # the pinned CLI, downloaded to target/duckdb-2.0.1/
#   DUCKDB=/path/to/duckdb docs/bench/nuthatch.sh   # your CLI: it must still report v2.0.1
#   NO_DUCKDB_CLI=1 docs/bench/nuthatch.sh  # the bundled library instead (reports its own version)
set -euo pipefail
cd "$(dirname "$0")/../.."

VERSION=v2.0.1
# duckdb-cli-linux-amd64.tar.gz of https://github.com/duckdb/duckdb/releases/tag/v2.0.1, the digest
# GitHub lists for the asset.
ARCHIVE_SHA256=b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca
ARCHIVE=duckdb-cli-linux-amd64.tar.gz
URL=https://github.com/duckdb/duckdb/releases/download/$VERSION/$ARCHIVE

if [ -z "${NO_DUCKDB_CLI:-}" ] && [ -z "${DUCKDB:-}" ]; then
  dir=target/duckdb-2.0.1
  mkdir -p "$dir"
  if [ ! -x "$dir/duckdb" ]; then
    [ -f "$dir/$ARCHIVE" ] || curl -fsSL -o "$dir/$ARCHIVE" "$URL"
    got=$(sha256sum "$dir/$ARCHIVE" | cut -d' ' -f1)
    if [ "$got" != "$ARCHIVE_SHA256" ]; then
      echo "refusing $dir/$ARCHIVE: sha256 $got, expected $ARCHIVE_SHA256" >&2
      rm -f "$dir/$ARCHIVE"
      exit 1
    fi
    tar -xzf "$dir/$ARCHIVE" -C "$dir" duckdb
  fi
  export DUCKDB="$PWD/$dir/duckdb"
  export DUCKDB_ARCHIVE_SHA256=$ARCHIVE_SHA256
fi
if [ -n "${DUCKDB:-}" ]; then
  echo "duckdb --version: $("$DUCKDB" -no-agent --version)"
fi
# The run itself refuses a CLI that does not report $VERSION.
cargo build --locked --release -p burrmill-bench
exec target/release/burrmill-bench nuthatch
