#!/usr/bin/env bash
# Build the C ABI, run one binding's example over a generated Parquet directory, and hold its
# output to expected.txt.
#
#   examples/run.sh ocaml|gleam|zig
set -euo pipefail

lang=${1:?usage: examples/run.sh ocaml|gleam|zig}
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
target=$(cargo metadata --format-version 1 --no-deps | sed -n 's/.*"target_directory":"\([^"]*\)".*/\1/p')
lib=$target/release
include=$root/crates/burrmill-c/include
work=$(mktemp -d)
trap 'rm -rf "${work:?}"' EXIT

cargo build --locked --release -p burrmill-c
cargo run --locked --release -p burrmill-c --example write_fixture -- "$work/data"

case $lang in
  ocaml)
    cp bindings/ocaml/burrmill{.mli,.ml,_stubs.c} examples/ocaml/main.ml "$work"
    (cd "$work" && ocamlopt -ccopt "-I$include" -o example \
      burrmill_stubs.c burrmill.mli burrmill.ml main.ml \
      -cclib "-L$lib" -cclib -lburrmill_c -cclib -lpthread)
    LD_LIBRARY_PATH=$lib "$work/example" "$work/data" > "$work/out"
    ;;
  zig)
    zig build-exe -femit-bin="$work/example" -lc -I "$include" -L "$lib" -lburrmill_c \
      --dep burrmill -Mroot=examples/zig/main.zig -I "$include" -Mburrmill=bindings/zig/burrmill.zig
    LD_LIBRARY_PATH=$lib "$work/example" "$work/data" > "$work/out"
    ;;
  gleam)
    cargo build --locked --release -p burrmill-nif
    ext=so
    [ "$(uname)" = Darwin ] && ext=dylib
    # load_nif looks for .so on every Unix.
    cp "$lib/libburrmill_nif.$ext" bindings/gleam/priv/libburrmill_nif.so
    (cd examples/gleam && BURRMILL_EXAMPLE_DIR="$work/data" gleam run --no-print-progress) > "$work/out"
    ;;
  *)
    echo "no binding $lang" >&2
    exit 2
    ;;
esac

diff -u examples/expected.txt "$work/out"
echo "$lang: ok"
