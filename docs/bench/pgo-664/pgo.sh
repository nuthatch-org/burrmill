#!/bin/bash
# A PGO build of the burrmill CLI (#664): instrumented build, training run, rebuild with the profile.
#   WORK=/tmp/pgo-664 SF1=/path/to/sf1 docs/bench/pgo-664/pgo.sh [extra cargo args]
# TARGET (x86_64-unknown-linux-musl) picks the target. Needs `rustup component add llvm-tools-preview`,
# and musl-gcc for a musl target. Training: the TPC-H 22 and the #661 gated queries (measure.py).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
export WORK=${WORK:-/tmp/pgo-664}
target=${TARGET:-x86_64-unknown-linux-musl}
export "CC_$(printf '%s' "$target" | tr '-' '_')=${CC_FOR_TARGET:-musl-gcc}"
mkdir -p "$WORK"
rm -rf "$WORK/prof"

build() { # $1: target directory, $2: RUSTFLAGS
    CARGO_TARGET_DIR=$1 RUSTFLAGS=$2 cargo build --locked --profile cli -p burrmill-cli \
        --target "$target" "${@:3}"
}

build "$WORK/gen" "-Cprofile-generate=$WORK/prof" "$@"
LLVM_PROFILE_FILE=$WORK/prof/%m-%p.profraw python3 "$here/train.py" "$WORK/gen/$target/cli/burrmill"
"$(rustc --print sysroot)/lib/rustlib/$(rustc -vV | sed -n 's/^host: //p')/bin/llvm-profdata" \
    merge -o "$WORK/burrmill.profdata" "$WORK"/prof/*.profraw
build "$WORK/use" "-Cprofile-use=$WORK/burrmill.profdata" "$@"
echo "$WORK/use/$target/cli/burrmill"
