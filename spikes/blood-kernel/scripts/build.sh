#!/usr/bin/env bash
# Builds the Blood kernel, the Rust twin and converter, and the burrmill CLI of this commit.
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
repo=$(cd "$here/../.." && pwd)
: "${BLOOD:=$HOME/.blood/bin/blood}"
: "${SPIKE_TARGET:=${CARGO_TARGET_DIR:-$HOME/.cache/bkspike-target}/bkspike}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-8}"
mkdir -p "$here/build"
(cd "$here/blood" && "$BLOOD" check && "$BLOOD" build bkernel.main --release -o "$here/build/burrmill-blood")
(cd "$here/rust" && CARGO_TARGET_DIR="$SPIKE_TARGET" cargo build --release --locked)
cp "$SPIKE_TARGET/release/bkc-convert" "$SPIKE_TARGET/release/rust-kernel" "$here/build/"
if [ "${SKIP_BURRMILL:-0}" != 1 ]; then
    (cd "$repo" && CARGO_TARGET_DIR="$SPIKE_TARGET/burrmill" cargo build --release --locked -p burrmill-cli --bin burrmill)
    cp "$SPIKE_TARGET/burrmill/release/burrmill" "$here/build/"
fi
