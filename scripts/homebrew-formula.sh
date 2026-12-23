#!/bin/sh
# Print the Homebrew formula for one release, for nuthatch-org/homebrew-tap's Formula/burrmill.rb.
# Usage: homebrew-formula.sh vX.Y.Z SHA256SUMS
# .github/workflows/release.yml attaches the output to the release as burrmill.rb.
set -eu
tag=${1:?usage: homebrew-formula.sh vX.Y.Z SHA256SUMS}
sums=${2:?usage: homebrew-formula.sh vX.Y.Z SHA256SUMS}
case "$tag" in v[0-9]*) ;; *) echo "homebrew-formula: '$tag' is not vX.Y.Z" >&2; exit 1 ;; esac
base=https://github.com/nuthatch-org/burrmill/releases/download/$tag

# The url and sha256 lines for one target. Fails unless SHA256SUMS has one well-formed entry.
asset() {
    name=burrmill-$tag-$1.tar.gz
    sum=$(awk -v f="$name" '$2 == f { print $1 }' "$sums")
    printf '%s' "$sum" | grep -Eqx '[0-9a-f]{64}' \
        || { echo "homebrew-formula: no sha256 for $name in $sums" >&2; return 1; }
    printf '      url "%s/%s"\n      sha256 "%s"' "$base" "$name" "$sum"
}

# Assigned first: a failure inside a here-document's $(...) would not stop the script.
mac_arm=$(asset aarch64-apple-darwin)
mac_intel=$(asset x86_64-apple-darwin)
linux_arm=$(asset aarch64-unknown-linux-musl)
linux_intel=$(asset x86_64-unknown-linux-musl)

cat <<FORMULA
# Written by burrmill's scripts/homebrew-formula.sh for $tag. Do not edit by hand.
class Burrmill < Formula
  desc "Strict, deterministic and receipted SQL over Parquet, CSV and JSON files"
  homepage "https://github.com/nuthatch-org/burrmill"
  version "${tag#v}"
  license any_of: ["MIT", "Apache-2.0"]

  on_macos do
    on_arm do
$mac_arm
    end
    on_intel do
$mac_intel
    end
  end

  on_linux do
    on_arm do
$linux_arm
    end
    on_intel do
$linux_intel
    end
  end

  def install
    bin.install "burrmill"
  end

  test do
    assert_match "burrmill #{version}, datafusion", shell_output("#{bin}/burrmill --version")
  end
end
FORMULA
