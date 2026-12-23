#!/bin/sh
# Test install.sh and homebrew-formula.sh offline: a fake release, with `curl` and `uname`
# replaced on PATH.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "${tmp:?}"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

rel=$tmp/release
fake=$tmp/fake
mkdir -p "$rel" "$fake"
targets="x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-apple-darwin x86_64-apple-darwin"
if command -v sha256sum > /dev/null 2>&1; then sum="sha256sum"; else sum="shasum -a 256"; fi
for t in $targets; do
    name=burrmill-v1.2.3-$t
    mkdir "$tmp/$name"
    printf '#!/bin/sh\necho %s\n' "$t" > "$tmp/$name/burrmill"
    tar -czf "$rel/$name.tar.gz" -C "$tmp" "$name"
done
(cd "$rel" && $sum burrmill-*.tar.gz > SHA256SUMS)
cp "$rel/SHA256SUMS" "$tmp/SHA256SUMS.good"

cat > "$fake/curl" <<'CURL'
#!/bin/sh
out= url= effective=
while [ $# -gt 0 ]; do
    case $1 in
        -o) out=$2; shift ;;
        -w) effective=1; shift ;;
        -*) ;;
        *) url=$1 ;;
    esac
    shift
done
if [ -n "$effective" ]; then
    printf '%s' "https://github.com/nuthatch-org/burrmill/releases/tag/v1.2.3"
    exit 0
fi
case $url in
    https://github.com/nuthatch-org/burrmill/releases/download/v1.2.3/*) cp "$FAKE_RELEASE/${url##*/}" "$out" ;;
    *) exit 22 ;;
esac
CURL
cat > "$fake/uname" <<'UNAME'
#!/bin/sh
case $1 in -s) echo "$FAKE_OS" ;; -m) echo "$FAKE_ARCH" ;; esac
UNAME
chmod 755 "$fake/curl" "$fake/uname"

# run OS ARCH VERSION: install into $tmp/bin, stderr into $tmp/err.
run() {
    FAKE_OS=$1 FAKE_ARCH=$2 BURRMILL_VERSION=$3 FAKE_RELEASE=$rel BURRMILL_INSTALL_DIR=$tmp/bin \
        PATH="$fake:$PATH" sh "$root/install.sh" 2> "$tmp/err"
}

# Every platform gets its own archive; no version means the latest, and the v is optional.
for platform in "Linux x86_64 x86_64-unknown-linux-musl" "Linux aarch64 aarch64-unknown-linux-musl" \
    "Linux arm64 aarch64-unknown-linux-musl" "Darwin arm64 aarch64-apple-darwin" \
    "Darwin x86_64 x86_64-apple-darwin"; do
    # shellcheck disable=SC2086
    set -- $platform
    for version in "" v1.2.3 1.2.3; do
        rm -rf "${tmp:?}/bin"
        run "$1" "$2" "$version" || fail "$1 $2 '$version': $(cat "$tmp/err")"
        [ "$("$tmp/bin/burrmill")" = "$3" ] || fail "$1 $2 '$version' installed the wrong archive"
    done
done

# refused NAME MESSAGE OS ARCH VERSION: it fails, says why, and leaves the installed binary alone.
refused() {
    mkdir -p "$tmp/bin"
    echo old > "$tmp/bin/burrmill"
    if run "$3" "$4" "$5"; then fail "$1 was not refused"; fi
    grep -q "$2" "$tmp/err" || fail "$1: $(cat "$tmp/err")"
    [ "$(cat "$tmp/bin/burrmill")" = old ] || fail "$1 replaced the installed binary"
}
refused "unsupported platform" "no prebuilt burrmill" Linux riscv64 ""
refused "bad version" "bad version" Linux x86_64 'v1.2.3/../x'
refused "missing release" "no such release asset" Linux x86_64 v9.9.9
sed 's/^[0-9a-f]*/0000/' "$tmp/SHA256SUMS.good" > "$rel/SHA256SUMS"
refused "wrong checksum" "checksum mismatch" Linux x86_64 ""
: > "$rel/SHA256SUMS"
refused "unlisted archive" "is not in SHA256SUMS" Linux x86_64 ""

# The formula: each platform's url is followed by that archive's own checksum.
formula=$root/scripts/homebrew-formula.sh
sh "$formula" v1.2.3 "$tmp/SHA256SUMS.good" > "$tmp/burrmill.rb" || fail "formula was not written"
grep -q '^  version "1.2.3"$' "$tmp/burrmill.rb" || fail "formula version"
for t in $targets; do
    name=burrmill-v1.2.3-$t.tar.gz
    want=$(awk -v f="$name" '$2 == f { print $1 }' "$tmp/SHA256SUMS.good")
    got=$(awk -v f="/v1.2.3/$name\"" 'index($0, f) { getline; print $2 }' "$tmp/burrmill.rb")
    [ "$got" = "\"$want\"" ] || fail "formula checksum for $t: $got"
    grep -v "$t" "$tmp/SHA256SUMS.good" > "$tmp/partial"
    if sh "$formula" v1.2.3 "$tmp/partial" > "$tmp/out" 2> /dev/null; then fail "formula without $t"; fi
    [ ! -s "$tmp/out" ] || fail "half a formula was printed without $t"
done
if sh "$formula" 1.2.3 "$tmp/SHA256SUMS.good" > /dev/null 2>&1; then fail "formula took a tag without v"; fi
if command -v ruby > /dev/null 2>&1; then
    ruby -c "$tmp/burrmill.rb" > /dev/null || fail "formula is not valid Ruby"
fi
echo "dist-test: ok"
