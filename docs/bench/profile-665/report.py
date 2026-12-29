#!/usr/bin/env python3
"""Aggregate what run.py wrote into the tables of profile-2026-12-23.md.

    python3 -I report.py cpu OUTDIR
    python3 -I report.py dhat OUTDIR
    python3 -I report.py times OUTDIR
    python3 -I report.py --test

A CPU sample is named by the symbol that holds its instruction (inlined callees counted in it),
with the innermost inlined function listed beside it. An allocation site is the innermost stack
frame outside the allocator, the standard library, hashbrown and arrow-buffer.
"""
import bisect
import collections
import glob
import json
import os
import re
import subprocess
import sys

SUITES = ("tpch", "clickbench")


def clean(name):
    return re.sub(r"::h[0-9a-f]{16}\b", "", name)


def shorten(path):
    path = re.sub(r"^.*/registry/src/[^/]+/", "", path)
    return re.sub(r"^.*?/(crates|vendor)/", r"\1/", path)


# ---------------------------------------------------------------- CPU

def load_segments(path):
    text = subprocess.run(["readelf", "-lW", path], capture_output=True, text=True).stdout
    return [(int(f[1], 16), int(f[2], 16), int(f[4], 16))
            for f in (line.split() for line in text.splitlines()) if f and f[0] == "LOAD"]


def addr2line(path, addresses):
    """address -> (containing function, innermost inlined function, its file)."""
    out = subprocess.run(["addr2line", "-e", path, "-a", "-f", "-C", "-i"],
                         input="".join(f"{a:#x}\n" for a in addresses),
                         capture_output=True, text=True, check=True).stdout.splitlines()
    found, i = {}, 0
    while i < len(out):
        address = int(out[i], 16)
        i += 1
        chain = []
        while i + 1 < len(out) and not out[i].startswith("0x"):
            chain.append((clean(out[i]), shorten(out[i + 1])))
            i += 2
        found[address] = (chain[-1][0], chain[0][0], chain[0][1])
    return found


def libc_names(path, addresses):
    """gdb names libc's internal symbols (memset variants, syscall stubs); nm and addr2line do not."""
    addresses = sorted(addresses)
    commands = [x for a in addresses for x in ("-ex", f"info symbol {a:#x}")]
    out = subprocess.run(["gdb", "-batch", "-nx", *commands, path],
                         capture_output=True, text=True, check=True).stdout.splitlines()
    assert len(out) == len(addresses), (len(out), len(addresses))
    found = {}
    for address, line in zip(addresses, out):
        name = re.match(r"(\S+)(?: \+ \d+)? in section", line)
        name = f"libc {name.group(1)}" if name else f"libc +{address:#x}"
        found[address] = (name, name, "libc.so.6")
    return found


def resolve(samples_file, cache):
    maps, samples = [], []
    for line in open(samples_file):
        fields = line.split()
        if fields[0] == "M" and len(fields) >= 7:
            start, end = (int(x, 16) for x in fields[1].split("-"))
            maps.append((start, end, int(fields[3], 16), fields[6]))
        elif fields[0] == "S":
            samples.append((int(fields[1], 16), int(fields[2])))
        elif fields[0] == "DROPPED":
            sys.exit(f"{samples_file}: {line}")
    maps.sort()
    starts = [m[0] for m in maps]
    located = collections.Counter()
    for pc, weight in samples:
        i = bisect.bisect_right(starts, pc) - 1
        if i < 0 or pc >= maps[i][1] or not maps[i][3].startswith("/"):
            located[("?", pc)] += weight
            continue
        start, _, offset, path = maps[i]
        if path not in cache:
            cache[path] = (load_segments(path), {})
        file_offset = pc - start + offset
        address = next((v + file_offset - o for o, v, n in cache[path][0] if o <= file_offset < o + n),
                       file_offset)
        located[(path, address)] += weight
    return located


def cpu(out):
    cache, per_query = {}, {}
    for suite in SUITES:
        for f in glob.glob(f"{out}/{suite}-q*.samples"):
            q = int(re.search(r"-q(\d+)\.", f).group(1))
            per_query[suite, q] = resolve(f, cache)
    wanted = collections.defaultdict(set)
    for located in per_query.values():
        for path, address in located:
            wanted[path].add(address)
    for path, addresses in wanted.items():
        if path == "?":
            continue
        name = os.path.basename(path)
        if name == "libc.so.6":
            cache[path][1].update(libc_names(path, addresses))
        elif name == "burrmill" or name.startswith("burrmill-"):
            cache[path][1].update(addr2line(path, sorted(addresses)))
    for suite in (*SUITES, "both"):
        functions, leaves, queries = collections.Counter(), collections.defaultdict(
            collections.Counter), collections.defaultdict(collections.Counter)
        for (s, q), located in per_query.items():
            if suite not in (s, "both"):
                continue
            for (path, address), weight in located.items():
                here = os.path.basename(path)
                function, leaf, where = cache.get(path, (None, {}))[1].get(
                    address, (f"[{here}]", f"[{here}]", ""))
                functions[function] += weight
                leaves[function][f"{leaf} ({where})"] += weight
                queries[function][f"{'H' if s == 'tpch' else 'C'}{q}"] += weight
        total = sum(functions.values())
        print(f"\n== CPU, {suite}: {total} samples of 10 ms = {total / 100:.1f} CPU s")
        for rank, (function, n) in enumerate(functions.most_common(15), 1):
            print(f"{rank:2} {100 * n / total:5.2f}% {n:7} {function}")
            if rank <= 6:
                for leaf, m in leaves[function].most_common(3):
                    print(f"        inlined {100 * m / n:4.1f}%  {leaf}")
                print("        queries " + ", ".join(
                    f"{q} {100 * m / n:.0f}%" for q, m in queries[function].most_common(6)))


# ---------------------------------------------------------------- heap

WRAPPER_FILE = re.compile(r"^(/rustc/|library/|.*/library/(alloc|core|std)/)|dhat-|hashbrown-|"
                          r"arrow-buffer-|/alloc\.rs|raw_vec|stable/alloc")
WRAPPER_NAME = re.compile(r"^<?(dhat|alloc|core|std|hashbrown|arrow_buffer|allocator_api2)::|^__r|^\[root\]|"
                          r"^<(T|u8|str|\[[^\]]*\]) as |^<\[|ConvertVec")
FRAME = re.compile(r"^0x[0-9a-f]+: (.*?)(?: \(([^()]*(?:\([^()]*\))?[^()]*)\))?$")


def frame(text):
    m = FRAME.match(text)
    if not m:
        return text, ""
    return clean(m.group(1)), shorten(m.group(2) or "")


def site(frames):
    """Index of the first frame that is not a wrapper around the allocator."""
    for i, (name, where) in enumerate(frames):
        if not (WRAPPER_NAME.search(name) or WRAPPER_FILE.search(where)):
            return i
    return len(frames) - 1


def dhat(out):
    for suite in (*SUITES, "both"):
        files = [f for s in SUITES if suite in (s, "both")
                 for f in glob.glob(f"{out}/{s}-q*.dhat.json")]
        sums = {"bytes": collections.Counter(), "blocks": collections.Counter()}
        where_from = collections.defaultdict(collections.Counter)
        context = collections.defaultdict(collections.Counter)
        for f in files:
            s, q = re.search(r"(tpch|clickbench)-q(\d+)\.dhat", f).groups()
            data = json.load(open(f))
            table = [frame(x) for x in data["ftbl"]]
            for point in data["pps"]:
                stack = [table[i] for i in point["fs"]]
                i = site(stack)
                key = f"{stack[i][0]} ({stack[i][1]})"
                sums["bytes"][key] += point["tb"]
                sums["blocks"][key] += point["tbk"]
                where_from[key][f"{'H' if s == 'tpch' else 'C'}{q}"] += point["tb"]
                context[key][" <- ".join(n for n, _ in stack[i + 1:i + 4])] += point["tb"]
        totals = {k: sum(v.values()) for k, v in sums.items()}
        print(f"\n== heap, {suite}: {len(files)} queries, {totals['bytes']} bytes in "
              f"{totals['blocks']} blocks")
        for measure, counter in sums.items():
            print(f"-- by {measure}")
            for rank, (key, n) in enumerate(counter.most_common(8), 1):
                other = "blocks" if measure == "bytes" else "bytes"
                print(f"{rank:2} {100 * n / totals[measure]:5.2f}% {n:>15} {measure} "
                      f"({sums[other][key]} {other}) {key}")
                if rank <= 4:
                    total = sum(where_from[key].values())
                    print("        queries by bytes " + ", ".join(
                        f"{q} {100 * m / total:.0f}%" for q, m in where_from[key].most_common(6)))
                    for chain, m in context[key].most_common(2):
                        print(f"        called from {100 * m / total:.0f}%: {chain}")


# ---------------------------------------------------------------- times

def times(out):
    for suite in SUITES:
        for mode in ("time", "duckdb", "cpu", "dhat"):
            path = f"{out}/{suite}-{mode}.jsonl"
            if not os.path.exists(path):
                continue
            rows = [json.loads(line) for line in open(path)]
            bad = [r["q"] for r in rows if r["code"]]
            print(f"{suite:10} {mode:6} {len(rows)} queries, failed {bad}: wall "
                  f"{sum(r['wall'] for r in rows):.1f} s, user {sum(r['user'] for r in rows):.1f} s, "
                  f"sys {sum(r['sys'] for r in rows):.1f} s, load "
                  f"{min(r['load'] for r in rows):.1f}-{max(r['load'] for r in rows):.1f}")


def test():
    frames = [frame(x) for x in (
        "0x1: <dhat::Alloc as core::alloc::global::GlobalAlloc>::alloc (dhat-0.3.3/src/lib.rs:1:1)",
        "0x2: alloc::raw_vec::finish_grow (library/alloc/src/raw_vec.rs:2:2)",
        "0x3: arrow_buffer::buffer::mutable::MutableBuffer::with_capacity "
        "(/h/.cargo/registry/src/x-1/arrow-buffer-59.0.0/src/buffer/mutable.rs:3:3)",
        "0x4: arrow_select::take::take_bytes "
        "(/h/.cargo/registry/src/x-1/arrow-select-59.0.0/src/take.rs:4:4)")]
    assert site(frames) == 3, frames
    assert frames[3] == ("arrow_select::take::take_bytes", "arrow-select-59.0.0/src/take.rs:4:4")
    for name in ("<T as core::convert::Into<U>>::into", "<[u8]>::to_vec_in::<A>",
                 "<u8 as <[_]>::to_vec_in::ConvertVec>::to_vec"):
        assert WRAPPER_NAME.search(name), name
    assert not WRAPPER_NAME.search("<a::Substr as b::ScalarUDFImpl>::invoke_with_args")
    assert clean("a::b::h0123456789abcdef") == "a::b"
    print("ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--test"]:
        test()
    else:
        {"cpu": cpu, "dhat": dhat, "times": times}[sys.argv[1]](sys.argv[2])
