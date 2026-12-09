#!/usr/bin/env python3
"""Folds `gdb -batch -ex 'thread apply all bt N'` dumps into flamegraph.pl's folded format.

    python3 -I docs/bench/gdb-fold.py dump.raw > dump.folded

Parked threads (futex, epoll, condvar waits) are dropped; every other thread of every sample is one
stack, root first. Used where `perf` is not allowed (kernel.perf_event_paranoid=3) and `gdb` can
attach: see docs/bench/scan-profile-2026-12-08.md.
"""
import collections
import re
import sys

IDLE = re.compile(r"futex|park|epoll_wait|__poll|pthread_cond|syscall|clock_nanosleep|nanosleep|wait4")


def clean(f):
    f = re.sub(r"::h[0-9a-f]{16}$", "", f)
    for _ in range(3):
        f = re.sub(r"<[^<>]*>", "<>", f)
    return f.replace(";", ":")[:120]


def main(path):
    text = open(path, errors="replace").read()
    stacks = collections.Counter()
    for block in re.split(r"\nThread \d+ \(", text)[1:]:
        frames = []
        for line in block.split("\n"):
            m = re.match(r"#\d+\s+(?:0x[0-9a-f]+ in )?(.*?)(?: \(| at |$)", line)
            if line.startswith("#") and m:
                frames.append(clean(m.group(1)))
        if frames and not any(IDLE.search(f) for f in frames[:3]):
            stacks[";".join(reversed(frames))] += 1
    for s, n in stacks.most_common():
        print(s, n)


main(sys.argv[1])
