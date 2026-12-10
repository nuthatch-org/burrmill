#!/usr/bin/env python3
"""folded stacks (frame;frame;... N, root first) -> flamegraph SVG. usage: fold2svg.py in.folded out.svg title"""
import sys, html, zlib
src, out, title = sys.argv[1:4]
root = {}
tot = 0
for l in open(src):
    l = l.rstrip('\n')
    if not l: continue
    s, n = l.rsplit(' ', 1); n = int(n); tot += n
    node = root
    for f in s.split(';'):
        node = node.setdefault(f, [0, {}]) if False else node
    # build tree
    cur = root
    for f in s.split(';'):
        e = cur.setdefault(f, [0, {}])
        e[0] += n
        cur = e[1]
W, H, FH = 1200, 16, 15
rects = []
def depth(t): return 1 + max((depth(v[1]) for v in t.values()), default=0) if t else 0
D = depth(root)
def walk(t, x, d):
    for f, (n, ch) in sorted(t.items()):
        w = n / tot * W
        if w >= 0.4:
            rects.append((x, d, w, f, n))
            walk(ch, x, d + 1)
        x += w
walk(root, 0, 0)
h = (D + 3) * H
svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{h}" font-family="monospace" font-size="10">',
       f'<rect width="{W}" height="{h}" fill="#fff"/><text x="4" y="14" font-size="13">{html.escape(title)} ({tot} samples)</text>']
for x, d, w, f, n in rects:
    y = h - (d + 1) * H - 4
    c = 'rgb(%d,%d,%d)' % (205 + zlib.crc32(f.encode()) % 50, 80 + zlib.crc32(f[::-1].encode()) % 120, 40)
    pct = 100 * n / tot
    svg.append(f'<g><title>{html.escape(f)} ({n}, {pct:.1f}%)</title><rect x="{x:.1f}" y="{y}" width="{w:.1f}" height="{FH}" fill="{c}" stroke="#fff" stroke-width="0.5"/>')
    if w > 40:
        k = int(w / 6)
        svg.append(f'<text x="{x+2:.1f}" y="{y+11}">{html.escape(f[:k])}</text>')
    svg.append('</g>')
svg.append('</svg>')
open(out, 'w').write('\n'.join(svg))
