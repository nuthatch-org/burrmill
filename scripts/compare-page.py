#!/usr/bin/env python3
"""The comparison table (#394): README.md holds it, demo/compare.html carries the same one.

    compare-page.py --write   # rewrite the table in demo/compare.html from README.md
    compare-page.py --check   # fail if it differs, or a cell does not link to docs/bench
    compare-page.py --test
"""

import html
import re
import sys
from pathlib import Path

BEGIN, END = "<!-- compare:begin -->", "<!-- compare:end -->"
BLOB = "https://github.com/nuthatch-org/burrmill/blob/main/"
CELL = re.compile(r"\[([^\]]+)\]\((docs/bench/[\w.-]+\.md)(?:#([\w-]+))?\)")


class Bad(Exception):
    pass


def between(text, name):
    if text.count(BEGIN) != 1 or text.count(END) != 1:
        raise Bad(f"{name}: wants one {BEGIN} and one {END}")
    return text.split(BEGIN)[1].split(END)[0].strip("\n")


def slug(heading):
    """GitHub's anchor for a heading."""
    return re.sub(r"[^\w\- ]", "", heading.strip().lower()).replace(" ", "-")


def rows(root):
    """The table's rows: the header, then (label, cells); a group row has no cells."""
    lines = between((root / "README.md").read_text(), "README.md").splitlines()
    split = [[c.strip() for c in line.strip().strip("|").split("|")] for line in lines]
    if len(split) < 3:
        raise Bad("README.md: no table between the markers")
    header, body = split[0], []
    for row in split[2:]:
        label, cells = row[0], row[1:]
        if len(row) != len(header):
            raise Bad(f"README.md: {label}: {len(row)} cells under {len(header)} headings")
        if label.startswith("**") and not any(cells):
            body.append((label.strip("*"), []))
            continue
        links = []
        for cell in cells:
            m = CELL.fullmatch(cell)
            if not m:
                raise Bad(f"README.md: {label}: not one link into docs/bench: {cell!r}")
            text, path, anchor = m.groups()
            target = root / path
            if not target.is_file():
                raise Bad(f"README.md: {label}: no file {path}")
            if anchor and anchor not in {
                slug(h) for h in re.findall(r"^#+ (.+)$", target.read_text(), re.M)
            }:
                raise Bad(f"README.md: {label}: no heading #{anchor} in {path}")
            links.append((text, path + ("#" + anchor if anchor else "")))
        body.append((label, links))
    return header, body


def inline(text):
    return re.sub(r"`([^`]*)`", r"<code>\1</code>", html.escape(text, quote=False))


def render(header, body):
    out = ["<table>", "<tr>" + "".join(f"<th>{inline(h)}</th>" for h in header) + "</tr>"]
    for label, cells in body:
        if not cells:
            out.append(f'<tr><th colspan="{len(header)}">{inline(label)}</th></tr>')
            continue
        tds = "".join(f'<td><a href="{BLOB}{link}">{inline(t)}</a></td>' for t, link in cells)
        out.append(f"<tr><td>{inline(label)}</td>{tds}</tr>")
    out.append("</table>")
    return "\n".join(out)


def run(root, mode):
    page = root / "demo/compare.html"
    text = page.read_text()
    have = between(text, "demo/compare.html")
    want = render(*rows(root))
    if mode == "--write":
        page.write_text(text.replace(f"{BEGIN}{text.split(BEGIN)[1].split(END)[0]}{END}",
                                     f"{BEGIN}\n{want}\n{END}"))
    elif have != want:
        raise Bad("demo/compare.html differs from README.md: scripts/compare-page.py --write")


def test():
    import tempfile

    def tree(cell="[1](docs/bench/a.md#two-words)"):
        root = Path(tempfile.mkdtemp(dir=tmp))
        (root / "docs/bench").mkdir(parents=True)
        (root / "demo").mkdir()
        (root / "docs/bench/a.md").write_text("## Two words\n")
        (root / "README.md").write_text(
            f"{BEGIN}\n| | x |\n|---|---|\n| **g** | |\n| `a<b` | {cell} |\n{END}\n"
        )
        (root / "demo/compare.html").write_text(f"<p>\n{BEGIN}\n{END}\n</p>\n")
        return root

    def fails(root, mode="--check"):
        try:
            run(root, mode)
        except Bad:
            return True
        return False

    with tempfile.TemporaryDirectory() as tmp:
        root = tree()
        assert fails(root), "an unwritten page"
        run(root, "--write")
        assert not fails(root), "a written page"
        assert "<code>a&lt;b</code>" in (root / "demo/compare.html").read_text()
        (root / "README.md").write_text((root / "README.md").read_text().replace("[1]", "[2]"))
        assert fails(root), "a figure changed in the README alone"
        for cell, what in [
            ("1", "a cell with no link"),
            ("[1](docs/sql.md)", "a link outside docs/bench"),
            ("[1](docs/bench/b.md)", "a missing file"),
            ("[1](docs/bench/a.md#other)", "a missing heading"),
        ]:
            assert fails(tree(cell), "--write"), what
    print("compare-page: test ok")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) == 2 else ""
    if mode == "--test":
        test()
    elif mode in ("--write", "--check"):
        try:
            run(Path(__file__).resolve().parent.parent, mode)
        except Bad as e:
            sys.exit(f"compare-page: {e}")
    else:
        sys.exit(__doc__)
