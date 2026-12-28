#!/usr/bin/env python3
"""Lint the LLM wiki: broken [[links]], orphan pages, missing frontmatter, and pages missing from index.md.

Usage: python3 wiki/tools/lint.py [--missing N]
"""
import re
import sys
from collections import Counter
from pathlib import Path

WIKI = Path(__file__).resolve().parent.parent
SKIP = {"CLAUDE.md"}
LINK = re.compile(r"\[\[([^\]|#]+)(?:[#|][^\]]*)?\]\]")
REQUIRED = ("title:", "type:", "tags:", "updated:")


def main() -> int:
    top_n = int(sys.argv[sys.argv.index("--missing") + 1]) if "--missing" in sys.argv else 25
    pages = {p.stem: p for p in WIKI.rglob("*.md") if p.name not in SKIP and "tools" not in p.parts}
    dupes = [s for s, c in Counter(p.stem for p in WIKI.rglob("*.md")).items() if c > 1]

    inbound: Counter = Counter()
    broken: Counter = Counter()
    bad_fm = []
    for stem, path in pages.items():
        text = path.read_text(encoding="utf-8")
        if stem not in ("index", "log"):
            fm = text.split("---", 2)[1] if text.startswith("---") else ""
            missing = [k for k in REQUIRED if k not in fm]
            if missing:
                bad_fm.append((stem, missing))
        for target in set(LINK.findall(text)):
            target = target.strip()
            if target in pages:
                if target != stem:
                    inbound[target] += 1
            else:
                broken[target] += 1

    index_text = pages["index"].read_text(encoding="utf-8") if "index" in pages else ""
    indexed = set(LINK.findall(index_text))
    not_indexed = sorted(s for s in pages if s not in indexed and s not in ("index", "log"))
    orphans = sorted(s for s in pages if inbound[s] == 0 and s not in ("index", "log"))

    print(f"pages: {len(pages)}  links-to-missing: {sum(broken.values())} ({len(broken)} distinct)")
    if dupes:
        print(f"\nDUPLICATE filenames (must be unique): {dupes}")
    if bad_fm:
        print("\nFrontmatter problems:")
        for stem, missing in bad_fm:
            print(f"  {stem}: missing {missing}")
    print(f"\nNot in index.md ({len(not_indexed)}): {', '.join(not_indexed) or '-'}")
    print(f"\nOrphans, no inbound links ({len(orphans)}): {', '.join(orphans) or '-'}")
    print(f"\nMost-linked missing pages (next research targets), top {top_n}:")
    for target, n in broken.most_common(top_n):
        print(f"  {n:3d}  [[{target}]]")
    return 1 if dupes or bad_fm else 0


if __name__ == "__main__":
    sys.exit(main())
