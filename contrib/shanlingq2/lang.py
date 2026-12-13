#!/usr/bin/env python3
"""The card app's own language tables, lang/<code>.tsv: each q2-langs pack's lines whose key is
their English and is a string in src/q2card.rs, so the app's pages keep their translations when
Q2 Pod's own packs drop texts it no longer shows. Usage: lang.py Q2_LANGS_DIR"""
import pathlib
import sys

here = pathlib.Path(__file__).parent
source = (here / "../../src/q2card.rs").read_text()
out = here / "lang"
out.mkdir(exist_ok=True)
for pack in sorted(pathlib.Path(sys.argv[1], "lang").glob("*.tsv")):
    lines = [l for l in pack.read_text().splitlines()
             if (f := l.split("\t")) and len(f) >= 3 and f[0] == f[1] and f'"{f[0]}"' in source and f[2]]
    (out / pack.name).write_text("".join(l + "\n" for l in lines))
