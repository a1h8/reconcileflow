"""Second judge (evidence/second_judge_all.py, unchanged) on the WAP5 links,
40 agent cells. second_judge_all.py reads external links as
<dir>/<run>.crosstrace.json; this wrapper only sets its method list to that
one entry and is given a dir where <run>.crosstrace.json are the WAP5 files
in the judge's format (to_judge_format.py). Output keys renamed to "wap5".

  python second_judge_wap5.py <procs> <links dir> <runs-list>... > out.json
PYTHONPATH=<code 80c814f>/src:<code 80c814f>/m0-harness:<wap5>/evidence
"""

import json
import sys
from functools import partial
from multiprocessing import Pool
from pathlib import Path

import second_judge_all as sja

sja.METHODS = ("crosstrace",)

if __name__ == "__main__":
    lines = [
        ln
        for f in sys.argv[3:]
        for ln in Path(f).read_text().splitlines()
        if ln.strip() and ln.split()[1] != "none"
    ]
    print(f"probe_recipe: {sja.pr.__file__}; cells: {len(lines)}", file=sys.stderr)
    with Pool(int(sys.argv[1])) as p:
        out = p.map(partial(sja.one, links=Path(sys.argv[2])), lines, chunksize=1)
    for c in out:
        c["methods"] = {"wap5": c["methods"]["crosstrace"]}
    json.dump(out, sys.stdout, indent=1)
