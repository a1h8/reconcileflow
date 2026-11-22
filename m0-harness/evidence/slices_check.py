"""Check of slice_judge.py on one cell: (a) slice_judge --full equals
probe_recipe.judge for the five non-TraceWeaver methods (the re-statement is
faithful); (b) the whole-cell outcomes restricted to the slice's requests are
compared with the slice's own outcomes (differences reported: expected only
where context outside the slice matters); (c) the same requests are judged
for every method. With --same-as <lives.json> (lives exported under the
start-window rule), also reports whether the judged requests are those.

  slices_check.py <run-dir> <crosstrace links of the whole cell> <crosstrace links of the slice>
      --input start-window|full-window [--same-as <lives.json>]
Prints one JSON report; exit 1 if (a) or (c) fails.
Run from m0-harness with PYTHONPATH=../src:.:evidence.
"""

import json
import sys
from collections import Counter
from pathlib import Path

import probe_compare as pc
import probe_recipe as pr
import slice_judge as sj

run_dir, ct_full, ct_slice = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
rule = sys.argv[sys.argv.index("--input") + 1]
same_as = Path(sys.argv[sys.argv.index("--same-as") + 1]) if "--same-as" in sys.argv else None
cell = run_dir / "n1"
KEYS = ("judged", "right", "wrong", "refused", "unjudgeable")
methods = {
    "recipe_lattice": dict(sizes="lattice", locate=True),
    "recipe_no_size": dict(sizes="none", locate=True),
    "fcfs": dict(linker=pc.fcfs),
    "greedy_nesting": dict(linker=pc.greedy_nesting),
    "file:crosstrace": dict(linker=pc.from_file(ct_full, "crosstrace")),
}
report, ok, judged_sets = {}, True, {}
ctx = {True: sj.prepare(cell, True), False: sj.prepare(cell, False)}
for m, kw in methods.items():
    ref = pr.judge(cell, "declared", **kw)
    c = ctx[m.startswith("recipe")]
    links = {True: ct_full, False: ct_slice} if m.startswith("file:") else {True: None, False: None}
    S, C, J = sj.select(c, True, rule)
    lk, st, _ = sj.run(c, S, C, m, links[True])
    whole = sj.outcomes(c, J, lk, st)
    mine = sj.summary(whole)
    same = all(mine[k] == ref[k] for k in KEYS)
    ok &= same
    S2, C2, J2 = sj.select(c, False, rule)
    lk2, st2, _ = sj.run(c, S2, C2, m, links[False])
    part = sj.outcomes(c, J2, lk2, st2)
    judged_sets[m] = sorted(part)
    restricted = {i: whole[i] for i in part}
    diff = Counter(f"{restricted[i]} -> {part[i]}" for i in part if restricted[i] != part[i])
    report[m] = {
        "judge": {k: ref[k] for k in KEYS},
        "restated": {k: mine[k] for k in KEYS},
        "equal": same,
        "whole_cell_on_slice": sj.summary(restricted),
        "slice": sj.summary(part),
        "differences": dict(diff),
    }
sets = {tuple(v) for v in judged_sets.values()}
report["same_judged_requests"] = len(sets) == 1
report["judged_in_slice"] = len(next(iter(sets)))
report["facts"] = sj.slice_facts(ctx[False], *sj.select(ctx[False], False, rule), rule)
if same_as is not None:
    report["judged_is_start_window_slice"] = judged_sets["fcfs"] == sorted(
        json.loads(same_as.read_text())["request_index"]
    )
ok &= len(sets) == 1
report["pass"] = bool(ok)
print(json.dumps(report, indent=1))
sys.exit(0 if ok else 1)
