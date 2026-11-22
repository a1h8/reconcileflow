"""Summarize second_judge_all.py's output and check it against earlier outputs.

Path checks: the recipe row must equal second_judge.py's output cell by cell
(held, checked, disagreements, truth agreement, dropped ports); every
method's judge counts must equal those of the judged files given
(compare_methods.py output, or judge_from_files.py output with :<method>
after its name); the first judge's verdicts on the held links must sum to
its own right/wrong counts.

usage: second_judge_summary.py <second-judge-all.json> <second-judge.json> \
           <judged.json>[:<method>]... > summary.txt
"""

import json
import sys
from collections import Counter
from pathlib import Path

out = json.loads(Path(sys.argv[1]).read_text())
errors = []

ref = {r["run"]: r for r in json.loads(Path(sys.argv[2]).read_text())}
if set(ref) != {c["run"] for c in out}:
    errors.append(f"cell set differs from {Path(sys.argv[2]).name}")
for c in out:
    r, m = ref.get(c["run"]), c["methods"]["recipe"]
    if r is None:
        continue
    pairs = [
        ("held", r["held_second_half"], m["held_second_half"]),
        ("checked", r["checked"], m["checked"]),
        ("disagreements", r["disagreements"], m["disagree"]),
        ("right", r["main_right"], m["judge"]["right"]),
        ("wrong", r["main_wrong"], m["judge"]["wrong"]),
        ("truth", r["truth_agreement"], c["truth_agreement"]),
        ("in_dropped", r["inbound_ports_dropped"], c["inbound_ports_dropped"]),
        ("up_dropped", r["upstream_ports_dropped"], c["upstream_ports_dropped"]),
    ]
    for k, a, b in pairs:
        if a != b:
            errors.append(f"{c['run']} recipe {k}: second judge {a} vs now {b}")

judged = {}
for arg in sys.argv[3:]:
    f, _, key = arg.partition(":")
    for row in json.loads(Path(f).read_text()):
        for name, v in row["methods"].items() if "methods" in row else [(key, row)]:
            judged.setdefault((row["run"], name), []).append(v)
for c in out:
    for name, m in c["methods"].items():
        for v in judged.get((c["run"], name), []) if name != "recipe" else []:
            for k in ("judged", "right", "wrong", "refused", "unjudgeable"):
                if v[k] != m["judge"][k]:
                    errors.append(f"{c['run']} {name} {k}: recorded {v[k]} vs now {m['judge'][k]}")
        if name != "recipe" and not judged.get((c["run"], name)):
            errors.append(f"{c['run']} {name}: no recorded row")
        f = m["first_on_held"]
        if f.get("right", 0) != m["judge"]["right"] or f.get("wrong", 0) != m["judge"]["wrong"]:
            errors.append(
                f"{c['run']} {name}: first-judge verdicts on links do not sum to its counts"
            )

print(f"cells: {len(out)}; path-check errors: {len(errors)}")
for e in errors[:50]:
    print("  ", e)
cols = [
    "held",
    "checked",
    "agree",
    "disagree",
    "D/right",
    "A/wrong",
    "D/unj",
    "D/notj",
    "1st wrong",
    "1st wrong unchecked",
]
print("method".ljust(16), *(x.rjust(10) for x in cols))
for name in ("recipe", "recipe_no_size", "crosstrace", "greedy_nesting", "fcfs"):
    t, x = Counter(), Counter()
    for c in out:
        m = c["methods"][name]
        t["held"] += m["held_second_half"]
        t["checked"] += m["checked"]
        t["agree"] += m["agree"]
        t["disagree"] += m["disagree"]
        x.update(m["cross"])
        t["1st wrong"] += m["judge"]["wrong"]
    row = [
        t["held"],
        t["checked"],
        t["agree"],
        t["disagree"],
        x["disagree/right"],
        x["agree/wrong"],
        x["disagree/unjudgeable"],
        x["disagree/not_judged"],
        t["1st wrong"],
        x["unchecked/wrong"],
    ]
    print(name.ljust(16), *(str(v).rjust(10) for v in row))
    print("   cross:", dict(sorted(x.items())))
