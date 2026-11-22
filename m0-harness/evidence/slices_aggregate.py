"""Slices: per slice and per concurrency, every method (same judge).
Reads <judged-dir>/<run>.<method>.json (slice_judge.py judge) and, for the
external methods, <links-dir>/<run>.<method>.time (and .status for
TraceWeaver); writes the rows to <results.json> and prints the table
(markdown): right / wrong / refused % of judged, (slices).

  slices_aggregate.py <judged-dir> <links-dir> <results.json> <list>... > table.md"""

import json
import sys
from collections import defaultdict
from pathlib import Path

JUDGED, LINKS, RESULTS = (Path(a) for a in sys.argv[1:4])
METHODS = [
    "recipe_lattice",
    "recipe_no_size",
    "crosstrace",
    "greedy_nesting",
    "fcfs",
    "traceweaver",
]


def seconds(run, method, judged):
    if method in ("crosstrace", "traceweaver"):
        t = LINKS / f"{run}.{method}.time"
        if t.exists():
            for line in t.read_text().splitlines():
                if line.endswith(" kB") and " s " in line:
                    w = line.split()
                    return {"wall_s": float(w[0]), "user_s": float(w[2]), "max_kB": int(w[4])}
        return None
    return {"cpu_s": judged.get("method_cpu_seconds")}


rows = []
for lst in sys.argv[4:]:
    for line in Path(lst).read_text().splitlines():
        if not line.strip():
            continue
        run, agent, c, load = line.split()[:4]
        run = Path(run).name
        for m in METHODS:
            f = JUDGED / f"{run}.{m}.json"
            row = {"run": run, "agent": agent, "c": int(c), "load": int(load), "method": m}
            if m == "traceweaver":
                st = LINKS / f"{run}.traceweaver.status"
                row["tw_status"] = st.read_text().split() if st.exists() else ["not finished"]
                row["pending_driver_control"] = True
            if f.exists() and f.stat().st_size:
                j = json.loads(f.read_text())
                row |= {
                    k: j[k]
                    for k in (
                        "judged",
                        "right",
                        "wrong",
                        "refused",
                        "unjudgeable",
                        "refused_by_status",
                    )
                }
                row["given"] = j["right"] + j["wrong"] + j["unjudgeable"]
            row["time"] = seconds(
                run, m, json.loads(f.read_text()) if f.exists() and f.stat().st_size else {}
            )
            rows.append(row)
with open(RESULTS, "w") as f:
    json.dump(rows, f, indent=1)

agg = defaultdict(lambda: defaultdict(int))
for r in rows:
    if "judged" not in r:
        continue
    a = agg[r["method"], r["c"]]
    for k in ("judged", "right", "wrong", "refused"):
        a[k] += r[k]
    a["slices"] += 1
    a["slices_with_wrong"] += r["wrong"] > 0
cs = sorted({r["c"] for r in rows})
print("| method | " + " | ".join(f"c{c}" for c in cs) + " | wrong total | slices with a wrong |")
print("|---" * (len(cs) + 3) + "|")
for m in METHODS:
    cells, wrong, ww, n = [], 0, 0, 0
    for c in cs:
        a = agg.get((m, c))
        if not a:
            cells.append("-")
            continue
        j = a["judged"]
        p_right, p_wrong, p_refused = (100 * a[k] / j for k in ("right", "wrong", "refused"))
        cells.append(f"{p_right:.2f} / {p_wrong:.2f} / {p_refused:.2f} ({a['slices']})")
        wrong += a["wrong"]
        ww += a["slices_with_wrong"]
        n += a["slices"]
    print(f"| {m} | " + " | ".join(cells) + f" | {wrong} | {ww} / {n} |")
