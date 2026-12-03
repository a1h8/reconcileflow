"""Tables of WAP5 (spec 8.27.11): right / wrong / refused (% of judged) per
concurrency, wrong in all, cells with a wrong link, compute time.

  python3 aggregate.py <judged.json | judged dir> <links dir> <cells list> [label]

<judged.json>: judge_from_files.py output (whole cells), or a dir of
slice_judge.py outputs <run>.wap5.json (slices). Requests given several calls
(carried as status SKIP, README adaptation 2) are counted wrong, not refused.
Unjudgeable (a call without truth) are reported apart, as in 8.27.3.
"""

import json
import re
import sys
from collections import defaultdict
from pathlib import Path

src, links, cells = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
label = sys.argv[4] if len(sys.argv) > 4 else ""
names = [Path(ln.split()[0]).name for ln in cells.read_text().splitlines() if ln.strip()]
if src.is_dir():
    rows = {
        n: json.loads((src / f"{n}.wap5.json").read_text())
        for n in names
        if (src / f"{n}.wap5.json").exists()
    }
else:
    rows = {r["run"]: r for r in json.loads(src.read_text()) if r["run"] in names}

per_c = defaultdict(lambda: defaultdict(float))
cells_out = []
for n in names:
    c = int(re.search(r"-c(\d+)-", n).group(1))
    st = (links / f"{n}.wap5.status").read_text() if (links / f"{n}.wap5.status").exists() else ""
    rc = re.search(r"exit (\d+)", st)
    rc = int(rc.group(1)) if rc else None
    tm = (links / f"{n}.wap5.time").read_text().split() if (links / f"{n}.wap5.time").exists() else []
    wall = float(tm[tm.index("s") - 1]) if "s" in tm else None
    user = float(tm[tm.index("user") - 1]) if "user" in tm else None
    row = {"run": n, "c": c, "exit": rc, "wall_s": wall, "user_s": user}
    r = rows.get(n)
    if r and "judged" in r and not r.get("missing"):
        multi = r["refused_by_status"].get("SKIP", 0)
        row |= {
            "judged": r["judged"],
            "right": r["right"],
            "wrong": r["wrong"] + multi,
            "wrong_single": r["wrong"],
            "wrong_multi": multi,
            "refused": r["refused"] - multi,
            "unjudgeable": r["unjudgeable"],
        }
        a = per_c[c]
        for k in ("judged", "right", "wrong", "refused", "unjudgeable", "wrong_multi"):
            a[k] += row[k]
        a["cells"] += 1
        a["cells_with_wrong"] += row["wrong"] > 0
        a["user_s"] += user or 0
    else:
        per_c[c]["not_done"] += 1
    cells_out.append(row)

print(f"## WAP5 {label}\n")
print("| c | right / wrong / refused (%) | wrong | of which several calls | unjudgeable | cells with a wrong | cells | not done | CPU (s, user) |")
print("|---|---|---|---|---|---|---|---|---|")
tot = defaultdict(float)
for c in sorted(per_c):
    a = per_c[c]
    j = a["judged"]
    pct = f"{100*a['right']/j:.2f} / {100*a['wrong']/j:.2f} / {100*a['refused']/j:.2f}" if j else "-"
    print(f"| c{c} | {pct} | {int(a['wrong'])} | {int(a['wrong_multi'])} | {int(a['unjudgeable'])} | "
          f"{int(a['cells_with_wrong'])} | {int(a['cells'])} | {int(a['not_done'])} | {a['user_s']:.0f} |")
    for k, v in a.items():
        tot[k] += v
print(f"\nTotal: judged {int(tot['judged'])}, right {int(tot['right'])}, wrong {int(tot['wrong'])}, "
      f"refused {int(tot['refused'])}, cells with a wrong {int(tot['cells_with_wrong'])}/{int(tot['cells'])}, "
      f"not done {int(tot['not_done'])}, CPU {tot['user_s']:.0f} s")
Path(str(src).rstrip("/") + ".cells.json").write_text(json.dumps(cells_out, indent=1))
