"""Control, step 2 (spec 8.27.11): for each service with one callee of
their Node.js data, rebuild the spans their executor gave WAP5 (as
tw_driver_compare.py does), export them as lives, run wap5_link.py on them
as a program, and compare with the WAP5 output recorded from their own run.

  python -I -B control_compare.py <their repo root> <results dir> <load> <wap5_link.py> <out dir>
Run with TW/venv, offline. A prediction is compared as a whole: one call,
the list of several calls (same calls, same order of ids), or none.
"""

import copy
import json
import pickle
import subprocess
import sys
import time
from pathlib import Path

root, res, load, wl, out = (
    Path(sys.argv[1]),
    sys.argv[2].rstrip("/") + "/",
    sys.argv[3],
    sys.argv[4],
    Path(sys.argv[5]),
)
pydir = root / "src/trace_reconstructor/ports/python"
sys.path.insert(0, str(pydir))
sys.dont_write_bytecode = True
from spans import Span  # noqa: E402, F401 (needed to unpickle)

with open(res + f"state_wap5_node_{load}.pickle", "rb") as f:
    st = pickle.load(f)
all_processes = st["all_processes"]
all_spans = {}
for d in (st["in_spans_by_process"], st["out_spans_by_process"]):
    for spans in d.values():
        for s in spans:
            all_spans[s.GetId()] = s
for s in list(all_spans.values()):
    if s.span_kind == "server" and s.references:
        p = all_spans.get(s.references[0])
        if p is not None and s.GetId() not in p.children_spans:
            p.children_spans.append(s.GetId())


def partition(spans, f):
    parts = {}
    for s in spans:
        parts.setdefault(f(s), []).append(s)
    for p in parts.values():
        p.sort(key=lambda x: (x.start_mus, x.start_mus + x.duration_mus))
    return parts


def kind(pred):
    got = [tuple(g) for g in pred if tuple(g) != ("NA", "NA")]
    return "none" if not got else "one" if len(got) == 1 else "multi"


report = {}
for proc in st["out_spans_by_process"]:
    ins = partition(
        copy.deepcopy(st["in_spans_by_process"][proc]),
        lambda x: x.GetParentProcess(all_processes, all_spans),
    )
    outs = partition(
        copy.deepcopy(st["out_spans_by_process"][proc]),
        lambda x: x.GetChildProcess(all_processes, all_spans),
    )
    if len(ins) != 1 or len(outs) != 1:
        report[proc] = {"skipped": f"{len(ins)} caller(s), {len(outs)} callee(s)"}
        continue
    ((in_ep, in_list),) = ins.items()
    ((out_ep, out_list),) = outs.items()
    rec = st["wap5"][proc]
    same_spans = rec["in_ids"] == [s.GetId() for s in in_list] and rec["out_ids"][out_ep] == [
        s.GetId() for s in out_list
    ]
    lives = {
        "requests": [[s.start_mus, s.start_mus + s.duration_mus] for s in in_list],
        "calls": [[s.start_mus, s.start_mus + s.duration_mus] for s in out_list],
    }
    lp = out / f"lives_node{load}_{proc}.json"
    lp.write_text(json.dumps(lives))
    op = out / f"wap5_node{load}_{proc}.json"
    t0 = time.time()
    with open(out / f"wap5_node{load}_{proc}.log", "w") as log:
        subprocess.run(
            ["timeout", "4h", sys.executable, "-I", "-B", wl, str(pydir), str(lp), str(op)],
            check=True,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    dt = time.time() - t0
    ours = json.loads(op.read_text())
    out_ids = [s.GetId() for s in out_list]
    theirs = rec["pred"][out_ep]
    eq = diff = 0
    diffs, kinds = [], {"one": 0, "multi": 0, "none": 0}
    for i, s in enumerate(in_list):
        t = [tuple(g) for g in theirs[s.GetId()] if tuple(g) != ("NA", "NA")]
        kinds[kind(theirs[s.GetId()])] += 1
        k = str(i)
        if k in ours["links"]:
            o = [out_ids[ours["links"][k]]]
        elif k in ours["multi"]:
            o = [out_ids[j] for j in ours["multi"][k]]
        else:
            o = []
        if sorted(o) == sorted(t):
            eq += 1
        else:
            diff += 1
            diffs.append([list(s.GetId()), t, o])
    report[proc] = {
        "in_ep": in_ep,
        "out_ep": out_ep,
        "requests": len(in_list),
        "calls": len(out_list),
        "same_spans_as_their_wap5_call": same_spans,
        "theirs": kinds,
        "ours": {"one": len(ours["links"]), "multi": len(ours["multi"]), "none": len(ours["none"])},
        "equal": eq,
        "different": diff,
        "diffs": diffs[:50],
        "wap5_link_seconds": round(dt, 1),
    }
(out / f"compare_node{load}.json").write_text(json.dumps(report, indent=1))
for k, v in report.items():
    print(k, {x: y for x, y in v.items() if x != "diffs"})
