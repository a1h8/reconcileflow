"""Driver control for TraceWeaver: for each service with one callee
of their published data, rebuild the spans their executor gave TraceWeaver,
run tw_link.py on them, and compare links with their
MaxScoreBatchSubsetWithSkips output (from tw_run_theirs.py).

  python -I -B tw_driver_compare.py <their repo root> <results dir> <load> <tw_link.py> <out dir>
Run with TraceWeaver's own environment (run_elsewhere.sh, TW/venv), offline.
Steps: export lives; run tw_link.py as a program (CLI, the declared driver);
run it again in-process with a counter on their scoring function (counts the
bare-number returns that the declared fix turns into (0, sub_scores)).
"""

import copy
import importlib.util
import json
import pickle
import subprocess
import sys
import time
from pathlib import Path

root, res, load, twl, out = (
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

with open(res + f"state_node_{load}.pickle", "rb") as f:
    st = pickle.load(f)
with open(res + f"e2e_node_test_{load}_1_1_0.0.pickle", "rb") as f:
    e2e = pickle.load(f)
true_e2e, pred_e2e = e2e["MaxScoreBatchSubsetWithSkips"]
all_processes = st["all_processes"]
all_spans = {}
for d in (st["in_spans_by_process"], st["out_spans_by_process"]):
    for spans in d.values():
        for s in spans:
            all_spans[s.GetId()] = s
# children of client spans (needed by GetChildProcess): the server span that references it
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
    lives = {
        "requests": [[s.start_mus, s.start_mus + s.duration_mus] for s in in_list],
        "calls": [[s.start_mus, s.start_mus + s.duration_mus] for s in out_list],
    }
    lp = out / f"lives_node{load}_{proc}.json"
    lp.write_text(json.dumps(lives))
    op = out / f"twlink_node{load}_{proc}.json"
    t0 = time.time()
    with open(out / f"twlink_node{load}_{proc}.log", "w") as log:
        subprocess.run(
            ["timeout", "4h", sys.executable, "-I", "-B", twl, str(pydir), str(lp), str(op)],
            check=True,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    dt = time.time() - t0
    ours = json.loads(op.read_text())
    # in-process rerun with a counter on the scoring function
    import algorithms.traceweaver_v1 as v1

    orig = v1.TraceWeaverV1.ScoreAssignmentAsPerInvocationGraph
    bare = [0, 0]

    def counted(self, *a, **k):
        r = orig(self, *a, **k)  # noqa: B023 (used in this iteration only)
        bare[1] += 1  # noqa: B023
        if isinstance(r, (int, float)):
            bare[0] += 1  # noqa: B023
        return r

    v1.TraceWeaverV1.ScoreAssignmentAsPerInvocationGraph = counted
    spec = importlib.util.spec_from_file_location("tw_link_ro", twl)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    import contextlib
    import io

    with contextlib.redirect_stdout(io.StringIO()):
        ours2 = mod.run(str(pydir), lives)
    v1.TraceWeaverV1.ScoreAssignmentAsPerInvocationGraph = orig
    same_inproc = json.loads(json.dumps(ours2)) == ours
    theirs = st["pred_assignments_by_process"][proc][out_ep]
    out_ids = [s.GetId() for s in out_list]
    eq = diff = 0
    diffs = []
    e2e_bad = 0
    for i, s in enumerate(in_list):
        t = theirs[s.GetId()]
        if isinstance(t, list):
            t = t[0] if len(t) == 1 else ("LIST", len(t))
        o = (
            ("Skip", "Skip")
            if i in ours["skips"]
            else (out_ids[ours["links"][str(i)]] if str(i) in ours["links"] else ("NA", "NA"))
        )
        if o == t:
            eq += 1
        else:
            diff += 1
            diffs.append([list(s.GetId()), list(t), list(o)])
        # their e2e pickle must hold their link for this trace
        ids = {x.GetId() for x in pred_e2e[s.trace_id] if x is not None}
        if t != ("Skip", "Skip") and t not in ids:
            e2e_bad += 1
    report[proc] = {
        "in_ep": in_ep,
        "out_ep": out_ep,
        "requests": len(in_list),
        "calls": len(out_list),
        "theirs_links": sum(
            1 for v in theirs.values() if v not in (("Skip", "Skip"), ("NA", "NA"))
        ),
        "theirs_skips": sum(1 for v in theirs.values() if v == ("Skip", "Skip")),
        "ours_links": len(ours["links"]),
        "ours_skips": len(ours["skips"]),
        "equal": eq,
        "different": diff,
        "diffs": diffs[:50],
        "their_link_missing_from_e2e": e2e_bad,
        "inprocess_rerun_identical": same_inproc,
        "score_calls": bare[1],
        "bare_number_returns_fixed": bare[0],
        "twlink_seconds": round(dt, 1),
    }
(out / f"compare_node{load}.json").write_text(json.dumps(report, indent=1))
for k, v in report.items():
    print(k, {x: y for x, y in v.items() if x != "diffs"})
