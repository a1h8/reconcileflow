"""Second judge (../second_judge_all.py, unchanged: second_judge_all.run_method / first_truths,
second_judge.attach) on links held on slices (rule set on
2026-12-01, before the computation). The per-link verdict below is the loop of second_judge_all.one,
copied, returning each link's (second, first) instead of only the counts.

Slice links are in the slice input's indices; they are mapped to the cell's
with the slice lives' request_index / call_index, and kept for the slice's
1,000 requests (start-window: request_index; full-window: judged_index).

  slice_second_judge.py check <procs> <out.json> <runs-list>...
      CrossTrace: whole-cell links (../links) vs slice links (../slices/links,
      ../slices-fullwindow/links); where the link is the same, the verdicts
      must be the same; the whole-cell counts must equal ../second-judge.
  slice_second_judge.py wap5 <procs> <out.json> <runs-list>...
      WAP5 slice links (slices-{start,full}/links) of the cells listed.
PYTHONPATH=<code 80c814f>/src:<code 80c814f>/m0-harness:<wap5>/evidence
"""

import json
import sys
from collections import Counter, defaultdict
from functools import partial
from multiprocessing import Pool
from pathlib import Path

import second_judge as sj
import second_judge_all as sja

M = Path("/data/workspace/reconcileflow/runs/compare-M")
W = M / "wap5"
RULES = {"start-window": "slices-start", "full-window": "slices-full"}
OLD = {"start-window": M / "slices/links", "full-window": M / "slices-fullwindow/links"}


def slice_links(rule, name, f, kind):
    lv = json.loads((W / RULES[rule] / "lives" / f"{name}.json").read_text())
    ri, ci = lv["request_index"], lv["call_index"]
    keep = set(lv["judged_index"] if rule == "full-window" else ri)
    got = json.loads(Path(f).read_text())
    links = {ri[int(i)]: ci[j] for i, j in got["links"].items()}
    multi = [ri[int(i)] for i in got.get("multi", {})] if kind == "wap5" else []
    return {i: j for i, j in links.items() if i in keep}, [i for i in multi if i in keep], keep


def one(line, mode):
    run, agent, c, load = line.split()[:4]
    cell, name = Path(run) / "n1", Path(run).name
    meta = json.loads((cell / "cell.json").read_text())
    server, client = sj.agent_spans(cell / "agent.out", meta["hop_ports"][0], meta["fake_upstream_port"])
    rep, (requests, calls), whole = sja.run_method(cell, "crosstrace", name, M / "links")
    t_req = sj.attach(requests, server, Counter())
    t_call = sj.attach(calls, client, Counter(), by_end=True)
    req_tid, call_tid = sja.first_truths(cell, requests, calls)
    calls_of = defaultdict(list)
    for j, tid in enumerate(call_tid):
        if tid is not None:
            calls_of[tid].append(j)
    starts = sorted(r.start for r in requests)
    cut = starts[len(starts) // 2]

    def first(i, j):
        tid = req_tid[i]
        if not tid or len(calls_of.get(tid, [])) != 1:
            return "not_judged"
        if call_tid[j] is None:
            return "unjudgeable"
        return "right" if call_tid[j] == tid else "wrong"

    def verdicts(linked):
        out = {}
        for i, j in linked.items():
            if requests[i].start < cut:
                continue
            f = first(i, j)
            if not (t_req.get(i) and t_call.get(j)):
                out[i] = ("unchecked", f)
            else:
                out[i] = ("agree" if t_req[i] == t_call[j] else "disagree", f)
        return out

    def counts(v):
        cross = Counter(f"{s}/{f}" for s, f in v.values())
        return {
            "held": len(v),
            "checked": sum(n for k, n in cross.items() if not k.startswith("unchecked")),
            "agree": sum(n for k, n in cross.items() if k.startswith("agree")),
            "disagree": sum(n for k, n in cross.items() if k.startswith("disagree")),
            "cross": dict(sorted(cross.items())),
        }

    res = {"run": name, "agent": agent, "c": int(c), "load": int(load)}
    vw = verdicts(whole)
    if mode == "check":
        res["whole"] = counts(vw)
    for rule in RULES:
        if mode == "check":
            sl, multi, keep = slice_links(rule, name, OLD[rule] / f"{name}.crosstrace.json", "ct")
        else:
            f = W / RULES[rule] / "links" / f"{name}.wap5.json"
            if not f.exists():
                res[rule] = {"missing": True}
                continue
            sl, multi, keep = slice_links(rule, name, f, "wap5")
        vs = verdicts(sl)
        r = counts(vs)
        r["multi_in_slice"] = len(multi)
        r["multi_judged"] = sum(first(i, 0) != "not_judged" for i in multi) if multi else 0
        if mode == "check":
            same = [i for i in vs if whole.get(i) == sl[i]]
            gaps = [i for i in same if vs[i] != vw.get(i)]
            r |= {
                "same_link": len(same),
                "different_link": len(vs) - len(same),
                "whole_on_slice_requests": counts({i: v for i, v in vw.items() if i in keep}),
                "gaps": len(gaps),
                "gap_examples": [[i, sl[i], vs[i], vw.get(i)] for i in gaps[:10]],
            }
        res[rule] = r
    return res


if __name__ == "__main__":
    mode, procs, out = sys.argv[1], int(sys.argv[2]), Path(sys.argv[3])
    lines = [
        ln for f in sys.argv[4:] for ln in Path(f).read_text().splitlines()
        if ln.strip() and ln.split()[1] != "none"
    ]
    with Pool(procs) as p:
        res = p.map(partial(one, mode=mode), lines, chunksize=1)
    out.write_text(json.dumps(res, indent=1))
    if mode == "check":
        ref = {x["run"]: x["methods"]["crosstrace"] for x in json.loads((M / "second-judge/second-judge-all.json").read_text())}
        bad_whole = [r["run"] for r in res if any(r["whole"][k] != ref[r["run"]][k] for k in ("held_second_half", "checked", "agree", "disagree") if k in r["whole"]) or r["whole"]["held"] != ref[r["run"]]["held_second_half"]]
        for rule in RULES:
            t = Counter()
            for r in res:
                for k in ("same_link", "different_link", "gaps", "checked", "agree", "disagree"):
                    t[k] += r[rule][k]
            print(rule, dict(t))
        print("whole-cell counts differing from the second judge's on every method:", len(bad_whole), bad_whole[:5])
    else:
        for rule in RULES:
            t = Counter()
            for r in res:
                for k in ("held", "checked", "agree", "disagree", "multi_judged"):
                    t[k] += r[rule].get(k, 0)
            print(rule, dict(t))
