"""Second judge (second_judge.py: client spans ranked by their end) applied
to the links of every method of compare_methods.py and judge_from_files.py,
on the cells with an agent.

The agent-side attachment (agent_spans, attach) is second_judge.py's. Per
method, the links come from the same probe_recipe.judge call as in
compare_methods.py, captured in passing; each link of the second half is
also classified by the first judge's own rule (as in probe_recipe.judge),
so that both verdicts can be crossed.

usage: second_judge_all.py <procs> <crosstrace-links-dir> <runs-list>... > out.json
Run from m0-harness with PYTHONPATH=../src:.:evidence (agent cells only;
cells without an agent in the lists are left out).
"""

import json
import sys
from collections import Counter, defaultdict
from functools import partial
from multiprocessing import Pool
from pathlib import Path

import probe_compare as pc
import probe_recipe as pr
import second_judge as sj


def capture_linker(linker, store):
    def method(requests, calls, helped):
        store["linked"] = dict(linker(requests, calls, helped))
        return store["linked"]

    method.name = linker.name
    if hasattr(linker, "skips"):
        method.skips = linker.skips
    return method


def run_method(cell, name, run_name, links):
    """(judge report, lives, {request index: call index}) for one method."""
    store = {}
    real_lives, real_links = pr.lives, pr.recipe_links

    def lives(*a, **k):
        store["lives"] = real_lives(*a, **k)
        return store["lives"]

    def recipe_links(*a, **k):
        store["result"] = real_links(*a, **k)
        return store["result"]

    pr.lives, pr.recipe_links = lives, recipe_links
    try:
        if name == "recipe":  # as in second_judge.py
            rep = pr.judge(cell, "declared", sizes="lattice", locate=True)
        elif name == "recipe_no_size":  # as in compare_methods.py
            rep = pr.judge(cell, "declared", sizes="none", locate=True)
        elif name == "fcfs":
            rep = pr.judge(cell, "declared", linker=capture_linker(pc.fcfs, store))
        elif name == "greedy_nesting":
            rep = pr.judge(cell, "declared", linker=capture_linker(pc.greedy_nesting, store))
        elif name == "crosstrace":  # as in judge_from_files.py
            f = links / f"{run_name}.crosstrace.json"
            rep = pr.judge(
                cell, "declared", linker=capture_linker(pc.from_file(f, "crosstrace"), store)
            )
        else:
            raise ValueError(name)
    finally:
        pr.lives, pr.recipe_links = real_lives, real_links
    if "linked" in store:
        linked = store["linked"]
    else:
        linked = {x.upstream[1]: x.downstream[1] for x in store["result"].links}
    return rep, store["lives"], linked


def first_truths(cell, requests, calls):
    """The first judge's truths, by its own functions (as in probe_recipe.judge)."""
    rows = list(pr._jsonl(cell / "probe.jsonl"))
    openings = pr._Openings(rows)
    seen = {(x.conn, x.incarnation) for x in [*requests, *calls]}
    lg, fu = {}, {}
    for r in pr._jsonl(cell / "lg.jsonl"):
        at, rank = (
            pr._record_connection(r, openings, seen),
            r.get("wire_rank") or r.get("stream_id"),
        )
        if at is not None and rank:
            lg[at[0][0], at[1], rank] = r["trace_id"]
    for r in pr._jsonl(cell / "fu.jsonl"):
        at = pr._record_connection(r, openings, seen)
        if at is not None and r.get("stream_offset") is not None:
            fu[at[0][0], at[1], r["stream_offset"]] = r["trace_id"]
    req_truth = {(r.conn, r.end): lg.get((r.conn[0], r.incarnation, r.rank)) for r in requests}
    call_truth = {(x.conn, x.end): pr._call_tid(x, fu) for x in calls}
    req_tid = [req_truth.get((r.conn, r.end)) for r in requests]
    call_tid = [call_truth.get((x.conn, x.end)) for x in calls]
    return req_tid, call_tid


METHODS = ("recipe", "recipe_no_size", "crosstrace", "greedy_nesting", "fcfs")


def one(line, links):
    run, agent, c, load = line.split()[:4]
    cell = Path(run) / "n1"
    name = Path(run).name
    meta = json.loads((cell / "cell.json").read_text())
    server, client = sj.agent_spans(
        cell / "agent.out", meta["hop_ports"][0], meta["fake_upstream_port"]
    )
    out = {"run": name, "agent": agent, "c": int(c), "load": int(load), "methods": {}}
    ref = None
    for m in METHODS:
        rep, (requests, calls), linked = run_method(cell, m, name, links)
        key = (
            tuple((r.conn, r.incarnation, r.rank, r.start, r.end) for r in requests),
            tuple((x.conn, x.incarnation, x.rank, x.start, x.end) for x in calls),
        )
        if ref is None:
            ref = key
            reasons_in, reasons_out = Counter(), Counter()
            t_req = sj.attach(requests, server, reasons_in)
            t_call = sj.attach(calls, client, reasons_out, by_end=True)
            req_tid, call_tid = first_truths(cell, requests, calls)
            calls_of = defaultdict(list)
            for j, tid in enumerate(call_tid):
                if tid is not None:
                    calls_of[tid].append(j)
            both_req = [i for i in t_req if t_req[i] and req_tid[i]]
            both_call = [j for j in t_call if t_call[j] and call_tid[j]]
            starts = sorted(r.start for r in requests)
            cut = starts[len(starts) // 2]
            out["truth_agreement"] = {
                "requests_both": len(both_req),
                "requests_differ": sum(t_req[i] != req_tid[i] for i in both_req),
                "calls_both": len(both_call),
                "calls_differ": sum(t_call[j] != call_tid[j] for j in both_call),
            }
            out["inbound_ports_dropped"] = dict(reasons_in)
            out["upstream_ports_dropped"] = dict(reasons_out)
        elif key != ref:
            raise RuntimeError(f"{name}: lives differ between methods ({m})")

        # the first judge's verdict on this link (probe_recipe.judge); the
        # truths are those of the first method's pass, the same for every method
        def first(i, j):
            tid = req_tid[i]  # noqa: B023
            if not tid or len(calls_of.get(tid, [])) != 1:  # noqa: B023
                return "not_judged"
            if call_tid[j] is None:  # noqa: B023
                return "unjudgeable"
            return "right" if call_tid[j] == tid else "wrong"  # noqa: B023

        held = [(i, j) for i, j in linked.items() if requests[i].start >= cut]
        cross = Counter()
        first_all = Counter()
        examples = []
        for i, j in held:
            f = first(i, j)
            first_all[f] += 1
            if not (t_req.get(i) and t_call.get(j)):
                cross["unchecked", f] += 1
                continue
            s = "agree" if t_req[i] == t_call[j] else "disagree"
            cross[s, f] += 1
            if (s, f) in (("disagree", "right"), ("agree", "wrong")) and len(examples) < 20:
                examples.append(
                    {
                        "second": s,
                        "first": f,
                        "request": [
                            requests[i].conn,
                            requests[i].incarnation,
                            requests[i].rank,
                            t_req[i],
                            req_tid[i],
                        ],
                        "call": [
                            calls[j].conn,
                            calls[j].incarnation,
                            calls[j].rank,
                            t_call[j],
                            call_tid[j],
                        ],
                    }
                )
        checked = sum(v for (s, _), v in cross.items() if s != "unchecked")
        out["methods"][m] = {
            "judge": {
                k: rep.get(k) for k in ("judged", "right", "wrong", "refused", "unjudgeable")
            },
            "first_on_held": dict(first_all),
            "held_second_half": len(held),
            "checked": checked,
            "agree": sum(v for (s, _), v in cross.items() if s == "agree"),
            "disagree": sum(v for (s, _), v in cross.items() if s == "disagree"),
            "cross": {f"{s}/{f}": v for (s, f), v in sorted(cross.items())},
            "judges_differ_examples": examples,
        }
    return out


if __name__ == "__main__":
    lines = [
        ln
        for f in sys.argv[3:]
        for ln in Path(f).read_text().splitlines()
        if ln.strip() and ln.split()[1] != "none"
    ]
    print(
        f"reconcileflow from {pr.Timed.__module__}: {sys.modules['reconcileflow'].__file__}",
        file=sys.stderr,
    )
    print(f"probe_recipe: {pr.__file__}; cells: {len(lines)}", file=sys.stderr)
    with Pool(int(sys.argv[1])) as p:
        out = p.map(partial(one, links=Path(sys.argv[2])), lines, chunksize=1)
    json.dump(out, sys.stdout, indent=1)
