"""Every method judged on a slice of each cell, with the same judge.

Slice: the first 1,000 requests of the second half of the cell (order of
their starts; the second half is the judge's: start >= the median start of
the cell's requests). W = [start of the first, end of the last of the
1,000] (the last in order of starts). Two input rules (--input):

  start-window  those 1,000 request lives, and the call lives whose start
                falls in W;
  full-window   every request whose life touches W, and every call
                contained in the life of at least one of those requests
                (observable rule, no truth).

Judged: the 1,000 only, by the judge's own rule (a request with a truth and
exactly one true call in the cell).

This file re-states, step by step, ``probe_recipe.judge``, so that the
method can be given the slice while truth, judged set and second half stay
those of the cell. With ``--full`` the slice is the whole cell and the
numbers must equal ``probe_recipe.judge``'s (checked by
tests/test_slice_judge.py and slices_check.py).

  slice_judge.py export <run-dir> <lives.json> --input <rule>
     slice lives, for tw_link / crosstrace
  slice_judge.py judge  <run-dir> <method> --input <rule> [--links F] [--full] [--per-request]
     method: recipe_lattice | recipe_no_size | fcfs | greedy_nesting | file:<name>
     rule:   start-window | full-window
Run from m0-harness with PYTHONPATH=../src:.
"""

from __future__ import annotations

import json
import sys
import time
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path

import probe_compare as pc
import probe_recipe as pr

from reconcileflow.correlation.recipe import (
    Recipe,
    Sizes,
    learn_lattice,
    learn_window,
    recipe_links,
)
from reconcileflow.correlation.timing import Timed

SLICE = 1000
HOP = pr.HOP_NAME


def prepare(cell: Path, locate: bool) -> dict:
    """judge() up to the truth and the cut, unchanged (no control)."""
    meta = json.loads((cell / "cell.json").read_text())
    hop, fu = meta["hop_ports"][0], meta["fake_upstream_port"]
    rows = list(pr._jsonl(cell / "probe.jsonl"))
    full_requests, full_calls = pr.lives(rows, hop, fu)
    openings = pr._Openings(rows)
    seen = {(x.conn, x.incarnation) for x in [*full_requests, *full_calls]}

    def where(r):
        return pr._record_connection(r, openings, seen)

    lg = {}
    for r in pr._jsonl(cell / "lg.jsonl"):
        at, rank = where(r), r.get("wire_rank") or r.get("stream_id")
        if at is not None and rank:
            lg[at[0][0], at[1], rank] = r["trace_id"]
    fu_truth = {}
    for r in pr._jsonl(cell / "fu.jsonl"):
        at = where(r)
        if at is not None and r.get("stream_offset") is not None:
            fu_truth[at[0][0], at[1], r["stream_offset"]] = r["trace_id"]
    req_truth = {(r.conn, r.end): lg.get((r.conn[0], r.incarnation, r.rank)) for r in full_requests}
    call_truth = {(x.conn, x.end): pr._call_tid(x, fu_truth) for x in full_calls}
    declared = pr._declared(rows)
    requests, calls = pr.lives(rows, hop, fu)  # no drop: the same lives again
    damaged_requests, damaged_calls = set(), set()
    if locate:
        holes = pr.seq_holes(rows)
        zones, damaged_requests, damaged_calls, unlocated = pr.locate_losses(
            rows, hop, fu, requests, calls, declared, holes
        )
        lossy = sorted(zones + unlocated)
    else:
        lossy = sorted((lo, hi) for lo, hi, _ in declared)
    req_tid = [req_truth.get((r.conn, r.end)) for r in requests]
    call_tid = [call_truth.get((x.conn, x.end)) for x in calls]
    calls_of = defaultdict(list)
    for j, tid in enumerate(call_tid):
        if tid is not None:
            calls_of[tid].append(j)
    starts = sorted(r.start for r in requests)
    cut = starts[len(starts) // 2] if starts else 0
    return {
        "requests": requests,
        "calls": calls,
        "req_tid": req_tid,
        "call_tid": call_tid,
        "calls_of": calls_of,
        "cut": cut,
        "lossy": lossy,
        "damaged_requests": damaged_requests,
        "damaged_calls": damaged_calls,
    }


RULES = ("start-window", "full-window")


def select(ctx: dict, full: bool, rule: str) -> tuple[list[int], list[int], list[int]]:
    """(input request indices, input call indices, judged slice), in lives order."""
    if rule not in RULES:
        raise SystemExit(f"unknown input rule {rule}")
    requests, calls = ctx["requests"], ctx["calls"]
    if full:
        every = list(range(len(requests)))
        return every, list(range(len(calls))), every
    second = sorted(
        (i for i, r in enumerate(requests) if r.start >= ctx["cut"]),
        key=lambda i: (requests[i].start, i),
    )[:SLICE]
    lo, hi = requests[second[0]].start, requests[second[-1]].end
    if rule == "start-window":
        J = sorted(second)
        return J, [j for j, x in enumerate(calls) if lo <= x.start <= hi], J
    S = [i for i, r in enumerate(requests) if r.start <= hi and r.end >= lo]
    # a call is contained in some input request: the input request with the
    # latest end among those started at or before the call's start holds it
    by_start = sorted(S, key=lambda i: requests[i].start)
    starts = [requests[i].start for i in by_start]
    reach, m = [], None
    for i in by_start:
        m = requests[i].end if m is None else max(m, requests[i].end)
        reach.append(m)
    C = []
    for j, x in enumerate(calls):
        k = bisect_right(starts, x.start) - 1
        if k >= 0 and reach[k] >= x.end:
            C.append(j)
    return S, C, sorted(second)


def is_judged(ctx: dict, i: int) -> bool:
    tid = ctx["req_tid"][i]
    return (
        ctx["requests"][i].start >= ctx["cut"]
        and bool(tid)
        and len(ctx["calls_of"].get(tid, [])) == 1
    )


def run(ctx: dict, S: list[int], C: list[int], method: str, links: Path | None = None):
    """(links {request index: call index}, status {request index: name}, seconds),
    in the cell's indices."""
    requests, calls = ctx["requests"], ctx["calls"]
    req = [
        Timed("req", k, "proxy", "inbound", requests[i].start, requests[i].end)
        for k, i in enumerate(S)
    ]
    call = [
        Timed("call", k, "proxy", "outbound", calls[j].start, calls[j].end) for k, j in enumerate(C)
    ]
    t0 = time.process_time()
    if method in ("fcfs", "greedy_nesting") or method.startswith("file:"):
        if method.startswith("file:"):
            linker = pc.from_file(links, method[5:])
        else:
            linker = getattr(pc, method)
        # helped: the truth pairs one to one, both sides in the method's input
        local_call = {j: k for k, j in enumerate(C)}
        helped_req, helped_call = set(), set()
        for k, i in enumerate(S):
            tid = ctx["req_tid"][i]
            own = ctx["calls_of"].get(tid, []) if tid else []
            if len(own) == 1 and own[0] in local_call:
                helped_req.add(k)
                helped_call.add(local_call[own[0]])
        linked = dict(linker(req, call, (helped_req, helped_call)))
        skips = getattr(linker, "skips", frozenset())
        status = {
            k: "SKIP" if k in skips else "NOT_GIVEN" for k in range(len(req)) if k not in linked
        }
    else:
        chosen = Recipe("proxy", (HOP,), (), 0, "declared")
        if len(S) == len(requests):
            lossy = ctx["lossy"]
        else:  # the declared losses that meet the slice's time
            t_lo = min([requests[i].start for i in S] + [calls[j].start for j in C])
            t_hi = max([requests[i].end for i in S] + [calls[j].end for j in C])
            lossy = [(a, b) for a, b in ctx["lossy"] if a <= t_hi and t_lo <= b]
        result = recipe_links(req, {HOP: call}, chosen, lossy)
        if method == "recipe_lattice":
            answers_in = {
                ("req", k): requests[i].answer
                for k, i in enumerate(S)
                if i not in ctx["damaged_requests"]
            }
            answers_out = {
                ("call", k): calls[j].answer
                for k, j in enumerate(C)
                if j not in ctx["damaged_calls"]
            }
            free = result if not lossy else recipe_links(req, {HOP: call}, chosen)
            pairs = [(x.upstream, x.downstream) for x in free.links]
            window = learn_window(pairs, answers_in, answers_out)
            lattice = learn_lattice(pairs, answers_in, answers_out)
            if window is not None:
                rule = window if lattice is None else lattice
                result = recipe_links(
                    req,
                    {HOP: call},
                    chosen,
                    lossy,
                    Sizes(answers_in, {HOP: answers_out}, {HOP: rule}),
                )
        elif method != "recipe_no_size":
            raise SystemExit(f"unknown method {method}")
        linked = {x.upstream[1]: x.downstream[1] for x in result.links}
        status = {u.observation[1]: u.status.name for u in result.undecided if u.side == "inbound"}
    seconds = time.process_time() - t0
    return (
        {S[k]: C[m] for k, m in linked.items()},
        {S[k]: s for k, s in status.items()},
        seconds,
    )


def outcomes(ctx: dict, S: list[int], linked: dict, status: dict) -> dict:
    """{request index: right | wrong | unjudgeable | refused:<status>} for the judged ones."""
    out = {}
    for i in S:
        if not is_judged(ctx, i):
            continue
        got = linked.get(i)
        if got is None:
            out[i] = "refused:" + status.get(i, "?")
        elif ctx["call_tid"][got] is None:
            out[i] = "unjudgeable"
        else:
            out[i] = "right" if ctx["call_tid"][got] == ctx["req_tid"][i] else "wrong"
    return out


def summary(per: dict) -> dict:
    c = Counter(v.split(":")[0] for v in per.values())
    refused = Counter(v.split(":", 1)[1] for v in per.values() if v.startswith("refused"))
    judged = len(per)
    return {
        "judged": judged,
        "right": c["right"],
        "wrong": c["wrong"],
        "refused": c["refused"],
        "unjudgeable": c["unjudgeable"],
        "refused_by_status": dict(refused),
        "coverage": c["right"] / judged if judged else 0.0,
    }


def slice_facts(ctx: dict, S: list[int], C: list[int], J: list[int], rule: str) -> dict:
    """What the input holds, taken before any method, nothing adjusted."""
    if rule == "start-window":  # S is J under this rule
        Cs = set(C)
        judged = [i for i in S if is_judged(ctx, i)]
        outside = sum(1 for i in judged if ctx["calls_of"][ctx["req_tid"][i]][0] not in Cs)
        own = {ctx["calls_of"][ctx["req_tid"][i]][0] for i in judged}
        return {
            "requests": len(S),
            "calls": len(C),
            "judged": len(judged),
            "true_call_outside_input": outside,
            "calls_not_of_judged_slice_requests": sum(1 for j in C if j not in own),
            "first_start_ns": ctx["requests"][min(S, key=lambda i: ctx["requests"][i].start)].start,
        }
    Ss, Cs = set(S), set(C)
    judged = [i for i in J if is_judged(ctx, i)]
    req_of = defaultdict(list)
    for i, tid in enumerate(ctx["req_tid"]):
        if tid:
            req_of[tid].append(i)
    outside = no_truth = 0
    for j in C:
        tid = ctx["call_tid"][j]
        own = req_of.get(tid, []) if tid else []
        if not own:
            no_truth += 1
        elif not any(i in Ss for i in own):
            outside += 1
    missing = sum(1 for i in judged if ctx["calls_of"][ctx["req_tid"][i]][0] not in Cs)
    return {
        "input_requests": len(S),
        "input_calls": len(C),
        "judged": len(judged),
        "calls_of_request_outside_input": outside,
        "calls_without_true_request": no_truth,
        "true_calls_of_slice_missing": missing,
    }


def main(argv: list[str]) -> None:
    what, run_dir = argv[1], Path(argv[2])
    cell = run_dir / "n1"
    full = "--full" in argv
    if "--input" not in argv:
        raise SystemExit("--input start-window|full-window is required")
    rule = argv[argv.index("--input") + 1]
    if what == "export":
        ctx = prepare(cell, locate=False)
        S, C, J = select(ctx, full, rule)
        lives = {
            "requests": [
                [ctx["requests"][i].start / 1000, ctx["requests"][i].end / 1000] for i in S
            ],
            "calls": [[ctx["calls"][j].start / 1000, ctx["calls"][j].end / 1000] for j in C],
            "request_index": S,
            "call_index": C,
        }
        if rule == "full-window":
            lives["judged_index"] = J
        lives["facts"] = slice_facts(ctx, S, C, J, rule)
        Path(argv[3]).write_text(json.dumps(lives))
        return
    method = argv[3]
    links = Path(argv[argv.index("--links") + 1]) if "--links" in argv else None
    # judge() locates losses for the recipe (as in the verdict); the linker
    # path ignores losses.
    ctx = prepare(cell, locate=method.startswith("recipe"))
    S, C, J = select(ctx, full, rule)
    # an external method's file is in the input's own indices (export order)
    linked, status, seconds = run(ctx, S, C, method, links)
    per = outcomes(ctx, J, linked, status)
    out = {
        "run": run_dir.name,
        "method": method,
        "full": full,
        **summary(per),
        "method_cpu_seconds": round(seconds, 3),
        "facts": slice_facts(ctx, S, C, J, rule),
    }
    if "--per-request" in argv:
        out["per_request"] = {str(i): v for i, v in per.items()}
    print(json.dumps(out))


if __name__ == "__main__":
    main(sys.argv)
