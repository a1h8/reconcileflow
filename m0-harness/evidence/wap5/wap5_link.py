"""WAP5 (TraceWeaver repository, method 3 of their exp1) on the probe's lives
(phase 4 spec 8.27.11). Runs in TraceWeaver's own environment, offline.

  <their venv>/bin/python -I wap5_link.py <their python dir> <lives.json> <out.json>

Spans are built exactly as tw_link.py (80c814f) builds them: one service
("proxy"), one callee ("upstream"), each span with its own trace id, times
in microseconds. Their WAP5 class is called unchanged, with the arguments
their executor.py gives it (method, process, in/out partitions, parallel,
instrumented hops, truth): the truth is a placeholder, every request "NA"
(their WAP5.FindAssignments never reads it).

Their output: {callee: {request span id: [call span id, ...]}}; a request
with no call gets [("NA", "NA")]. Written out (indices of the lives):
  {"links": {request: call}   one call, as they give it
   "multi": {request: [call, ...]}   several calls (their accuracy counts it wrong)
   "none":  [request, ...]}   no call ("NA": no candidate)
"""

import json
import sys
import time
from pathlib import Path


def run(their_dir: str, lives: dict) -> dict:
    sys.path.insert(0, their_dir)
    from algorithms.wap5 import WAP5
    from spans import Span

    all_spans, all_processes = {}, {}

    def span(tid, sid, start, end, kind, process, refs=()):
        s = Span(tid, sid, start, end - start, "GET", list(refs), process, kind, {})
        all_spans[s.GetId()] = s
        all_processes.setdefault(tid, {})[process] = process
        return s

    ins = []
    for i, (start, end) in enumerate(lives["requests"]):
        ins.append(span(f"r{i}", f"r{i}", start, end, "server", "proxy"))
    outs = []
    for j, (start, end) in enumerate(lives["calls"]):
        child = span(f"c{j}", f"u{j}", start, end, "server", "upstream", [f"c{j}"])
        out = span(f"c{j}", f"c{j}", start, end, "client", "proxy")
        out.AddChild(child.GetId())
        outs.append(out)
    in_ep = ins[0].GetParentProcess(all_processes, all_spans)
    in_parts = {in_ep: sorted(ins, key=lambda x: (x.start_mus, x.start_mus + x.duration_mus))}
    out_parts = {
        "upstream": sorted(outs, key=lambda x: (x.start_mus, x.start_mus + x.duration_mus))
    }
    placeholder = {"upstream": {s.GetId(): ("NA", "NA") for s in ins}}

    pred = WAP5(all_spans, all_processes).FindAssignments(
        "WAP5", "proxy", in_parts, out_parts, False, [], placeholder
    )
    links, multi, none = {}, {}, []
    for (tid, _), got in pred["upstream"].items():
        i = int(tid[1:])
        got = [g for g in got if tuple(g) != ("NA", "NA")]
        if not got:
            none.append(i)
        elif len(got) == 1:
            links[i] = int(got[0][0][1:])
        else:
            multi[i] = sorted(int(g[0][1:]) for g in got)
    return {"links": links, "multi": multi, "none": sorted(none)}


if __name__ == "__main__":
    their_dir, lives_path, out_path = sys.argv[1:4]
    t = time.process_time()
    result = run(their_dir, json.loads(Path(lives_path).read_text()))
    result["cpu_seconds"] = round(time.process_time() - t, 1)
    Path(out_path).write_text(json.dumps(result))
