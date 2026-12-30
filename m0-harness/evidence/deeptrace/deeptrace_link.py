"""DeepTrace's linking (server/trace/association/src/deeptrace.py, unchanged)
on the probe's lives, offline, in an environment with their pinned numpy and
scipy:

  <python> -I deeptrace_link.py <their server dir> <lives.json> <out.json> <work dir>

Spans come from times only: one process (tgid 1); each request an Ingress
span at endpoint "/", each call an Egress span at endpoint "upstream"; sizes
0, content empty; ids r<i> and c<j> passed through "context", where their
Span reads them; each span its own trace id, which their linking does not
read. Their content and size scores therefore get nothing: this measures
their linking on the same input as WAP5 and TraceWeaver, not their whole tool.

Their answer is a parent request for each call. Read back as request ->
calls, as WAP5's answer is read:
  {"links": {request: call}        one call
   "multi": {request: [call, ...]} several calls (counted wrong)
   "none":  [request, ...]}        no call (refused)
"""

import json
import os
import sys
import time
from pathlib import Path


def span_jsons(lives: dict) -> list:
    def one(sid, start, end, direction, endpoint):
        return {
            "tag": {
                "docker_tag": {},
                "ebpf_tag": {
                    "tgid": 1,
                    "pid": 1,
                    "protocol": "HTTP1",
                    "component": "proxy",
                    "direction": direction,
                    "endpoint": endpoint,
                    "src_ip": "",
                    "dst_ip": "",
                    "src_port": 0,
                    "dst_port": 0,
                },
            },
            "metric": {
                "start_time": start,
                "end_time": end,
                "duration": end - start,
                "req_size": 0,
                "resp_size": 0,
            },
            "content": {"req_content": "", "resp_content": ""},
            "context": {"trace_id": f"t-{sid}", "span_id": sid},
        }

    spans = [one(f"r{i}", s, e, "Ingress", "/") for i, (s, e) in enumerate(lives["requests"])]
    spans += [one(f"c{j}", s, e, "Egress", "upstream") for j, (s, e) in enumerate(lives["calls"])]
    return spans


def read_parents(n_requests: int, parents: dict) -> dict:
    """parents: call index -> request index, or None when it got none."""
    calls_of = {}
    for call, req in sorted(parents.items()):
        if req is None:
            continue
        if not 0 <= req < n_requests:
            raise ValueError(f"call {call}: parent {req} is not a request")
        calls_of.setdefault(req, []).append(call)
    links = {r: c[0] for r, c in calls_of.items() if len(c) == 1}
    multi = {r: c for r, c in calls_of.items() if len(c) > 1}
    none = [r for r in range(n_requests) if r not in calls_of]
    return {"links": links, "multi": multi, "none": none}


def _theirs(their_dir: str, work: Path):
    """Their modules open ./trace/logs/*.txt when imported: run in work."""
    work = Path(work)
    (work / "trace" / "logs").mkdir(parents=True, exist_ok=True)
    os.chdir(work)
    if their_dir not in sys.path:
        sys.path.insert(0, their_dir)
    old = sys.modules.get("trace")
    if old is not None and not str(getattr(old, "__file__", "")).startswith(their_dir):
        del sys.modules["trace"]  # the standard library's trace module
    from trace.association.src import deeptrace, utils
    from trace.model.span import Span

    return deeptrace, utils, Span


def _index(span_id: str, prefix: str) -> int:
    if not span_id.startswith(prefix):
        raise ValueError(f"unexpected span id {span_id!r}")
    return int(span_id[len(prefix) :])


def _parent(span):
    return None if span.parent_id is None else _index(span.parent_id, "r")


def run(their_dir: str, lives: dict, work) -> dict:
    here = os.getcwd()
    try:
        deeptrace, _, Span = _theirs(their_dir, work)
        spans = [Span(s) for s in span_jsons(lives)]
        deeptrace.deeptrace(spans)
    finally:
        os.chdir(here)
    calls = [s for s in spans if s.direction == "Egress"]
    parents = {_index(s.span_id, "c"): _parent(s) for s in calls}
    return read_parents(len(lives["requests"]), parents)


def direct_parents(their_dir: str, lives: dict, work) -> dict:
    """Their own path: deeptrace() then span_merge() of what it returns."""
    here = os.getcwd()
    try:
        deeptrace, utils, Span = _theirs(their_dir, work)
        merged = utils.span_merge(deeptrace.deeptrace([Span(s) for s in span_jsons(lives)]))
    finally:
        os.chdir(here)
    return {_index(s.span_id, "c"): _parent(s) for s in merged if s.direction == "Egress"}


if __name__ == "__main__":
    their_dir, lives_path, out_path, work = sys.argv[1:5]
    lives = json.loads(Path(lives_path).read_text())
    t = time.process_time()
    result = run(their_dir, lives, work)
    result["cpu_seconds"] = round(time.process_time() - t, 1)
    Path(out_path).write_text(json.dumps(result))
