"""Control, step 1 (README.md, as TraceWeaver's driver control): run TraceWeaver's executor.py
unchanged (runpy, as __main__) with the exp1 line for Node.js load <L>
(predictors 3,4,7,10), and record what their WAP5 returns for each service.

  python -I control_run_theirs.py <their repo root> <load> <results dir>

Recording is passive: WAP5.FindAssignments is wrapped to deep-copy its return
value (before their accuracy code unwraps one-element lists in place); the
value handed back to their executor is the original object. Spans and
processes are saved as in tw_run_theirs.py. Run with TW/venv, offline.
"""

import copy
import pickle
import runpy
import sys
from pathlib import Path

root, load, res = Path(sys.argv[1]), sys.argv[2], sys.argv[3].rstrip("/") + "/"
pydir = root / "src/trace_reconstructor/ports/python"
sys.path.insert(0, str(pydir))
import algorithms.wap5 as wap5  # noqa: E402  (the module their executor imports)

recorded = {}
real = wap5.WAP5.FindAssignments


def recording(self, method, process, in_parts, out_parts, *a, **k):
    got = real(self, method, process, in_parts, out_parts, *a, **k)
    recorded[process] = {
        "out_eps": list(out_parts.keys()),
        "pred": copy.deepcopy({ep: got[ep] for ep in out_parts}),
        "in_ids": [s.GetId() for p in in_parts.values() for s in p],
        "out_ids": {ep: [s.GetId() for s in p] for ep, p in out_parts.items()},
    }
    return got


wap5.WAP5.FindAssignments = recording
sys.argv = [
    str(pydir / "executor.py"),
    "--relative_path", f"data/nodejs_microservices/node_load{load}/",
    "--compressed", "0", "--cache_rate", "0", "--fix", "0",
    "--test_name", "node_test", "--load_level", load,
    "--compress_factor", "1", "--repeat_factor", "1", "--execute_parallel", "0",
    "--results_directory", res, "--clear_cache", "1",
    "--predictor_indices", "3,4,7,10",
]  # fmt: skip
g = runpy.run_path(sys.argv[0], run_name="__main__")
keep = {k: g[k] for k in ("in_spans_by_process", "out_spans_by_process", "all_processes")}
keep["wap5"] = recorded
with open(res + f"state_wap5_node_{load}.pickle", "wb") as f:
    pickle.dump(keep, f, protocol=pickle.HIGHEST_PROTOCOL)
print("STATE SAVED", sorted(recorded))
