"""Run TraceWeaver's executor.py unchanged (runpy, as __main__) with the exp1
arguments for one load of their microservices data, then save the module state needed to read
per-service links (their e2e pickle is written by their code as usual).

  python -I tw_run_theirs.py <their repo root> <load> <results dir>
Run with TraceWeaver's own environment (TW/venv), offline.
"""

import pickle
import runpy
import sys
from pathlib import Path

root, load, res = Path(sys.argv[1]), sys.argv[2], sys.argv[3].rstrip("/") + "/"
pydir = root / "src/trace_reconstructor/ports/python"
sys.path.insert(0, str(pydir))
# exp1 line: "data/nodejs_microservices/node_load<L>/ 0 0 0 node_test <L> 1 1 0 <res>
#             <clear_cache> 3,4,7,10"
sys.argv = [
    str(pydir / "executor.py"),
    "--relative_path",
    f"data/nodejs_microservices/node_load{load}/",
    "--compressed",
    "0",
    "--cache_rate",
    "0",
    "--fix",
    "0",
    "--test_name",
    "node_test",
    "--load_level",
    load,
    "--compress_factor",
    "1",
    "--repeat_factor",
    "1",
    "--execute_parallel",
    "0",
    "--results_directory",
    res,
    "--clear_cache",
    "1",
    "--predictor_indices",
    "3,4,7,10",
]
g = runpy.run_path(sys.argv[0], run_name="__main__")
keep = {
    k: g[k]
    for k in (
        "in_spans_by_process",
        "out_spans_by_process",
        "all_processes",
        "pred_assignments_by_process",
        "true_assignments_by_process",
    )
}
with open(res + f"state_node_{load}.pickle", "wb") as f:
    pickle.dump(keep, f, protocol=pickle.HIGHEST_PROTOCOL)
print("STATE SAVED")
