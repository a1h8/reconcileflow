# WAP5 on the 60 cells of M1 and M2 (2026-11-22)

The protocol was written before the run. Nothing in any
worktree is changed; everything here lives in `runs/compare-M/wap5/`.

## Adaptation, declared before the computation (written 2026-11-22, before step 2)

1. **Call path.** `tw_link.py` calls TraceWeaverV3; WAP5 has another entry point. `scripts/wap5_link.py`
   builds the spans exactly as `tw_link.py` (80c814f) does (one service `proxy`, one callee `upstream`,
   one trace id per span, microseconds) and calls their `WAP5(all_spans, all_processes).FindAssignments`
   unchanged, with the arguments their `executor.py` gives it (`"WAP5", process, in partitions, out
   partitions, False, [], truth`); the truth is a placeholder (every request "NA"); their WAP5 never reads
   it. No fix of their code is needed or made (the fix made for TraceWeaver is not involved).
2. **Output form.** Their WAP5 returns, per request, a list: one call, several calls (a request can be
   chosen as parent by several calls), or `[("NA","NA")]` (no candidate). Written out as `links` (one
   call), `multi` (several) and `none`. Reading, as fixed beforehand (a prediction
   that is a list counts wrong) and as their own `AccuracyForService` does: **several calls = wrong**; none = **refused**
   (fixed in the protocol). For the unchanged judge (`probe_compare.from_file`), a file `{"links": links, "skips":
   multi}` is given: the judge reports the judged multi requests as refused with status `SKIP` (WAP5 has
   no skip of its own), and they are moved from refused to wrong in the tables (`scripts/aggregate.py`).
   The second judge checks single links only; judged multi requests are counted apart.
3. **Control** of this path as for TraceWeaver's driver: their `executor.py` (exp1 line, predictors 3,4,7,10) on their
   Node.js load 100 data, WAP5 output recorded in passing; `wap5_link.py` on the same spans of each
   service with one callee; equality required.

## Inputs (sha256 in `SHA256SUMS.inputs`)
- Lives: `../lives/<cell>.json` (those given to the other methods); checked equal to a fresh export with code 80c814f
  (`code/`, `git archive 80c814f`, identical to `../slices/code/` apart from `__pycache__`).
- Their code: `tools/traceweaver/src` (archive `tw-ee8dff3.tar.gz`, sha256 4a368bf2…), environment
  `tools/traceweaver/venv` (CPython 3.11.18), offline (`unshare -rn`).

## Commands (from this directory; TW=/data/workspace/reconcileflow/tools/traceweaver, PY=$TW/venv/bin/python)
```
# code 80c814f
git -C /data/workspace/reconcileflow/wt-phase4 archive 80c814f | tar -x -C code      # diff -rq with ../slices/code: only __pycache__
# evidence/ = copies of wt-phase4/m0-harness/evidence/{judge_from_files,slice_judge,second_judge_all,second_judge}.py (HEAD 1658579)
# Step 1, control (their archive extracted fresh into control/their-src)
cd control; T=$PWD/their-src/Sachin-A-TraceWeaver-ee8dff3
/usr/bin/time timeout 4h unshare -rn taskset -c 6,7 env OMP_NUM_THREADS=2 OPENBLAS_NUM_THREADS=2 MKL_NUM_THREADS=2 \
   $PY -I ../scripts/control_run_theirs.py $T 100 $PWD/theirs-node100 > theirs-node100.log 2>&1      # 64 s
timeout 4h unshare -rn taskset -c 6,7 $PY -I -B ../scripts/control_compare.py $T $PWD/theirs-node100 100 \
   $PWD/../scripts/wap5_link.py $PWD > compare-node100.log 2>&1; cd ..
# Lives checks: fresh exports with 80c814f equal the inputs
N=2 scripts/export_lives.sh; diff SHA256SUMS.lives-compareM SHA256SUMS.lives80c          # identical
N=2 scripts/export_slices.sh   # slices-{start,full}/lives: requests, calls, indices equal ../slices{,-fullwindow}/lives (60/60 each)
# Step 2, whole cells, 4 at a time on cores 0-3, offline, timeout 4h
FIRST=0 N=4 scripts/run_wap5.sh /data/workspace/reconcileflow/runs/compare-M/lives links cells.txt
# Steps 2-3 continued, unattended: judge cells, slices of the cells that did not finish (both rules),
# judge slices, second judge on finished agent cells, tables -> judged/, slices-*/, second-judge/, table.md
scripts/pipeline.sh            # log: logs/pipeline.log
```
Path checks done: `second_judge_wap5.py` on the whole-cell CrossTrace links of evalr-M1-beyla-c200-load0 gives the
CrossTrace entry of `../second-judge/second-judge-all.json` exactly (`checks/sj-crosstrace-one.json`);
judge path tried on the first finished cell (`checks/judge-c20.json`).

## Results so far
Control (`control/compare_node100.json`): init-service, service2, service3 (one callee each; service1 has two):
**3,000 of 3,000 predictions equal** (956/932/911 one call, 44/68/89 none, 0 several calls on both sides);
same spans as their WAP5 call. Their e2e accuracy for WAP5 in this run: 79.9 %. Limit: no "several calls"
case in their data, so that branch of the reading is not exercised by the control.

First cell: evalr-M1-none-c20-load0: 7,255 s wall, 6,872 s CPU; 27,279 links, 0 several, 3,013 none;
judged 15,075: right 12,358 (81.98 %), wrong 1,293 (8.58 %), refused 1,424 (9.45 %).

## Attempts, errors, incidents
- A watcher (Monitor) failed on a zsh glob with no match; rerun under bash. No effect on the runs.
- `aggregate.py` first read full run paths as names (table empty on a test); fixed before any table.
- Cores are shared with another job (replay, 4 processes, unpinned): CPU/wall about 0.7-0.9.
- The machine was suspended from about 2026-11-22 19:00 to 2026-12-01 06:51 (uptime kept; processes kept).
  `timeout` does not count the suspension (as for TraceWeaver's slices); wall times from `/usr/bin/time` do. Read CPU time.

## Second judge on slices (rule set and added on 2026-12-01, before the computation)
`scripts/slice_second_judge.py`: the second judge of `../second_judge_all.py` unchanged (`run_method`, `first_truths`, `attach`),
its per-link loop copied to keep each link's verdict; slice links mapped to cell indices through the slice
lives' `request_index` / `call_index`, kept for the 1,000 slice requests.
- Path check (CrossTrace, both rules, 40 agent cells):
  `PYTHONPATH=code/src:code/m0-harness:evidence taskset -c 4,5 <our python> scripts/slice_second_judge.py check 2 checks/slice-second-judge-check.json <M1 list> <M2 list> > checks/slice-second-judge-check.txt`
  (tried first on one cell: 1,000 same links per rule, 0 gaps, whole-cell counts = those of the second judge on every method).
- Step 5b of `scripts/pipeline.sh` (before the tables): `slice_second_judge.py wap5` on the agent cells that did
  not finish -> `second-judge/slices-wap5.{json,txt}`.
- To add it, `pipeline.sh` was replaced by a new file (atomic rename), the old waiting copy (pid 309590, still in
  its waiting loop, step 1) was killed and the new one started; the WAP5 runs were not touched.

## Results (2026-12-03)

Whole cells: 52 of 60 finished within 4 h (not finished: 1 c200, 1 c400, 6 c800). On the 52: judged 838,150,
right 355,223, wrong 214,064, refused 268,863; 52/52 cells have at least one wrong link. Slices, first
rule (the 8 cells): 8,000 judged, 3,406 wrong. Full-window slices: all 8 hit the 4 h limit, no result.
Second judge, 35 finished agent cells: 357,994 checked, 154,739 disagreements, 0 contradictions
between the two judges.
