# Evidence: how to rerun every check behind the recipe's evaluation

The verdict of the recipe on the probe's events (`docs/probe-recipe-evaluation.md`)
rests on more than the judgment itself. This directory holds every script used
for the checks around it, so that someone else can rerun them on the same run
data and get the same numbers. Results are **offline**: each cell was recorded
first, then judged as a whole; nothing here is a live (streaming) result.

Run data: the 60 cells of the evaluation days `evalr-M1` and `evalr-M2` (lists
`<runs>/evalr-M1-runs.txt`, `<runs>/evalr-M2-runs.txt`, one line per cell:
`<run-dir> <agent> <concurrency> <load>`). It stays on the evaluation machine
(about 760 MB for a c800 cell). Run everything from `m0-harness/`:

```sh
export PYTHONPATH=../src:.:evidence
L="<runs>/evalr-M1-runs.txt <runs>/evalr-M2-runs.txt"
```

## The checks

| script | question | result on M1 + M2 |
|---|---|---|
| `main_judgment.py 7 $L` | the method under evaluation, per cell, without the controls | 982,478 judged, 982,417 right, **0 wrong**, 61 refused (all `AMBIGUOUS`), 0 causality violations |
| `conditions.py <main.json> 6 $L` | (a) does the learnt size rule ever drop a true link? (b) how many truth records were attached to a connection by the clock (a client port opened twice)? | (a) **0 of 1,800,000** true links outside the rule; (b) 730 load-gen records, 5 agent cells |
| `second_judge.py 6 $L` | do the links held agree with a truth attached another way (the agent's spans, by port and order; header on one side, request path on the other)? | 646,237 links checked of 657,323 (98.3 %), **0 disagreements**; 0 truth differences over 1,194,865 requests and 1,306,839 calls |
| `second_judge.py --first-pass 6 $L` | the same, client spans ranked by start, overlapping ports set aside | 284,573 checked, 0 disagreements |
| `validate_end_order.py 6 $L` | may client spans be ranked by their end? (uses the clock, for this check only) | same order on 5,150 of 5,150 non-overlapping ports; 99.85 % nearest on the others |
| `compare_methods.py 5 $L` | other methods on the same lives, truth and judged half | see below |
| `run_elsewhere.sh export\|crosstrace\|traceweaver $L` then `judge_from_files.py <links> crosstrace 5 $L` | methods needing numpy, scipy, scikit-learn, run in another environment | see below |
| `second_judge_all.py 4 <links> $L >all.json` then `second_judge_summary.py all.json <second-judge.json> <methods.json> <crosstrace.json>:crosstrace` | does the second judge agree with the first on the links of every method, not only the recipe's? | every link the second judge checks gets the same verdict from both judges, for all five methods (see below) |
| `run_slices.sh <rule> export\|local\|crosstrace\|traceweaver\|judge-tw $L` then `slices_aggregate.py <judged> <links> results.json $L` | every method, TraceWeaver included, on 1,000-request slices of each cell, under two input rules | see below |
| `slices_check.py <run> <cell links> <slice links> --input <rule>` | does `slice_judge.py` re-state the judge faithfully? | on `evalr-M1-none-c200-load0-074545`, the whole-cell numbers of the five methods equal the judge's, under both rules |
| `tw_run_theirs.py` then `tw_driver_compare.py` | does our TraceWeaver driver `tw_link.py` give the links of TraceWeaver's own program? | 3,000 of 3,000 links equal (see below) |

Agent cells only for the second judge and its validation (the agent's spans
are the second source of truth); the other scripts take all 60 cells.

## Other methods on the same events

Same judge, same 982,478 judged requests for every method; right / wrong (%):

| method | c20 | c800 | wrong links | cells with a wrong link |
|---|---|---|---|---|
| recipe + size signature (the evaluated method) | 100.00 / 0 | 99.98 / 0 | 0 | 0 / 60 |
| recipe, timings only | 99.81 / 0 | 90.71 / 0 | 0 | 0 / 60 |
| in the manner of CrossTrace (our rewrite, choices declared in `crosstrace_like.py`) | 99.95 / 0.01 | 90.33 / 3.59 | 9,066 | 53 / 60 |
| greedy nesting | 98.58 / 0.90 | 53.74 / 39.01 | 168,635 | 60 / 60 |
| first come, first served (helped by the truth) | 97.86 / 2.14 | 34.44 / 65.56 | 276,879 | 60 / 60 |

TraceWeaver (its own code at `ee8dff3`, through `tw_link.py`) does not fit
this size of cell: 1,800 of 30,355 requests linked in about 22 hours on one
core, against a limit of 4 hours per cell set before the run. No figure of
TraceWeaver on these cells is reported.

## Second judge on every method

`second_judge_all.py` applies the second judge of `second_judge.py` (client
spans ranked by their end; its `agent_spans` and `attach`) to the links that
each method holds in the second half, on the 40 agent cells; the links are
captured from the same `probe_recipe.judge` calls as above. Each held link
gets both verdicts. `second_judge_summary.py` crosses them and checks the
path: the recipe's row equals `second_judge.py`'s output in every cell, each
method's judge counts equal those of `compare_methods.py` and
`judge_from_files.py`, and the first judge's verdicts on the held links sum
to its own right and wrong counts (0 path-check errors).

| method | held | checked | agree | disagree | 2nd wrong, 1st right | 2nd right, 1st wrong | 1st wrong, unchecked |
|---|---|---|---|---|---|---|---|
| recipe + size signature | 657,323 | 646,237 | 646,237 | 0 | 0 | 0 | 0 |
| recipe, timings only | 633,251 | 622,257 | 622,257 | 0 | 0 | 0 | 0 |
| in the manner of CrossTrace | 641,864 | 630,826 | 622,065 | 8,761 | 0 | 0 | 31 |
| greedy nesting | 626,811 | 615,952 | 487,432 | 128,520 | 0 | 0 | 685 |
| first come, first served | 655,378 | 644,495 | 428,593 | 215,902 | 0 | 0 | 1,191 |

Every disagreement is a link the first judge calls wrong; every agreement is
a link it calls right (or does not judge). Run time: about 75 minutes on two
cores.

## Every method on slices of 1,000 requests

TraceWeaver does not fit a whole cell (above), so every method is also judged
on a slice of each of the 60 cells: the first 1,000 requests of the judge's
second half, by start. Truth, judged set and second half stay those of the
whole cell (`slice_judge.py` re-states `probe_recipe.judge` step by step to
give the method only the slice; `slices_check.py` checks that, given the
whole cell, it gives the judge's numbers). Every slice has 1,000 judged
requests. W is the span from the start of the first to the end of the last
(by start) of the 1,000. Two input rules (`--input`):

- `start-window`: the 1,000 requests, and the calls whose start lies in W;
- `full-window`: every request whose life meets W, and every call contained
  in the life of one of them (an observable rule, no truth).

```sh
export OUT=<dir> PY=<our python> TW=<traceweaver dir>   # as for run_elsewhere.sh
for step in export local crosstrace traceweaver judge-tw; do
	evidence/run_slices.sh start-window $step $L     # the same with full-window, in another OUT
done
python3 evidence/slices_aggregate.py $OUT/judged $OUT/links $OUT/results.json $L >$OUT/table.md
python3 evidence/slices_check.py <runs>/evalr-M1-none-c200-load0-074545 <cell links> \
	$OUT/links/evalr-M1-none-c200-load0-074545.crosstrace.json --input start-window
```

The recipe takes losses into account only where they meet the slice's time
span, and learns its size signature on the slice; first come, first served is
helped by the truth pairs with both sides in the input. Results, right /
wrong / refused (% of judged), 12 slices per concurrency:

`start-window`

| method | c20 | c100 | c200 | c400 | c800 | wrong links | slices with a wrong link |
|---|---|---|---|---|---|---|---|
| recipe + size signature | 16.77 / 0 / 83.23 | 0.03 / 0 / 99.97 | 0 / 0 / 100 | 0.02 / 0 / 99.98 | 0 / 0 / 100 | 0 | 0 / 60 |
| recipe, timings only | 16.75 / 0 / 83.25 | 0.03 / 0 / 99.97 | 0 / 0 / 100 | 0.02 / 0 / 99.98 | 0 / 0 / 100 | 0 | 0 / 60 |
| in the manner of CrossTrace | 99.97 / 0.00 / 0.03 | 99.70 / 0.12 / 0.18 | 99.03 / 0.28 / 0.68 | 96.68 / 0.93 / 2.38 | 85.66 / 4.91 / 9.43 | 749 | 41 / 60 |
| greedy nesting | 98.79 / 0.75 / 0.46 | 91.76 / 5.99 / 2.25 | 83.17 / 12.76 / 4.07 | 73.96 / 20.47 / 5.58 | 52.25 / 40.85 / 6.90 | 9,698 | 60 / 60 |
| first come, first served | 97.82 / 2.18 / 0 | 90.02 / 9.98 / 0 | 80.61 / 19.39 / 0 | 67.00 / 33.00 / 0 | 31.43 / 68.57 / 0 | 15,975 | 60 / 60 |
| TraceWeaver | 96.11 / 2.72 / 1.18 | 58.50 / 27.85 / 13.65 | 44.46 / 40.77 / 14.77 | 14.97 / 57.31 / 27.72 | 6.91 / 62.98 / 30.12 | 22,995 | 57 / 60 |

`full-window`

| method | c20 | c100 | c200 | c400 | c800 | wrong links | slices with a wrong link |
|---|---|---|---|---|---|---|---|
| recipe + size signature | 0 / 0 / 100 | 0 / 0 / 100 | 0 / 0 / 100 | 0 / 0 / 100 | 0 / 0 / 100 | 0 | 0 / 60 |
| recipe, timings only | 0 / 0 / 100 | 0 / 0 / 100 | 0 / 0 / 100 | 0 / 0 / 100 | 0 / 0 / 100 | 0 | 0 / 60 |
| in the manner of CrossTrace | 99.97 / 0.00 / 0.03 | 99.67 / 0.14 / 0.18 | 99.10 / 0.19 / 0.71 | 96.76 / 0.68 / 2.56 | 86.38 / 4.36 / 9.26 | 645 | 39 / 60 |
| greedy nesting | 98.80 / 0.74 / 0.46 | 91.78 / 5.97 / 2.25 | 83.15 / 12.77 / 4.08 | 73.88 / 20.48 / 5.63 | 51.46 / 41.22 / 7.33 | 9,741 | 60 / 60 |
| first come, first served | 97.82 / 2.18 / 0 | 90.02 / 9.98 / 0 | 80.60 / 19.40 / 0 | 66.97 / 33.02 / 0 | 30.88 / 69.12 / 0 | 16,046 | 60 / 60 |
| TraceWeaver | 34.07 / 37.12 / 28.81 | 14.58 / 44.00 / 41.42 | 9.07 / 46.42 / 44.50 | 5.63 / 47.46 / 46.91 | 3.17 / 49.99 / 46.83 | 27,000 | 60 / 60 |

The recipe refuses almost every slice request (`INCOMPLETE`): the input holds
calls of requests outside the slice (under `start-window`, a median of 12 per
slice at c20 and 405 at c800), so its groups have more calls than requests
and are refused whole. It gives no wrong link. TraceWeaver finished all 60
slices under each rule (one core each, 4 h limit, none reached); under
`full-window` it took 21 s to 5,126 s of CPU per slice, 20.1 h in all. Its
figures carry the limit of the driver control below (its no-call branch is
not exercised there). `slices_aggregate.py` marks its rows
`pending_driver_control`, a flag set before that control was run.

## Driver control for TraceWeaver

Does our driver `tw_link.py` give the same links as TraceWeaver's own program
(`executor.py`, the arguments of their first experiment, method
`MaxScoreBatchSubsetWithSkips`), for a service with exactly one callee, on
their own published data (`data/nodejs_microservices/node_load100/`, 1,000
traces)? With TraceWeaver's environment (`$TW/venv`, as for
`run_elsewhere.sh`), offline:

```sh
T=<their repository at ee8dff3> O=<out dir>
unshare -rn $TW/venv/bin/python -I evidence/tw_run_theirs.py $T 100 $O/theirs-node100
unshare -rn $TW/venv/bin/python -I -B evidence/tw_driver_compare.py $T $O/theirs-node100 100 tw_link.py $O
```

`tw_run_theirs.py` runs their `executor.py` unchanged and saves its spans and
per-service links; `tw_driver_compare.py` rebuilds the spans per service as
their executor partitions them, runs `tw_link.py` on them (as a program, then
in-process with a counter on their scoring function) and compares
(`$O/compare_node100.json`):

| service (callee) | requests | their links | our links | equal | different |
|---|---|---|---|---|---|
| init-service (service1) | 1,000 | 1,000 | 1,000 | 1,000 | 0 |
| service2 (service4) | 1,000 | 1,000 | 1,000 | 1,000 | 0 |
| service3 (service5) | 1,000 | 1,000 | 1,000 | 1,000 | 0 |

service1 has two callees and is left out. No skip on either side; every link
of theirs is also in their end-to-end output. Limit: this data has no request
without a call, so neither our declared fix to their scoring (a bare 0
returned as `(0, sub_scores)`: 0 of 12,860 score calls) nor the no-call
branch is exercised. It needs TraceWeaver's environment, so `replay.sh`
does not run it.

## What these checks do not cover

- the second judge checks how the truth is attached to the probe's exchanges,
  not load-gen itself (both of its carriers come from load-gen); cells without
  an agent have no second judge;
- one bench: one hop, HTTP/1.1, one relay, response bodies that favour sizes;
- CrossTrace's code is not public: the rewrite makes choices the paper leaves
  open, so its figures are ours, not theirs.

## Independent replay

To rerun everything on another machine, the evaluation machine hands over a
replay folder (about 9 GB):

- `cells/<run>/n1/`: for each of the 60 cells, `probe.jsonl`, `lg.jsonl`,
  `fu.jsonl`, `warmup-*.jsonl` (`warmup-inproc.jsonl` included), `tail.jsonl`,
  `agent.out`, `cell.json` (the judge's rank check reads the warm-up and tail
  records too);
- `MANIFEST.sha256`: the sha256 of every cell file;
- `runs-M1.txt`, `runs-M2.txt`: one line per cell, `<run> <agent> <c> <load>`;
- `expected/`: the results recorded on the evaluation machine;
- `links/`: the CrossTrace-like links (`run_elsewhere.sh` recomputes them,
  with numpy, scipy and scikit-learn);
- `EXPECTED.sha256`: the sha256 of `expected/`, `links/` and the lists;
- for the second judge on every method and the slices (each skipped, and
  reported `SKIP`, when its files are absent): `expected/second-judge-all.json`,
  `expected/second-judge-summary.txt`, `expected/slices-<rule>.json` (the
  `results.json` of each input rule) and `slices/<rule>/links/` (the slices'
  CrossTrace-like and TraceWeaver links with their `.time` and `.status`;
  judged here, not recomputed: TraceWeaver took about 20 hours of CPU under
  `full-window`). The driver control needs TraceWeaver's environment and is not
  replayed.

For someone outside the project, `INDEPENDENT-RERUN.md` is the guide, and
`independent_rerun.sh` the one command: it runs the replay below and writes a
report to send back.

Then, on the other machine, from a clone of the repository at the commit
under test (Python 3.11 or later, nothing else; no probe, agent or root):

```sh
pip install -e .
cd m0-harness
bash evidence/replay.sh <replay-folder> 4
```

It checks the cells against the manifest first, reruns each check, and prints
`SAME` or `DIFF` for each; it exits non-zero on any difference. A full replay
takes three to five hours on four cores. What counts as an independent replay: another
machine, and ideally another person, starting from the replay folder and the
public repository only.
