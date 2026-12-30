#!/usr/bin/env bash
# Slice lives of every cell with evidence/slice_judge.py (code 80c814f), both
# input rules, to check they equal ../slices/lives and ../slices-fullwindow/lives
# (the inputs of the other methods' slices).
set -uo pipefail
W=/data/workspace/reconcileflow/runs/compare-M/wap5
export W OURS=/data/workspace/reconcileflow/reconcileflow/.venv/bin/python PYTHONPATH=$W/code/src:$W/code/m0-harness:$W/evidence
cat /data/workspace/reconcileflow/runs/evalr-M1-runs.txt /data/workspace/reconcileflow/runs/evalr-M2-runs.txt | awk 'NF{print $1}' |
	xargs -P "${N:-2}" -I{} bash -c 'n=$(basename {})
	[[ -s $W/slices-start/lives/$n.json ]] || taskset -c 4,5 $OURS $W/evidence/slice_judge.py export {} $W/slices-start/lives/$n.json --input start-window
	[[ -s $W/slices-full/lives/$n.json ]] || taskset -c 4,5 $OURS $W/evidence/slice_judge.py export {} $W/slices-full/lives/$n.json --input full-window'
