#!/usr/bin/env bash
# Export the lives of every M1/M2 cell with code 80c814f (code/), to check
# that ../lives/ (used for every other method) holds the same lives.
set -euo pipefail
W=/data/workspace/reconcileflow/runs/compare-M/wap5
OURS=/data/workspace/reconcileflow/reconcileflow/.venv/bin/python
cat /data/workspace/reconcileflow/runs/evalr-M1-runs.txt /data/workspace/reconcileflow/runs/evalr-M2-runs.txt | awk 'NF{print $1}' |
	xargs -P "${N:-2}" -I{} bash -c 'n=$(basename {}); [[ -s '"$W"'/lives80c/$n.json ]] || PYTHONPATH='"$W"'/code/src:'"$W"'/code/m0-harness taskset -c 4,5 '"$OURS"' -c "
import probe_compare as pc; from pathlib import Path
pc.export_lives(Path(\"{}/n1\"), Path(\"'"$W"'/lives80c/$n.json\"))"'
