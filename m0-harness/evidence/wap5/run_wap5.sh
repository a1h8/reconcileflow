#!/usr/bin/env bash
# WAP5 (their code, unchanged) through wap5_link.py, offline, one core per job,
# at most 4 jobs (core = FIRST + slot), 4 h hard limit per job.
#   run_wap5.sh <lives dir> <links dir> <list of names>
# Each job writes <links>/<name>.wap5.json, .time (/usr/bin/time), .status, and
# logs to <links>/<name>.wap5.log. A job with a .status file is not rerun.
set -uo pipefail
TW=/data/workspace/reconcileflow/tools/traceweaver
W=/data/workspace/reconcileflow/runs/compare-M/wap5
export TW W LIVES=$1 LINKS=$2 FIRST=${FIRST:-0}
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
awk 'NF{print $1}' "$3" | xargs -P "${N:-4}" --process-slot-var=SLOT -I{} bash -c 'n={}
	[[ -s $LINKS/$n.wap5.status ]] && exit 0
	core=$((FIRST+SLOT))
	echo "start $(date -Is) core $core" >$LINKS/$n.wap5.status.tmp
	timeout -k 60 4h /usr/bin/time -f "%e s %U user %M kB" unshare -rn taskset -c $core \
		$TW/venv/bin/python -I -B $W/scripts/wap5_link.py $TW/src/src/trace_reconstructor/ports/python $LIVES/$n.json $LINKS/$n.wap5.json \
		>$LINKS/$n.wap5.log 2>$LINKS/$n.wap5.time
	rc=$?
	{ cat $LINKS/$n.wap5.status.tmp; echo "end $(date -Is) exit $rc"; } >$LINKS/$n.wap5.status; rm -f $LINKS/$n.wap5.status.tmp'
