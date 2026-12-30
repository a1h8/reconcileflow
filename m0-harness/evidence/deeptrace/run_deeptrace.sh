#!/usr/bin/env bash
# DeepTrace's linking (their code, unchanged) through deeptrace_link.py,
# offline, one core per job, at most N jobs (core = FIRST + slot), 4 h hard
# limit per job.
#   run_deeptrace.sh <lives dir> <links dir> <list of names>
# Each job writes <links>/<name>.deeptrace.json, .time, .status and .log; its
# own work dir under <links>/work/<name>. A job with a .status file is not rerun.
set -uo pipefail
DT=${DT:-/data/workspace/reconcileflow/tools/deeptrace}
HERE=$(cd "$(dirname "$0")" && pwd)
export DT HERE LIVES=$1 LINKS=$2 FIRST=${FIRST:-0}
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
mkdir -p "$LINKS/work"
awk 'NF{print $1}' "$3" | xargs -P "${N:-4}" --process-slot-var=SLOT -I{} bash -c 'n={}
	[[ -s $LINKS/$n.deeptrace.status ]] && exit 0
	core=$((FIRST+SLOT))
	echo "start $(date -Is) core $core" >$LINKS/$n.deeptrace.status.tmp
	timeout -k 60 4h /usr/bin/time -f "%e s %U user %M kB" unshare -rn taskset -c $core \
		$DT/venv/bin/python -I -B $HERE/deeptrace_link.py $DT/src/server $LIVES/$n.json \
		$LINKS/$n.deeptrace.json $LINKS/work/$n >$LINKS/$n.deeptrace.log 2>$LINKS/$n.deeptrace.time
	rc=$?
	{ cat $LINKS/$n.deeptrace.status.tmp; echo "end $(date -Is) exit $rc"; } >$LINKS/$n.deeptrace.status
	rm -f $LINKS/$n.deeptrace.status.tmp'
