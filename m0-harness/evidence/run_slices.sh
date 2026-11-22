#!/usr/bin/env bash
# Every method on a slice of each cell (slice_judge.py), offline, N at a time:
#
#   OUT=<dir> PY=<our python> TW=<traceweaver dir> evidence/run_slices.sh \
#       <start-window|full-window> export|local|crosstrace|traceweaver|judge-tw <runs-list>...
#                                                              (from m0-harness)
#   export       slice lives of each cell (OUT/lives/<run>.json)
#   local        recipe_lattice, recipe_no_size, fcfs, greedy_nesting
#                (OUT/judged/<run>.<method>.json)
#   crosstrace   the CrossTrace rewrite on the slice lives, then judged
#   traceweaver  TraceWeaver (tw_link.py), one core each (job slot k on core
#                FIRST_CORE+k, default 0), 4 h limit per slice, 5 at a time
#   judge-tw     judge the TraceWeaver links that exist
# TW holds venv/ (numpy, scipy, scikit-learn; for TraceWeaver its pinned
# versions, gurobipy 14.0.0) and src/ (their repository at ee8dff3). N:
# parallel jobs (default 3; TraceWeaver 5). Failures go to OUT/logs/failures.txt.
set -uo pipefail
die() { echo "error: $*" >&2; exit 2; }
[[ -n ${OUT:-} && -n ${PY:-} ]] || die "OUT and PY must be set"
(($# >= 3)) || die "usage: $0 start-window|full-window <step> <runs-list>..."
rule=$1 step=$2; shift 2
[[ $rule == start-window || $rule == full-window ]] || die "input rule must be start-window or full-window"
[[ -f evidence/slice_judge.py ]] || die "run from m0-harness/"
mkdir -p "$OUT/lives" "$OUT/links" "$OUT/judged" "$OUT/logs"
export OUT PY TW=${TW:-} RULE=$rule FIRST_CORE=${FIRST_CORE:-0} PYTHONPATH=../src:.:evidence
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
runs() { cat "$@" | awk 'NF{print $1}'; }
case $step in
export)
	runs "$@" | xargs -P "${N:-3}" -I{} bash -c 'n=$(basename {})
		[[ -s $OUT/lives/$n.json ]] || "$PY" evidence/slice_judge.py export {} "$OUT/lives/$n.json" --input $RULE' ;;
local)
	runs "$@" | xargs -P "${N:-3}" -I{} bash -c 'n=$(basename {})
		for m in recipe_lattice recipe_no_size fcfs greedy_nesting; do
			[[ -s $OUT/judged/$n.$m.json ]] || "$PY" evidence/slice_judge.py judge {} $m --input $RULE \
				>"$OUT/judged/$n.$m.json" 2>"$OUT/logs/$n.$m.err" || echo "$n $m failed (exit $?)" >>"$OUT/logs/failures.txt"
		done' ;;
crosstrace)
	[[ -n $TW ]] || die "TW must be set"
	runs "$@" | xargs -P "${N:-3}" -I{} bash -c 'n=$(basename {})
		[[ -s $OUT/links/$n.crosstrace.json ]] || /usr/bin/time -f "%e s %U user %M kB" unshare -rn "$TW/venv/bin/python" crosstrace_like.py \
			"$OUT/lives/$n.json" "$OUT/links/$n.crosstrace.json" >/dev/null 2>"$OUT/links/$n.crosstrace.time" || echo "$n crosstrace failed (exit $?)" >>"$OUT/logs/failures.txt"
		[[ -s $OUT/judged/$n.crosstrace.json ]] || "$PY" evidence/slice_judge.py judge {} file:crosstrace --input $RULE \
			--links "$OUT/links/$n.crosstrace.json" >"$OUT/judged/$n.crosstrace.json" 2>"$OUT/logs/$n.crosstrace.err"' ;;
traceweaver)
	[[ -n $TW ]] || die "TW must be set"
	runs "$@" | xargs -P "${N:-5}" --process-slot-var=SLOT -I{} bash -c 'n=$(basename {})
		[[ -s $OUT/links/$n.traceweaver.json || -s $OUT/links/$n.traceweaver.status ]] && exit 0
		echo "start $(date -Is) core $((SLOT + FIRST_CORE))" >"$OUT/links/$n.traceweaver.status.tmp"
		timeout -k 60 4h /usr/bin/time -f "%e s %U user %M kB" unshare -rn taskset -c $((SLOT + FIRST_CORE)) \
			"$TW/venv/bin/python" -u tw_link.py "$TW/src/src/trace_reconstructor/ports/python" "$OUT/lives/$n.json" "$OUT/links/$n.traceweaver.json" \
			>"$OUT/logs/$n.traceweaver.log" 2>"$OUT/links/$n.traceweaver.time"
		rc=$?
		{ cat "$OUT/links/$n.traceweaver.status.tmp"; echo "end $(date -Is) exit $rc"; } >"$OUT/links/$n.traceweaver.status"
		rm -f "$OUT/links/$n.traceweaver.status.tmp"' ;;
judge-tw)
	runs "$@" | xargs -P "${N:-3}" -I{} bash -c 'n=$(basename {})
		[[ -s $OUT/links/$n.traceweaver.json && ! -s $OUT/judged/$n.traceweaver.json ]] && "$PY" evidence/slice_judge.py judge {} file:traceweaver \
			--input $RULE --links "$OUT/links/$n.traceweaver.json" >"$OUT/judged/$n.traceweaver.json" 2>"$OUT/logs/$n.traceweaver.err"; true' ;;
*) die "step must be export, local, crosstrace, traceweaver or judge-tw" ;;
esac
