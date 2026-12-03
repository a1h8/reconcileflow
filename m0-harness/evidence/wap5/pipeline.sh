#!/usr/bin/env bash
# Every step after the whole-cell WAP5 runs (spec 8.27.11), unattended:
#   judge the cells; list the cells that did not finish (exit != 0); WAP5 on
#   both slice rules of those cells; judge the slices; second judge on the
#   finished agent cells; tables.
set -uo pipefail
W=/data/workspace/reconcileflow/runs/compare-M/wap5
R=/data/workspace/reconcileflow/runs
OURS=/data/workspace/reconcileflow/reconcileflow/.venv/bin/python
export PYTHONPATH=$W/code/src:$W/code/m0-harness:$W/evidence
cd $W
LISTS="$R/evalr-M1-runs.txt $R/evalr-M2-runs.txt"
cat $LISTS | awk 'NF' > all-runs.txt
log() { echo "$(date -Is) $*" >> logs/pipeline.log; }

# 1. wait for the whole-cell runs
while pgrep -f "run_wap5.sh $R/compare-M/lives" >/dev/null; do sleep 60; done
log "cells done"

# 2. judge-format files, cell judgment
mkdir -p links-judge
for f in links/*.wap5.json; do n=$(basename $f .wap5.json)
	python3 scripts/to_judge_format.py $f links-judge/$n.wap5.json; done
taskset -c 4-7 $OURS evidence/judge_from_files.py links-judge wap5 4 $LISTS > judged/cells.json 2> logs/judge-cells.err
log "cells judged (exit $?)"

# 3. cells that did not finish
: > not-finished.txt
for n in $(cat cells.txt); do
	rc=$(grep -o 'exit [0-9]*' links/$n.wap5.status | awk '{print $2}')
	[[ $rc == 0 && -s links/$n.wap5.json ]] || echo "$n $rc" >> not-finished.txt
done
log "not finished: $(wc -l < not-finished.txt)"

# 4. both slice rules on those cells (slice lives checked equal to 8.27's, README)
awk '{print $1}' not-finished.txt > not-finished-names.txt
for rule in start full; do
	FIRST=0 N=4 scripts/run_wap5.sh $W/slices-$rule/lives $W/slices-$rule/links not-finished-names.txt
	log "slices $rule run"
done
for rule in start full; do
	input=$([[ $rule == start ]] && echo start-window || echo full-window)
	mkdir -p slices-$rule/links-judge
	for n in $(cat not-finished-names.txt); do
		f=slices-$rule/links/$n.wap5.json; [[ -s $f ]] || continue
		python3 scripts/to_judge_format.py $f slices-$rule/links-judge/$n.wap5.json
		run=$(awk -v n=$n '$1 ~ "/"n"$" {print $1}' all-runs.txt)
		taskset -c 4-7 $OURS evidence/slice_judge.py judge $run file:wap5 --input $input \
			--links slices-$rule/links-judge/$n.wap5.json > slices-$rule/judged/$n.wap5.json 2> logs/slice-$rule-$n.err
	done
	log "slices $rule judged"
done

# 5. second judge, finished agent cells (whole cells, as 8.27.9)
mkdir -p second-judge/links
for f in links-judge/*.wap5.json; do n=$(basename $f .wap5.json)
	grep -q "^$n " not-finished.txt || ln -sf $W/$f second-judge/links/$n.crosstrace.json; done
awk 'NR==FNR{x[$1]=1; next} {n=$1; sub(".*/","",n); if (!(n in x) && $2 != "none") print}' not-finished.txt all-runs.txt > second-judge/runs.txt
taskset -c 4-7 $OURS scripts/second_judge_wap5.py 4 second-judge/links second-judge/runs.txt > second-judge/second-judge-wap5.json 2> second-judge/second-judge-wap5.log
log "second judge done (exit $?)"

# 5b. second judge on WAP5's slice links (both rules) of the agent cells that did not finish (8.27.12)
awk 'NR==FNR{x[$1]=1; next} {n=$1; sub(".*/","",n); if ((n in x) && $2 != "none") print}' not-finished.txt all-runs.txt > second-judge/slice-runs.txt
if [[ -s second-judge/slice-runs.txt ]]; then
	taskset -c 4-7 $OURS scripts/slice_second_judge.py wap5 4 second-judge/slices-wap5.json second-judge/slice-runs.txt > second-judge/slices-wap5.txt 2> second-judge/slices-wap5.log
	log "second judge on slices done (exit $?)"
fi

# 6. tables
{ python3 scripts/aggregate.py judged/cells.json links cells.txt "whole cells"
  for rule in start full; do
	[[ -s not-finished-names.txt ]] && python3 scripts/aggregate.py slices-$rule/judged slices-$rule/links not-finished-names.txt "slices $rule-window (cells that did not finish)"
  done; } > table.md 2> logs/aggregate.err
log "tables done"
