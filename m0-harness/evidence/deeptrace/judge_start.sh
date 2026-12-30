#!/usr/bin/env bash
# DeepTrace start slices: WAP5's judges unchanged (../wap5/evidence, code 80c814f).
# view/ gives them the file names they expect (".wap5" is only a name there).
set -uo pipefail
D=/data/workspace/reconcileflow/runs/compare-M/deeptrace; W=$D/../wap5
export OURS=/data/workspace/reconcileflow/reconcileflow/.venv/bin/python W D V=$D/view
export PYTHONPATH=$W/code/src:$W/code/m0-harness:$W/evidence PYTHONDONTWRITEBYTECODE=1
mkdir -p $V/slices-start/{links,links-judge,judged} $V/logs
ln -sfn $W/slices-start/lives $V/slices-start/lives
for n in $(cat $W/cells.txt); do
	for e in json status time; do ln -sf $D/slices-start/links/$n.deeptrace.$e $V/slices-start/links/$n.wap5.$e; done
	python3 $W/scripts/to_judge_format.py $V/slices-start/links/$n.wap5.json $V/slices-start/links-judge/$n.wap5.json
done
sed 's|^W = M / "wap5"$|W = M / "deeptrace/view"|' $W/scripts/slice_second_judge.py > $V/slice_second_judge.py
diff $W/scripts/slice_second_judge.py $V/slice_second_judge.py
one() { n=$(basename $1); $OURS $W/evidence/slice_judge.py judge $1 file:wap5 --input start-window \
	--links $V/slices-start/links-judge/$n.wap5.json > $V/slices-start/judged/$n.wap5.json 2> $V/logs/$n.err || echo "FAIL $n"; }
export -f one
awk 'NF{print $1}' $W/all-runs.txt | xargs -P 4 -I{} bash -c 'one {}' &
awk '$2 != "none"' $W/all-runs.txt > $V/agent-runs.txt
$OURS $V/slice_second_judge.py wap5 3 $V/second-judge.json $V/agent-runs.txt > $V/second-judge.txt 2> $V/logs/second-judge.err &
# control: a WAP5 slice judged before must come out the same
c=evalr-M1-beyla-c800-load4-083856; r=$(awk -v n=$c '$1 ~ "/"n"$"{print $1}' $W/all-runs.txt)
$OURS $W/evidence/slice_judge.py judge $r file:wap5 --input start-window --links $W/slices-start/links-judge/$c.wap5.json > $V/control.json
python3 - $V/control.json $W/slices-start/judged/$c.wap5.json <<'P'
import json,sys
a,b=(json.load(open(f)) for f in sys.argv[1:])
for d in(a,b): d.pop("method_cpu_seconds")
print("control equal:",a==b)
P
wait
python3 $W/scripts/aggregate.py $V/slices-start/judged $V/slices-start/links $W/cells.txt "(DeepTrace) slices start-window" | sed 's/^## WAP5 (DeepTrace)/## DeepTrace, times only,/' > $D/table-start.md
cat $D/table-start.md $V/second-judge.txt; head -5 $V/logs/second-judge.err
