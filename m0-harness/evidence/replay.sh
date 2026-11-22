#!/usr/bin/env bash
# Replay every check behind the recipe's verdict on days M1 and M2, on
# another machine, and compare each result with the one recorded on the
# evaluation machine. Run from m0-harness/ of the commit under test:
#
#   evidence/replay.sh <replay-dir> [procs]
#
# <replay-dir> holds what the evaluation machine handed over (see
# evidence/README.md, "Independent replay"):
#   cells/<run-name>/n1/...   the 60 cells (probe.jsonl, lg.jsonl, fu.jsonl,
#                             agent.out, cell.json)
#   MANIFEST.sha256           sha256 of every cell file, checked first
#   runs-M1.txt runs-M2.txt   "<run-name> <agent> <c> <load>" per cell
#   expected/*.json           the results recorded on the evaluation machine
#   links/*.crosstrace.json   the CrossTrace-like links (judged here; to
#                             recompute them, see run_elsewhere.sh)
# Needs: python >= 3.11 with this repository installed (pip install -e .),
# sha256sum. Writes to <replay-dir>/replayed/. Prints SAME or DIFF per check
# and exits non-zero on any DIFF or on a manifest mismatch.
set -uo pipefail
die() { echo "error: $*" >&2; exit 2; }
(($# >= 1)) || die "usage: $0 <replay-dir> [procs]"
D=$(cd "$1" && pwd) || die "$1: no such directory"
P=${2:-4}
[[ -f evidence/replay.sh ]] || die "run from m0-harness/"
PY=${PY:-python3}
OUT=$D/replayed
mkdir -p "$OUT"

echo "commit $(git rev-parse HEAD 2>/dev/null || echo unknown)"
echo "probe_recipe.py $(sha256sum probe_recipe.py | cut -d' ' -f1)"
(cd "$D/cells" && sha256sum --quiet -c "$D/MANIFEST.sha256") || die "the cells do not match MANIFEST.sha256"
echo "cells: MANIFEST.sha256 checked"

# The lists name cells by their directory under cells/.
for day in M1 M2; do
	awk -v d="$D/cells" '{print d "/" $1, $2, $3, $4}' "$D/runs-$day.txt" >"$OUT/runs-$day.txt"
done
L="$OUT/runs-M1.txt $OUT/runs-M2.txt"
export PYTHONPATH=../src:.:evidence

# Results name cells by their run directory's last part; nothing else in them
# depends on where the cells lie.
fails=0
same() {
	if cmp -s "$1" "$2"; then echo "SAME  $3"; else echo "DIFF  $3"; fails=$((fails + 1)); fi
}
$PY evidence/main_judgment.py "$P" $L >"$OUT/main.json"
same "$OUT/main.json" "$D/expected/main-judgment.json" "main judgment (982,478 judged, 0 wrong)"
$PY evidence/conditions.py "$D/expected/main-judgment.json" "$P" $L >"$OUT/conditions.json"
same "$OUT/conditions.json" "$D/expected/conditions.json" "conditions (true links outside the size rule; truth by the clock)"
$PY evidence/second_judge.py "$P" $L >"$OUT/second-judge.json"
same "$OUT/second-judge.json" "$D/expected/second-judge.json" "second judge (0 disagreements)"
$PY evidence/second_judge.py --first-pass "$P" $L >"$OUT/second-judge-first-pass.json"
same "$OUT/second-judge-first-pass.json" "$D/expected/second-judge-first-pass.json" "second judge, first pass"
$PY evidence/validate_end_order.py "$P" $L >"$OUT/validate-end-order.json"
same "$OUT/validate-end-order.json" "$D/expected/validate-end-order.json" "validation of the end order"
$PY evidence/judge_from_files.py "$D/links" crosstrace "$P" $L >"$OUT/crosstrace.json"
same "$OUT/crosstrace.json" "$D/expected/crosstrace.json" "CrossTrace-like links, judged"
$PY evidence/compare_methods.py "$P" $L >"$OUT/methods.json"
# Run times differ from machine to machine: compared without them.
if $PY - "$OUT/methods.json" "$D/expected/methods.json" <<'EOF'; then echo "SAME  other methods (run times left out)"; else echo "DIFF  other methods"; fails=$((fails + 1)); fi
import json, sys
strip = lambda c: {**c, "methods": {k: {f: v for f, v in m.items() if f != "seconds"} for k, m in c["methods"].items()}}
new, old = (json.load(open(p)) for p in sys.argv[1:3])
sys.exit(0 if [strip(c) for c in new] == [strip(c) for c in old] else 1)
EOF
echo "$fails check(s) differ"
exit $((fails > 0))
