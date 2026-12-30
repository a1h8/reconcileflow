#!/usr/bin/env bash
# The one command for an independent rerun (see INDEPENDENT-RERUN.md):
#
#   bash independent_rerun.sh <replay-folder> [procs] [--quick]
#
# Checks that the folder is the published one, runs replay.sh (or, with
# --quick, the main judgment on four cells) and writes a report to send back:
# <replay-folder>/report-<UTC time>.txt. Nothing is installed or sent. The
# report holds no user or host name. Exit 0 only if everything is the same.
set -uo pipefail
# The folder's two lists of checksums, fixed here so that the folder cannot be
# changed after this commit without being noticed.
MANIFEST_SHA=1ffbafa3c0398336a98a9119df2ffdcd4be992f43b6315da41fb0e6c2e84fcc3
EXPECTED_SHA=c614d0bb25e5dda09e6d1d07bc99007cae7260c580a8149b6906476fd2015daa
QUICK_CELLS="evalr-M1-none-c20-load0 evalr-M1-beyla-c100-load0 evalr-M2-obi-c200-load4 evalr-M2-none-c800-load0"

die() { echo "error: $*" >&2; exit 2; }
quick=0 args=()
for a in "$@"; do if [[ $a == --quick ]]; then quick=1; else args+=("$a"); fi; done
((${#args[@]} >= 1)) || die "usage: $0 <replay-folder> [procs] [--quick]"
D=$(cd "${args[0]}" 2>/dev/null && pwd) || die "${args[0]}: no such folder"
P=${args[1]:-4}
[[ $P =~ ^[1-9][0-9]*$ ]] || die "procs must be a number: $P"
export PY=${PY:-python3} PYTHONDONTWRITEBYTECODE=1
cd "$(dirname "$0")/.." || exit 2
for tool in sha256sum xargs cmp awk git "$PY"; do command -v "$tool" >/dev/null || die "$tool is missing"; done
"$PY" -c 'import sys; sys.exit(sys.version_info < (3, 11))' || die "Python 3.11 or later is needed"

sha() { sha256sum "$1" | cut -d' ' -f1; }
[[ $(sha "$D/MANIFEST.sha256") == "$MANIFEST_SHA" ]] || die "MANIFEST.sha256 is not the published one"
[[ $(sha "$D/EXPECTED.sha256") == "$EXPECTED_SHA" ]] || die "EXPECTED.sha256 is not the published one"
(cd "$D" && sha256sum --quiet -c EXPECTED.sha256) || die "expected results or links do not match EXPECTED.sha256"

stamp=$(date -u +%Y%m%dT%H%M%SZ)
report=$D/report-$stamp.txt
# Never mix with the results of an earlier run.
[[ -e $D/replayed ]] && mv "$D/replayed" "$D/replayed-before-$stamp"
mkdir -p "$D/replayed"

quick_run() {
	local list=$D/replayed/quick.txt c
	for c in $QUICK_CELLS; do
		awk -v c="$c-" -v d="$D/cells" 'index($1, c) == 1 {print d "/" $1, $2, $3, $4}' "$D/runs-M1.txt" "$D/runs-M2.txt"
	done >"$list"
	[[ $(wc -l <"$list") == 4 ]] || { echo "error: the four cells were not found"; return 2; }
	awk '{sub(".*/", "", $1); print $1}' "$list" | while read -r c; do grep -F "$c/" "$D/MANIFEST.sha256"; done |
		(cd "$D/cells" && sha256sum --quiet -c -) || { echo "error: a cell does not match MANIFEST.sha256"; return 2; }
	PYTHONPATH=../src:.:evidence "$PY" evidence/main_judgment.py "$P" "$list" >"$D/replayed/main-quick.json" || return 2
	"$PY" - "$D/replayed/main-quick.json" "$D/expected/main-judgment.json" <<'EOF'
import json, sys
new, old = (json.load(open(p)) for p in sys.argv[1:3])
old = {r["run"]: r for r in old}
differ = 0
for r in new:
    same = r == old[r["run"]]
    differ += not same
    print("SAME " if same else "DIFF ", r["run"], f"judged {r['judged']}, wrong {r['wrong']}")
print(differ, "cell(s) differ")
sys.exit(differ > 0)
EOF
}

{
	echo "independent rerun, $( ((quick)) && echo 'QUICK (four cells, main judgment only)' || echo full)"
	echo "started  $(date -u +%FT%TZ)"
	echo "commit   $(git rev-parse HEAD)"
	changed=$(git status --porcelain | wc -l)
	echo "changed or added files in the clone: $changed"
	echo "python   $("$PY" -c 'import platform; print(platform.python_implementation(), platform.python_version())')"
	echo "system   $(uname -srm)"
	echo "cpu      $(awk -F': ' '/model name/ {print $2; exit}' /proc/cpuinfo 2>/dev/null), $(nproc) cores, $P used"
	echo
	if ((quick)); then quick_run; else bash evidence/replay.sh "$D" "$P"; fi
	rc=$?
	echo
	echo "sha256 of the results obtained:"
	(cd "$D/replayed" && find . -maxdepth 1 -name '*.json' | sort | xargs -r sha256sum)
	echo
	echo "finished $(date -u +%FT%TZ)"
	if ((rc == 0 && changed == 0)); then
		echo "VERDICT: everything run gives the recorded results"
	elif ((rc == 0)); then
		echo "VERDICT: same results, but the clone was changed: not an independent rerun"
		rc=1
	else
		echo "VERDICT: NOT the same (exit $rc); see the lines above"
	fi
	exit $rc
} 2>&1 | tee "$report"
rc=${PIPESTATUS[0]}
echo "report: $report"
exit "$rc"
