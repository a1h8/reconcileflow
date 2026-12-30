"""Slices of a cell (m0-harness/evidence/slice_judge.py): the re-statement of
the judge must give the judge's own numbers on the whole cell, and both
input rules must judge the same requests."""

import sys
from pathlib import Path

import pytest

HARNESS = Path(__file__).resolve().parents[1] / "m0-harness"
sys.path.insert(0, str(HARNESS))
sys.path.insert(0, str(HARNESS / "evidence"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import probe_compare as pc  # noqa: E402
import probe_recipe as pr  # noqa: E402
import slice_judge as sj  # noqa: E402

from test_probe_recipe import busy  # noqa: E402

KEYS = ("judged", "right", "wrong", "refused", "unjudgeable")
METHODS = {
    "recipe_lattice": dict(sizes="lattice", locate=True),
    "recipe_no_size": dict(sizes="none", locate=True),
    "fcfs": dict(linker=pc.fcfs),
    "greedy_nesting": dict(linker=pc.greedy_nesting),
}


@pytest.mark.parametrize("rule", sj.RULES)
@pytest.mark.parametrize("method", METHODS)
def test_the_whole_cell_gives_the_judges_numbers(tmp_path, method, rule):
    cell = busy(n=80, spacing=400).write(tmp_path)
    ref = pr.judge(cell, "declared", **METHODS[method])
    ctx = sj.prepare(cell, method.startswith("recipe"))
    S, C, J = sj.select(ctx, True, rule)
    linked, status, _ = sj.run(ctx, S, C, method)
    mine = sj.summary(sj.outcomes(ctx, J, linked, status))
    assert ref["judged"] > 0
    assert {k: mine[k] for k in KEYS} == {k: ref[k] for k in KEYS}


def test_both_rules_judge_the_same_requests(tmp_path):
    ctx = sj.prepare(busy(n=80, spacing=400).write(tmp_path), False)
    (s1, c1, j1), (s2, c2, j2) = (sj.select(ctx, False, r) for r in sj.RULES)
    assert j1 == j2 == s1 and j1
    assert set(j1) <= set(s2)
    starts = {ctx["calls"][j].start for j in c1}
    lo = min(ctx["requests"][i].start for i in j1)
    assert all(s >= lo for s in starts)
    for j in c2:  # every call of the full window lies in some input request
        x = ctx["calls"][j]
        assert any(
            ctx["requests"][i].start <= x.start and x.end <= ctx["requests"][i].end for i in s2
        )


def test_an_unknown_rule_is_refused(tmp_path):
    ctx = sj.prepare(busy(n=20).write(tmp_path), False)
    with pytest.raises(SystemExit):
        sj.select(ctx, False, "other")
