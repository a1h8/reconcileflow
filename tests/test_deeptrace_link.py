"""DeepTrace's linking on the probe's lives (m0-harness/evidence/deeptrace):
spans are built from times only, and their answer (a parent request for each
call) is read back as request -> calls, the way WAP5's is read."""

import json
import os
import sys
from pathlib import Path

import pytest

HARNESS = Path(__file__).resolve().parents[1] / "m0-harness"
sys.path.insert(0, str(HARNESS / "evidence" / "deeptrace"))

import deeptrace_link as dl  # noqa: E402

LIVES = {
    "requests": [[10.0, 50.0], [60.0, 90.0]],
    "calls": [[20.0, 40.0], [70.0, 80.0]],
}


def test_requests_come_in_and_calls_go_out_of_one_process():
    spans = dl.span_jsons(LIVES)
    assert len(spans) == 4
    tags = [s["tag"]["ebpf_tag"] for s in spans]
    assert {t["tgid"] for t in tags} == {1}
    assert [t["direction"] for t in tags] == ["Ingress", "Ingress", "Egress", "Egress"]
    assert [t["endpoint"] for t in tags] == ["/", "/", "upstream", "upstream"]


def test_spans_carry_the_times_and_nothing_else():
    spans = dl.span_jsons(LIVES)
    first = spans[0]
    assert first["metric"]["start_time"] == 10.0
    assert first["metric"]["end_time"] == 50.0
    assert first["metric"]["duration"] == 40.0
    for s in spans:
        assert s["metric"]["req_size"] == 0
        assert s["metric"]["resp_size"] == 0
        assert s["content"] == {"req_content": "", "resp_content": ""}


def test_each_span_has_its_own_id_and_trace_id():
    spans = dl.span_jsons(LIVES)
    ids = [s["context"]["span_id"] for s in spans]
    assert ids == ["r0", "r1", "c0", "c1"]
    assert len({s["context"]["trace_id"] for s in spans}) == 4


def test_one_call_is_a_link_several_are_wrong_none_is_refused():
    parents = {0: 0, 1: 2, 2: 2, 3: None}
    got = dl.read_parents(4, parents)
    assert got == {"links": {0: 0}, "multi": {2: [1, 2]}, "none": [1, 3]}


def test_a_call_whose_parent_is_unknown_stops_the_reading():
    with pytest.raises(ValueError):
        dl.read_parents(2, {0: 5})


def test_the_result_is_what_the_judge_reads():
    got = dl.read_parents(2, {0: 0, 1: 1})
    back = json.loads(json.dumps(got))
    assert set(back) == {"links", "multi", "none"}


THEIRS = Path(
    os.environ.get(
        "DEEPTRACE_SERVER",
        "/data/workspace/reconcileflow/tools/deeptrace/src/server",
    )
)


def _theirs_runs():
    if not (THEIRS / "trace" / "association" / "src" / "deeptrace.py").exists():
        return False
    try:
        import scipy  # noqa: F401
    except ImportError:
        return False
    return True


needs_theirs = pytest.mark.skipif(not _theirs_runs(), reason="DeepTrace code or scipy absent")


@needs_theirs
def test_their_code_links_calls_that_do_not_overlap(tmp_path):
    got = dl.run(str(THEIRS), LIVES, tmp_path)
    assert got["links"] == {0: 0, 1: 1}
    assert got["multi"] == {} and got["none"] == []


@needs_theirs
def test_our_call_gives_what_a_direct_call_gives(tmp_path):
    lives = {
        "requests": [[0.0, 100.0], [10.0, 110.0], [200.0, 260.0]],
        "calls": [[20.0, 60.0], [30.0, 90.0], [210.0, 250.0]],
    }
    ours = dl.run(str(THEIRS), lives, tmp_path / "a")
    direct = dl.direct_parents(str(THEIRS), lives, tmp_path / "b")
    assert dl.read_parents(len(lives["requests"]), direct) == ours
    assert ours["links"].get(2) == 2
