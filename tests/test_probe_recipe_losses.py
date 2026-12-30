"""Where the probe lost events (phase 4 spec 8.18), each test written for a
mutant that survived the mutation audit of 2026-11-17 (T8): holes inside a
stream and at its edges, the reader's close, the zones and the exchanges a
hole damages, the losses the probe declared, K2b's declared intervals and the
check that a cell has no more holes than declared losses."""

import sys
from pathlib import Path

HARNESS = Path(__file__).resolve().parents[1] / "m0-harness"
sys.path.insert(0, str(HARNESS))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import probe_recipe as pr  # noqa: E402

from test_probe_recipe import FU, HOP, T0, Cell, busy, proxy_reads_on, upstream  # noqa: E402

# -- holes in a stream ----------------------------------------------------------------


def test_a_cell_with_nothing_lost_has_no_hole():
    assert pr.seq_holes(busy(n=40, spacing=500).probe) == []


def test_a_stream_through_the_wrap_of_tcp_numbers_has_no_hole():
    c = Cell()
    c.open(50_000, HOP, T0, base=2**32 - 2_000)
    c.open(60_000, FU, T0 + 10, base=2**32 - 2_000)
    for k in range(20):
        c.request(k, 50_000, 60_000, T0 + 10_000 + 1_000 * k)
    for r in c.probe:
        r["seq"] %= 2**32  # what the probe records: numbers wrap at 2**32
    assert pr.seq_holes(c.probe) == []


def test_a_hole_inside_a_stream_is_no_edge_and_one_at_its_end_is():
    c = busy(n=40, spacing=500)
    c.probe.remove([r for r in c.probe if proxy_reads_on(50_001)(r)][5])
    (inside,) = pr.seq_holes(c.probe)
    assert inside.edge is False
    answers = [
        r
        for r in c.probe
        if r["server_port"] == HOP
        and r["client_port"] == 50_003
        and r.get("dir") == "s2c"
        and r["kind"] == "send"
    ]
    c.probe.remove(answers[-1])
    edges = [h for h in pr.seq_holes(c.probe) if h.conn == (50_003, HOP)]
    assert [h.edge for h in edges] == [True]


def test_a_direction_one_side_never_saw_is_an_edge_hole():
    c = busy(n=40, spacing=500)
    c.probe[:] = [r for r in c.probe if not proxy_reads_on(50_001)(r)]
    (hole,) = pr.seq_holes(c.probe)
    assert (hole.conn, hole.way, hole.kind, hole.edge) == ((50_001, HOP), "c2s", "recv", True)


def test_the_side_that_starts_later_lost_its_first_event():
    c = busy(n=40, spacing=500)
    c.probe.remove(next(r for r in c.probe if proxy_reads_on(50_001)(r)))
    (hole,) = pr.seq_holes(c.probe)
    assert (hole.kind, hole.edge) == ("recv", True)
    c = busy(n=40, spacing=500)
    c.probe.remove(upstream(c, 60_001, "c2s", "send", 2)[0])
    (hole,) = pr.seq_holes(c.probe)
    assert (hole.conn, hole.kind, hole.edge) == ((60_001, FU), "send", True)


def test_bytes_sent_at_the_very_instant_the_reader_closes_are_a_hole():
    c = busy(n=40, spacing=500)
    st = c.conns[50_001, HOP]
    t = T0 + 100_000
    c._ev("send", 50_001, HOP, st["s2c"], 24, t, 2, s2c=True)
    c._ev("close", 50_001, HOP, 0, 0, t, 1)
    (hole,) = pr.seq_holes(c.probe)
    assert hole.conn == (50_001, HOP) and hole.end == t


def test_the_one_byte_close_artifact_on_a_stream_of_two_reads_is_not_a_hole():
    c = Cell()
    c.open(50_000, HOP, T0)
    c.open(60_000, FU, T0 + 10)
    c.request(0, 50_000, 60_000, T0 + 1_000)  # the hello's read and one request's
    reads = [r for r in c.probe if proxy_reads_on(50_000)(r)]
    assert len(reads) == 2
    reads[-1]["seq"] += 1  # recorded before bbfa835: the read that took the FIN
    assert pr.seq_holes(c.probe) == []


# -- what a hole damages --------------------------------------------------------------


def exchange(span):
    return pr.Exchange((60_001, FU), 1, span[0], span[1], (), 0, span, 0)


def test_an_exchange_that_meets_a_hole_at_an_exact_instant_is_damaged():
    hole = pr.Hole((60_001, FU), 100, 200, False, "s2c", "recv", 100, 200, 0)
    calls = [exchange((50, 100)), exchange((200, 250)), exchange((201, 250)), exchange((0, 99))]
    zones, dr, dc, unlocated = pr.locate_losses(
        [], HOP, FU, [], calls, [(0, 1_000, 1)], holes=[hole]
    )
    assert (zones, dr, dc, unlocated) == ([(100, 200)], set(), {0, 1}, [])


def test_intervals_apart_do_not_meet_between_them_and_one_starting_at_the_bound_does():
    union = pr._Union([(0, 10), (20, 30)])
    assert not union.meets(15, 15)
    assert union.meets(-5, 0) and union.meets(30, 40) and union.meets(10, 20)


# -- the losses the probe declared, and K2b's -----------------------------------------------


def test_drop_records_that_never_grow_declare_nothing():
    rows = [{"kind": "drops", "timestamp_ns": T0 + k, "drops": 0} for k in range(5)]
    assert pr._declared(rows) == []


def test_a_declared_loss_counts_what_the_drop_records_grew_by():
    marks = [(T0, 0), (T0 + 10, 2), (T0 + 20, 2), (T0 + 30, 5)]
    rows = [{"kind": "drops", "timestamp_ns": t, "drops": n} for t, n in marks]
    assert pr._declared(rows) == [(T0, T0 + 10, 2), (T0 + 20, T0 + 30, 3)]


def test_k2b_without_drop_records_declares_each_removed_event_over_all_time():
    rows = busy(n=40, spacing=500).probe
    kept, declared = pr._dropped(rows, 50, 1)
    gone = [r for r in rows if r not in kept]
    assert len(gone) == len(declared) > 0
    assert all(lo <= r["timestamp_ns"] <= hi for r in gone for lo, hi in declared)


# -- the cell's own check, and the report -------------------------------------------------


def lose_one_read(tmp_path, drops):
    c = busy(n=200, spacing=500)
    lost = [r for r in c.probe if proxy_reads_on(50_001)(r)][20]
    c.probe.remove(lost)
    return c.write(tmp_path, drops=drops), lost


def test_one_hole_for_one_declared_loss_is_a_valid_cell(tmp_path):
    cell, lost = lose_one_read(tmp_path, [(T0, 0), (lost_at := T0 + 2**40, 1)])
    report = pr.judge(cell, "declared", locate=True)
    assert lost_at > lost["timestamp_ns"] and report["holes_exceed_drops"] is False


def test_a_hole_inside_a_stream_without_any_declared_loss_is_an_invalid_cell(tmp_path):
    cell, _ = lose_one_read(tmp_path, [(T0, 0)])
    assert pr.judge(cell, "declared", locate=True)["holes_exceed_drops"] is True


def test_holes_at_the_edges_are_not_counted_against_the_declared_losses(tmp_path):
    c = busy(n=200, spacing=500)
    c.probe.remove([r for r in c.probe if proxy_reads_on(50_001)(r)][-1])  # its last read
    report = pr.judge(c.write(tmp_path, drops=[(T0, 0)]), "declared", locate=True)
    assert report["holes_exceed_drops"] is False


def test_the_report_counts_the_damaged_requests_and_calls(tmp_path):
    # One read of a request and one read of a call's answer lost: both kinds
    # of exchange damaged, so the count is a sum, whatever the order.
    c = busy(n=200, spacing=500)
    c.probe.remove([r for r in c.probe if proxy_reads_on(50_001)(r)][20])
    c.probe.remove(upstream(c, 60_002, "s2c", "recv", 2)[30])
    cell = c.write(tmp_path, drops=[(T0, 0), (T0 + 2**40, 2)])
    rows = list(pr._jsonl(cell / "probe.jsonl"))
    requests, calls = pr.lives(rows, HOP, FU)
    _, dr, dc, _ = pr.locate_losses(rows, HOP, FU, requests, calls, pr._declared(rows))
    assert dr and dc
    report = pr.judge(cell, "declared", locate=True)
    assert report["damaged"] == len(dr) + len(dc)
