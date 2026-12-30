"""Bounds of the recipe's rules (phase 4 spec 8.12, 8.17, 8.22), each test
written for a mutant that survived the mutation audit of 2026-11-17: exact
edges of the size window and signature, of a declared loss, and of what the
size rules are learnt from."""

from reconcileflow.correlation.assignment import Status
from reconcileflow.correlation.recipe import (
    Lattice,
    Recipe,
    Sizes,
    learn_lattice,
    learn_recipe,
    learn_window,
    recipe_links,
)
from reconcileflow.correlation.timing import Timed

HOP = "hop -> back"
ONE = Recipe("hop", (HOP,), (), 0, "declared")


def req(seq, start, end):
    return Timed("in", seq, "hop", "inbound", start, end)


def call(seq, start, end):
    return Timed(HOP, seq, "hop", "outbound", start, end)


def linked(result):
    return {x.upstream: x.downstream for x in result.links}


# -- T1: a signature whose lowest gap is not a multiple of half its step -------------


def test_the_signature_holds_exactly_the_gaps_on_its_step_from_its_low_end():
    lattice = Lattice(-30, 60, 22)
    assert {g for g in range(-100, 100) if g in lattice} == {-30, -8, 14, 36, 58}


# -- T2: the size window includes both of its ends ----------------------------------


def test_a_true_link_at_either_end_of_the_window_is_kept():
    # Both calls lie inside both requests; only sizes tell them apart, and
    # each request's own gap sits exactly on one end of the window.
    requests = [req(0, 0, 1000), req(1, 10, 1010)]
    calls = [call(0, 100, 400), call(1, 200, 500)]
    sizes = Sizes(
        inbound={("in", 0): 100, ("in", 1): 200},
        outbound={HOP: {(HOP, 0): 80, (HOP, 1): 200}},  # gaps 20 (high end), 0 (low end)
        windows={HOP: (0, 20)},
    )
    result = recipe_links(requests, {HOP: calls}, ONE, sizes=sizes)
    assert linked(result) == {("in", 0): (HOP, 0), ("in", 1): (HOP, 1)}


# -- T3: a group that meets a declared loss at an exact instant is refused --------------


def test_a_loss_that_starts_where_the_group_ends_refuses_it():
    result = recipe_links([req(0, 0, 1000)], {HOP: [call(0, 100, 400)]}, ONE, lossy=[(1000, 1200)])
    assert linked(result) == {}
    assert {u.status for u in result.undecided} == {Status.INCOMPLETE}


def test_a_loss_that_ends_where_the_group_starts_refuses_it():
    result = recipe_links([req(0, 0, 1000)], {HOP: [call(0, 100, 400)]}, ONE, lossy=[(-200, 0)])
    assert linked(result) == {}
    assert {u.status for u in result.undecided} == {Status.INCOMPLETE}


# -- T4: what the window and the signature are learnt from ---------------------------


def gaps_links(gaps):
    """One link per gap: request i answered 1000 + gap, its call 1000."""
    links = [(("in", i), (HOP, i)) for i in range(len(gaps))]
    inbound = {("in", i): 1000 + g for i, g in enumerate(gaps)}
    outbound = {(HOP, i): 1000 for i in range(len(gaps))}
    return links, inbound, outbound


def test_a_window_needs_its_minimum_of_links_and_no_more():
    assert learn_window(*gaps_links([0, 22] * 100)) == (-32, 54)  # 200 links: enough
    assert learn_window(*gaps_links([0, 22] * 99 + [0])) is None  # 199


def test_a_window_spread_over_exactly_its_span_is_learnt():
    assert learn_window(*gaps_links([0, 256] * 100)) == (-32, 288)
    assert learn_window(*gaps_links([0, 257] * 100)) is None


def test_the_spread_of_a_window_is_measured_between_its_gaps_not_from_zero():
    # Gaps far from zero but close to each other: a window.
    assert learn_window(*gaps_links([1000, 1100] * 100)) == (968, 1132)


def test_a_signature_ignores_links_whose_sizes_are_not_known():
    links, inbound, outbound = gaps_links([0, 22, 44] * 100)
    links.append((("in", "unknown"), (HOP, 0)))  # its request's size is not known
    assert learn_lattice(links, inbound, outbound) == Lattice(-22, 66, 22)


def test_a_signature_needs_a_step_of_at_least_eight_bytes():
    assert learn_lattice(*gaps_links([0, 8] * 100)) == Lattice(-32, 40, 8)
    assert learn_lattice(*gaps_links([0, 7] * 100)) is None


def test_the_signature_ends_on_its_step_inside_the_window():
    # Window (-32, 76) from gaps {0, 22, 44}: on the step of 22 from 0, the
    # highest gap inside it is 66, not past the window's end.
    lattice = learn_lattice(*gaps_links([0, 22, 44] * 100))
    assert (lattice.low, lattice.high) == (-22, 66)


# -- survivors of mutmut once recipe.py entered its scope (2026-11-18) ----------------

BACK, SIDE = "hop -> back", "hop -> side"
TWO = Recipe("hop", (BACK, SIDE), ((BACK, SIDE),), 0, "declared")


def hcall(hop, seq, start, end):
    return Timed(hop, seq, "hop", "outbound", start, end)


def test_the_order_of_two_calls_forces_what_matching_alone_leaves_open():
    # A's only side call starts at 150: its back call must end by then, which
    # leaves it x0 (ending exactly at 150), and B takes x1 on the next round.
    # Matching alone settles the side calls, never the back ones.
    requests = [req(0, 0, 500), req(1, 10, 1010)]
    calls = {
        BACK: [hcall(BACK, 0, 20, 150), hcall(BACK, 1, 300, 400)],
        SIDE: [hcall(SIDE, 0, 150, 450), hcall(SIDE, 1, 600, 900)],
    }
    result = recipe_links(requests, calls, TWO)
    assert {(x.where, x.upstream): x.downstream for x in result.links} == {
        (BACK, ("in", 0)): (BACK, 0),
        (SIDE, ("in", 0)): (SIDE, 0),
        (BACK, ("in", 1)): (BACK, 1),
        (SIDE, ("in", 1)): (SIDE, 1),
    }


def test_an_order_is_learnt_from_calls_that_follow_each_other_exactly():
    examples = [
        (req(k, 0, 1000), {BACK: [hcall(BACK, k, 10, 300)], SIDE: [hcall(SIDE, k, 300, 600)]})
        for k in range(20)
    ]
    recipe = learn_recipe("hop", examples, "test")
    assert recipe.order == ((BACK, SIDE),)


def test_the_signature_ends_on_its_step_counted_from_its_first_gap():
    lattice = learn_lattice(*gaps_links([10, 32, 54] * 100))
    assert lattice == Lattice(-12, 76, 22)


def test_a_signature_takes_the_span_it_is_given():
    gaps = [0, 300] * 100
    assert learn_lattice(*gaps_links(gaps)) is None
    assert learn_lattice(*gaps_links(gaps), span=400) == Lattice(0, 300, 300)


def test_a_hop_with_no_call_at_all_leaves_every_request_without_a_candidate():
    result = recipe_links([req(0, 0, 100)], {}, ONE)
    assert result.links == ()
    assert [(u.side, u.status) for u in result.undecided] == [("inbound", Status.NO_CANDIDATE)]


def test_a_hop_with_no_known_size_removes_no_option():
    sizes = Sizes(inbound={("in", 0): 100}, outbound={}, windows={HOP: (0, 20)})
    result = recipe_links([req(0, 0, 100)], {HOP: [call(0, 10, 50)]}, ONE, sizes=sizes)
    assert linked(result) == {("in", 0): (HOP, 0)}


def test_groups_after_a_refused_group_are_still_decided():
    requests = [
        req(0, 0, 100),
        req(1, 5, 105),  # incomplete: two requests, one call
        req(2, 1000, 1100),
        req(3, 1005, 1105),
        req(4, 1020, 1500),  # no complete assignment
        req(5, 5000, 5100),  # alone, with its call
    ]
    calls = [
        call(0, 20, 50),
        call(1, 1030, 1040),
        call(2, 1200, 1210),
        call(3, 1300, 1310),
        call(4, 5020, 5050),
    ]
    result = recipe_links(requests, {HOP: calls}, ONE)
    assert linked(result) == {("in", 5): (HOP, 4)}
    by = {u.observation: u.status for u in result.undecided if u.side == "inbound"}
    assert by[("in", 0)] == by[("in", 1)] == Status.INCOMPLETE
    assert by[("in", 2)] == by[("in", 3)] == by[("in", 4)] == Status.NO_SOLUTION


def test_every_request_without_a_candidate_is_reported():
    result = recipe_links([req(0, 0, 100), req(1, 200, 300)], {HOP: [call(0, 500, 600)]}, ONE)
    assert sorted((u.observation, u.side, u.status) for u in result.undecided) == [
        ((HOP, 0), "outbound", Status.NO_CANDIDATE),
        (("in", 0), "inbound", Status.NO_CANDIDATE),
        (("in", 1), "inbound", Status.NO_CANDIDATE),
    ]


def test_calls_left_undecided_are_reported_on_their_side_with_their_reason():
    # Two interchangeable requests: both calls ambiguous.
    requests = [req(0, 0, 1000), req(1, 10, 1010)]
    calls = [call(0, 100, 400), call(1, 200, 500)]
    result = recipe_links(requests, {HOP: calls}, ONE)
    assert {
        (u.observation, u.side, u.status) for u in result.undecided if u.side == "outbound"
    } == {
        ((HOP, 0), "outbound", Status.AMBIGUOUS),
        ((HOP, 1), "outbound", Status.AMBIGUOUS),
    }
    # The same calls, a window that fits neither: the whole group refused.
    sizes = Sizes(
        inbound={("in", 0): 100, ("in", 1): 200},
        outbound={HOP: {(HOP, 0): 100, (HOP, 1): 200}},
        windows={HOP: (500, 600)},
    )
    result = recipe_links(requests, {HOP: calls}, ONE, sizes=sizes)
    assert {
        (u.observation, u.side, u.status) for u in result.undecided if u.side == "outbound"
    } == {
        ((HOP, 0), "outbound", Status.SIZE_MISMATCH),
        ((HOP, 1), "outbound", Status.SIZE_MISMATCH),
    }


def test_a_call_its_size_leaves_alone_near_a_loss_is_refused_as_incomplete():
    # The loss touches the call: no request may take it by its size, which
    # is the loss's doing, not the window's.
    sizes = Sizes(inbound={("in", 0): 100}, outbound={HOP: {(HOP, 0): 0}}, windows={HOP: (0, 20)})
    result = recipe_links(
        [req(0, 0, 1000)], {HOP: [call(0, 100, 200)]}, ONE, lossy=[(150, 160)], sizes=sizes
    )
    assert ((HOP, 0), "outbound", Status.INCOMPLETE) in {
        (u.observation, u.side, u.status) for u in result.undecided
    }


def test_a_forced_link_carries_no_weight_and_nothing_is_dropped_as_a_duplicate():
    result = recipe_links([req(0, 0, 100)], {HOP: [call(0, 10, 50)]}, ONE)
    assert [x.weight for x in result.links] == [0]
    assert result.duplicates_dropped == 0


def test_no_recipe_is_learnt_when_no_hop_is_made_exactly_once_every_time():
    examples = [
        (req(k, 0, 1000), {BACK: [hcall(BACK, k, 10, 300)] * (1 + k % 2)}) for k in range(20)
    ]
    assert learn_recipe("hop", examples, "test") is None


def test_a_call_that_starts_after_the_request_ended_is_no_candidate():
    """Even stamped with an end before its start, where the end alone would
    let it in: the search is bounded by the call's start too."""
    own, late = call(0, 10, 90), call(1, 200, 50)
    assert linked(recipe_links([req(0, 0, 100)], {HOP: [own, late]}, ONE)) == {("in", 0): (HOP, 0)}
