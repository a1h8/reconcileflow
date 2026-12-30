# Recipe on the probe's events: evaluation verdict

> **Not yet independently verified.** These results come from our own machine and
> our own hands. Nobody outside the project has rerun them yet. To do so, follow
> [the guide](../m0-harness/evidence/INDEPENDENT-RERUN.md).

Status: 2026-11-15. Verdict of the two dedicated evaluation days `evalr-M1` and
`evalr-M2`, judged under a protocol written before any evaluation data. The run
data stays on the evaluation machine (`runs/`, not in the repository).

## What was judged

Inside one relay, the stream probe sees the relay's inbound requests and
outbound calls. The recipe links each inbound request to the outbound call it
caused, using only what the probe sees:

- a **declared** recipe ("each request makes one call upstream"), which an
  operator knows about their chain; no ground truth is used to link;
- a **size signature** learnt without ground truth from the relay's own
  traffic: the response sizes a relay forwards differ from what it received
  only by a few fixed steps (here 22 bytes, one TLS 1.3 record). When no
  signature is learnt, a plain size window is used instead;
- probe losses, when there are any, are **located** and contained to their
  neighbourhood.

Ground truth (load-gen's ranks, fake-upstream's records) is used only to judge.

Code: commit `bea4bc6` on `correlation-phase4`, identical on both days; the
judging tool `m0-harness/probe_recipe.py` (sha256 `c6edde90…`) is the one from
that commit. Judged with `probe_recipe.py --series <runs-list> --lattice`.

## Cells

30 cells per day, two days (60 cells): no agent, Beyla, OBI × concurrency 20,
100, 200, 400, 800 × CPU load 0 and 4 extra busy cores. 30,000 requests per
cell through one Traefik hop over TLS 1.3 and HTTP/1.1; the second half of each
cell is judged. The agent binaries were checked identical on both days, and the
series script refused to start beside IDEs or containers.

## Criteria (per valid cell) and controls

1. **0 wrong links** (hard);
2. **0 causality violations** (a call outside its request's lifetime);
3. **coverage ≥ 99.0 %** on every cell without declared losses, agent cells
   included.

Controls on every cell, all required to show **0 wrong links**: K2b (50 ‰ of
probe events removed and declared lost, seeds 1-3), K2c (1 ‰, seeds 1-3), K6
(size window shifted by 1,000 bytes), K7 (signature shifted by half a step).
K5 is the judge's negative control: with the truth shifted by one rank, the
judge must see ≥ 99 % wrong links, or no verdict is given.

## Result: held

**60 cells valid, 60 `ok`; verdict "held" on each day and on both days.**

- 0 wrong links and 0 causality violations on all 60 cells; no declared probe
  loss; ranks matched everywhere.
- Lowest coverage: 99.89 % (OBI, c800, load 4, day 2), 99.93 % (Beyla, c800,
  load 4, day 2), 99.95 % (Beyla, c800, load 4, day 1). Every other cell:
  99.97-100 %.
- K2b, K2c, K6, K7: no wrong link. K5: the judge sees the injected errors.
- Refused requests: 61 in total, all `AMBIGUOUS` (two candidates left), none
  `SIZE_MISMATCH`; 51 of them in the c800 cells with an agent.
- Signatures learnt: step 22 bytes and upper bound 88 everywhere; two cells
  (no agent, day 2) learnt none and fell back on the size window.

## Every evaluation day, not only the one that held

Four evaluation days were run before this verdict. Each verdict was written
when it was given and has not been rewritten; every change between days was
written down before the next day's data existed.

| day | code | method | verdict | why |
|---|---|---|---|---|
| J1 (2026-11-14) | `ce4c8eb` | declared recipe, size window, losses located | **not held** | Beyla c800 load 4: coverage 97.92 %; OBI c800 load 0: 2 links counted wrong and 2 calls outside their request; OBI c800 load 4: invalid |
| K1 (2026-11-14) | `e6c5cd6` | same method, judge fixed | **not held** | coverage 97.66 % (Beyla) and 96.92 % (OBI) on c800 load 4; 0 wrong links on all 30 cells |
| L1 (2026-11-14) | `fec05f3` | size signature added | **does not count** | IDEs and containers were running during the day, against the protocol; the series script now refuses to start beside them |
| M1, M2 (2026-11-15) | `bea4bc6` | same as L1 | **held** | above |

The two wrong links of J1 were the judge's error, not the method's. The
judge took load-gen's request number for the request's rank on the wire, but
load-gen numbered requests when they *ended*. Evidence that neither the
method nor the judge reads:

- load-gen's own clock: on connection 50880, request `93719b3e` started first
  and lasted 202.8 ms, yet was numbered 44; `7a5b6d89` started 185.2 ms later,
  lasted 16.3 ms, and was numbered 43;
- the probe: the 43rd exchange on that connection lasted 163.3 ms, the 44th
  12.3 ms, so the 43rd was `93719b3e`;
- fake-upstream, reading the id from the request path (not the header):
  `93719b3e` arrived on upstream connection 45036, `7a5b6d89` on 47758;
- the recipe had linked the 43rd exchange to 45036 and the 44th to 47758.

Both links were right. J1's verdict stays "not held", for its coverage and
its invalid cell. The judge was fixed (`wire_rank`, the order in which
requests get the connection) and the evaluation restarted on new days.

## Checks beyond the verdict

`m0-harness/evidence/` holds every script below, with the exact commands.
Rerun from the commit that added them, they gave back the recorded results
byte for byte.

- **Second judge.** The links held were checked against a truth attached
  another way: the agent's spans, by connection port and order, never by
  comparing clocks, with the trace id read from the header on one side and
  from the request path on the other. Over the 40 cells with an agent:
  646,237 links checked (98.3 % of those held), **0 disagreements**; the two
  truths never differ (0 over 1,194,865 requests and 1,306,839 calls).
- **The size rule never dropped a true link**: 0 of 1,800,000 true links fall
  outside the rule learnt in their cell.
- **Mutation audit** of the recipe and of the judge (450 mutants, 117
  survivors): no fault found, but missing tests. Those that touch a safety
  condition or a criterion (exact edges of the size window and of a loss, the
  coverage the judge computes, the wiring of the controls) now have a test
  that fails with its mutant. About 40 survivors in the edge cases of loss
  location are still open, and neither module is yet in the CI's mutation
  scope.

## Other methods on the same events

Same judge, same 982,478 judged requests for every method. Right / wrong (%):

| method | c20 | c800 | wrong links | cells with a wrong link |
|---|---|---|---|---|
| recipe + size signature (evaluated) | 100.00 / 0 | 99.98 / 0 | 0 | 0 / 60 |
| recipe, timings only | 99.81 / 0 | 90.71 / 0 | 0 | 0 / 60 |
| in the manner of CrossTrace (our rewrite) | 99.95 / 0.01 | 90.33 / 3.59 | 9,066 | 53 / 60 |
| greedy nesting | 98.58 / 0.90 | 53.74 / 39.01 | 168,635 | 60 / 60 |
| first come, first served (helped by the truth) | 97.86 / 2.14 | 34.44 / 65.56 | 276,879 | 60 / 60 |

With the same information (timings only), the recipe links about as many
requests as the CrossTrace rewrite and gives no wrong link where the rewrite
gives 9,066. The size signature is information the other methods do not
use. CrossTrace's code is not public: the rewrite makes choices the paper
leaves open (listed in `m0-harness/crosstrace_like.py`), so its figures are
ours, not its authors'. TraceWeaver, run with its own code, linked 1,800 of
the 30,355 requests of one cell in about 22 hours, against a limit of 4 hours
per cell set before the run: no figure of it is given here.

## What is not shown

- **Offline only.** Each cell was recorded, then judged as a whole; the size
  signature is learnt on the same pass it is used on. Nothing here is a live
  result.
- **The protocol of M1 and M2 is not publicly dated.** It was written before
  those days, but in notes outside the repository; that cannot be proven
  after the fact. The code under evaluation is dated by its commit. Later
  evaluation days will publish a hash of their protocol before they start.
- **No independent rerun yet**, on another machine or by another person.
- **No real probe losses** were met during the evaluation; losses were only
  simulated (K2b, K2c).
- **The proof of "no wrong link" holds under conditions** (HTTP/1.1 without
  pipelining, a correct recipe, every probe loss declared, a size rule that
  keeps the true gap). The conditions were checked on this data; the last
  one is not guaranteed in general: a size rule wrong by exactly half its
  step can give a wrong link, shown by a test on built data (control K7
  found none here).
- To our knowledge, no published work in this area separates wrong links from
  missing ones; all report one accuracy figure. One related work (ZeroTracer)
  could not be read.

## Scope

This holds for this bench only: random bodies forwarded unchanged, Go
services, Traefik, TLS 1.3, one hop, HTTP/1.1. It says nothing about a relay
that compresses or rewrites bodies. A bench with realistic response sizes
comes next, under its own protocol.
