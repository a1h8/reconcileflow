# DeepTrace's linking on slices of the 60 cells, from times only

Their `deeptrace.py` runs unchanged on our data, after the run. Each cell gives one slice: the first
1,000 requests of its second half, and the calls that start in that window.

**This does not measure DeepTrace as a tool.** Its main signal is the content of the messages. It gets
none here (content empty, sizes 0), because on this bench the content carries the answer.

| c | right / wrong / refused (%) | wrong | of which several calls | unjudgeable | cells with a wrong | cells | not done | CPU (s, user) |
|---|---|---|---|---|---|---|---|---|
| c20 | 3.10 / 25.18 / 71.72 | 3021 | 2528 | 0 | 12 | 12 | 0 | 329 |
| c100 | 1.59 / 29.30 / 69.11 | 3516 | 2739 | 0 | 12 | 12 | 0 | 3874 |
| c200 | 1.27 / 31.44 / 67.29 | 3773 | 2914 | 0 | 12 | 12 | 0 | 10583 |
| c400 | 0.75 / 34.09 / 65.16 | 4091 | 3014 | 0 | 12 | 12 | 0 | 32907 |
| c800 | 0.56 / 34.23 / 65.21 | 4108 | 2906 | 0 | 12 | 12 | 0 | 80906 |

Total: judged 60000, right 872, wrong 18509, refused 40619, cells with a wrong 60/60, not done 0, CPU 128599 s

Several calls given to one request count as wrong. "Refused" is a request that got no call: their method
does not refuse, it gave the call to another request.

Second judge, on the 40 slices with an agent: 3,392 links checked, 547 agree, 2,845 disagree, and it never
contradicts the first judge.

## Checks
- `tests/test_deeptrace_link.py`: 8 tests; the 2 that run their code need numpy and scipy.
- A WAP5 slice judged again by `judge_start.sh` gives its earlier result.
- The result is unusually low, so two slices at c20 were looked at afterwards. The time unit (ns to s) hardly
  changes it. Each call has about 12.5 candidate requests; the delays are learned on all of them, right or
  wrong, and the request chosen starts about 60 ms before the call (median). The true delay is under 1 ms.

## Limits
- The recipe refuses almost everything on slices: no comparison with it can be read here.
- One whole cell was tried and did not finish in 4 h; the other 59 were not run.
- Slices with the full window of requests were not run, by choice: they add candidates for each call.
- One slice passed 4 h while the machine was in use; it was run again and finished in 2 h 09.

## Commands
    N=4 FIRST=0 run_deeptrace.sh <slice lives> <links> <cells list>
    judge_start.sh
