# Rerun our results yourself

You are asked to check one claim on your own machine: on 60 recorded cells, the recipe judged 982,478
requests and made **no wrong link**. You need no knowledge of the project. Any result is useful, above all
a different one.

## What you need
- a Linux machine that is not ours: 4 cores, 16 GB of memory, 15 GB of free disk;
- `git`, `zstd` and Python 3.11 or later. Nothing else to install, no administrator rights;
- the replay folder, which we give you as `replay-M.tar.zst` (0.9 GB, 8.5 GB unpacked). It is recorded traffic of a test bench: no real user data.

## Do it
```sh
tar --zstd -xf replay-M.tar.zst       # gives <replay-folder>, here replay-M
git clone https://github.com/a1h8/reconcileflow.git
cd reconcileflow
git checkout <commit>          # the commit we give you
bash m0-harness/evidence/independent_rerun.sh <replay-folder> 4 --quick    # first try, about 5 minutes
bash m0-harness/evidence/independent_rerun.sh <replay-folder> 4            # everything, 3 to 5 hours
```
Times are for a 4-core laptop. Keep the machine awake; if the full run is interrupted, start it again. It
runs offline once the clone is made. Please change nothing in the clone: the report says if you did.

## What you get
Each check prints `SAME` or `DIFF`; the last line is the verdict. The full run repeats the main judgment, the
second judge, the other methods and the slices ([what each one asks](README.md#the-checks)).

Send us the file `report-<time>.txt` from the replay folder **as it is, even if something differs or fails**. It holds
the commit, the Python version, the system, the processor and the checksums of your results; no user or
machine name. Please add in your message:
- your name, or "anonymous", and whether we may publish it;
- any link you have with the project or its author;
- anything you had to do that is not written here.

## What it proves, and what it does not
It proves that our numbers come from this data and this code, on a machine and in hands that are not ours.
The script holds the checksums of the data's two lists, so data changed after this commit is refused.

It does not prove that the recording is honest, that the judge is right, or that the recipe works live or on
other traffic. To go further, read the judge (`m0-harness/probe_recipe.py`, `judge`) and the
[evaluation](../../docs/probe-recipe-evaluation.md), or write your own judge: the truth is in `lg.jsonl` and
`fu.jsonl` of each cell (`trace_id`), the events the recipe sees in `probe.jsonl`.

TraceWeaver's and the CrossTrace-like links are given in the folder and judged again, not computed again.
WAP5 and DeepTrace are not part of this rerun.
