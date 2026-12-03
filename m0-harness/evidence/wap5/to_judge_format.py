"""wap5_link.py output -> the judge's file format (probe_compare.from_file):
{"links": one-call links, "skips": requests given several calls}. "skips" is
only a carrier here: the judge reports them refused with status SKIP, and
aggregate.py counts them wrong (README, adaptation 2).

  python3 to_judge_format.py <in.wap5.json> <out.wap5.json>
"""

import json
import sys
from pathlib import Path

got = json.loads(Path(sys.argv[1]).read_text())
out = {"links": got["links"], "skips": sorted(int(i) for i in got["multi"])}
Path(sys.argv[2]).write_text(json.dumps(out))
