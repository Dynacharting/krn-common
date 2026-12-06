#!/usr/bin/env python3
"""Pool bench_itch_replay raw logs per commit (ENC-1888).

Usage: summarize_itch_replay.py <raw dir> [commit ...]
Reads <raw dir>/<commit>-r<round>.log, takes every `run ...` line, and prints
per commit: runs, median, p10, p90 ticks/s (linear interpolation, as numpy's
default and the bench's own summary), median ns/tick, and the ratio of each
commit's median to the last commit's.
"""
import re
import sys
from pathlib import Path

ORDER = ["d405b8f", "7febb53", "c71798b"]


def pct(v, p):
    v = sorted(v)
    i = p * (len(v) - 1)
    lo, hi = int(i // 1), int(-(-i // 1))
    return v[lo] + (v[hi] - v[lo]) * (i - lo)


def main():
    raw = Path(sys.argv[1])
    # ENC-1893: the builds to tabulate may be named, in order (the last is the
    # "after" the ratios are taken against); default ENC-1888's three.
    order = sys.argv[2:] or ORDER
    runs = {}
    for f in sorted(raw.glob("*-r*.log")):
        if f.name.endswith(".full.log"):   # ENC-1893's unfiltered logs
            continue
        commit = f.name.split("-r")[0]
        for line in f.read_text().splitlines():
            m = re.match(r"run \d+ frames (\d+) ticks (\d+) seconds ([\d.]+) ticks_per_s ([\d.]+)", line)
            if m:
                runs.setdefault(commit, []).append(float(m.group(4)))
    after = pct(runs[order[-1]], 0.5)
    print("commit   runs  median_ticks_per_s  p10       p90       median_ns_per_tick  median/after")
    for c in order:
        v = runs[c]
        med = pct(v, 0.5)
        print(f"{c}  {len(v):4d}  {med:18.1f}  {pct(v, 0.1):8.1f}  {pct(v, 0.9):8.1f}  "
              f"{1e9 / med:18.1f}  {med / after:12.3f}")


if __name__ == "__main__":
    main()
