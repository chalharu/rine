#!/usr/bin/env python3
"""Aggregate perf-compare PERFRESULT lines into median tables.

Reads the results TSV written by scripts/perf-compare.sh (each line:
`<variant>\\t<round>\\tPERFRESULT phase=... rate=... p50=... p95=... p99=...`;
path via `PERF_RESULTS_TSV`) and prints the median ops/s and median p99
tables on stdout. The drains TSV stays out of the medians entirely: the
caller echoes it raw for audit, so this helper takes no drains input.

Missing data fails loudly (exit 1, `ERROR:` on stderr) instead of
rendering `n/a`: a phase that ran zero times in any compared variant
means the comparison is incomplete (a crashed subtest, a truncated log,
a grep miss), and a silent `n/a` cell would let it pass as a result.
Every listed phase must appear exactly RUNS times per compared variant.

Intentional skips are allowlisted, never silent: phases named in the
`PERF_ALLOW_MISSING` env (comma-separated) may be absent, and the
tables render them as `skipped` with the reason from `PERF_SKIP_REASON`
echoed to stdout. Anything else missing is an error. The default (env
unset) allows no skips, so the CI perf-compare run — which exercises
every phase — fails on any gap.

`LeaseExpiry` is intentionally outside the phase list (poll-quantization
noise: it measures the expiry poller, not a comparable operation): its
raw PERFRESULT lines stay auditable in the log, but it never enters the
median tables. That exclusion is by table design, not a skip, so it
needs no allowlist entry.
"""
import os
import statistics
import sys
from collections import defaultdict

runs = int(os.environ.get("RUNS", "3"))
allow = {
    name.strip()
    for name in os.environ.get("PERF_ALLOW_MISSING", "").split(",")
    if name.strip()
}
skip_reason = os.environ.get("PERF_SKIP_REASON", "")
# Input paths arrive via env (the repo's harness convention, like RUNS
# above), never via argv: the callers pass fixed workdir paths, and env
# keeps command-line input out of the file-open sink.
results_tsv = os.environ["PERF_RESULTS_TSV"]

vals = defaultdict(list)  # (variant, phase) -> list of dicts
with open(results_tsv) as f:
    for line in f:
        parts = line.split()
        if len(parts) < 3:
            continue
        variant, rnd = parts[0], parts[1]
        kv = dict(p.split("=", 1) for p in parts[2:] if "=" in p)
        if "phase" not in kv:
            continue
        vals[(variant, kv["phase"])].append(kv)


def num(s):
    if s.endswith("ms"):
        return float(s[:-2])
    if s.endswith(("us", "µs")):
        return float(s[:-2]) / 1000
    if s.endswith("s"):
        return float(s[:-1]) * 1000
    return float(s)


phases = [
    "Put",
    "Txn",
    "TxnWide",
    "Overwrite1",
    "Overwrite8",
    "OverwriteRW",
    "GetRW",
    "DeleteSeq",
    "DeleteCAS",
    "GrownOverwrite",
    "GrownDelete",
    "MirrorSweep",
    "CAS",
    "CASParallel",
    "Get",
    "Range",
    "GetMixed",
    "ListMixed",
    "MixedChurn",
    "Watch",
    "WatchFanout",
]
variants = sorted(
    {v for v, _ in vals}, key=lambda v: {"base": 0, "head": 1, "ref": 2}[v]
)

errors = []
for v in variants:
    if v == "ref":
        continue
    for ph in phases:
        if ph in allow:
            continue
        got = len(vals.get((v, ph), []))
        if got != runs:
            errors.append(
                f"missing PERFRESULT for variant={v} phase={ph} "
                f"(expected {runs} runs, got {got})"
            )
if errors:
    for e in errors:
        print(f"ERROR: {e}", file=sys.stderr)
    sys.exit(1)

if allow:
    reason = f": {skip_reason}" if skip_reason else ""
    print(f"skipped phases (intentional{reason}): {', '.join(sorted(allow))}")

print(f"\n### median ops/s ({runs} runs each, release builds, same runner)")
print("| phase | " + " | ".join(variants) + " |")
print("|" + "|".join(["---"] * (len(variants) + 1)) + "|")
for ph in phases:
    row = [ph]
    for v in variants:
        if ph in allow and not vals.get((v, ph)):
            row.append("skipped")
            continue
        rs = [float(k["rate"]) for k in vals.get((v, ph), [])]
        row.append(f"{statistics.median(rs):.1f}" if rs else "skipped")
    print("| " + " | ".join(row) + " |")

print(f"\n### median p99 latency ms ({runs} runs each)")
print("| phase | " + " | ".join(variants) + " |")
print("|" + "|".join(["---"] * (len(variants) + 1)) + "|")
for ph in phases:
    row = [ph]
    for v in variants:
        if ph in allow and not vals.get((v, ph)):
            row.append("skipped")
            continue
        rs = [num(k["p99"]) for k in vals.get((v, ph), [])]
        row.append(f"{statistics.median(rs):.2f}" if rs else "skipped")
    print("| " + " | ".join(row) + " |")
