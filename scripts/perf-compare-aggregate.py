#!/usr/bin/env python3
"""Aggregate perf-compare PERFRESULT lines into median tables.

Reads the results TSV written by scripts/perf-compare.sh on stdin (each
line: `<variant>\\t<round>\\tPERFRESULT phase=... rate=... p50=...
p95=... p99=...`) and prints the median ops/s and median p99 tables on
stdout. Stdin keeps file input out of the open sink entirely: no input
path ever reaches `open`, so no traversal is constructible. The drains
TSV stays out of the medians entirely: the caller echoes it raw for
audit, so this helper takes no drains input.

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

Importable for the guard test (`perf-compare-aggregate-guard-test.py`
imports `main` in-process so `coverage run` measures both files, the
same pattern as `xe-reset-guard-test.py`): `main()` returns the exit
code, and only the `__main__` block calls `sys.exit`.
"""

import os
import statistics
import sys
from collections import defaultdict

PHASES = [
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

# Variant order for the table columns (must stay sortable: unknown
# variants would raise KeyError loudly instead of silently misordering).
VARIANT_ORDER = {"base": 0, "head": 1, "ref": 2}


def num(s):
    """Latency token to milliseconds (Go duration rendering)."""
    if s.endswith("ms"):
        return float(s[:-2])
    if s.endswith(("us", "µs")):
        return float(s[:-2]) / 1000
    if s.endswith("s"):
        return float(s[:-1]) * 1000
    return float(s)


def parse_results(lines):
    """TSV lines to {(variant, phase): [result dicts]}."""
    vals = defaultdict(list)
    for line in lines:
        parts = line.split()
        if len(parts) < 3:
            continue
        variant = parts[0]
        kv = {}
        for p in parts[2:]:
            if "=" in p:
                k, v = p.split("=", 1)
                kv[k] = v
        if "phase" not in kv:
            continue
        vals[(variant, kv["phase"])].append(kv)
    return vals


def missing_errors(vals, runs, allow):
    """Loud gap descriptions, one per (compared variant, phase) shortfall."""
    errors = []
    for variant in sorted({pair[0] for pair in vals}):
        if variant == "ref":
            continue
        for ph in PHASES:
            if ph in allow:
                continue
            got = len(vals.get((variant, ph), []))
            if got != runs:
                errors.append(
                    f"missing PERFRESULT for variant={variant} phase={ph} "
                    f"(expected {runs} runs, got {got})"
                )
    return errors


def cell_value(vals, variant, phase, allow, extract, fmt):
    """One table cell: `skipped` for allowlisted gaps, else the median."""
    if phase in allow and not vals.get((variant, phase)):
        return "skipped"
    samples = [extract(k) for k in vals.get((variant, phase), [])]
    if not samples:
        return "skipped"
    return fmt(statistics.median(samples))


def render_one_table(vals, variants, runs, allow, title, extract, fmt):
    """One median table: header plus one row per phase."""
    lines = [
        f"\n### {title} ({runs} runs each, release builds, same runner)",
        "| phase | " + " | ".join(variants) + " |",
        "|" + "|".join(["---"] * (len(variants) + 1)) + "|",
    ]
    for ph in PHASES:
        row = [ph]
        for v in variants:
            row.append(cell_value(vals, v, ph, allow, extract, fmt))
        lines.append("| " + " | ".join(row) + " |")
    return lines


def render_tables(vals, runs, allow, skip_reason):
    """Median ops/s and p99 tables; allowlisted gaps render as `skipped`."""
    # Unknown variants raise KeyError loudly instead of silently
    # misordering the columns.
    variants = sorted({pair[0] for pair in vals}, key=lambda v: VARIANT_ORDER[v])
    out = []
    if allow:
        reason = f": {skip_reason}" if skip_reason else ""
        out.append(f"skipped phases (intentional{reason}): {', '.join(sorted(allow))}")
    out.extend(
        render_one_table(
            vals,
            variants,
            runs,
            allow,
            "median ops/s",
            lambda k: float(k["rate"]),
            lambda m: f"{m:.1f}",
        )
    )
    out.extend(
        render_one_table(
            vals,
            variants,
            runs,
            allow,
            "median p99 latency ms",
            lambda k: num(k["p99"]),
            lambda m: f"{m:.2f}",
        )
    )
    return "\n".join(out)


def main():
    """Aggregate stdin; 0 on complete tables, 1 naming every gap."""
    runs = int(os.environ.get("RUNS", "3"))
    allow = {
        name.strip()
        for name in os.environ.get("PERF_ALLOW_MISSING", "").split(",")
        if name.strip()
    }
    skip_reason = os.environ.get("PERF_SKIP_REASON", "")
    vals = parse_results(sys.stdin)
    errors = missing_errors(vals, runs, allow)
    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(render_tables(vals, runs, allow, skip_reason))
    return 0


if __name__ == "__main__":
    sys.exit(main())
