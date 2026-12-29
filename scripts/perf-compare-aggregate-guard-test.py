#!/usr/bin/env python3
"""Negative/positive test for scripts/perf-compare-aggregate.py.

Proves three behaviors of the median aggregation (all TSV lines below
are fixed and literal — phase names are constants, never formatted):

1. A complete TSV (every table phase exactly RUNS times per variant)
   exits zero with no `n/a` cell.
2. A TSV missing one phase exits nonzero naming the variant and phase.
3. The same gap with PERF_ALLOW_MISSING exits zero rendering `skipped`
   with its reason.

The helper is imported in-process (not spawned) so `coverage run`
measures both this file and perf-compare-aggregate.py for the Sonar
Python coverage report; exit codes are main() return values, stdin and
environ are swapped per case. Needs no database: the CI oracle-xe job
runs it only because that job owns the coverage report.
Usage: `coverage run --append
scripts/perf-compare-aggregate-guard-test.py`.
"""

import contextlib
import importlib.util
import io
import os
import sys
from pathlib import Path

AGGREGATE_PY = str(Path(__file__).with_name("perf-compare-aggregate.py"))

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

# One p99 per latency-token shape the helper parses (ms, us, µs, s, and
# bare numbers), so every `num()` branch executes under coverage.
P99_BY_INDEX = ["3ms", "1500us", "2500µs", "0.004s", "5"]


def load_aggregate():
    """Import the helper by path (never by spawned process)."""
    spec = importlib.util.spec_from_file_location("perf_aggregate", AGGREGATE_PY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def make_tsv(missing=""):
    """Full 3-variant TSV minus the optional missing phase (plus a blank
    line, a short line, and a phaseless line the parser must skip)."""
    lines = ["", "short", "base\t1\tPERFRESULT rate=1.0 p99=1ms"]
    for variant in ("base", "head", "ref"):
        for i, ph in enumerate(PHASES):
            if ph == missing:
                continue
            p99 = P99_BY_INDEX[i % len(P99_BY_INDEX)]
            lines.append(
                f"{variant}\t1\tPERFRESULT phase={ph} ops=200 "
                f"rate=100.0 p50=1ms p95=2ms p99={p99}"
            )
    return "\n".join(lines) + "\n"


def run_helper(aggregate, tsv, env):
    """Run main() with swapped stdin/environ; return (code, out, err)."""
    old_stdin, old_environ = sys.stdin, dict(os.environ)
    sys.stdin = io.StringIO(tsv)
    os.environ.update(env)
    for key in ("RUNS", "PERF_ALLOW_MISSING", "PERF_SKIP_REASON"):
        if key not in env:
            os.environ.pop(key, None)
    buf_out, buf_err = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            code = aggregate.main()
    finally:
        sys.stdin = old_stdin
        os.environ.clear()
        os.environ.update(old_environ)
    return code, buf_out.getvalue(), buf_err.getvalue()


def main() -> int:
    """Drive the three pins; 0 only when every assertion holds."""
    aggregate = load_aggregate()
    failures = []

    def check(name, cond, detail=""):
        print(
            f"guard: {'ok' if cond else 'FAIL'}: {name} {detail}".rstrip(), flush=True
        )
        if not cond:
            failures.append(name)

    # 1. Complete TSV: exit zero, tables present, no `n/a`.
    code, out, _ = run_helper(aggregate, make_tsv(), {"RUNS": "1"})
    check("complete exits zero", code == 0, f"(exit={code})")
    check("complete renders medians", "### median ops/s" in out, "")
    check("complete has no n/a", "n/a" not in out, "")

    # 2. Missing MirrorSweep: exit nonzero naming variant and phase.
    code, out, err = run_helper(aggregate, make_tsv("MirrorSweep"), {"RUNS": "1"})
    check("missing exits nonzero", code != 0, f"(exit={code})")
    check(
        "missing names variant and phase",
        "variant=base phase=MirrorSweep" in err
        and "variant=head phase=MirrorSweep" in err,
        "",
    )

    # 3. Allowlisted gap: exit zero, `skipped` with its reason.
    code, out, _ = run_helper(
        aggregate,
        make_tsv("MirrorSweep"),
        {
            "RUNS": "1",
            "PERF_ALLOW_MISSING": "MirrorSweep",
            "PERF_SKIP_REASON": "sweep-only filter",
        },
    )
    check("allowlisted exits zero", code == 0, f"(exit={code})")
    check(
        "allowlisted shows reason",
        "skipped phases (intentional: sweep-only filter): MirrorSweep" in out,
        "",
    )
    check("allowlisted renders skipped", "skipped" in out, "")

    if failures:
        print(f"guard: {len(failures)} check(s) failed", flush=True)
        return 1
    print("guard: all aggregation checks passed", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
