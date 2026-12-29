#!/usr/bin/env python3
"""Shared bits for the perf aggregation helpers.

`perf-compare-aggregate.py` (base/head comparison) and
`perf-sweep-aggregate.py` (tail-sweep medians) enforce the same
contracts — integer rounds covering exactly 1..RUNS, loud single-line
failures, Go-duration latency parsing — so the shared pieces live here
instead of being copied. The underscore name (unlike the hyphenated
script names) is deliberate: both helpers `import` this module, and
hyphens are not importable.

Importable with no side effects (defines only): the helpers import it
after ensuring their own directory is on `sys.path`, and the guard
tests measure it through the same in-process `coverage run` as the
helpers.
"""


class AggregationError(Exception):
    """Loud, single-line failure (no traceback): the comparison is
    incomplete or the invocation is malformed."""


def num(s):
    """Latency token to milliseconds (Go duration rendering)."""
    if s.endswith("ms"):
        return float(s[:-2])
    if s.endswith(("us", "µs")):
        return float(s[:-2]) / 1000
    if s.endswith("s"):
        return float(s[:-1]) * 1000
    return float(s)


def parse_runs(raw):
    """RUNS env to a positive int; malformed values fail loudly."""
    try:
        runs = int(raw)
    except (TypeError, ValueError):
        raise AggregationError(
            f'RUNS must be a positive integer, got "{raw}"'
        ) from None
    if runs < 1:
        raise AggregationError(f'RUNS must be a positive integer, got "{raw}"')
    return runs


def describe_round_gap(got, runs):
    """Parenthesized round-set diagnosis, or "" when rounds are exact.

    Counts alone cannot prove round integrity: a duplicate round
    masking a missing one passes the count check with the wrong
    samples, and an out-of-range round silently shifts which runs the
    median covers. Both aggregation helpers name the same defects the
    same way through this one formatter.
    """
    if sorted(got) == list(range(1, runs + 1)):
        return ""
    details = []
    dups = sorted({r for r in got if got.count(r) > 1})
    if dups:
        details.append(f"duplicate: {', '.join(map(str, dups))}")
    missing = [r for r in range(1, runs + 1) if r not in got]
    if missing:
        details.append(f"missing: {', '.join(map(str, missing))}")
    extra = sorted({r for r in got if r < 1 or r > runs})
    if extra:
        details.append(f"out-of-range: {', '.join(map(str, extra))}")
    return f" ({'; '.join(details)})" if details else ""
