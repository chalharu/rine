#!/usr/bin/env python3
"""Aggregate perf-sweep-xe.sh results into median tables.

Reads the execution-order TSV on stdin (each line:
`<seq>\\t<point>\\t<round>\\t<t0>\\tPERFRESULT phase=... rate=... p50=...
p95=... p99=...`, where point is WIDTHxPOOL and t0 is the run's
wall-clock start) and prints the median ops/s and latency tables, the
per-round p99 weather table, and the execution-order table on stdout.
Stdin keeps file input out of the open sink entirely: no input path
ever reaches `open`, so no traversal is constructible.

Only TxnWide rows enter the tables: the sweep client runs with
ETCD_PERF_PHASES=TxnWide, so any other tabled phase in the input means
the filter drifted and fails loudly. `LeaseExpiry` is explicitly
exempt (it never enters sweep tables by design, same as the
perf-compare helper).

Counts fail loudly (exit 1, `ERROR:` on stderr, never a traceback)
instead of rendering medians over partial data: every point named in
`SWEEP_POINTS` must appear, every point must carry exactly RUNS rows,
and every point's rows must be exactly rounds 1..RUNS (a duplicate
round masking a missing one still fails). Sequence numbers must be
unique integers: a duplicated seq means a run was logged twice. The
tables only ever show full RUNS-sample medians, so a displayed median
always matches its `(runs each)` header.

Importable for the guard test (`perf-sweep-aggregate-guard-test.py`
imports `main` in-process so `coverage run` measures both files, the
same pattern as `perf-compare-aggregate-guard-test.py`): `main()`
returns the exit code, and only the `__main__` block calls
`sys.exit`.
"""

import os
import statistics
import sys
from collections import defaultdict


class AggregationError(Exception):
    """Loud, single-line failure (no traceback): the sweep output is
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


def parse_point(raw, lineno):
    """WIDTHxPOOL to (width, pool) ints; malformed points fail loudly."""
    halves = raw.split("x")
    if len(halves) != 2:
        raise AggregationError(
            f'invalid point "{raw}" (line {lineno}: want WIDTHxPOOL, e.g. 4x16)'
        )
    try:
        width, pool = int(halves[0]), int(halves[1])
    except ValueError:
        raise AggregationError(
            f'invalid point "{raw}" (line {lineno}: want WIDTHxPOOL, e.g. 4x16)'
        ) from None
    if width < 1 or pool < 1:
        raise AggregationError(
            f'invalid point "{raw}" (line {lineno}: width and pool must be >= 1)'
        )
    return width, pool


def parse_results(lines):
    """Stdin TSV to (rows, by_point): rows are (seq, t0, point, round,
    kv) in input order; by_point maps normalized "WxP" to [(round,
    kv)]. Only TxnWide rows are kept; any other tabled phase fails
    loudly here (the sweep filter drifted), while LeaseExpiry is
    structurally exempt and skipped."""
    rows = []
    by_point = defaultdict(list)
    seen_seqs = set()
    for lineno, line in enumerate(lines, 1):
        parts = line.split()
        if len(parts) < 6:
            continue
        try:
            seq = int(parts[0])
        except ValueError:
            raise AggregationError(
                f'invalid seq "{parts[0]}" (line {lineno}: seq must be an integer)'
            ) from None
        if seq in seen_seqs:
            raise AggregationError(
                f"duplicate seq {seq} (line {lineno}: each run must be logged once)"
            )
        seen_seqs.add(seq)
        width, pool = parse_point(parts[1], lineno)
        try:
            rnd = int(parts[2])
        except ValueError:
            raise AggregationError(
                f'invalid round "{parts[2]}" (line {lineno}: rounds must be '
                "integers 1..RUNS)"
            ) from None
        kv = {}
        for p in parts[4:]:
            if "=" in p:
                k, v = p.split("=", 1)
                kv[k] = v
        phase = kv.get("phase")
        if phase is None:
            continue
        if phase == "LeaseExpiry":
            continue
        if phase != "TxnWide":
            raise AggregationError(
                f'unexpected phase "{phase}" (line {lineno}: the sweep runs '
                "TxnWide only; any other tabled phase means the "
                "ETCD_PERF_PHASES filter drifted)"
            )
        point = f"{width}x{pool}"
        rows.append((seq, parts[3], point, rnd, kv))
        by_point[point].append((rnd, kv))
    return rows, by_point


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


def parse_expected_points(raw):
    """SWEEP_POINTS env to normalized {(width, pool)}; malformed fails loudly."""
    points = set()
    for entry in (raw or "").split():
        halves = entry.split("x")
        if len(halves) != 2:
            raise AggregationError(
                f'invalid SWEEP_POINTS entry "{entry}" (want WIDTHxPOOL, e.g. 4x16)'
            )
        try:
            pair = (int(halves[0]), int(halves[1]))
        except ValueError:
            raise AggregationError(
                f'invalid SWEEP_POINTS entry "{entry}" (want WIDTHxPOOL, e.g. 4x16)'
            ) from None
        if pair[0] < 1 or pair[1] < 1:
            raise AggregationError(
                f'invalid SWEEP_POINTS entry "{entry}" (width and pool must be >= 1)'
            )
        points.add(pair)
    if not points:
        raise AggregationError(
            'SWEEP_POINTS names no points (want e.g. "2x16 4x16 8x16 4x32")'
        )
    return points


def count_errors(by_point, expected, runs):
    """Loud gap descriptions: missing/extra points and, per point,
    shortfalls or bad round sets. A whole missing point and a
    duplicate-masked shortfall both fail here instead of rendering
    medians over the wrong sample set."""
    errors = []
    observed = set()
    for point in by_point:
        halves = point.split("x")
        observed.add((int(halves[0]), int(halves[1])))
    for pair in sorted(expected - observed):
        errors.append(
            f"missing point {pair[0]}x{pair[1]} "
            f"(SWEEP_POINTS expects it {runs}x, got 0 runs)"
        )
    for pair in sorted(observed - expected):
        errors.append(
            f"unexpected point {pair[0]}x{pair[1]} (not in SWEEP_POINTS)"
        )
    for point in sorted(by_point):
        cell = by_point[point]
        if len(cell) != runs:
            errors.append(
                f"missing results for point={point} "
                f"(expected {runs} runs, got {len(cell)})"
            )
            continue
        got = sorted(r for r, _ in cell)
        want = list(range(1, runs + 1))
        if got != want:
            details = []
            dups = sorted({r for r in got if got.count(r) > 1})
            if dups:
                details.append(f"duplicate: {', '.join(map(str, dups))}")
            missing = [r for r in want if r not in got]
            if missing:
                details.append(f"missing: {', '.join(map(str, missing))}")
            extra = sorted({r for r in got if r < 1 or r > runs})
            if extra:
                details.append(f"out-of-range: {', '.join(map(str, extra))}")
            suffix = f" ({'; '.join(details)})" if details else ""
            errors.append(
                f"bad rounds for point={point} "
                f"(got [{', '.join(map(str, got))}], "
                f"expected exactly rounds 1..{runs}{suffix})"
            )
    return errors


def render_tables(rows, by_point, runs):
    """Median ops/s, median latency, per-round p99, execution order."""
    def pts():
        return sorted(
            by_point, key=lambda p: (int(p.split("x")[1]), int(p.split("x")[0]))
        )

    out = [
        "\n### sweep median TxnWide ops/s "
        f"({runs} runs each, head release, same runner)",
        "| point (widthxpool) | ops/s |",
        "|---|---|",
    ]
    for point in pts():
        rs = [float(kv["rate"]) for _, kv in by_point[point]]
        out.append(f"| {point} | {statistics.median(rs):.1f} |")
    out.extend(
        [
            f"\n### sweep median TxnWide latency ms ({runs} runs each)",
            "| point (widthxpool) | p50 | p95 | p99 |",
            "|---|---|---|---|",
        ]
    )
    for point in pts():
        p50 = statistics.median([num(kv["p50"]) for _, kv in by_point[point]])
        p95 = statistics.median([num(kv["p95"]) for _, kv in by_point[point]])
        p99 = statistics.median([num(kv["p99"]) for _, kv in by_point[point]])
        out.append(f"| {point} | {p50:.1f} | {p95:.1f} | {p99:.1f} |")
    out.extend(
        [
            "\n### sweep per-round TxnWide p99 ms (weather check: within-point spread)",
            "| point (widthxpool) | "
            + " | ".join(f"round {i + 1}" for i in range(runs))
            + " |",
            "|" + "|".join(["---"] * (runs + 1)) + "|",
        ]
    )
    for point in pts():
        by_round = {r: kv for r, kv in by_point[point]}
        rs = [f"{num(by_round[i + 1]['p99']):.0f}" for i in range(runs)]
        out.append(f"| {point} | " + " | ".join(rs) + " |")
    out.extend(
        [
            "\n### sweep execution order (stall-position analysis: "
            "seq, wall-clock start, point, rate, p50, p99)",
            "| seq | t0 (UTC) | point | round | ops/s | p50 | p99 |",
            "|---|---|---|---|---|---|---|",
        ]
    )
    for seq, t0, point, rnd, kv in sorted(rows):
        out.append(
            f"| {seq} | {t0} | {point} | {rnd} | {float(kv['rate']):.1f} | "
            f"{kv['p50']} | {kv['p99']} |"
        )
    return "\n".join(out)


def run():
    """Aggregate stdin; 0 on complete tables, 1 naming every gap."""
    runs = parse_runs(os.environ.get("RUNS", "4"))
    expected = parse_expected_points(os.environ.get("SWEEP_POINTS", ""))
    rows, by_point = parse_results(sys.stdin)
    if not rows:
        raise AggregationError(
            "no TxnWide PERFRESULT lines on stdin (empty input cannot aggregate)"
        )
    errors = count_errors(by_point, expected, runs)
    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(render_tables(rows, by_point, runs))
    return 0


def main():
    """Exit-code wrapper: loud single-line errors, never a traceback."""
    try:
        return run()
    except AggregationError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
