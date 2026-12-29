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
perf-compare helper): exempt rows skip before the seq duplicate
check, because run_txnwide tags every PERFRESULT line of one run
with the same SEQ.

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

# Shared contracts live in perf_aggregate_common (underscore name, so
# it is importable — unlike the hyphenated script names); see
# perf-compare-aggregate.py for the import rationale.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from perf_aggregate_common import (
    AggregationError,
    describe_round_gap,
    metric_ms,
    metric_rate,
    num,
    parse_runs,
)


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


def parse_row(parts, lineno, seen_seqs):
    """One TSV line to (seq, t0, point, round, kv), or None to skip.

    Blank/short lines and phaseless lines carry no result and are
    skipped; anything else malformed (bad seq, duplicate seq, bad
    point, bad round, unexpected phase, non-finite or negative
    metrics) fails loudly with the line number. Only TxnWide rows
    are returned.

    The LeaseExpiry skip precedes the seq duplicate check on
    purpose: run_txnwide tags every PERFRESULT line of one run with
    the run's own SEQ, so a LeaseExpiry line from a real run shares
    its TxnWide row's seq. Checking duplicates first would make the
    exemption unreachable in exactly the producer shape that could
    trigger it. Phaseless handling is untouched (out-of-band seqs in
    practice; changing it is out of scope).
    """
    if len(parts) < 6:
        return None
    kv = {}
    for p in parts[4:]:
        if "=" in p:
            k, v = p.split("=", 1)
            kv[k] = v
    phase = kv.get("phase")
    if phase == "LeaseExpiry":
        return None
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
    if phase is None:
        return None
    if phase != "TxnWide":
        raise AggregationError(
            f'unexpected phase "{phase}" (line {lineno}: the sweep runs '
            "TxnWide only; any other tabled phase means the "
            "ETCD_PERF_PHASES filter drifted)"
        )
    where = f"seq={seq} point={width}x{pool} round={rnd} (line {lineno})"
    metric_rate(kv.get("rate"), f"rate {where}")
    for name in ("p50", "p95", "p99"):
        metric_ms(kv.get(name), f"{name} {where}")
    return seq, parts[3], f"{width}x{pool}", rnd, kv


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
        row = parse_row(line.split(), lineno, seen_seqs)
        if row is None:
            continue
        _, _, point, rnd, kv = row
        rows.append(row)
        by_point[point].append((rnd, kv))
    return rows, by_point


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


def point_gap_error(point, cell, runs):
    """One point's count/round diagnosis, or "" when it is complete.

    A short point and a duplicate-masked shortfall both fail here
    instead of rendering a median over the wrong sample set. The
    round-set wording is shared with the compare helper through
    `describe_round_gap`.
    """
    if len(cell) != runs:
        return (
            f"missing results for point={point} (expected {runs} runs, got {len(cell)})"
        )
    got = sorted(r for r, _ in cell)
    suffix = describe_round_gap(got, runs)
    if suffix:
        return (
            f"bad rounds for point={point} "
            f"(got [{', '.join(map(str, got))}], "
            f"expected exactly rounds 1..{runs}{suffix})"
        )
    return ""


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
        errors.append(f"unexpected point {pair[0]}x{pair[1]} (not in SWEEP_POINTS)")
    for point in sorted(by_point):
        gap = point_gap_error(point, by_point[point], runs)
        if gap:
            errors.append(gap)
    return errors


def render_tables(rows, by_point, runs):
    """Median ops/s, median latency, per-round p99, execution order."""

    def pts():
        return sorted(
            by_point, key=lambda p: (int(p.split("x")[1]), int(p.split("x")[0]))
        )

    out = [
        (
            "\n### sweep median TxnWide ops/s "
            f"({runs} runs each, head release, same runner)"
        ),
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
        by_round = dict(by_point[point])
        rs = [f"{num(by_round[i + 1]['p99']):.0f}" for i in range(runs)]
        out.append(f"| {point} | " + " | ".join(rs) + " |")
    out.extend(
        [
            (
                "\n### sweep execution order (stall-position analysis: "
                "seq, wall-clock start, point, rate, p50, p99)"
            ),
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
