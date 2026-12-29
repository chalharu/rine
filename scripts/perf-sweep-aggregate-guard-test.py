#!/usr/bin/env python3
"""Negative/positive test for scripts/perf-sweep-aggregate.py.

Proves the sweep aggregation contract (all TSV lines below are fixed
and literal — point names are constants, never formatted):

1. A complete TSV (every SWEEP_POINTS point exactly RUNS rows in
   rounds 1..RUNS) exits zero with median tables and an
   execution-order table.
2. A short point, a missing point, an unexpected point, a duplicate
   seq, a non-integer or duplicate or out-of-range round, an
   unexpected phase, and empty input each exit nonzero with a named
   error.
3. A LeaseExpiry row sharing its run's seq (the real producer shape)
   aggregates fine, while a non-finite or negative rate or p99, or
   a missing rate or p99 token, exits nonzero naming the metric
   (never an exit-0 table or a traceback).

The helper is imported in-process (not spawned) so `coverage run`
measures this file, perf-sweep-aggregate.py, the shared
perf_aggregate_common module, and the perf_aggregate_harness for the
Sonar Python coverage report; exit codes are main() return values,
stdin and environ are swapped per case. Needs no database: the CI
oracle-xe job runs it only because that job owns the coverage report.
Usage: `coverage run --append
scripts/perf-sweep-aggregate-guard-test.py`.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from perf_aggregate_harness import load_helper, make_checker, run_main

HELPER_PY = "perf-sweep-aggregate.py"
ENV_KEYS = ("RUNS", "SWEEP_POINTS")

POINTS = ["2x16", "4x16", "8x16", "4x32"]

# One p99 per latency-token shape the helper parses (ms, us, µs, s, and
# bare numbers), so every `num()` branch executes under coverage.
P99_BY_INDEX = ["3ms", "1500us", "2500µs", "0.004s", "5"]

# Shared needle (Sonar S1192: no duplicated string literals): the phase
# token the drift/exemption pins rewrite.
TXNWIDE_PHASE = "phase=TxnWide"


def load_aggregate():
    """Import the helper by path (never by spawned process)."""
    return load_helper(HELPER_PY)


def line(seq, point, rnd, rate="100.0", p99="3ms"):
    """One synthetic execution-order TxnWide PERFRESULT line."""
    return (
        f"{seq}\t{point}\t{rnd}\t2026-01-01T00:00:00Z\t"
        f"PERFRESULT phase=TxnWide ops=200 rate={rate} p50=1ms p95=2ms p99={p99}"
    )


def make_tsv(rounds=2, drop_point="", drop_round="", points=POINTS):
    """Full TSV minus the dropped cell, plus a blank line, a short line,
    and a phaseless line the parser skips."""
    # The phaseless line carries an out-of-band seq (999) so it can
    # never collide with a real run's seq: it proves phaseless lines
    # are skipped without tripping the duplicate-seq pin.
    phaseless = "999\t4x16\t1\t2026-01-01T00:00:00Z\tPERFRESULT rate=1.0 p99=1ms"
    data = [phaseless]
    seq = 0
    for rnd in range(1, rounds + 1):
        for point in points:
            if point == drop_point and (not drop_round or str(rnd) == drop_round):
                continue
            seq += 1
            data.append(
                line(seq, point, rnd, p99=P99_BY_INDEX[seq % len(P99_BY_INDEX)])
            )
    return "\n".join(["", "short"] + data) + "\n"


def run_helper(aggregate, tsv, env):
    """Run main() with swapped stdin/environ; return (code, out, err)."""
    return run_main(aggregate, tsv, env, ENV_KEYS)


def main() -> int:
    """Drive every pin; 0 only when all assertions hold."""
    aggregate = load_aggregate()
    check, failures = make_checker()

    env = {"RUNS": "2", "SWEEP_POINTS": " ".join(POINTS)}

    # 1. Complete TSV: exit zero, all four tables present.
    code, out, _ = run_helper(aggregate, make_tsv(), env)
    check("complete exits zero", code == 0, f"(exit={code})")
    check("complete renders ops/s", "### sweep median TxnWide ops/s" in out, "")
    check("complete renders latency", "### sweep median TxnWide latency ms" in out, "")
    check("complete renders per-round", "### sweep per-round TxnWide p99 ms" in out, "")
    check("complete renders order", "### sweep execution order" in out, "")
    check("complete headers its count", "(2 runs each, head release" in out, "")

    # 2. A short point (one round dropped): exit nonzero naming it.
    code, _, err = run_helper(
        aggregate, make_tsv(drop_point="4x16", drop_round="2"), env
    )
    check("short point exits nonzero", code != 0, f"(exit={code})")
    check("short point names it", "missing results for point=4x16" in err, "")
    check("short point names counts", "expected 2 runs, got 1" in err, "")

    # 3. A wholly missing point: exit nonzero naming it.
    code, _, err = run_helper(aggregate, make_tsv(drop_point="4x32"), env)
    check("missing point exits nonzero", code != 0, f"(exit={code})")
    check("missing point names it", "missing point 4x32" in err, "")

    # 4. An unexpected point (not in SWEEP_POINTS): exit nonzero.
    extra = make_tsv() + line(99, "8x32", 1) + "\n"
    code, _, err = run_helper(aggregate, extra, env)
    check("unexpected point exits nonzero", code != 0, f"(exit={code})")
    check("unexpected point names it", "unexpected point 8x32" in err, "")

    # 5. A duplicate seq (a run logged twice): exit nonzero. Seq 5 is
    # 2x16 round 2, so rewriting it to seq 1 duplicates seq 1 while
    # keeping every point's round set intact (isolating the seq pin).
    dup_seq = make_tsv().replace("\n5\t2x16\t", "\n1\t2x16\t", 1)
    code, _, err = run_helper(aggregate, dup_seq, env)
    check("duplicate seq exits nonzero", code != 0, f"(exit={code})")
    check("duplicate seq names it", "duplicate seq 1" in err, "")

    # 6. A duplicate round masking a missing one: exit nonzero.
    dup_round = "\n".join(
        ln
        for ln in make_tsv().splitlines()
        if "2x16\t2\t" not in ln or ln.startswith("short")
    )
    dup_round += "\n" + line(99, "2x16", 1) + "\n"
    code, _, err = run_helper(aggregate, dup_round, env)
    check("duplicate round exits nonzero", code != 0, f"(exit={code})")
    check("duplicate round names it", "bad rounds for point=2x16" in err, "")
    check("duplicate round names dup", "duplicate: 1" in err, "")
    check("duplicate round names missing", "missing: 2" in err, "")

    # 7. An out-of-range round: exit nonzero.
    oor = "\n".join(
        ln
        for ln in make_tsv(rounds=1, points=["4x16"]).splitlines()
        if not ln.startswith("1\t")
    )
    oor += "\n" + line(99, "4x16", 0) + "\n"
    code, _, err = run_helper(aggregate, oor, {"RUNS": "1", "SWEEP_POINTS": "4x16"})
    check("out-of-range round exits nonzero", code != 0, f"(exit={code})")
    check("out-of-range round names it", "out-of-range: 0" in err, "")

    # 8. A non-integer round: exit nonzero.
    bad_round = "\n".join(
        ln
        for ln in make_tsv(rounds=1, points=["4x16"]).splitlines()
        if not ln.startswith("1\t")
    )
    bad_round += "\n" + line(99, "4x16", "x") + "\n"
    code, _, err = run_helper(
        aggregate, bad_round, {"RUNS": "1", "SWEEP_POINTS": "4x16"}
    )
    check("non-integer round exits nonzero", code != 0, f"(exit={code})")
    check("non-integer round names it", 'invalid round "x"' in err, "")

    # 9. An unexpected tabled phase: the sweep filter drifted, loud.
    drifted = (
        make_tsv()
        + line(99, "4x16", 1, rate="1.0", p99="1ms").replace(TXNWIDE_PHASE, "phase=Get")
        + "\n"
    )
    code, _, err = run_helper(aggregate, drifted, env)
    check("unexpected phase exits nonzero", code != 0, f"(exit={code})")
    check("unexpected phase names it", 'unexpected phase "Get"' in err, "")

    # 10. LeaseExpiry stays exempt: extra lopsided rows aggregate fine.
    exempt = (
        make_tsv()
        + line(99, "4x16", 1, rate="2943.0", p99="0s").replace(
            TXNWIDE_PHASE, "phase=LeaseExpiry"
        )
        + "\n"
    )
    code, out, _ = run_helper(aggregate, exempt, env)
    check("exempt LeaseExpiry exits zero", code == 0, f"(exit={code})")
    check("exempt LeaseExpiry never surfaces", "LeaseExpiry" not in out, "")

    # 11. Empty stdin: exit nonzero with a named error.
    code, _, err = run_helper(aggregate, "", env)
    check("empty stdin exits nonzero", code != 0, f"(exit={code})")
    check("empty names the cause", "no TxnWide PERFRESULT" in err, "")

    # 12. Malformed RUNS: exit nonzero without a traceback.
    code, _, err = run_helper(
        aggregate, make_tsv(), {"RUNS": "bogus", "SWEEP_POINTS": " ".join(POINTS)}
    )
    check("malformed RUNS exits nonzero", code != 0, f"(exit={code})")
    check("malformed RUNS names it", "RUNS must be a positive integer" in err, "")
    # 13. Zero RUNS: the range 1..0 is empty, so it fails the same way.
    code, _, err = run_helper(
        aggregate, make_tsv(), {"RUNS": "0", "SWEEP_POINTS": " ".join(POINTS)}
    )
    check("zero RUNS exits nonzero", code != 0, f"(exit={code})")
    check("zero RUNS names it", "RUNS must be a positive integer" in err, "")
    # 14. Malformed points fail loudly: shapeless, non-integer, zero,
    # and empty SWEEP_POINTS alike.
    for bad_point, needle in [
        ("bogus", 'invalid SWEEP_POINTS entry "bogus"'),
        ("ax16", 'invalid SWEEP_POINTS entry "ax16"'),
        ("0x16", 'invalid SWEEP_POINTS entry "0x16"'),
    ]:
        code, _, err = run_helper(
            aggregate, make_tsv(), {"RUNS": "2", "SWEEP_POINTS": bad_point}
        )
        check(f"bad point {bad_point} exits nonzero", code != 0, f"(exit={code})")
        check(f"bad point {bad_point} names it", needle in err, "")
    code, _, err = run_helper(aggregate, make_tsv(), {"RUNS": "2", "SWEEP_POINTS": ""})
    check("empty SWEEP_POINTS exits nonzero", code != 0, f"(exit={code})")
    check("empty SWEEP_POINTS names it", "SWEEP_POINTS names no points" in err, "")
    # 15. Malformed cells fail loudly: a shapeless point, a
    # non-integer point half, a zero half, and a non-integer seq.
    point_cases = [
        ("bogus", 'invalid point "bogus"'),
        ("ax16", 'invalid point "ax16"'),
        ("0x16", 'invalid point "0x16"'),
    ]
    for bad_cell, needle in point_cases:
        tainted = make_tsv(rounds=1, points=["4x16"])
        tainted = "\n".join(
            ln for ln in tainted.splitlines() if not ln.startswith("1\t")
        )
        tainted += "\n" + line(99, bad_cell, 1) + "\n"
        code, _, err = run_helper(
            aggregate, tainted, {"RUNS": "1", "SWEEP_POINTS": "4x16"}
        )
        check(f"bad cell {bad_cell} exits nonzero", code != 0, f"(exit={code})")
        check(f"bad cell {bad_cell} names it", needle in err, "")
    tainted = make_tsv(rounds=1, points=["4x16"])
    tainted = "\n".join(ln for ln in tainted.splitlines() if not ln.startswith("1\t"))
    tainted += "\n" + line("x", "4x16", 1) + "\n"
    code, _, err = run_helper(aggregate, tainted, {"RUNS": "1", "SWEEP_POINTS": "4x16"})
    check("non-integer seq exits nonzero", code != 0, f"(exit={code})")
    check("non-integer seq names it", 'invalid seq "x"' in err, "")

    # 16. LeaseExpiry sharing its run's seq (the real producer shape:
    # run_txnwide tags every PERFRESULT line of one run with the same
    # SEQ): the exemption precedes the seq duplicate check, so this
    # aggregates fine instead of failing on the shared seq.
    shared = (
        make_tsv()
        + line(1, "2x16", 1, rate="2943.0", p99="0s").replace(
            TXNWIDE_PHASE, "phase=LeaseExpiry"
        )
        + "\n"
    )
    code, out, _ = run_helper(aggregate, shared, env)
    check("shared-seq LeaseExpiry exits zero", code == 0, f"(exit={code})")
    check("shared-seq LeaseExpiry never surfaces", "LeaseExpiry" not in out, "")

    # 17. Non-finite or negative metrics fail loudly, never as exit-0
    # tables: each bad value below rendered a median row before.
    for bad_rate in ("nan", "inf", "-1.0", "bogus"):
        tainted = make_tsv(rounds=1, points=["4x16"]).replace(
            "rate=100.0", f"rate={bad_rate}"
        )
        code, _, err = run_helper(
            aggregate, tainted, {"RUNS": "1", "SWEEP_POINTS": "4x16"}
        )
        check(f"bad rate {bad_rate} exits nonzero", code != 0, f"(exit={code})")
        check(f"bad rate {bad_rate} names rate", "invalid rate" in err, "")
    for bad_p99 in ("nan", "inf", "-1ms", "bogus"):
        tainted = make_tsv(rounds=1, points=["4x16"]).replace(
            "p99=1500us", f"p99={bad_p99}"
        )
        code, _, err = run_helper(
            aggregate, tainted, {"RUNS": "1", "SWEEP_POINTS": "4x16"}
        )
        check(f"bad p99 {bad_p99} exits nonzero", code != 0, f"(exit={code})")
        check(f"bad p99 {bad_p99} names latency", "invalid latency" in err, "")

    # 18. Missing metric tokens fail loudly with the metric named, never
    # as a traceback (both escaped as KeyError before).
    no_rate = make_tsv(rounds=1, points=["4x16"]).replace(" rate=100.0", "")
    code, _, err = run_helper(aggregate, no_rate, {"RUNS": "1", "SWEEP_POINTS": "4x16"})
    check("missing rate exits nonzero", code != 0, f"(exit={code})")
    check("missing rate names rate", "invalid rate (missing)" in err, "")
    check("missing rate has no traceback", "Traceback" not in err, "")
    no_p99 = make_tsv(rounds=1, points=["4x16"]).replace(" p99=1500us", "")
    code, _, err = run_helper(aggregate, no_p99, {"RUNS": "1", "SWEEP_POINTS": "4x16"})
    check("missing p99 exits nonzero", code != 0, f"(exit={code})")
    check("missing p99 names latency", "invalid latency (missing)" in err, "")
    check("missing p99 has no traceback", "Traceback" not in err, "")

    if failures:
        print(f"guard: {len(failures)} check(s) failed", flush=True)
        return 1
    print("guard: all sweep aggregation checks passed", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
