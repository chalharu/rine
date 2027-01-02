#!/usr/bin/env python3
"""Negative/positive test for scripts/perf-compare-aggregate.py.

Proves the aggregation contract (all TSV lines below are fixed and
literal — phase names are constants, never formatted; bad metric
values below replace one token of an otherwise complete TSV):

1. A complete TSV (every table phase exactly RUNS times per variant)
   exits zero with no `n/a` cell; a RUNS=2 TSV headers `(2 runs each)`.
2. A TSV missing one phase exits nonzero naming the variant and phase.
3. The same gap with PERF_ALLOW_MISSING exits zero rendering `skipped`
   with its reason; without a reason, or with only a partial run, it
   exits nonzero.
4. Empty stdin, a missing head variant, an unknown variant or phase
   name, a malformed RUNS, and a partial ref each exit nonzero with a
   named error; an absent ref is fine.
5. A blank-only skip reason, an unknown or structurally exempt
   allowlist entry, and a non-integer, duplicate, or out-of-range
   round number each exit nonzero with a named error.
6. A non-finite or negative rate or p99, or a missing rate or p99
   token, exits nonzero naming the metric (never an exit-0 table or
   a traceback).
7. A hanging helper returns 124 naming the timeout instead of hanging
   the test (the harness in-process timeout pin).

The helper is imported in-process (not spawned) so `coverage run`
measures this file, perf-compare-aggregate.py, the shared
perf_aggregate_common module, and the perf_aggregate_harness for the
Sonar Python coverage report; exit codes are main() return values,
stdin and environ are swapped per case. Needs no database: the CI
oracle-xe job runs it only because that job owns the coverage report.
Usage: `coverage run --append
scripts/perf-compare-aggregate-guard-test.py`.
"""

import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from perf_aggregate_harness import load_helper, make_checker, run_main

HELPER_PY = "perf-compare-aggregate.py"
ENV_KEYS = ("RUNS", "PERF_ALLOW_MISSING", "PERF_SKIP_REASON")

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
    return load_helper(HELPER_PY)


def line(variant, rnd, phase, p99):
    """One synthetic PERFRESULT line."""
    return (
        f"{variant}\t{rnd}\tPERFRESULT phase={phase} ops=200 "
        f"rate=100.0 p50=1ms p95=2ms p99={p99}"
    )


def make_tsv(rounds=1, missing="", variants=("base", "head", "ref")):
    """Full TSV minus the optional missing phase (both variants lose it,
    like a crashed subtest truncating every round's log tail), plus a
    blank line, a short line, and a phaseless line the parser skips."""
    lines = ["", "short", "base\t1\tPERFRESULT rate=1.0 p99=1ms"]
    for rnd in range(1, rounds + 1):
        for variant in variants:
            for i, ph in enumerate(PHASES):
                if ph == missing:
                    continue
                lines.append(
                    line(variant, rnd, ph, P99_BY_INDEX[i % len(P99_BY_INDEX)])
                )
    return "\n".join(lines) + "\n"


def run_helper(aggregate, tsv, env):
    """Run main() with swapped stdin/environ; return (code, out, err)."""
    return run_main(aggregate, tsv, env, ENV_KEYS)


class HangingHelper:
    """Stub whose main() outlasts the harness timeout (30s sleep)."""

    @staticmethod
    def main():
        time.sleep(30)
        return 0


class SlowHelper:
    """Stub whose main() takes ~2s (inside the harness timeout): the
    outer-alarm deduction pin measures that the restored delay lost
    about those 2s."""

    @staticmethod
    def main():
        time.sleep(2)
        return 0


def main() -> int:
    """Drive every pin; 0 only when all assertions hold."""
    aggregate = load_aggregate()
    check, failures = make_checker()

    # 1. Complete TSV: exit zero, tables present, no `n/a`.
    code, out, _ = run_helper(aggregate, make_tsv(), {"RUNS": "1"})
    check("complete exits zero", code == 0, f"(exit={code})")
    check("complete renders medians", "### median ops/s" in out, "")
    check("complete has no n/a", "n/a" not in out, "")
    # RUNS=2 TSV headers its own run count (median/run-count match).
    code, out, _ = run_helper(aggregate, make_tsv(rounds=2), {"RUNS": "2"})
    check("runs-2 exits zero", code == 0, f"(exit={code})")
    check("runs-2 headers its count", "(2 runs each, release builds" in out, "")

    # 2. Missing MirrorSweep: exit nonzero naming variant and phase.
    code, out, err = run_helper(
        aggregate, make_tsv(missing="MirrorSweep"), {"RUNS": "1"}
    )
    check("missing exits nonzero", code != 0, f"(exit={code})")
    check(
        "missing names variant and phase",
        "variant=base phase=MirrorSweep" in err
        and "variant=head phase=MirrorSweep" in err,
        "",
    )

    # 3. Allowlisted gap: exit zero, `skipped` with its reason.
    allow = {
        "RUNS": "1",
        "PERF_ALLOW_MISSING": "MirrorSweep",
        "PERF_SKIP_REASON": "sweep-only filter",
    }
    code, out, _ = run_helper(aggregate, make_tsv(missing="MirrorSweep"), allow)
    check("allowlisted exits zero", code == 0, f"(exit={code})")
    check(
        "allowlisted shows reason",
        "skipped phases (intentional: sweep-only filter): MirrorSweep" in out,
        "",
    )
    check("allowlisted renders skipped", "skipped" in out, "")
    # Same gap without a reason: exit nonzero.
    code, _, err = run_helper(
        aggregate,
        make_tsv(missing="MirrorSweep"),
        {"RUNS": "1", "PERF_ALLOW_MISSING": "MirrorSweep"},
    )
    check("reasonless allowlist exits nonzero", code != 0, f"(exit={code})")
    check("reasonless names the cause", "PERF_SKIP_REASON" in err, "")
    # A blank-only reason states nothing: whitespace must not pass as a
    # justification for skipping a phase.
    code, _, err = run_helper(
        aggregate,
        make_tsv(missing="MirrorSweep"),
        {
            "RUNS": "1",
            "PERF_ALLOW_MISSING": "MirrorSweep",
            "PERF_SKIP_REASON": "   ",
        },
    )
    check("blank-only reason exits nonzero", code != 0, f"(exit={code})")
    check("blank-only names the cause", "PERF_SKIP_REASON" in err, "")
    # An allowlist entry naming no tabled phase is a typo, not an
    # exemption: it fails even when every phase is present.
    code, _, err = run_helper(
        aggregate,
        make_tsv(),
        {"RUNS": "1", "PERF_ALLOW_MISSING": "Bogus", "PERF_SKIP_REASON": "x"},
    )
    check("unknown allowlist exits nonzero", code != 0, f"(exit={code})")
    check(
        "unknown allowlist names it",
        "unknown phase(s) in PERF_ALLOW_MISSING: Bogus" in err,
        "",
    )
    # A structurally exempt phase needs no allowlist entry: listing it
    # is the same typo shape, with its own guidance.
    code, _, err = run_helper(
        aggregate,
        make_tsv(),
        {
            "RUNS": "1",
            "PERF_ALLOW_MISSING": "LeaseExpiry",
            "PERF_SKIP_REASON": "x",
        },
    )
    check("exempt allowlist exits nonzero", code != 0, f"(exit={code})")
    check("exempt allowlist names it", "need no allowlist entry" in err, "")
    # Allowlisted but partial (1 of 2 runs): exit nonzero, never a
    # one-sample cell posing as a 2-run median.
    partial = make_tsv(rounds=2)
    partial = "\n".join(
        line
        for line in partial.splitlines()
        if "base\t2\tPERFRESULT phase=MirrorSweep" not in line
    )
    code, _, err = run_helper(
        aggregate,
        partial,
        {
            "RUNS": "2",
            "PERF_ALLOW_MISSING": "MirrorSweep",
            "PERF_SKIP_REASON": "sweep-only filter",
        },
    )
    check("partial allowlisted exits nonzero", code != 0, f"(exit={code})")
    check("partial names the shortfall", "expected 2 runs, got 1" in err, "")

    # 4. Structural gaps: each exits nonzero with a named error.
    code, _, err = run_helper(aggregate, "", {"RUNS": "1"})
    check("empty stdin exits nonzero", code != 0, f"(exit={code})")
    check("empty names the cause", "no PERFRESULT" in err, "")
    code, _, err = run_helper(
        aggregate, make_tsv(variants=("base", "ref")), {"RUNS": "1"}
    )
    check("missing head exits nonzero", code != 0, f"(exit={code})")
    check("missing head names head", "missing variant(s): head" in err, "")
    code, _, err = run_helper(
        aggregate, make_tsv(variants=("base", "head", "staging")), {"RUNS": "1"}
    )
    check("unknown variant exits nonzero", code != 0, f"(exit={code})")
    check("unknown variant names it", "unknown variant(s): staging" in err, "")
    bogus = make_tsv() + line("base", 1, "Bogus", "1ms") + "\n"
    code, _, err = run_helper(aggregate, bogus, {"RUNS": "1"})
    check("unknown phase exits nonzero", code != 0, f"(exit={code})")
    check("unknown phase names it", "unknown phase(s): Bogus" in err, "")
    code, _, err = run_helper(aggregate, make_tsv(), {"RUNS": "bogus"})
    check("malformed RUNS exits nonzero", code != 0, f"(exit={code})")
    check("malformed RUNS names it", "RUNS must be a positive integer" in err, "")
    # Zero RUNS names the same contract: the range 1..0 is empty.
    code, _, err = run_helper(aggregate, make_tsv(), {"RUNS": "0"})
    check("zero RUNS exits nonzero", code != 0, f"(exit={code})")
    check("zero RUNS names it", "RUNS must be a positive integer" in err, "")
    # A duplicate round masking a missing one passes the count check
    # (same total), so the round check must catch it loudly.
    dup = "\n".join(
        ln
        for ln in make_tsv(rounds=2).splitlines()
        if "base\t2\tPERFRESULT phase=Put " not in ln
    )
    dup += "\n" + line("base", 1, "Put", "3ms") + "\n"
    code, _, err = run_helper(aggregate, dup, {"RUNS": "2"})
    check("duplicate round exits nonzero", code != 0, f"(exit={code})")
    check("duplicate round names dup", "duplicate: 1" in err, "")
    check("duplicate round names missing", "missing: 2" in err, "")
    # An out-of-range round silently shifts which runs the median
    # covers: loud too, with the expected range named.
    oor = "\n".join(
        ln
        for ln in make_tsv().splitlines()
        if "base\t1\tPERFRESULT phase=Put " not in ln
    )
    oor += "\n" + line("base", 0, "Put", "3ms") + "\n"
    code, _, err = run_helper(aggregate, oor, {"RUNS": "1"})
    check("out-of-range round exits nonzero", code != 0, f"(exit={code})")
    check("out-of-range round names it", "out-of-range: 0" in err, "")
    # A non-integer round is malformed input, never a skippable line.
    bad = "\n".join(
        ln
        for ln in make_tsv().splitlines()
        if "base\t1\tPERFRESULT phase=Put " not in ln
    )
    bad += "\n" + line("base", "x", "Put", "3ms") + "\n"
    code, _, err = run_helper(aggregate, bad, {"RUNS": "1"})
    check("non-integer round exits nonzero", code != 0, f"(exit={code})")
    check("non-integer round names it", 'invalid round "x"' in err, "")
    # Ref present but partial: the reference must be complete too.
    ref_partial = "\n".join(
        line
        for line in make_tsv().splitlines()
        if "ref\t1\tPERFRESULT phase=Get " not in line
    )
    code, _, err = run_helper(aggregate, ref_partial, {"RUNS": "1"})
    check("partial ref exits nonzero", code != 0, f"(exit={code})")
    check("partial ref names ref", "variant=ref phase=Get " in err, "")
    # Ref absent entirely: fine (reference runs only with WITH_REF=1).
    code, out, _ = run_helper(
        aggregate, make_tsv(variants=("base", "head")), {"RUNS": "1"}
    )
    check("absent ref exits zero", code == 0, f"(exit={code})")
    check("absent ref still tables base/head", "| base | head |" in out, "")
    # LeaseExpiry is explicitly exempt, not unknown: even partial,
    # lopsided LeaseExpiry data aggregates fine and is never tabled.
    exempt = (
        make_tsv()
        + "base\t1\tPERFRESULT phase=LeaseExpiry ops=300 rate=2943.0 p50=0s p95=0s p99=0s\n"
    )
    code, out, _ = run_helper(aggregate, exempt, {"RUNS": "1"})
    check("exempt LeaseExpiry exits zero", code == 0, f"(exit={code})")
    check("exempt LeaseExpiry never surfaces", "LeaseExpiry" not in out, "")

    # Non-finite or negative metrics fail loudly, never as exit-0
    # tables: each bad value below rendered a median row before. Only
    # the first token is replaced, so the error names the first
    # offending cell.
    for bad_rate in ("nan", "inf", "-1.0", "bogus"):
        tainted = make_tsv().replace("rate=100.0", f"rate={bad_rate}", 1)
        code, _, err = run_helper(aggregate, tainted, {"RUNS": "1"})
        check(f"bad rate {bad_rate} exits nonzero", code != 0, f"(exit={code})")
        check(f"bad rate {bad_rate} names rate", "invalid rate" in err, "")
    for bad_p99 in ("nan", "inf", "-1ms", "bogus"):
        tainted = make_tsv().replace("p99=3ms", f"p99={bad_p99}", 1)
        code, _, err = run_helper(aggregate, tainted, {"RUNS": "1"})
        check(f"bad p99 {bad_p99} exits nonzero", code != 0, f"(exit={code})")
        check(f"bad p99 {bad_p99} names latency", "invalid latency" in err, "")

    # Missing metric tokens fail loudly with the metric named, never
    # as a traceback (both escaped as KeyError before).
    no_rate = make_tsv().replace(" rate=100.0", "", 1)
    code, _, err = run_helper(aggregate, no_rate, {"RUNS": "1"})
    check("missing rate exits nonzero", code != 0, f"(exit={code})")
    check("missing rate names rate", "invalid rate (missing)" in err, "")
    check("missing rate has no traceback", "Traceback" not in err, "")
    no_p99 = make_tsv().replace(" p99=3ms", "", 1)
    code, _, err = run_helper(aggregate, no_p99, {"RUNS": "1"})
    check("missing p99 exits nonzero", code != 0, f"(exit={code})")
    check("missing p99 names latency", "invalid latency (missing)" in err, "")
    check("missing p99 has no traceback", "Traceback" not in err, "")

    # A hanging helper fails fast with the 124 convention instead of
    # hanging the guard test: the stub sleeps longer than the harness
    # timeout, so the alarm must fire first.
    code, _, err = run_main(HangingHelper(), "", {"RUNS": "1"}, ENV_KEYS, timeout=2)
    check("hanging helper times out", code == 124, f"(exit={code})")
    check("timeout names the cause", "timed out after 2s" in err, "")

    # A pre-existing caller alarm survives run_main and is not
    # postponed by it: the harness saves the ITIMER_REAL delay and the
    # old handler and restores the remainder, instead of dropping the
    # caller's timer with a bare alarm(0) or giving back the full saved
    # delay after the run took its seconds. The survival pin (delay > 0)
    # fails on the alarm(0) code; the deduction pin (delay back near
    # ~28 inside 26.0..29.5 after the ~2s run — ~28.0 measured; wide on
    # the low side for slow runners, tight on the high side) fails on
    # the no-deduction restore, which reads back ~30.0. POSIX-only like
    # the harness timeout itself; the in-process timeout bounds the run.
    if hasattr(signal, "SIGALRM"):
        outer = []

        def _outer(signum, frame):
            outer.append(True)

        prev_handler = signal.getsignal(signal.SIGALRM)
        signal.signal(signal.SIGALRM, _outer)
        signal.setitimer(signal.ITIMER_REAL, 30.0)
        code, _, _ = run_helper(aggregate, make_tsv(), {"RUNS": "1"})
        delay, _ = signal.getitimer(signal.ITIMER_REAL)
        handler_now = signal.getsignal(signal.SIGALRM)
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, prev_handler)
        check(
            "outer alarm survives run_main",
            code == 0 and delay > 0,
            f"(exit={code} delay={delay})",
        )
        check("outer handler restored", handler_now is _outer, "")
        signal.signal(signal.SIGALRM, _outer)
        signal.setitimer(signal.ITIMER_REAL, 30.0)
        code, _, _ = run_main(SlowHelper(), "", {"RUNS": "1"}, ENV_KEYS, timeout=10)
        delay, _ = signal.getitimer(signal.ITIMER_REAL)
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, prev_handler)
        check(
            "outer alarm is not postponed",
            code == 0 and 26.0 < delay < 29.5,
            f"(exit={code} delay={delay})",
        )
        # An outer one-shot that expires while the run owns the timer
        # must refire immediately on return, never vanish silently (the
        # pre-fix shape disarmed it: the handler below never ran and the
        # caller never learned its deadline had passed). The 1s outer
        # expires inside the ~2s SlowHelper run (inner timeout 10s, so
        # the inner alarm never fires first); the poll below bounds the
        # wait for the refire, so a regression fails instead of hanging.
        expired = []

        def _outer_expired(signum, frame):
            expired.append(True)

        signal.signal(signal.SIGALRM, _outer_expired)
        signal.setitimer(signal.ITIMER_REAL, 1.0)
        code, _, _ = run_main(SlowHelper(), "", {"RUNS": "1"}, ENV_KEYS, timeout=10)
        deadline = time.monotonic() + 5.0
        while not expired and time.monotonic() < deadline:
            time.sleep(0.05)
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, prev_handler)
        check(
            "expired outer alarm refires",
            code == 0 and expired == [True],
            f"(exit={code} fired={expired})",
        )
        # An outer periodic timer that expires while the run owns the
        # timer must refire immediately with its interval kept, never
        # postpone the next tick by a full interval (the pre-fix shape
        # rearmed `interval` here: the 1s/5s caller below came back
        # with delay ~5.0 and the handler ran ~5s late). The 1s delay
        # expires inside the ~2s SlowHelper run (inner timeout 10s, so
        # the inner alarm never fires first); the 2s poll bound fails a
        # regression instead of hanging, and the delay/interval readout
        # pins the immediate refire against the postponed shape.
        periodic = []

        def _outer_periodic(signum, frame):
            periodic.append(True)

        signal.signal(signal.SIGALRM, _outer_periodic)
        signal.setitimer(signal.ITIMER_REAL, 1.0, 5.0)
        code, _, _ = run_main(SlowHelper(), "", {"RUNS": "1"}, ENV_KEYS, timeout=10)
        delay, interval = signal.getitimer(signal.ITIMER_REAL)
        deadline = time.monotonic() + 2.0
        while not periodic and time.monotonic() < deadline:
            time.sleep(0.05)
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, prev_handler)
        check(
            "expired periodic outer alarm refires immediately",
            code == 0
            and periodic == [True]
            and delay < 1.0
            and 4.999 < interval < 5.001,
            f"(exit={code} fired={periodic} delay={delay} interval={interval})",
        )

    if failures:
        print(f"guard: {len(failures)} check(s) failed", flush=True)
        return 1
    print("guard: all aggregation checks passed", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
