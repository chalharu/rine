#!/usr/bin/env python3
"""Aggregate perf-compare PERFRESULT lines into median tables.

Reads the results TSV written by scripts/perf-compare.sh on stdin (each
line: `<variant>\\t<round>\\tPERFRESULT phase=... rate=... p50=...
p95=... p99=...`) and prints the median ops/s and median p99 tables on
stdout. Stdin keeps file input out of the open sink entirely: no input
path ever reaches `open`, so no traversal is constructible. The drains
TSV stays out of the medians entirely: the caller echoes it raw for
audit, so this helper takes no drains input.

Missing data fails loudly (exit 1, `ERROR:` on stderr, never a
traceback) instead of rendering `n/a`: empty stdin, a missing base or
head variant, an unknown variant or phase name, an unknown allowlist
entry, a blank-only skip reason, and any (variant, phase) shortfall
each fail with a named error. Every present variant (base, head, and
ref when WITH_REF=1 runs it — the client runs the same suite for
each) must carry exactly RUNS samples per table phase, and the samples
must be exactly rounds 1..RUNS (a duplicate round masking a missing
one still fails), so a displayed median always matches its `(runs
each)` header.

Intentional skips are allowlisted, never silent: phases named in the
`PERF_ALLOW_MISSING` env (comma-separated) may be absent, but only
with a non-blank `PERF_SKIP_REASON` stating why, only for tabled
phase names (an unknown entry is a typo, never an exemption), and the
exemption covers absence only (`got == 0` renders `skipped`): a
partial run still fails, and a fully present allowlisted phase renders
its data. The default (env unset) allows no skips, so the CI
perf-compare run — which exercises every phase — fails on any gap.

`LeaseExpiry` is explicitly exempt (EXEMPT_PHASES with its reason):
its raw PERFRESULT lines stay auditable in the log, but it never enters
the median tables and is never counted — not even partial LeaseExpiry
data can fail the run. That exclusion is by table design, not a skip,
so it needs no allowlist entry and no RUNS count.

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

# Phases the client emits but the tables never carry, by structural
# design with a stated reason — not an allowlist: no env var, no
# per-run opt-in. The reason is structural (the phase measures
# something incomparable), so it cannot drift per run.
EXEMPT_PHASES = {
    "LeaseExpiry": "poller-quantization noise: measures the expiry poller, not a comparable operation",
}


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
    """TSV lines to ({(variant, phase): [result dicts]}, {(variant, phase): [rounds]}).

    The round column must be an integer: a non-integer round is
    malformed input, never a skippable line, so it fails loudly here
    instead of silently shifting the medians. Range and uniqueness are
    checked later by `round_errors`, once RUNS is known.
    """
    vals = defaultdict(list)
    rounds = defaultdict(list)
    for lineno, line in enumerate(lines, 1):
        parts = line.split()
        if len(parts) < 3:
            continue
        variant = parts[0]
        try:
            rnd = int(parts[1])
        except ValueError:
            raise AggregationError(
                f'invalid round "{parts[1]}" for variant={variant} '
                f"(line {lineno}: rounds must be integers 1..RUNS)"
            ) from None
        kv = {}
        for p in parts[2:]:
            if "=" in p:
                k, v = p.split("=", 1)
                kv[k] = v
        if "phase" not in kv:
            continue
        vals[(variant, kv["phase"])].append(kv)
        rounds[(variant, kv["phase"])].append(rnd)
    return vals, rounds


class AggregationError(Exception):
    """Loud, single-line failure (no traceback): the comparison is
    incomplete or the invocation is malformed."""


def missing_errors(vals, runs, allow):
    """Loud gap descriptions, one per (variant, phase) shortfall.

    Every present variant (base, head, and ref when WITH_REF=1) must
    carry exactly `runs` samples per table phase: the client runs the
    same suite for each, so a shortfall is a broken comparison, never
    a quieter signal. The allowlist exempts absence only (`got == 0`):
    a partial run still fails, otherwise a one-sample cell would pose
    as a `runs`-sample median.
    """
    errors = []
    for variant in sorted({pair[0] for pair in vals}):
        for ph in PHASES:
            got = len(vals.get((variant, ph), []))
            if ph in allow and got == 0:
                continue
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


def check_variants(vals):
    """Reject empty input, unknown variants, and a missing base/head."""
    if not vals:
        raise AggregationError(
            "no PERFRESULT lines on stdin (empty input cannot aggregate)"
        )
    present = {pair[0] for pair in vals}
    unknown = sorted(present - set(VARIANT_ORDER))
    if unknown:
        raise AggregationError(
            f"unknown variant(s): {', '.join(unknown)} (expected base, head, ref)"
        )
    missing = [v for v in ("base", "head") if v not in present]
    if missing:
        raise AggregationError(
            f"missing variant(s): {', '.join(missing)} (comparison needs base and head)"
        )


def check_phases(vals):
    """Reject phase names outside the table list (a renamed or brand-new
    phase must extend PHASES explicitly, never slip past silently).
    Structurally exempt phases (EXEMPT_PHASES) pass: they are emitted
    but never tabled, by design with a stated reason."""
    observed = {pair[1] for pair in vals} - set(PHASES) - set(EXEMPT_PHASES)
    if observed:
        raise AggregationError(
            f"unknown phase(s): {', '.join(sorted(observed))} (extend PHASES to table them)"
        )


def check_allowlist(allow):
    """Reject allowlist entries that can never exempt anything.

    An unknown name is a typo that would otherwise pass silently while
    the intended phase still fails the comparison; a structurally
    exempt phase (`LeaseExpiry`) needs no allowlist entry by design, so
    listing it is the same typo shape. Both fail loudly here instead of
    passing as a no-op exemption.
    """
    unknown = sorted(set(allow) - set(PHASES) - set(EXEMPT_PHASES))
    if unknown:
        raise AggregationError(
            f"unknown phase(s) in PERF_ALLOW_MISSING: {', '.join(unknown)} "
            f"(allowlist only tabled phases: {', '.join(PHASES)})"
        )
    exempt = sorted(set(allow) & set(EXEMPT_PHASES))
    if exempt:
        raise AggregationError(
            f"exempt phase(s) in PERF_ALLOW_MISSING: {', '.join(exempt)} "
            "(structurally exempt phases need no allowlist entry; remove them)"
        )


def round_errors(rounds, runs):
    """Loud gap descriptions, one per (variant, phase) with bad rounds.

    Counts alone cannot prove round integrity: a duplicate round
    masking a missing one passes the count check with the wrong
    samples, and an out-of-range round (0, or past RUNS) silently
    shifts which runs the median covers. Every tabled cell must hold
    exactly rounds 1..RUNS; exempt phases never reach the tables, so
    they carry no round contract.
    """
    errors = []
    for variant, phase in sorted(rounds):
        if phase not in PHASES:
            continue
        got = rounds[(variant, phase)]
        want = list(range(1, runs + 1))
        if sorted(got) != want:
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
                f"bad rounds for variant={variant} phase={phase} "
                f"(got [{', '.join(map(str, sorted(got)))}], "
                f"expected exactly rounds 1..{runs}{suffix})"
            )
    return errors


def render_tables(vals, runs, allow, skip_reason):
    """Median ops/s and p99 tables; allowlisted gaps render as `skipped`."""
    variants = sorted({pair[0] for pair in vals}, key=lambda v: VARIANT_ORDER[v])
    # The header names only the phases actually rendered as `skipped`
    # (allowlisted AND absent in at least one variant): a fully present
    # allowlisted phase shows its data, so it must not pose as skipped.
    skipped = sorted(
        {ph for ph in allow if any(not vals.get((v, ph)) for v in variants)}
    )
    out = []
    if skipped:
        reason = f": {skip_reason}" if skip_reason else ""
        out.append(f"skipped phases (intentional{reason}): {', '.join(skipped)}")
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


def run():
    """Aggregate stdin; 0 on complete tables, 1 naming every gap."""
    runs = parse_runs(os.environ.get("RUNS", "3"))
    allow = {
        name.strip()
        for name in os.environ.get("PERF_ALLOW_MISSING", "").split(",")
        if name.strip()
    }
    # A blank-only reason states nothing: strip first so whitespace
    # cannot pass as a justification for skipping a phase.
    skip_reason = os.environ.get("PERF_SKIP_REASON", "").strip()
    if allow and not skip_reason:
        raise AggregationError(
            "PERF_ALLOW_MISSING is set without PERF_SKIP_REASON (state the reason)"
        )
    vals, rounds = parse_results(sys.stdin)
    check_variants(vals)
    check_phases(vals)
    check_allowlist(allow)
    errors = missing_errors(vals, runs, allow)
    errors.extend(round_errors(rounds, runs))
    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
        return 1
    print(render_tables(vals, runs, allow, skip_reason))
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
