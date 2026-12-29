#!/usr/bin/env bash
# Negative/positive tests for scripts/perf-gate.sh: every direction the
# gate can decide must be pinned, so a pattern edit cannot silently
# widen the SKIP set (missed perf signal) or the RUN set (wasted 7 min).
# Runs anywhere with bash; CI runs it in the perf-gate job before deciding.
# (No `| head | grep -q` chains: grep -q closes the pipe early and trips
# SIGPIPE under pipefail. Capture first, compare after.)
set -uo pipefail

GATE="$(dirname "$0")/perf-gate.sh"
GUARD="$(dirname "$0")/perf-compare-guard.sh"
SWEEP_GATE="$(dirname "$0")/perf-sweep-gate.sh"
PASS=0
FAIL=0

first_line() {
  # Usage: first_line <command...> — stdout first line of the command.
  local out
  out="$("$@")"
  printf '%s' "${out%%$'\n'*}"
}

# guard_decide <expected> [guard args...]: pins the push-to-main guard.
guard_decide() {
  local expected="$1"
  shift
  local got
  got="$(first_line "$GUARD" "$@")"
  if [[ $got == "$expected" ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: guard [$*] expected $expected, got $got"
  fi
  return 0
}

# guard_reason <needle> [guard args...]: the SKIP/RUN reason must say why,
# so a skipped push run is auditable in the log instead of silent.
guard_reason() {
  local needle="$1"
  shift
  local out second
  out="$("$GUARD" "$@")"
  second="$(sed -n 2p <<<"$out")"
  if [[ $second == *"$needle"* ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: guard [$*] reason should contain [$needle], got [$second]"
  fi
  return 0
}

decide() {
  # decide <labels> <expected> [file...]: files go via stdin (or none).
  local labels="$1" expected="$2"
  shift 2
  local got
  if [[ $# -eq 0 ]]; then
    got="$(first_line "$GATE" --labels "$labels" < /dev/null)"
  else
    got="$(printf '%s\n' "$@" | first_line "$GATE" --labels "$labels")"
  fi
  if [[ $got == "$expected" ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: labels=[$labels] files=[$*] expected $expected, got $got"
  fi
  return 0
}

# Perf paths run.
decide "" RUN crates/rine-store-executor/src/store.rs
decide "" RUN crates/rine-store-oracle/src/db.rs
decide "" RUN crates/rine-etcd/src/watch.rs
decide "" RUN crates/rine/src/main.rs
decide "" RUN e2e/performance_test.go
decide "" RUN Cargo.lock
decide "" RUN crates/rine-store-sqlite/Cargo.toml
decide "" RUN .github/workflows/ci.yml
decide "" RUN scripts/perf-compare.sh
decide "" RUN scripts/perf-compare-aggregate.py
decide "" RUN scripts/perf-compare-aggregate-guard-test.py
decide "" RUN scripts/perf-compare-guard.sh
decide "" RUN scripts/perf-sweep-xe.sh
decide "" RUN scripts/perf-sweep-gate.sh
decide "" RUN scripts/perf-sweep-xe-test.sh
decide "" RUN scripts/env-knob-guard-test.sh
decide "" RUN scripts/xe-reset.py
# Mixed sets run when any entry is perf-relevant.
decide "" RUN README.md crates/rine/src/main.rs

# Unrelated changes skip, with a readable reason.
decide "" SKIP README.md
decide "" SKIP README.md rine-docs/guide.md scripts/etcdctl.sh
decide "docs" SKIP README.md

# The perf label forces a run whatever the paths say.
decide "perf" RUN README.md
decide "perf,docs" RUN rine-docs/guide.md
# Label order does not matter: perf anywhere in the list forces RUN
# (the CI caller joins labels with ",", never with spaces).
decide "docs,perf" RUN README.md

# An actually empty change set skips (nothing to prove); the CI caller
# never feeds an undeterminable listing here — it runs directly instead.
if [[ $(first_line "$GATE" --labels "" < /dev/null) == "SKIP" ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: empty input should SKIP"
fi

# Unknown options fail open to RUN, never to a CI error.
if [[ $(first_line "$GATE" --bogus < /dev/null) == "RUN" ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: unknown option should fail open to RUN"
fi

# Push to main: base==head is a meaningless self-comparison, so the guard
# skips loudly — the proof stays on the PR runs, it never moves post-merge.
guard_decide SKIP --base abc123 --head abc123
guard_decide SKIP --base abc123 --head abc123 --event-name push --ref refs/heads/main
guard_reason "self-comparison is meaningless" --base abc123 --head abc123
guard_reason "proof stays on PR runs" --base abc123 --head abc123 --event-name push --ref refs/heads/main

# Distinct base/head still compares.
guard_decide RUN --base abc123 --head def456
guard_reason "differ" --base abc123 --head def456

# Undeterminable inputs fail open to RUN (never a silent skip): missing
# base, missing head, unknown options, and unexpected positionals all run.
# This mirrors the perf-gate caller contract (unavailable file listing runs
# directly) and must not regress into a quiet SKIP.
guard_decide RUN --base "" --head def456
guard_decide RUN --base abc123 --head ""
guard_decide RUN --base "" --head ""
guard_reason "failing open" --base "" --head def456
guard_reason "failing open" --base abc123 --head ""
guard_decide RUN --bogus
guard_reason "failing open" --bogus
guard_decide RUN --base abc123 --head def456 extra-positional
guard_reason "failing open" --base abc123 --head def456 extra-positional

# A flag without its value is a malformed invocation: the script must exit
# nonzero with a loud ERROR naming the flag — never loop forever on the
# unshifted argument and never degrade to a silent RUN/SKIP decision.
# (Pre-fix these invocations hang: `shift 2` fails under `set -u` without
# consuming the flag, so the while loop never advances.)
expect_fail() {
  # expect_fail <needle> <command...>: fails loudly unless the command
  # exits nonzero with <needle> on stderr. Wrapped in `timeout`: a
  # validation regression must fail the test, never hang the job (the
  # pre-fix missing-value bug looped forever on an unshifted argument).
  local needle="$1"
  shift
  local out status
  out="$(timeout 10 "$@" 2>&1)"
  status=$?
  if [[ $status -eq 124 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] timed out: malformed invocations must fail fast, never hang"
  elif [[ $status -eq 0 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] should exit nonzero on a missing option value, exited 0 (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] stderr should contain [$needle], got [$out] (status $status)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}

expect_fail "--base needs a value" "$GUARD" --base
expect_fail "--head needs a value" "$GUARD" --head
expect_fail "--head needs a value" "$GUARD" --base abc123 --head
expect_fail "--event-name needs a value" "$GUARD" --base a --head b --event-name
expect_fail "--ref needs a value" "$GUARD" --base a --head b --ref
expect_fail "--labels needs a value" "$GATE" --labels

# Tail-sweep gate (TASK-4 follow-ups run only on demand): the `sweep`
# label opts in, everything else skips, and undeterminable inputs fail
# open to RUN — the sweep moves off the always-on path, while the
# perf-compare proof itself never leaves the PR runs.
sweep_decide() {
  # sweep_decide <expected> [gate args...]
  local expected="$1"
  shift
  local got
  got="$(first_line "$SWEEP_GATE" "$@")"
  if [[ $got == "$expected" ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: sweep-gate [$*] expected $expected, got $got"
  fi
  return 0
}

# The sweep label opts in, alone or combined, in any position.
sweep_decide RUN --labels "sweep"
sweep_decide RUN --labels "perf,sweep"
sweep_decide RUN --labels "sweep,docs"
# A perf label alone is NOT a sweep: the proof runs, the sweep stays off.
sweep_decide SKIP --labels "perf"
sweep_decide SKIP --labels "docs"
sweep_decide SKIP --labels ""
# Undeterminable inputs fail open to RUN, never to a silent skip.
sweep_decide RUN --bogus
sweep_decide RUN --labels "sweep" extra-positional
if [[ $(first_line "$SWEEP_GATE" --bogus) == "RUN" ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: sweep-gate unknown option should fail open to RUN"
fi
# A flag without its value is malformed: loud error, never a hang.
expect_fail "--labels needs a value" "$SWEEP_GATE" --labels

# "sweep alone" (TASK-13.4): the `sweep` label without perf paths must
# still run the benchmark job via the sweep output, even though the
# perf-compare gate skips on the same input. This pair pins the reason
# the job-level condition is `run || sweep`: gate SKIP + sweep RUN.
sweep_alone() {
  local gate_out sweep_out gate_first sweep_first
  gate_out="$(printf '%s\n' "$@" | timeout 10 "$GATE" --labels "sweep")"
  gate_first="${gate_out%%$'\n'*}"
  sweep_out="$(timeout 10 "$SWEEP_GATE" --labels "sweep")"
  sweep_first="${sweep_out%%$'\n'*}"
  if [[ $gate_first == "SKIP" && $sweep_first == "RUN" ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: sweep-alone [$*] needs gate SKIP + sweep RUN, got gate [$gate_first] sweep [$sweep_first]"
  fi
  return 0
}
sweep_alone README.md
sweep_alone README.md rine-docs/guide.md

# Undeterminable sweep inputs fail open to RUN even with the sweep label
# present: a stray positional must never become a silent skip.
sweep_decide RUN --labels "sweep" extra-positional

# Job-level condition pin (TASK-17.1, hardened TASK-18.1): the
# perf-compare job must start on `run == 'true' || sweep == 'true'` so
# a sweep-only PR still runs the job (the sweep step keeps its own
# guard). The sweep_alone pair above only pins the gate outputs — it
# cannot see the YAML — so a regression to the old run-only condition
# would silently skip sweep-only PRs and nothing above would fail. Pin
# the YAML itself through one shared matcher: the positive asserts the
# real file satisfies it, each negative replays a lookalike through the
# SAME matcher and requires no match — so every negative has detection
# power instead of asserting on a fixed string that could never match.
#
# The matcher is anchored to the job context, not just the `if:` text:
# exactly 4-space indent (the job-level depth; steps sit at 8) inside
# the `perf-compare` job, with the full line equal to the combined
# condition. That rejects the three TASK-18 lookalikes: a step-level
# copy (wrong indent/job), trailing comment residue, and an appended
# `&& false` — none of which may start the job. All probes run under
# `timeout`: a stuck read must fail, never hang the job.
job_condition_present() {
  # job_condition_present <file>: succeeds iff <file> carries the
  # combined condition on the perf-compare job's own `if:` line.
  local target="$1"
  timeout 10 env PERF_GATE_TARGET="$target" python3 <<'EOF'
import os
import sys
path = os.environ["PERF_GATE_TARGET"]
expected = "    if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true'"
job = None
with open(path) as f:
    for raw in f:
        line = raw.rstrip("\n")
        # A job key sits at exactly 2-space indent (`  <name>:`);
        # anything deeper (steps, keys) never updates the job.
        indent = len(line) - len(line.lstrip(" "))
        if indent == 2 and line.strip().endswith(":"):
            job = line.strip()[:-1]
        # Only the perf-compare job's own 4-space `if:` counts; an
        # 8-space step-level copy lives under a different indent and
        # never matches, even with identical condition text.
        if job == "perf-compare" and line.rstrip() == expected.rstrip():
            sys.exit(0)
sys.exit(1)
EOF
}
CI_YML="$(dirname "$0")/../.github/workflows/ci.yml"
if job_condition_present "$CI_YML"; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: ci.yml perf-compare job must run on its own if: line [run == 'true' || sweep == 'true']"
fi
# Each negative replays one TASK-18 lookalike through the SAME matcher:
# old run-only text, a step-level copy (8-space indent, the shape a
# misplaced guard would take), trailing comment residue, and an
# appended `&& false`. All must fail to match.
OLD_YML="$(mktemp)"
printf '%s\n' "    if: needs.perf-gate.outputs.run == 'true'" >"$OLD_YML"
if job_condition_present "$OLD_YML"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: old run-only job condition must not satisfy the combined-condition matcher"
else
  PASS=$((PASS + 1))
fi
rm -f "$OLD_YML"
STEP_YML="$(mktemp)"
printf '%s\n' \
  '  perf-compare:' \
  '    needs: [perf-gate]' \
  "        if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true'" \
  >"$STEP_YML"
if job_condition_present "$STEP_YML"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: step-level (8-space) if: copy must not satisfy the job-level matcher"
else
  PASS=$((PASS + 1))
fi
rm -f "$STEP_YML"
COMMENT_YML="$(mktemp)"
printf '%s\n' \
  '  perf-compare:' \
  '    needs: [perf-gate]' \
  "    if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true' # sweep" \
  >"$COMMENT_YML"
if job_condition_present "$COMMENT_YML"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: comment residue on the if: line must not satisfy the matcher"
else
  PASS=$((PASS + 1))
fi
rm -f "$COMMENT_YML"
ANDFALSE_YML="$(mktemp)"
printf '%s\n' \
  '  perf-compare:' \
  '    needs: [perf-gate]' \
  "    if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true' && false" \
  >"$ANDFALSE_YML"
if job_condition_present "$ANDFALSE_YML"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: appended && false on the if: line must not satisfy the matcher"
else
  PASS=$((PASS + 1))
fi
rm -f "$ANDFALSE_YML"

# Phase-completeness pin (TASK-18.2): the perf-compare aggregation must
# fail loudly when a phase is missing, instead of rendering `n/a`.
# Intentional skips stay explicit via PERF_ALLOW_MISSING + reason. Each
# probe runs under `timeout`: a stuck aggregator must fail, never hang
# the job. Synthetic TSVs carry one line per (variant, round, phase)
# with RUNS=1, so one missing line is one missing phase. FAIL lines go
# to stderr (shell S7677: error text belongs on stderr, not stdout).
AGGREGATOR="$(dirname "$0")/perf-compare-aggregate.py"
PHASES="Put Txn TxnWide Overwrite1 Overwrite8 OverwriteRW GetRW DeleteSeq DeleteCAS GrownOverwrite GrownDelete MirrorSweep CAS CASParallel Get Range GetMixed ListMixed MixedChurn Watch WatchFanout"
make_tsv() {
  # make_tsv <out> [missing_phase]: full 2-variant x 21-phase TSV
  # minus the optional missing phase (both variants lose it, like a
  # crashed subtest truncating every round's log tail).
  local out="$1" missing="${2:-}"
  : >"$out"
  for v in base head; do
    for ph in $PHASES; do
      if [[ $ph == "$missing" ]]; then continue; fi
      printf '%s\t1\tPERFRESULT phase=%s ops=200 rate=100.0 p50=1ms p95=2ms p99=3ms\n' "$v" "$ph" >>"$out"
    done
  done
}
AGG_TSV="$(mktemp)"
# Positive: a complete TSV aggregates (no `n/a`, exit 0).
make_tsv "$AGG_TSV"
if timeout 10 env RUNS=1 python3 "$AGGREGATOR" <"$AGG_TSV" >"$AGG_TSV.out" 2>&1; then
  if grep -q 'n/a' "$AGG_TSV.out"; then
    FAIL=$((FAIL + 1))
    echo "FAIL: complete phases must not render n/a" >&2
  else
    PASS=$((PASS + 1))
  fi
else
  FAIL=$((FAIL + 1))
  echo "FAIL: complete phases must aggregate successfully" >&2
  cat "$AGG_TSV.out"
fi
# Negative: one missing phase (MirrorSweep) fails loudly, naming it.
make_tsv "$AGG_TSV" "MirrorSweep"
if timeout 10 env RUNS=1 python3 "$AGGREGATOR" <"$AGG_TSV" >"$AGG_TSV.out" 2>&1; then
  FAIL=$((FAIL + 1))
  echo "FAIL: missing MirrorSweep must fail loudly, but aggregated successfully" >&2
  cat "$AGG_TSV.out"
else
  if grep -q 'ERROR: missing PERFRESULT for variant=.* phase=MirrorSweep' "$AGG_TSV.out"; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: missing-phase error must name variant and phase" >&2
    cat "$AGG_TSV.out"
  fi
fi
# Intentional skip: the same gap with PERF_ALLOW_MISSING + reason
# aggregates, rendering `skipped` with the reason shown — the loud
# failure above and this explicit skip are different paths, never the
# same silent `n/a`.
if timeout 10 env RUNS=1 PERF_ALLOW_MISSING="MirrorSweep" PERF_SKIP_REASON="sweep-only filter" \
  python3 "$AGGREGATOR" <"$AGG_TSV" >"$AGG_TSV.out" 2>&1; then
  if grep -q 'skipped phases (intentional: sweep-only filter): MirrorSweep' "$AGG_TSV.out" \
    && grep -q 'skipped' "$AGG_TSV.out"; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: intentional skip must render skipped with its reason" >&2
    cat "$AGG_TSV.out"
  fi
else
  FAIL=$((FAIL + 1))
  echo "FAIL: allowlisted MirrorSweep must aggregate successfully" >&2
  cat "$AGG_TSV.out"
fi
rm -f "$AGG_TSV" "$AGG_TSV.out"

echo "perf-gate tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
