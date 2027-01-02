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
decide "" RUN scripts/perf-sweep-aggregate.py
decide "" RUN scripts/perf-sweep-aggregate-guard-test.py
decide "" RUN scripts/perf_aggregate_common.py
decide "" RUN scripts/perf_aggregate_harness.py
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
  # job_condition_present <file>: succeeds iff the perf-compare job
  # carries exactly one 4-space `if:` line and it equals the combined
  # condition. The exactly-one rule closes the duplicate-key hole: a
  # file with the correct line plus a second (`&& false`-appended) copy
  # must not pass on the first match, since YAML would honor the last.
  local target="$1"
  timeout 10 env PERF_GATE_TARGET="$target" python3 <<'EOF'
import os
import sys
path = os.environ["PERF_GATE_TARGET"]
expected = "    if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true'"
job = None
found = []
with open(path) as f:
    for raw in f:
        line = raw.rstrip("\n")
        # A job key sits at exactly 2-space indent (`  <name>:`);
        # anything deeper (steps, keys) never updates the job.
        indent = len(line) - len(line.lstrip(" "))
        if indent == 2 and line.strip().endswith(":"):
            job = line.strip()[:-1]
        # Only 4-space `if:` lines inside the perf-compare job count;
        # an 8-space step-level copy lives under a different indent and
        # never matches, even with identical condition text.
        if job == "perf-compare" and indent == 4 and line.strip().startswith("if:"):
            found.append(line.rstrip())
sys.exit(0 if found == [expected] else 1)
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
# Repeated YAML/TSV fragments live in variables, not literals.
JOB_KEY='  perf-compare:'
JOB_NEEDS='    needs: [perf-gate]'
BASE_HEAD='base head'

# old run-only text (with the job header, so it fails on the condition
# text itself — proving the TEXT pin has detection power, not just the
# job-context tracking), a step-level copy (8-space indent, the shape a
# misplaced guard would take), trailing comment residue, an appended
# `&& false`, and a duplicate-key file (correct line plus a second copy:
# YAML would honor the last, so first-match acceptance must not pass).
# All must fail to match.
OLD_YML="$(mktemp)"
printf '%s\n' \
  "$JOB_KEY" \
  "$JOB_NEEDS" \
  "    if: needs.perf-gate.outputs.run == 'true'" \
  >"$OLD_YML"
if job_condition_present "$OLD_YML"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: old run-only job condition must not satisfy the combined-condition matcher"
else
  PASS=$((PASS + 1))
fi
rm -f "$OLD_YML"
STEP_YML="$(mktemp)"
printf '%s\n' \
  "$JOB_KEY" \
  "$JOB_NEEDS" \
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
  "$JOB_KEY" \
  "$JOB_NEEDS" \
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
  "$JOB_KEY" \
  "$JOB_NEEDS" \
  "    if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true' && false" \
  >"$ANDFALSE_YML"
if job_condition_present "$ANDFALSE_YML"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: appended && false on the if: line must not satisfy the matcher"
else
  PASS=$((PASS + 1))
fi
rm -f "$ANDFALSE_YML"
DUP_YML="$(mktemp)"
printf '%s\n' \
  "$JOB_KEY" \
  "$JOB_NEEDS" \
  "    if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true'" \
  "    if: needs.perf-gate.outputs.run == 'true' || needs.perf-gate.outputs.sweep == 'true' && false" \
  >"$DUP_YML"
if job_condition_present "$DUP_YML"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: duplicate-key file (correct line plus a second copy) must not satisfy the matcher"
else
  PASS=$((PASS + 1))
fi
rm -f "$DUP_YML"

# Phase-completeness pin (TASK-18.2): the perf-compare aggregation must
# fail loudly when a phase is missing, instead of rendering `n/a`.
# Intentional skips stay explicit via PERF_ALLOW_MISSING + reason, and
# only absence is exempt (a partial allowlisted run still fails, so a
# one-sample cell can never pose as a RUNS-sample median). Each probe
# runs under `timeout`: a stuck aggregator must fail, never hang the
# job. FAIL lines go to stderr (shell S7677: error text belongs on
# stderr, not stdout).
AGGREGATOR="$(dirname "$0")/perf-compare-aggregate.py"
# Shared dropped-phase name for the aggregation pins below (Sonar S1192:
# one constant, not a repeated literal).
AGG_DROP="MirrorSweep"
PHASES="Put Txn TxnWide Overwrite1 Overwrite8 OverwriteRW GetRW DeleteSeq DeleteCAS GrownOverwrite GrownDelete MirrorSweep CAS CASParallel Get Range GetMixed ListMixed MixedChurn Watch WatchFanout"
make_tsv() {
  # make_tsv <out> <variants> <rounds> [missing_phase] [extra_line]:
  # synthetic results TSV; the missing phase is dropped everywhere
  # (like a crashed subtest truncating every round's log tail).
  local out="$1" variants="$2" rounds="$3" missing="${4:-}" extra="${5:-}"
  : >"$out"
  for r in $(seq 1 "$rounds"); do
    for v in $variants; do
      for ph in $PHASES; do
        if [[ $ph == "$missing" ]]; then continue; fi
        printf '%s\t%s\tPERFRESULT phase=%s ops=200 rate=100.0 p50=1ms p95=2ms p99=3ms\n' "$v" "$r" "$ph" >>"$out"
      done
    done
  done
  if [[ -n $extra ]]; then printf '%s\n' "$extra" >>"$out"; fi
}
# agg_case <desc> <want_rc> <needle> [VAR=val ...]: run the aggregator
# on $AGG_TSV with the env, requiring exit code and needle. A stuck run
# fails via `timeout`, never hangs the job; a hang would surface as a
# wrong exit code (124), never a pass.
agg_case() {
  local desc="$1" want_rc="$2" needle="$3"
  shift 3
  local out status
  out="$(timeout 10 env "$@" python3 "$AGGREGATOR" <"$AGG_TSV" 2>&1)"
  status=$?
  if [[ $status -ne "$want_rc" ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc: expected exit $want_rc, got $status (out: $out)" >&2
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc: output should contain [$needle], got [$out] (status $status)" >&2
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
AGG_TSV="$(mktemp)"
# Positive: a complete TSV aggregates (no `n/a`, exit 0).
make_tsv "$AGG_TSV" "$BASE_HEAD" 1
agg_case "complete phases aggregate" 0 "### median ops/s" RUNS=1
if grep -q 'n/a' <<<"$(timeout 10 env RUNS=1 python3 "$AGGREGATOR" <"$AGG_TSV" 2>&1)"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: complete phases must not render n/a" >&2
else
  PASS=$((PASS + 1))
fi
# RUNS=2 TSV headers its own run count (median/run-count match).
make_tsv "$AGG_TSV" "$BASE_HEAD" 2
agg_case "runs-2 headers its count" 0 "(2 runs each, release builds" RUNS=2
# Negative: one missing phase (MirrorSweep) fails loudly, naming it.
make_tsv "$AGG_TSV" "$BASE_HEAD" 1 "$AGG_DROP"
agg_case "missing MirrorSweep fails" 1 "ERROR: missing PERFRESULT for variant=base phase=MirrorSweep" RUNS=1
agg_case "missing names head too" 1 "ERROR: missing PERFRESULT for variant=head phase=MirrorSweep" RUNS=1
# Intentional skip: the same gap with PERF_ALLOW_MISSING + reason
# aggregates, rendering `skipped` with the reason shown — the loud
# failure above and this explicit skip are different paths, never the
# same silent `n/a`.
agg_case "allowlisted skip aggregates" 0 "skipped phases (intentional: sweep-only filter): MirrorSweep" \
  RUNS=1 PERF_ALLOW_MISSING="$AGG_DROP" PERF_SKIP_REASON="sweep-only filter"
# Same gap without a reason: exit nonzero.
agg_case "reasonless allowlist fails" 1 "PERF_ALLOW_MISSING is set without PERF_SKIP_REASON" \
  RUNS=1 PERF_ALLOW_MISSING="$AGG_DROP"
# A blank-only reason states nothing: whitespace must not pass as a
# justification for skipping a phase.
agg_case "blank-only reason fails" 1 "PERF_ALLOW_MISSING is set without PERF_SKIP_REASON" \
  RUNS=1 PERF_ALLOW_MISSING="$AGG_DROP" PERF_SKIP_REASON="   "
# An allowlist entry that names no tabled phase is a typo, not an
# exemption: it must fail even when every phase is present.
agg_case "unknown allowlist phase fails" 1 "unknown phase(s) in PERF_ALLOW_MISSING: Bogus" \
  RUNS=1 PERF_ALLOW_MISSING="Bogus" PERF_SKIP_REASON="x"
# A structurally exempt phase needs no allowlist entry: listing it is
# the same typo shape and fails with its own guidance.
agg_case "exempt phase in allowlist fails" 1 "need no allowlist entry" \
  RUNS=1 PERF_ALLOW_MISSING="LeaseExpiry" PERF_SKIP_REASON="x"
# Allowlisted but partial (RUNS=2, one round present): exit nonzero, so
# a one-sample cell can never pose as a 2-run median.
make_tsv "$AGG_TSV" "$BASE_HEAD" 2
grep -v '^base	2	PERFRESULT phase=MirrorSweep ' "$AGG_TSV" >"$AGG_TSV.part"
mv "$AGG_TSV.part" "$AGG_TSV"
agg_case "partial allowlisted fails" 1 "expected 2 runs, got 1" \
  RUNS=2 PERF_ALLOW_MISSING="$AGG_DROP" PERF_SKIP_REASON="x"
# Structural gaps, each with its named error.
: >"$AGG_TSV"
agg_case "empty stdin fails" 1 "no PERFRESULT lines on stdin" RUNS=1
make_tsv "$AGG_TSV" "base ref" 1
agg_case "missing head fails" 1 "missing variant(s): head" RUNS=1
make_tsv "$AGG_TSV" "base head staging" 1
agg_case "unknown variant fails" 1 "unknown variant(s): staging" RUNS=1
make_tsv "$AGG_TSV" "$BASE_HEAD" 1 "" "$(printf 'base\t1\tPERFRESULT phase=Bogus ops=1 rate=1.0 p50=1ms p95=1ms p99=1ms')"
agg_case "unknown phase fails" 1 "unknown phase(s): Bogus" RUNS=1
make_tsv "$AGG_TSV" "$BASE_HEAD" 1
agg_case "malformed RUNS fails" 1 "RUNS must be a positive integer" RUNS=bogus
agg_case "zero RUNS fails" 1 "RUNS must be a positive integer" RUNS=0
# Round integrity: a duplicate round masking a missing one passes the
# count check (same total), so the round check must catch it loudly.
make_tsv "$AGG_TSV" "$BASE_HEAD" 2
grep -v $'^base\t2\tPERFRESULT phase=Put ' "$AGG_TSV" >"$AGG_TSV.part"
mv "$AGG_TSV.part" "$AGG_TSV"
printf 'base\t1\tPERFRESULT phase=Put ops=200 rate=100.0 p50=1ms p95=2ms p99=3ms\n' >>"$AGG_TSV"
agg_case "duplicate round fails" 1 "duplicate: 1" RUNS=2
agg_case "duplicate names the missing round" 1 "missing: 2" RUNS=2
# An out-of-range round (0 here) silently shifts which runs the median
# covers: loud too, with the expected range named.
make_tsv "$AGG_TSV" "$BASE_HEAD" 1
grep -v $'^base\t1\tPERFRESULT phase=Put ' "$AGG_TSV" >"$AGG_TSV.part"
mv "$AGG_TSV.part" "$AGG_TSV"
printf 'base\t0\tPERFRESULT phase=Put ops=200 rate=100.0 p50=1ms p95=2ms p99=3ms\n' >>"$AGG_TSV"
agg_case "out-of-range round fails" 1 "out-of-range: 0" RUNS=1
# A non-integer round is malformed input, never a skippable line.
make_tsv "$AGG_TSV" "$BASE_HEAD" 1
grep -v $'^base\t1\tPERFRESULT phase=Put ' "$AGG_TSV" >"$AGG_TSV.part"
mv "$AGG_TSV.part" "$AGG_TSV"
printf 'base\tx\tPERFRESULT phase=Put ops=200 rate=100.0 p50=1ms p95=2ms p99=3ms\n' >>"$AGG_TSV"
agg_case "non-integer round fails" 1 'invalid round "x"' RUNS=1
# Ref present but partial: the reference must be complete too.
make_tsv "$AGG_TSV" "base head ref" 1
grep -vE '^ref	1	PERFRESULT phase=Get(RW|Mixed)? ' "$AGG_TSV" >"$AGG_TSV.part"
mv "$AGG_TSV.part" "$AGG_TSV"
agg_case "partial ref fails" 1 "variant=ref phase=GetRW" RUNS=1
# Ref absent entirely: fine (reference runs only with WITH_REF=1).
make_tsv "$AGG_TSV" "$BASE_HEAD" 1
agg_case "absent ref aggregates" 0 "| base | head |" RUNS=1
# LeaseExpiry is explicitly exempt, not unknown: even partial, lopsided
# LeaseExpiry data (one sample, base only) aggregates fine and is never
# tabled. This is the positive side of the unknown-phase pin above.
make_tsv "$AGG_TSV" "$BASE_HEAD" 1
printf 'base\t1\tPERFRESULT phase=LeaseExpiry ops=300 rate=2943.0 p50=0s p95=0s p99=0s\n' >>"$AGG_TSV"
agg_case "exempt LeaseExpiry aggregates" 0 "### median ops/s" RUNS=1
LE_OUT="$(timeout 10 env RUNS=1 python3 "$AGGREGATOR" <"$AGG_TSV" 2>&1)"
if [[ $LE_OUT == *"LeaseExpiry"* ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: exempt LeaseExpiry must never appear in tables or errors" >&2
else
  PASS=$((PASS + 1))
fi

# Failure-evidence pins for perf-compare.sh itself (TASK-20.2): a
# client run that crashes, and a client run that exits 0 with zero
# PERFRESULT lines, must each fail on the run itself with the run-log
# tail in the output — never sail through to a context-free
# aggregation error. Stubs keep this binary-free: a fake `go` (the
# client), HEAD/BASE_RINE=/bin/true, and a one-shot TCP listener so
# wait_port succeeds instantly (run_perf does `cd e2e`, so this runs
# from the repo root like the rest of this file). Every probe runs
# under `timeout`: a stuck compare must fail, never hang the job.
# Pre-fix the zero-row probe fails: run_perf accepted the empty run
# and only the aggregation complained, so the marker never reached
# the output.
COMPARE_SH="$(dirname "$0")/perf-compare.sh"
if command -v python3 >/dev/null 2>&1; then
  # Fixture/probe budgets (TASK-21.2): one stub listener serves both
  # compare probes below, so its lifetime must exceed their combined
  # timeout budget — the probes own the deadline, a fixture that
  # expires first turns slow runners into timeout FAILs that look like
  # hangs. Fixed by extending the fixture (not by shortening the
  # probes: an extremely slow runner needs the full probe budget, and
  # a shorter deadline would trade the flake for false timeout
  # failures). (Pre-fix: 55s listener vs 2x60s probes.)
  PC_PROBE_TIMEOUT=60
  # Shared probe name: the scanner patterns below expand it instead of
  # spelling it, so the scanner's own lines never contain a literal
  # (literals appear only in comments, this definition, real
  # invocations, and the exact-line exclusion in the stray scan).
  _CMP='compare_probe'
  export _CMP
  # Split probe-name parts for the definition-match fixtures below
  # (Sonar S1192: the compare_ literal lives exactly here; every use
  # assembles the value from these parts, so no second literal exists
  # for this file's own scans to trip on).
  CMP_PRE='compare_'
  CMP_POST='probe'
  export CMP_PRE CMP_POST
  # Shared redirect-prefix unit for the definition gate below: a
  # redirection word (`>f`, `2>err`, `>>f`, `<>f`, `<f`, `<<eof`,
  # `<<-eof`, `<<<str`, `&>f`, `>&2`, `<&-`, `{fd}>f`) plus its
  # source word (quoted spans and simple process substitutions
  # included). Dup operators (`>&N`, `<&N`) take no word: consuming
  # the target word after one would eat the evidence. One ERE
  # spelling shared by every gate that must see through a prefix —
  # a fix in one place reaches the def gate, the eval/trap gates,
  # and the mapfile middle together, so the three cannot drift
  # apart the way the var/carrier prefix core once did.
  # shellcheck disable=SC2089 # literal ERE stored for quoted reuse below
  CMP_REDIR='([0-9]*<>|[0-9]*>>?|[0-9]*<<<|[0-9]*<<-?|[0-9]*<<?|[0-9]*>|&>>?|\{[A-Za-z_][A-Za-z0-9_]*\}[0-9]*(<>|>>?|<<-?|<<<|<|>|>&[0-9-]*|<&[0-9-]*))([[:space:]]*(<\([^)]*\)|>\([^)]*\)|"[^"]*"|'"'"'[^'"'"']*'"'"'|&[0-9-]+|[^[:space:];&|(){}<>]+))?|[0-9]+>&[0-9-]*|[0-9]+<&[0-9-]*|>&[0-9-]*|<&[0-9-]*'
  # shellcheck disable=SC2090 # export of a literal pattern is intended
  export CMP_REDIR
  # probe_count <file>: number of compare_probe invocations in <file>.
  # The listener pin below reads this count from the test itself
  # (never hand-copied): adding a compare_probe call without extending
  # the fixture fails the pin instead of silently under-provisioning
  # the listener. Pure: prints the count (grep -o prints one line per
  # occurrence; empty output with status 1 is the clean zero, which the
  # caller treats as a loud failure). Occurrences, not lines: two calls
  # on one line (`a ...; b ...`) count 2 — the pre-fix `grep -c` shape
  # counted lines and silently halved that budget.
  # The match counts every call shape: line-start or mid-line (`;`,
  # `&&`, `if`, loops), any indent, single or double quotes, and
  # env-prefixed (`FOO=1 compare_probe ...`) — the name only needs a
  # non-word char before it and whitespace plus a quote after it.
  probe_count() {
    local file="$1"
    grep -oE "(^|[^A-Za-z0-9_\"'./-])${_CMP}[[:space:]]+[\"']" "$file" | wc -l | tr -d '[:space:]'
  }
  export -f probe_count
  # probe_count_is <file> <expected>: the count runs under `timeout`
  # so a stuck scan fails instead of hanging the job, and must equal
  # the expectation exactly. The child re-establishes `_CMP` from an
  # argument (never `export _CMP`, which would add a second constant
  # line the stray exclusion must not learn to ignore).
  probe_count_is() {
    local file="$1" expected="$2" got
    got="$(timeout 10 env "_CM""P=$_CMP" bash -c "probe_count \"$1\"" _ "$file")" || return 1
    [[ $got == "$expected" ]]
  }
  # stray_probe_forms <file>: any compare_probe mention that is not a
  # full-line comment, this file's constant definition, or the real
  # function definition, and is not a countable invocation is an
  # uncounted shape (obfuscated call, stray text) and fails loudly
  # here instead of silently under-provisioning the listener.
  # Exclusions are per-occurrence, never whole lines: the countable
  # shape and the definition shape are stripped from each line first,
  # so an obfuscated call hiding anywhere on an excluded-looking line
  # (e.g. after `grep -oE ...`, or inside a same-line definition) is
  # still caught. The constant definition is the only line-dropped
  # exclusion, and it is byte-exact with an end anchor — any appended
  # call breaks the anchor and gets flagged. Full-line comments may
  # mention the name freely — that is the accepted boundary, pinned by
  # the clean-file pin below. Pure: prints offending lines, nothing
  # when clean.
  stray_probe_forms() {
    local file="$1" st sts s
    [[ -f $file ]] || return 2
    grep -nE "$_CMP" "$file" | grep -vE '^[0-9]+:[[:space:]]*#' | grep -vE "^[0-9]+:[[:space:]]*_CM""P='$_CMP'$" | sed -E -e "s:(^|[^A-Za-z0-9_\"'./-])${_CMP}[[:space:]]+[\"']: :g" -e "s/${_CMP}\(\)/ /g" | grep -E "$_CMP"
    sts=("${PIPESTATUS[@]}")
    st=${sts[${#sts[@]}-1]}
    for s in "${sts[@]}"; do ((s > 1)) && return 2; done
    ((st == 1)) && return 0
    return "$st"
  }
  export -f stray_probe_forms
  PC_LISTENER_SECS=180
  PC_PROBES="$(timeout 30 bash -c "probe_count \"\$1\"" _ "${BASH_SOURCE[0]:-$0}" 2>&1)" || true
  if [[ ! $PC_PROBES =~ ^[0-9]+$ ]] || ((PC_PROBES < 1)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: probe count extraction broken (got [$PC_PROBES]): the listener pin cannot prove its budget" >&2
    PC_PROBES=1
  elif ((PC_LISTENER_SECS <= PC_PROBES * PC_PROBE_TIMEOUT)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: stub listener lifetime (${PC_LISTENER_SECS}s) must exceed the combined probe budget ($PC_PROBES x ${PC_PROBE_TIMEOUT}s)" >&2
  else
    PASS=$((PASS + 1))
  fi
  # probe_count self-pins (no listener needed): the count must track
  # the actual invocations, and zero must fail loudly, never read as a
  # budget of 0 that every pin would pass vacuously.
  # The fixtures build their calls through the shared name so this
  # file's own fixture text never contains a countable shape (which the
  # unanchored counter would otherwise count as extra probes).
  PC_CALL="$_CMP"
  PC_COUNT_FIX="$(mktemp)"
  printf '  %s "a" "b" "c"\n  %s "d" "e" "f"\n  %s "g" "h" "i"\n' \
    "$PC_CALL" "$PC_CALL" "$PC_CALL" >"$PC_COUNT_FIX"
  if probe_count_is "$PC_COUNT_FIX" 3; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: probe_count should find 3 invocations in the fixture" >&2
  fi
  # Indent independence: the same 3 invocations at mixed indents must
  # still count 3 — the pre-fix two-space-anchored shape counted only
  # 1 here and the listener budget passed vacuously.
  printf '  %s "a" "b" "c"\n    %s "d" "e" "f"\n\t%s "g" "h" "i"\n' \
    "$PC_CALL" "$PC_CALL" "$PC_CALL" >"$PC_COUNT_FIX"
  if probe_count_is "$PC_COUNT_FIX" 3; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: probe_count must count invocations at any indent (mixed-indent fixture)" >&2
  fi
  # Quote and guard-shape independence: single-quoted args and
  # `if`/`if !` prefixes are the same probe call in a different shape —
  # the pre-fix double-quote-anchored shape counted 0 of these 3.
  printf "  %s 'a' 'b' 'c'\n  if %s \"d\" \"e\" \"f\"; then :; fi\n\tif ! %s \"g\" \"h\" \"i\"; then :; fi\n" \
    "$PC_CALL" "$PC_CALL" "$PC_CALL" >"$PC_COUNT_FIX"
  if probe_count_is "$PC_COUNT_FIX" 3; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: probe_count must count single-quoted and if-guarded invocations (mixed-format fixture)" >&2
  fi
  # Mid-line and env-prefixed calls are real invocations too: `;`- and
  # `while`-chained calls and `FOO=1` prefixes must count — the
  # line-start-anchored shape counted 0 of these 3.
  printf ':; %s "a" "b" "c"\nFOO=1 BAR=2 %s "d" "e" "f"\nwhile :; do %s "g" "h" "i"; break; done\n' \
    "$PC_CALL" "$PC_CALL" "$PC_CALL" >"$PC_COUNT_FIX"
  if probe_count_is "$PC_COUNT_FIX" 3; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: probe_count must count mid-line and env-prefixed invocations" >&2
  fi
  # Same-line double call: two invocations on one line count 2 — the
  # `grep -c` shape counted lines and reported 1 here, silently halving
  # the listener budget.
  printf '  %s "a" "b" "c"; %s "d" "e" "f"\n' \
    "$PC_CALL" "$PC_CALL" >"$PC_COUNT_FIX"
  if probe_count_is "$PC_COUNT_FIX" 2; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: probe_count must count occurrences, not lines (same-line double call)" >&2
  fi
  # Uncountable-shape reject: an obfuscated call no textual counter can
  # attribute must fail loudly instead of passing as a smaller probe
  # budget. The child runs the REAL stray scan and must exit exactly 1
  # naming the shape; a scan crash exits 2 (propagated, never masked),
  # and pre-fix (no stray scan) the child exits 127 and the
  # expectation goes red.
  stray_probe_case() {
    local desc="$1" needle="$2" fix="$3"
    local out st script
    script="$(mktemp)"
    cat >"$script" <<'EOF'
hits="$(stray_probe_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: stray scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: uncounted probe shape: [$hits]" >&2
exit 1
EOF
    out="$(timeout 10 bash "$script" "$fix" 2>&1)"
    st=$?
    if ((st == 124)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc timed out: the scan must fail fast, never hang" >&2
    elif ((st != 1)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc must fail with exactly status 1, got $st (out: $out)" >&2
    elif [[ $out != *"$needle"* ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc should name the shape, got [$out] (status $st)" >&2
    else
      PASS=$((PASS + 1))
    fi
    rm -f "$script"
    return 0
  }
  PC_STRAY_FIX="$(mktemp)"
  printf 'eval "%s \\"a\\" \\"b\\" \\"c\\""\n' "$PC_CALL" >"$PC_STRAY_FIX"
  stray_probe_case "stray eval shape is rejected" "eval" "$PC_STRAY_FIX"
  # Same-line mixed shape: an obfuscated call hiding next to a real one
  # on one line must still be caught — the per-line scan dropped the
  # whole line on the countable match and missed it.
  printf '%s "ok" "ok" "ok"; eval "%s \\"a\\""\n' \
    "$PC_CALL" "$PC_CALL" >"$PC_STRAY_FIX"
  stray_probe_case "same-line stray shape is rejected" "eval" "$PC_STRAY_FIX"
  # Excluded-looking prefixes must not hide a call either: the old
  # per-line exclusions dropped any line mentioning an assignment
  # (`PC_CALL="compare_probe"`) or a definition (`compare_probe() {`),
  # so a call appended on the same line sailed through. The assignment
  # shape carries the literal `PC_CALL="compare_probe"` text the old
  # exclusion dropped (a hole-fix: the old scan exits 0, this one
  # exits 1) — assembled from the CMP_PRE/CMP_POST parts so this
  # file's own text never contains the contiguous literal; the
  # definition shape is built without literals so the fixture file
  # alone carries it.
  printf '%s; eval "%s \\"a\\""\n' \
    'PC_CALL="'${CMP_PRE}${CMP_POST}'"' "$PC_CALL" >"$PC_STRAY_FIX"
  stray_probe_case "assignment-prefixed stray shape is rejected" "eval" "$PC_STRAY_FIX"
  printf '%s() { eval "%s \\"a\\""; }\n' \
    "$PC_CALL" "$PC_CALL" >"$PC_STRAY_FIX"
  stray_probe_case "definition-prefixed stray shape is rejected" "eval" "$PC_STRAY_FIX"
  # Regression pin for the removed `grep -[co]E` line-drop: both the
  # `-oE` and `-cE` spellings must flag a hidden call (the old code
  # dropped the whole line on either spelling and exited 0).
  printf 'grep -cE x f; eval "%s \\"a\\""\n' \
    "$PC_CALL" >"$PC_STRAY_FIX"
  stray_probe_case "grep -cE-prefixed stray shape is rejected" "eval" "$PC_STRAY_FIX"
  printf 'grep -oE x f; eval "%s \\"a\\""\n' \
    "$PC_CALL" >"$PC_STRAY_FIX"
  stray_probe_case "grep -oE-prefixed stray shape is rejected" "eval" "$PC_STRAY_FIX"
  # Boundary pin for the constant-definition exclusion (lock-in, passes
  # pre- and post-fix): the exclusion is byte-exact with an end
  # anchor, so a call appended to the definition line breaks the
  # anchor and is still flagged. If the exclusion ever widens to a
  # line-drop again, this pin goes silent (exit 0) and fails loudly.
  printf '%s=%c%s%c; eval "%s \\"a\\""\n' \
    "_CMP" "'" "$PC_CALL" "'" "$PC_CALL" >"$PC_STRAY_FIX"
  stray_probe_case "definition-line call stays flaggable" "eval" "$PC_STRAY_FIX"
  rm -f "$PC_STRAY_FIX"
  # Crash-propagation pin: a scan crash must exit 2, never read as
  # clean (exit 0) or as a shape hit (exit 1). The child runs the real
  # stray scan against a path that does not exist and must exit exactly
  # 2; pre-fix (missing file reads as clean) the child exits 0 and the
  # expectation goes red. Timeout-pinned like every negative probe.
  stray_crash_case() {
    local desc="$1" fix="$2"
    local out st script
    script="$(mktemp)"
    cat >"$script" <<'EOF'
hits="$(stray_probe_forms "$1")"; st=$?
if ((st == 2)); then exit 2; fi
if ((st != 0)); then echo "FAIL: stray scan crashed (status $st): [$hits]" >&2; exit 3; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: uncounted probe shape: [$hits]" >&2
exit 1
EOF
    out="$(timeout 10 bash "$script" "$fix" 2>&1)"
    st=$?
    rm -f "$script"
    if ((st == 124)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc timed out: the crash must surface fast, never hang"
    elif ((st != 2)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc must crash loudly with exactly status 2, got $st (out: $out)"
    else
      PASS=$((PASS + 1))
    fi
    return 0
  }
  stray_crash_case "missing-file stray scan crashes loudly" "$(mktemp -u)"
  # Documented stray residuals (no literal `compare_probe` anywhere,
  # so no occurrence scan can see them; each pin locks the boundary):
  # (a) assembled names (`p1`+`p2`) execute the probe with zero hits —
  # the scan stays empty (exit 0) by design; (b) a countable call in a
  # loop body counts 1 while executing N times — the count (1 here)
  # never equals the executions, so the listener budget covers one
  # round only by construction; (c) redefining the shared constant
  # blinds every scan built from it — the definition-match pin below
  # fails loudly if `_CMP` ever stops naming a defined function;
  # (d) a wrapper function called N times counts 1 while executing N
  # times — same construction as (b) through a named indirection, so
  # the listener budget covers one round here too.
  stray_clean_case() {
    local desc="$1"
    local content="$2"
    local fix script out st
    fix="$(mktemp)"
    printf '%s\n' "$content" >"$fix"
    script="$(mktemp)"
    cat >"$script" <<'EOF'
hits="$(stray_probe_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: uncounted-probe scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: uncounted probe shape: [$hits]" >&2
exit 1
EOF
    out="$(timeout 10 bash "$script" "$fix" 2>&1)"
    st=$?
    rm -f "$fix" "$script"
    if ((st != 0)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: documented stray residual should stay outside the scan contract ($desc), got $st (out: $out)" >&2
    else
      PASS=$((PASS + 1))
    fi
  }
  stray_clean_case "assembled name stays outside the scan contract" \
    "$(printf '%s%c%s%c%s' 'p1="compare_pro"; p2="be"; eval "' '$' '{p1}' '$' '{p2} \"x\"')"
  PC_LOOP_FIX="$(mktemp)"
  printf 'for i in 1 2 3; do %s "a" "b" "c"; done\n' \
    "$PC_CALL" >"$PC_LOOP_FIX"
  if probe_count_is "$PC_LOOP_FIX" 1; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: loop-body call must count exactly 1 (executions exceed the count by design)" >&2
  fi
  # Execution proof for the loop residual: the single counted occurrence
  # really runs three times (a stub probe records each execution, under
  # `timeout` so a stuck loop fails instead of hanging the job).
  PC_LOOP_RUN="$(mktemp)"
  if RUNFILE="$PC_LOOP_RUN" timeout 10 bash -c "compare_probe() { printf \"x\\n\" >>\"\$RUNFILE\"; }; . \"\$1\"" _ "$PC_LOOP_FIX" \
    && (( $(wc -l <"$PC_LOOP_RUN") == 3 )); then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: loop-body call must execute exactly 3 times (one counted occurrence, three executions)" >&2
  fi
  rm -f "$PC_LOOP_FIX" "$PC_LOOP_RUN"
  # Wrapper indirection (residual (d)): one countable definition-line
  # call executed through three wrapper invocations still counts 1 —
  # the name is assembled nowhere, so the occurrence scan stays blind
  # to the multiplicity by design.
  PC_WRAP_FIX="$(mktemp)"
  printf 'wrap() { %s "a" "b" "c"; }\nwrap; wrap; wrap\n' \
    "$PC_CALL" >"$PC_WRAP_FIX"
  if probe_count_is "$PC_WRAP_FIX" 1; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: wrapper-mediated call must count exactly 1 (three executions, one countable occurrence)" >&2
  fi
  # Execution proof for the wrapper residual: three wrapper invocations
  # really execute the probe three times (same stub-recorder shape,
  # under `timeout`).
  PC_WRAP_RUN="$(mktemp)"
  if RUNFILE="$PC_WRAP_RUN" timeout 10 bash -c "compare_probe() { printf \"x\\n\" >>\"\$RUNFILE\"; }; . \"\$1\"" _ "$PC_WRAP_FIX" \
    && (( $(wc -l <"$PC_WRAP_RUN") == 3 )); then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: wrapper-mediated call must execute exactly 3 times (one counted occurrence, three executions)" >&2
  fi
  rm -f "$PC_WRAP_FIX" "$PC_WRAP_RUN"
  # Constant-definition pin: the file must bind the shared probe-name
  # constant to the literal probe name exactly once — the one plain
  # canonical line — with no second binding in any spelling, and must
  # define the probe function exactly once. The search is unanchored
  # and mechanism-wide: a repeated line, an unquoted value, a mid-line
  # or prefixed rebinding (semicolon-joined, evalled, or under
  # export/declare and friends anywhere on the line), a compound,
  # subscript, or expansion-subscript store, an index-expression
  # pre/post `++`/`--` inside any `name[...]`, a printf -v store
  # (detached and attached), an option-aware read store, loop-variable
  # stores (`for`/`select`), mapfile/readarray stores, arithmetic
  # pre/post `++`/`--` (including C-style-for headers), `let` pre/post
  # `++`/`--` (bare and quoted), `getopts`, coproc names, exec
  # fd-allocation, single-line namerefs with a value, and bare
  # `declare -n` namerefs each blind the scans built from the constant,
  # so each must fail loudly here; a second function definition blinds
  # the definition gate the same way. Spelling in this block is split
  # on purpose: the pin scans this very file, so its own source never
  # carries a matchable binding literal — the runtime text is assembled
  # from the short prefix plus P, and the probe-name is split into
  # the CMP_PRE/CMP_POST parts. The expected name is hardcoded,
  # not read from the file: reading the value and then comparing it to
  # itself is tautological, and reading it and matching a same-named
  # definition lets an attacker rename both sides together. The pin
  # runs under `timeout` so a stuck read fails instead of hanging the
  # job.
  cmp_def_matches() {
    local file="$1" pfx='_CM' n any synth norm_content norm normdef
    local n_st any_st synth_st d_st edef_st edefn_st norm_st
    local d edef edefn
    n="$(grep -cE "^[[:space:]]*${pfx}P='${CMP_PRE}${CMP_POST}'$" "$file")"
    n_st=$?; ((n_st != 0 && n_st != 1)) && return 2
    ((n == 1)) || return 1
    any="$(grep -cE "(^|[^A-Za-z0-9_])${pfx}P(\[[^]]*\])?[[:space:]]*(\+?=|>>=|<<=|[-*/%&|^]=)|printf[[:space:]]+.*-v[[:space:]]*[\"']?${pfx}P[\"']?([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])read([[:space:]]+(-[b-zA-Z]*[dintNpu]([A-Za-z]+|[0-9]+|\"[^\"]*\"|'[^']*')|-[b-zA-Z]*[dintNpu][[:space:]]+(\"[^\"]*\"|'[^']*'|[^[:space:];|&()]+)|-[ABCE-MO-Zbcefghjklmoqrsvwxz]+))*([[:space:]]+--)?([[:space:]]+[^[:space:];|&()-][^[:space:];|&()]*)*[[:space:]]+[\"']?${pfx}P[\"']?([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])[[:space:]]*read([[:space:]]+(-[b-zA-Z]*[dintNpu]([A-Za-z]+|[0-9]+|\"[^\"]*\"|'[^']*')|-[b-zA-Z]*[dintNpu][[:space:]]+(\"[^\"]*\"|'[^']*'|[^[:space:];|&()]+)|-[ABCE-MO-Zbcefghjklmoqrsvwxz]+))*[[:space:]]+-[A-Za-z]*a[A-Za-z]*[[:space:]]+[\"']?${pfx}P[\"']?([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])(for|select)[[:space:]]+${pfx}P([^A-Za-z0-9_]|$)|(mapfile|readarray)([ \t]+([^;&|#<>]*[ \t]+)?|[ \t]+((${CMP_REDIR})[ \t]+)+|[^A-Za-z0-9_ \t&|;(){}<>#][^;&|#<>]*[ \t]+)[\"']?${pfx}P[\"']?([^A-Za-z0-9_]|$)|\(\([[:space:]]*((\+\+|--)[[:space:]]*${pfx}P|${pfx}P[[:space:]]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=]))|for[[:space:]]*\(\([^()]*((\+\+|--)[[:space:]]*${pfx}P|${pfx}P[[:space:]]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=]))[^()]*\)\)|(^|[^A-Za-z0-9_])getopts[[:space:]]+[^;&|#]+[[:space:]]${pfx}P([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])coproc[[:space:]]+${pfx}P([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])exec[[:space:]]+\{${pfx}P\}([^A-Za-z0-9_]|$)|(declare|typeset|local)[[:space:]]+[^;&|#=]*-[A-Za-z]*n[A-Za-z]*[[:space:]]+[^;&|#=]*=${pfx}P([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])let[[:space:]]+[\"']?([A-Za-z_][A-Za-z0-9_]*=)?((\+\+|--)[[:space:]]*${pfx}P|${pfx}P[[:space:]]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=]))[\"']?|(^|[^A-Za-z0-9_])read([[:space:]]+-[A-Za-z]+)*[[:space:]]+-[A-Za-z]*a[\"']?${pfx}P[\"']?([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])\{${pfx}P\}(<<<|<<-?|<>|<|>>?|[>&])|(declare|typeset|local)[^;&|#]*-[A-Za-z]*n[A-Za-z]*[[:space:]]+${pfx}P[[:space:]]*=|(declare|typeset|local)[^;&|#]*-[A-Za-z]*n[A-Za-z]*[[:space:]]+${pfx}P([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])[A-Za-z_][A-Za-z0-9_]*\[[^]]*(\+\+|--)[[:space:]]*${pfx}P[^]A-Za-z0-9_]*\]|(^|[^A-Za-z0-9_])[A-Za-z_][A-Za-z0-9_]*\[[^]]*${pfx}P(\+\+|--)[^]]*\]|(^|[^A-Za-z0-9_])unset([[:space:]]+-[A-Za-z]+)?[[:space:]]+([^;&|#]*[[:space:]])?${pfx}P([^A-Za-z0-9_]|$)|(^|[^A-Za-z0-9_])unset([[:space:]]+-[A-Za-z]+)?[[:space:]]+([^;&|#]*[[:space:]])?${CMP_PRE}${CMP_POST}([^A-Za-z0-9_]|$)" "$file")"
    any_st=$?; ((any_st != 0 && any_st != 1)) && return 2
    ((any == 1)) || return 1
        synth="$(grep -cE "(declare|typeset|local)[^#]*-[A-Za-z]*n[A-Za-z]*[^;#]*;[^#]*=[[:space:]]*${pfx}P([^A-Za-z0-9_]|$)" "$file")"
    synth_st=$?; ((synth_st != 0 && synth_st != 1)) && return 2
    ((synth == 0)) || return 1
    # Definitions parse at every command position (verified: after
    # separators and after then/else/do/if/while/until/!/time), so the
    # gate matches the name after separators or after any number of
    # such keywords (unbounded stack — three/four-keyword definitions
    # are pinned as lock-ins just below) — not just at line start.
    d="$(grep -cE "(^[[:space:]]*${CMP_PRE}${CMP_POST}\\(\\)([[:space:]]|\\{)|^([[:space:]]*function[[:space:]]+${CMP_PRE}${CMP_POST}([^A-Za-z0-9_]|$))|(^|[;&|(){}])([[:space:]]*(if|then|elif|else|while|until|do|time([[:space:]]+(-p|--))*|!)[[:space:]]+)*[[:space:]]*${CMP_PRE}${CMP_POST}\\(\\)|(^|[;&|(){}])([[:space:]]*(if|then|elif|else|while|until|do|time([[:space:]]+(-p|--))*|!)[[:space:]]+)*[[:space:]]*function[[:space:]]+${CMP_PRE}${CMP_POST}([^A-Za-z0-9_]|$))" "$file")"
    d_st=$?; ((d_st != 0 && d_st != 1)) && return 2
    ((d == 1)) || return 1
    # Quoted eval/trap redefinitions hide behind a shell word
    # plus a quoted payload, invisible to the plain def gate:
    # plain/quoted/split words, ANSI-C words, trailing $IFS
    # separators (bare, braced, and lone-dashdash), command/builtin
    # prefixes, redirect prefixes in any position (leading `2>&1`,
    # fd-alloc `{fd}>f`, and between the word and its payload
    # like `eval >f '...'`), any keyword stack. The nested count
    # below catches the same words with a payload that nests the
    # opposite quote (eval-into-trap and trap-into-eval, either
    # nesting direction). A clean file carries none, so both
    # counts must stay zero.
    edef="$(grep -cE "(^|[;&|(){}])([[:space:]]*(if|then|elif|else|while|until|do|time([ \\t]+(-p|--))*|!)[[:space:]]+)*[[:space:]]*((${CMP_REDIR})[[:space:]]+)*((command|builtin)([ \\t]+(-p|--))*[ \\t]+)?((${CMP_REDIR})[[:space:]]+)*(([\\\"']?e[\\\"']*v[\\\"']*a[\\\"']*l[\\\"']?|\\\$'e[\\\"']*v[\\\"']*a[\\\"']*l')|([\\\"']?t[\\\"']*r[\\\"']*a[\\\"']*p[\\\"']?|\\\$'t[\\\"']*r[\\\"']*a[\\\"']*p'))((${CMP_REDIR})[[:space:]]+)*([ \\t]+|\\\$IFS|\\\${IFS}|\\\${IFS[^}]*}|--[ \\t]+)+[\\\"'][^\\\"']*${CMP_PRE}${CMP_POST}\\(\\)" "$file")"
    edef_st=$?; ((edef_st != 0 && edef_st != 1)) && return 2
    edefn="$(grep -cE "(^|[;&|(){}])([[:space:]]*(if|then|elif|else|while|until|do|time([ \\t]+(-p|--))*|!)[[:space:]]+)*[[:space:]]*((${CMP_REDIR})[[:space:]]+)*((command|builtin)([ \\t]+(-p|--))*[ \\t]+)?((${CMP_REDIR})[[:space:]]+)*(([\\\"']?e[\\\"']*v[\\\"']*a[\\\"']*l[\\\"']?|\\\$'e[\\\"']*v[\\\"']*a[\\\"']*l')|([\\\"']?t[\\\"']*r[\\\"']*a[\\\"']*p[\\\"']?|\\\$'t[\\\"']*r[\\\"']*a[\\\"']*p'))((${CMP_REDIR})[[:space:]]+)*([ \\t]+|\\\$IFS|\\\${IFS}|\\\${IFS[^}]*}|--[ \\t]+)+('[^']*\\\"[^']*${CMP_PRE}${CMP_POST}\\(\\)|\\\"[^\\\"]*'[^\\\"]*${CMP_PRE}${CMP_POST}\\(\\))" "$file")"
    edefn_st=$?; ((edefn_st != 0 && edefn_st != 1)) && return 2
    ((edefn == 0)) || return 1
    ((edef == 0)) || return 1
    # Dup/interior/nested-env redefinition gate (round-16 hole-fixes):
    # a leading fd-dup (`2>&1 eval ...`), a redirect between the word
    # and its payload (`eval >f '...'`), and an env-prefixed command
    # nested in a payload (`eval 'FOO=1 trap ...'`) all really redefine
    # (verified locally) yet sail through the gates above: the shared
    # redirect unit mis-combines with a following space run, so these
    # narrow patterns name the mechanisms directly instead of reusing
    # it. Every keyword stack, command/builtin prefix, and eval/trap
    # spelling above applies here too; a clean file carries none.
    fdef="$(grep -cE "(^|[;&|(){}])([[:space:]]*(if|then|elif|else|while|until|do|time([ \\t]+(-p|--))*|!)[[:space:]]+)*[[:space:]]*(((command|builtin)([ \\t]+(-p|--))*[ \\t]+)?(([A-Za-z_][A-Za-z0-9_]*=(\"[^\"]*\"|'[^']*'|[^[:space:];|(){}<>]+)|([0-9]*>>?|[0-9]*<<-?|[0-9]*<<?|[0-9]*<>|[0-9]*>|&>>?|\\{[A-Za-z_][A-Za-z0-9_]*\\}[0-9]*(<>|>>?|<<-?|<<<|<|>|>&[0-9-]*|<&[0-9-]*)|>&[0-9-]*|<&[0-9-]*)([ \\t]*(\"[^\"]*\"|'[^']*'|[^[:space:];|(){}<>'\"]+))?|[0-9]*>&[0-9-]+|[0-9]*<&[0-9-]+|>&[0-9-]+|<&[0-9-]+)[ \\t]+)+((([\\\"']?e[\\\"']*v[\\\"']*a[\\\"']*l[\\\"']?|\\\$'e[\\\"']*v[\\\"']*a[\\\"']*l')|([\\\"']?t[\\\"']*r[\\\"']*a[\\\"']*p[\\\"']?|\\\$'t[\\\"']*r[\\\"']*a[\\\"']*p')))([ \\t]+|\\\$IFS|\\\${IFS}|\\\${IFS[^}]*}|--[ \\t]+)+([\\\"'][^\\\"']*${CMP_PRE}${CMP_POST}\\(\\)|'([A-Za-z_][A-Za-z0-9_]*=(\"[^\"]*\"|'[^']*'|[^[:space:]'\"<>]+)[ \\t]+)+[^']*\"[^']*${CMP_PRE}${CMP_POST}\\(\\)|\"([A-Za-z_][A-Za-z0-9_]*=(\"[^\"]*\"|'[^']*'|[^[:space:]'\"<>]+)[ \\t]+)+[^\"]*'[^']*${CMP_PRE}${CMP_POST}\\(\\)))" "$file")"
    fdef_st=$?; ((fdef_st != 0 && fdef_st != 1)) && return 2
    ((fdef == 0)) || return 1
    # Interior-redirect and escaped-quote-nesting gate (round-16
    # hole-fix): a redirect between the word and its payload
    # (`eval >f '...'`, attached or spaced, any fd) and an
    # escaped-quote-nested payload (`eval 'FOO=1 trap '\''...'\'''`)
    # both really redefine yet sail through the grep gates above --
    # the shared units mis-combine there, and grep cannot track
    # quote-boundary confusion at all. A small python stage names
    # both mechanisms directly instead (normdef precedent); a python
    # traceback exits nonzero and fails loudly, never masked.
    # A clean file carries none, so the count must stay zero.
    fdef2="$(SCAN_TARGET="$file" python3 <<'PYFDEF'
import os, re
path = os.environ["SCAN_TARGET"]
NAME = "compare_" + "probe"
EVW = r"(?:[\"']?e[\"']*v[\"']*a[\"']*l[\"']?|\$'e[\"']*v[\"']*a[\"']*l')"
TRAPW = r"(?:[\"']?t[\"']*r[\"']*a[\"']*p[\"']?|\$'t[\"']*r[\"']*a[\"']*p')"
WORDS = r"(?:" + EVW + r"|" + TRAPW + r")"
KW = r"(?:[ \t]*(?:if|then|elif|else|while|until|do|time(?:[ \t]+(?:-p|--))*|!)[ \t]+)*"
CMD = r"(?:(?:command|builtin)(?:[ \t]+(?:-p|--))*[ \t]+)?"
LEAD = r"(?:^|[;&|(){}])" + KW + r"[ \t]*" + CMD
SEP = r"(?:[ \t]+|\$IFS|\$\{IFS\}|\$\{IFS[^}]*\}|--[ \t]+)+"
FLAT = r"[\"'][^\"']*" + NAME + r"\(\)"
OP = r"(?:[0-9]*>>?|[0-9]*<<-?|[0-9]*<<?|[0-9]*<>|[0-9]*>|&>>?"
OP += r"|\{[A-Za-z_][A-Za-z0-9_]*\}[0-9]*(?:<>|>>?|<<-?|<<<|<|>|>&[0-9-]*|<&[0-9-]*)"
OP += r"|>&[0-9-]*|<&[0-9-]*)"
WD = r"(?:[ \t]*(?:\"[^\"]*\"|'[^']*'|[^ \t;|(){}<>]+))?"
INRED = r"(?:" + OP + WD + r")"
FDEF_IN = re.compile(LEAD + WORDS + r"(?:[ \t]+" + INRED + r")+" + SEP + FLAT)
ASSIGN = r"[A-Za-z_][A-Za-z0-9_]*=(?:\"[^\"]*\"|[^ \t'\"<>]+)[ \t]+"
INNER = r"[ \t]*(?:if|then|elif|else|while|until|do|time|!|command|builtin|eval|trap)[ \t]+"
PREFIX = r"(?:(?:" + ASSIGN + r")+" + INNER + r"|" + INNER + r")"
BSQ = "'" + chr(92) + "''"
BDQ = chr(92) + '"'
NEST3 = "'" + PREFIX + r"(?:[^']|" + re.escape(BSQ) + r")*?" + NAME + r"\(\)"
NEST4 = '"' + PREFIX + r'(?:[^"]|' + re.escape(BDQ) + r')*?' + NAME + r'\(\)'
FDEF_NEST = re.compile(LEAD + WORDS + SEP + r"(?:" + NEST3 + r"|" + NEST4 + r")")
n = 0
for ln in open(path).read().split(chr(10)):
    if FDEF_IN.search(ln) or FDEF_NEST.search(ln):
        n += 1
print(n)
PYFDEF
)"
    fdef2_st=$?; ((fdef2_st != 0)) && return 2
    ((fdef2 == 0)) || return 1
    # Normalized redefinition gate (round-14 hole-fixes): ANSI-C
    # command words decode to eval/trap, quote-split payloads join,
    # and ANSI-C payloads decode, so a redefinition hidden behind
    # any of those spellings reads here as a plain eval/trap word
    # plus a definition. Bare `eval name() ...` (no quoted payload
    # for the raw gate to see), space-before-parens definitions,
    # and process-substitution interiors are the same class: the
    # name is defined without the raw scan seeing it. A clean file
    # carries none, so the count must stay zero.
    # The eval/trap word and the name stay adjacent (spaces, $IFS
    # forms, or `--` only): normalization de-obfuscates spelling,
    # never re-parses nesting. A payload nested behind another
    # eval/trap (`eval 'eval "eval ..."'`, the double-nested
    # residual below) only defines when the inner commands actually
    # run — the execution scans' domain, which recurse without a
    # depth limit — while static text at nesting depth 2+ is a
    # syntax error as written (verified: it cannot execute, so it
    # cannot redefine). Letting junk span the gap would flag that
    # non-executable text: a false positive, not deeper vision.
    norm_content="$(cat "$file")" || return 2
    norm="$(python3 -c 'import sys
s = sys.stdin.read()
out = []
i, n = 0, len(s)
while i < n:
    if s[i] == chr(36) and i + 1 < n and s[i+1] in chr(39) + chr(34):
        q = s[i+1]
        j, buf, closed = i + 2, "", False
        while j < n:
            c = s[j]
            if c == chr(92) and j + 1 < n:
                d = s[j+1]
                if d == "x" and j + 3 < n and all(k in "0123456789abcdefABCDEF" for k in s[j+2:j+4]):
                    buf += chr(int(s[j+2:j+4], 16)); j += 4
                elif d == "u" and j + 5 < n and all(k in "0123456789abcdefABCDEF" for k in s[j+2:j+6]):
                    buf += chr(int(s[j+2:j+6], 16)); j += 6
                elif d in "01234567":
                    k = j + 1
                    while k < n and k < j + 4 and s[k] in "01234567":
                        k += 1
                    buf += chr(int(s[j+1:k], 8) % 256); j = k
                else:
                    buf += d; j += 2
            elif c == q:
                closed = True; j += 1; break
            else:
                buf += c; j += 1
        out.append(buf)
        i = j if closed else n
    elif s[i] == chr(39) or s[i] == chr(34):
        i += 1
    else:
        out.append(s[i]); i += 1
sys.stdout.write("".join(out))' <<<"$norm_content")" || return 2
    normdef="$(grep -cE "(^|[;&|(){}])([ \t]*(if|then|elif|else|while|until|do|time([ \t]+(-p|--))*|!)[ \t]+)*[ \t]*((command|builtin)([ \t]+(-p|--))*[ \t]+)?(([A-Za-z_][A-Za-z0-9_]*=[^;&|()]*|${CMP_REDIR})[ \t]+)*(eval|trap)([ \t]+|\\\$IFS|\\\${IFS}|\\\${IFS[^}]*}|--[ \t]+)+${CMP_PRE}${CMP_POST}[ \t]*\(|${CMP_PRE}${CMP_POST}[ \t]+\(|[<>]\([^)]*${CMP_PRE}${CMP_POST}[ \t]*\()" <<<"$norm")"; norm_st=$?
    ((norm_st != 0 && norm_st != 1)) && return 2
    ((normdef == 0)) || return 1
  }
  export -f cmp_def_matches
  if timeout 10 bash -c "cmp_def_matches \"\$1\"" _ "${BASH_SOURCE[0]:-$0}"; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: shared probe-name constant must be the single canonical binding with that function defined in this file, got [$_CMP]" >&2
  fi
  # Rebinding-shape rejects (each must fail loudly here): the child
  # runs the real definition-match on a fixture carrying the canonical
  # line, the one function definition, plus one rebinding, and must
  # exit 1. The definition line is required so the pin proves the
  # REBINDING is caught: without it a blind scan exits 1 on the missing
  # definition and the pin would pass vacuously. The seven older shapes
  # stay lock-ins (the pre-fix scan already rejects them on def-carrying
  # fixtures, verified); the round-10 shapes are hole-fixes (the
  # pre-fix scan exits 0 on them and goes red). A scan crash exits 2
  # and fails the expectation. Fixture text is assembled from the same
  # CMP_PRE/CMP_POST parts the pin uses, so this file never carries a
  # matchable binding literal.
  cmp_must_reject() {
    local desc="$1" rebind="$2" fci out st script canon defline
    canon="P='${CMP_PRE}${CMP_POST}'"
    defline="${CMP_PRE}${CMP_POST}() { :; }"
    fci="$(mktemp)"
    printf '%s%s\n%s\n%s\n' '_CM' "$canon" "$defline" "$rebind" >"$fci"
    script="$(mktemp)"
    cat >"$script" <<'EOF'
cmp_def_matches "$1"; st=$?
if ((st == 0)); then exit 0; fi
exit "$st"
EOF
    out="$(timeout 10 bash "$script" "$fci" 2>&1)"
    st=$?
    rm -f "$fci" "$script"
    if ((st == 124)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc timed out: the reject must fail fast, never hang"
    elif ((st != 1)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc must be rejected with exactly status 1, got $st (out: $out)"
    else
      PASS=$((PASS + 1))
    fi
    return 0
  }
  # Split in source, whole at runtime: the value is the literal `_CMP`
  # (so fixtures carry a real rebinding for the scan to catch), while
  # this file's text never spells it contiguously.
  CMP_RB_PFX="_CM"P
  cmp_must_reject "semicolon-joined rebinding is rejected" ":; ${CMP_RB_PFX}=other"
  cmp_must_reject "printf-v rebinding is rejected" "printf -v ${CMP_RB_PFX} other"
  cmp_must_reject "evalled rebinding is rejected" "eval ${CMP_RB_PFX}=other"
  cmp_must_reject "compound-assignment rebinding is rejected" "${CMP_RB_PFX}+=x"
  cmp_must_reject "read-target rebinding is rejected" "read ${CMP_RB_PFX} rest"
  cmp_must_reject "mid-line export rebinding is rejected" "true; export ${CMP_RB_PFX}=other"
  cmp_must_reject "subscript rebinding is rejected" "${CMP_RB_PFX}[0]=1"
  # Round-10 rebinding mechanisms (hole-fixes: the pre-fix scan exits 0
  # on each def-carrying fixture below and goes red; post-fix each
  # exits 1).
  cmp_must_reject "for-loop rebinding is rejected" "for ${CMP_RB_PFX} in 1; do :; done"
  cmp_must_reject "select rebinding is rejected" "select ${CMP_RB_PFX} in a; do break; done"
  cmp_must_reject "mapfile rebinding is rejected" "mapfile -t ${CMP_RB_PFX}"
  cmp_must_reject "readarray rebinding is rejected" "readarray -t ${CMP_RB_PFX}"
  cmp_must_reject "arithmetic prefix-increment rebinding is rejected" "(( ++${CMP_RB_PFX} ))"
  cmp_must_reject "arithmetic suffix-increment rebinding is rejected" "(( ${CMP_RB_PFX}++ ))"
  cmp_must_reject "c-style-for increment rebinding is rejected" "for (( ; ; ${CMP_RB_PFX}++ )); do break; done"
  cmp_must_reject "attached printf-v rebinding is rejected" "printf -v${CMP_RB_PFX} other"
  cmp_must_reject "getopts rebinding is rejected" "getopts ab ${CMP_RB_PFX}"
  cmp_must_reject "coproc-name rebinding is rejected" "coproc ${CMP_RB_PFX} { :; }"
  cmp_must_reject "exec-fd rebinding is rejected" "exec {${CMP_RB_PFX}}>f"
  cmp_must_reject "nameref rebinding is rejected" "declare -n R=${CMP_RB_PFX}"
  cmp_must_reject "nameref-target rebinding is rejected" "declare -n ${CMP_RB_PFX}=R"
  cmp_must_reject "function redefinition is rejected" "${CMP_PRE}${CMP_POST}() { :; }"
  cmp_must_reject "prompt-read rebinding is rejected" "read -p PROMPT ${CMP_RB_PFX}"
  cmp_must_reject "dashdash-read rebinding is rejected" "read -- ${CMP_RB_PFX}"
  cmp_must_reject "let increment rebinding is rejected" "let ${CMP_RB_PFX}++"
  cmp_must_reject "let prefix-increment rebinding is rejected" "let ++${CMP_RB_PFX}"
  cmp_must_reject "quoted let increment rebinding is rejected" 'let "'"${CMP_RB_PFX}++"'"'
  # Round-11 rebinding mechanisms (hole-fixes: the pre-fix scan exits 0
  # on each def-carrying fixture below and goes red; post-fix each
  # exits 1).
  cmp_must_reject "mapfile count-option rebinding is rejected" "mapfile -n 1 ${CMP_RB_PFX}"
  cmp_must_reject "bare mapfile rebinding is rejected" "mapfile ${CMP_RB_PFX}"
  cmp_must_reject "bare readarray rebinding is rejected" "readarray ${CMP_RB_PFX}"
  cmp_must_reject "attached read-array rebinding is rejected" "read -a${CMP_RB_PFX}"
  cmp_must_reject "bare fd-alloc rebinding is rejected" "{${CMP_RB_PFX}}>f :"
  cmp_must_reject "arithmetic and-assign rebinding is rejected" "(( ${CMP_RB_PFX} &= 1 ))"
  cmp_must_reject "let copy-increment rebinding is rejected" "let x=${CMP_RB_PFX}++"
  cmp_must_reject "constant unset is rejected" "unset ${CMP_RB_PFX}"
  cmp_must_reject "probe unset is rejected" "unset ${CMP_PRE}${CMP_POST}"
  cmp_must_reject "function-keyword redefinition is rejected" "function ${CMP_PRE}${CMP_POST} { :; }"
  cmp_must_reject "two-step nameref synthesis is rejected" "declare -n R; R=${CMP_RB_PFX}"
  # Round-12 rebinding mechanisms (hole-fixes: the pre-fix scan exits 0
  # on each def-carrying fixture below and goes red; post-fix each
  # exits 1).
  cmp_must_reject "subscript postfix-increment rebinding is rejected" "a[${CMP_RB_PFX}++]=1"
  cmp_must_reject "subscript prefix-increment rebinding is rejected" "a[++${CMP_RB_PFX}]=1"
  cmp_must_reject "bare nameref rebinding is rejected" "declare -n ${CMP_RB_PFX}"
  # Round-12 keyword-position redefinitions (hole-fixes: function
  # definitions parse and define at every command position — after
  # separators and after then/else/do/if/while/until/!/time — so the
  # definition gate covers them, not just line-anchored shapes).
  cmp_must_reject "then-position redefinition is rejected" "if true; then ${CMP_PRE}${CMP_POST}() { :; }; fi"
  cmp_must_reject "do-position redefinition is rejected" "while false; do ${CMP_PRE}${CMP_POST}() { :; }; done"
  cmp_must_reject "bang-position redefinition is rejected" "! ${CMP_PRE}${CMP_POST}() { :; }"
  # Round-13 quoted eval/trap redefinitions (the standalone edef/edefn
  # gates: a redefinition hidden behind a shell word plus a quoted
  # payload is invisible to the plain def gate). Verified by pre-fix
  # replay (HEAD scan exits 0, this scan exits 1) except the shapes
  # marked lock-in below, which both scans reject.
  cmp_must_reject "eval-payload redefinition is rejected" "eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "double-quoted eval-payload redefinition is rejected" "eval \"${CMP_PRE}${CMP_POST}() { :; }\""
  cmp_must_reject "quote-split eval-word redefinition is rejected" "'ev'al '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "empty-split eval-word redefinition is rejected" "e''v''al '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "eval-dashdash redefinition is rejected" "eval -- '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "eval-IFS redefinition is rejected" "eval\$IFS'${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "eval-IFS-brace redefinition is rejected" "eval\${IFS#x} '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "command eval-word redefinition is rejected" "command eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "command-p eval-word redefinition is rejected" "command -p eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "builtin eval-word redefinition is rejected" "builtin eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "keyword-stack eval redefinition is rejected" "if true; then eval '${CMP_PRE}${CMP_POST}() { :; }'; fi"
  cmp_must_reject "time-p eval redefinition is rejected" "time -p eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "trap-action redefinition is rejected" "trap '${CMP_PRE}${CMP_POST}() { :; }' EXIT"
  cmp_must_reject "quote-split trap-word redefinition is rejected" "'tr'ap '${CMP_PRE}${CMP_POST}() { :; }' EXIT"
  cmp_must_reject "ansi-c eval-word redefinition is rejected" "\$'ev''al' '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "ansi-c trap-word redefinition is rejected" "\$'tr''ap' '${CMP_PRE}${CMP_POST}() { :; }' EXIT"
  cmp_must_reject "eval-into-trap redefinition is rejected" "eval 'trap \"${CMP_PRE}${CMP_POST}() { :; }\" EXIT'"
  cmp_must_reject "trap-into-eval redefinition is rejected" "trap 'eval \"${CMP_PRE}${CMP_POST}() { :; }\"' EXIT"
  cmp_must_reject "double-quoted eval-into-trap redefinition is rejected" "eval \"trap '${CMP_PRE}${CMP_POST}() { :; }' EXIT\""
  cmp_must_reject "double-quoted trap-into-eval redefinition is rejected" "trap \"eval '${CMP_PRE}${CMP_POST}() { :; }'\" EXIT"
  cmp_must_reject "ansi-c eval-into-trap redefinition is rejected" "\$'ev''al' 'trap \"${CMP_PRE}${CMP_POST}() { :; }\" EXIT'"
  cmp_must_reject "lone-redirect fd redefinition is rejected" "{${CMP_RB_PFX}}<f :"
  # Round-14 redefinition cells (hole-fixes: the pre-fix definition,
  # edef, and edefn gates see neither the env-prefixed/quoted-word
  # shapes nor the bare/space-paren/process-substitution forms, so
  # each shape below exits 0 there; post-fix the normalized gate
  # rejects every one). Each shape was executed locally to prove it
  # really redefines the probe name.
  cmp_must_reject "env-prefixed eval redefinition is rejected" "FOO=1 eval \"${CMP_PRE}${CMP_POST}() { :; }\""
  cmp_must_reject "ansi-c hex eval-word redefinition is rejected" "$'\x65val' \"${CMP_PRE}${CMP_POST}() { :; }\""
  cmp_must_reject "ansi-c payload redefinition is rejected" "eval $'${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "quote-split payload redefinition is rejected" "eval '${CMP_PRE}'probe'() { :; }'"
  cmp_must_reject "bare eval-payload redefinition is rejected" "eval ${CMP_PRE}${CMP_POST}() { :; }"
  cmp_must_reject "bare trap-action redefinition is rejected" "trap ${CMP_PRE}${CMP_POST}() EXIT"
  cmp_must_reject "space-paren redefinition is rejected" "${CMP_PRE}${CMP_POST} () { :; }"
  cmp_must_reject "process-substitution redefinition is rejected" ". <(echo \"${CMP_PRE}${CMP_POST}() { :; }\")"
  # Round-14 quoted-assignment cells (hole-fixes: the pre-fix `any`
  # gate spells every target name bare, so a quoted name sails
  # through and exits 0; post-fix the quoted-name alternatives flag
  # each). Each shape was executed locally to prove the rebinding.
  cmp_must_reject "quoted mapfile rebinding is rejected" "mapfile \"${CMP_RB_PFX}\""
  cmp_must_reject "quoted read rebinding is rejected" "read \"${CMP_RB_PFX}\" rest"
  cmp_must_reject "quoted printf-v rebinding is rejected" "printf -v \"${CMP_RB_PFX}\" x"
  # Round-15 redirect-prefix cells (hole-fixes: the pre-fix def,
  # edef, edefn, and normalized gates spell no leading redirect, so
  # a redirect-prefixed redefinition sails through and exits 0;
  # post-fix the shared redirect unit flags each). Each shape was
  # executed locally to prove it really redefines the probe name
  # (`>f eval ...`, `{fd}>f eval ...`, and `2>f eval ...` all print
  # NEW after OLD; `mapfile < f ...` assigns; a bare `>f NAME()`
  # is a syntax error as written and stays out of the def gate).
  cmp_must_reject "redirect-prefixed eval redefinition is rejected" "> /tmp/x eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "fd-brace redirect eval redefinition is rejected" "{fd}>/tmp/x eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "fd-dup redirect eval redefinition is rejected" "2>/tmp/x eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "redirect-prefixed mapfile rebinding is rejected" "mapfile < /tmp/f ${CMP_RB_PFX}"
  # Scan-crash propagation (round-15 hole-fix: the pre-fix child
  # crushed every scan failure to exit 1, so a crashing scan passed
  # a must_reject pin vacuously; post-fix every gate grep propagates
  # its tool failure as status 2 and both children pass the status
  # through, so a crash fails loud with its own status instead of
  # masquerading as a reject). A directory is not a readable file:
  # every gate grep errors on it and the match returns 2. The child
  # runs under `timeout` and must exit exactly 2 (pre-fix replay:
  # the old child exits 1 and goes red).
  cmp_crash_case() {
    local desc="$1" fci out st script
    fci="$(mktemp -d)"
    script="$(mktemp)"
    cat >"$script" <<'EOF'
cmp_def_matches "$1"; st=$?
if ((st == 0)); then exit 0; fi
exit "$st"
EOF
    out="$(timeout 10 bash "$script" "$fci" 2>&1)"
    st=$?
    rm -rf "$fci" "$script"
    if ((st == 124)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc timed out: the crash must fail fast, never hang"
    elif ((st != 2)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc must propagate the scan crash with exactly status 2, got $st (out: $out)"
    else
      PASS=$((PASS + 1))
    fi
    return 0
  }
  cmp_crash_case "scan crash on an unscannable target propagates status 2"
  # Lock-ins below (pre-fix replay: HEAD scan already exits 1 here).
  # The payload-prefix hides behind `;` (caught by the separator rule),
  # the keyword stacks by the older {0,2}-then-unbounded gate, and the
  # time/until positions by the keyword-position alternatives.
  cmp_must_reject "eval-payload-prefix redefinition is rejected" "eval 'echo hi; ${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "three-keyword redefinition is rejected" "if true; then if true; then if true; then ${CMP_PRE}${CMP_POST}() { :; }; fi; fi; fi"
  cmp_must_reject "four-keyword redefinition is rejected" "if true; then while true; do until true; do ! ${CMP_PRE}${CMP_POST}() { :; }; break; done; done; fi"
  cmp_must_reject "time-position redefinition is rejected" "time ${CMP_PRE}${CMP_POST}() { :; }"
  cmp_must_reject "until-position redefinition is rejected" "until true; do ${CMP_PRE}${CMP_POST}() { :; }; break; done"
  # Round-16 dup/interior/nested-env cells (hole-fixes: the pre-fix
  # gate is silent on a leading fd-dup (`2>&1 eval ...`), a redirect
  # between the word and its payload (`eval >f '...'`), and an
  # env-prefixed command nested in a payload
  # (`eval 'FOO=1 trap '\''...'\'''`). Each shape below was executed
  # locally to prove it really redefines; pre-fix replay shows the old
  # scan exits 0 and the new one exits 1. The fd-alloc-dup shape is a
  # lock-in (both scans reject it).
  cmp_must_reject "fd-dup eval redefinition is rejected" "2>&1 eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "fd-dup trap redefinition is rejected" "2>&1 trap '${CMP_PRE}${CMP_POST}() { :; }' EXIT"
  cmp_must_reject "fd-dup split-word redefinition is rejected" "2>&1 e''val '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "fd-alloc-dup eval redefinition is rejected" "{fd}>&1 eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "interior-redirect eval redefinition is rejected" "eval > /tmp/x '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "interior-redirect trap redefinition is rejected" "trap > /tmp/x '${CMP_PRE}${CMP_POST}() { :; }' EXIT"
  cmp_must_reject "interior fd-dup redefinition is rejected" "eval 2>/tmp/x '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "interior fd-alloc redefinition is rejected" "eval {fd}>/tmp/x '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_must_reject "nested env-prefixed trap redefinition is rejected" "eval 'FOO=1 trap '\''${CMP_PRE}${CMP_POST}() { :; }'\'' EXIT'"
  cmp_must_reject "nested double-env trap redefinition is rejected" "eval 'FOO=1 BAR=2 trap '\''${CMP_PRE}${CMP_POST}() { :; }'\'' EXIT'"
  cmp_must_reject "nested env-prefixed eval redefinition is rejected" "trap 'FOO=1 eval '\''${CMP_PRE}${CMP_POST}() { :; }'\'' EXIT'"
  # Accepted clean shapes (each must exit 0): an option-text prompt is
  # not a target, a bare arithmetic read assigns nothing, and a value
  # copy or two-step nameref never rebinds the name. The child runs the
  # real definition-match on a def-carrying fixture and must exit 0; a
  # crash exits 2 and fails the expectation.
  cmp_clean_case() {
    local desc="$1" clean="$2" fci out st script canon defline
    canon="P='${CMP_PRE}${CMP_POST}'"
    defline="${CMP_PRE}${CMP_POST}() { :; }"
    fci="$(mktemp)"
    printf '%s%s\n%s\n%s\n' '_CM' "$canon" "$defline" "$clean" >"$fci"
    script="$(mktemp)"
    cat >"$script" <<'EOF'
cmp_def_matches "$1"; st=$?
if ((st == 0)); then exit 0; fi
exit "$st"
EOF
    out="$(timeout 10 bash "$script" "$fci" 2>&1)"
    st=$?
    rm -f "$fci" "$script"
    if ((st == 124)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc timed out: the clean shape must pass fast, never hang"
    elif ((st != 0)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc must stay clean with exactly status 0, got $st (out: $out)"
    else
      PASS=$((PASS + 1))
    fi
    return 0
  }
  # Round-15 subshell-definition residual (accepted clean with a pin:
  # a braceless `coproc eval 'NAME() ...'` runs in a subshell, so the
  # redefinition never reaches the parent shell's probe binding —
  # verified locally: after `coproc eval 'SUBH() ...'`, the parent
  # reports `type: SUBH: not found`. No gate boundary precedes the
  # eval word there, so the shape stays silent on every judge. (The
  # braced form `coproc CP { eval ...; }` is conservatively loud via
  # the `{` boundary — a safe-direction over-match on a shape that
  # cannot rebind the parent, left as is. The carrier/execution side
  # still flags the braceless shape because it really executes,
  # pinned loud on the guard side; only the binding judge is quiet.)
  cmp_clean_case "coproc-subshell redefinition stays clean" "coproc eval '${CMP_PRE}${CMP_POST}() { :; }'"
  cmp_clean_case "prompt-text read stays clean" "read -p ${CMP_RB_PFX}"
  cmp_clean_case "arithmetic read stays clean" "(( ${CMP_RB_PFX} ))"
  cmp_clean_case "value copy stays clean" "R=${CMP_RB_PFX}"
  cmp_clean_case "bare nameref declaration stays clean" "declare -n R"
  # Accepted residual (exit 0 pre and post): a redefinition nested two
  # quote-levels deep with the innermost payload escaped
  # (`eval 'eval "eval \'NAME()\''"'`) stays silent — the nested gate
  # models one opposite-quote span, and escaped inner quotes defeat the
  # span model the same way they defeat the var-side dequote (a pinned
  # residual there). The normalized gate keeps the eval/trap word and
  # the name adjacent for the same reason: letting junk span the gap
  # flags this shape, but the shape is a syntax error as written
  # (verified: it cannot execute, so it cannot redefine — flagging it
  # would be a false positive, not deeper vision). The variable/call
  # execution scans recurse without a depth limit, so a live invocation
  # through deep nesting is still caught; only a never-executed static
  # redefinition at depth 2+ is silent, and these test files are
  # PR-reviewed. If the gate ever learns deeper nesting that really
  # executes, this pin goes red and the note moves.
  cmp_clean_case "double-nested redefinition stays silent" "eval 'eval \"eval \\'${CMP_PRE}${CMP_POST}() { :; }\\'\"'"
  # Round-16 invalid-form residuals (accepted clean with pins: each
  # shape below is a shell syntax error when executed (verified: bash
  # reports a syntax error and runs nothing), so the gate correctly
  # stays silent instead of flagging dead text. If the gate ever
  # flags one, the pin goes red and the note moves with it.
  cmp_clean_case "fd-dup bare redefinition stays silent" "2>&1 ${CMP_PRE}${CMP_POST}() { :; }"
  cmp_clean_case "redirect-prefixed bare redefinition stays silent" "> /tmp/x ${CMP_PRE}${CMP_POST}() { :; }"
  cmp_clean_case "split-span eval redefinition stays silent" "eval 'FOO=1' '${CMP_PRE}${CMP_POST}() { :; }'"

  # Clean-file stray pin (accepted boundary): the real file's only
  # literals are comments, the function definition, the constant
  # definition, and countable invocations — nothing uncounted may
  # hide here.
  PC_STRAY_SELF="$(timeout 30 bash -c "stray_probe_forms \"\$1\"" _ "${BASH_SOURCE[0]:-$0}" 2>&1)"; PC_STRAY_SELF_ST=$?
  if ((PC_STRAY_SELF_ST != 0)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: uncounted-probe scan crashed on this file (status $PC_STRAY_SELF_ST): [$PC_STRAY_SELF]" >&2
  elif [[ -z $PC_STRAY_SELF ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: uncounted probe shape in this file: [$PC_STRAY_SELF]" >&2
  fi
  # Indirect-invocation reject: `$PC_CALL` in any spelling
  # (`$PC_CALL`, `"$PC_CALL"`, `${PC_CALL}`, `"${PC_CALL}"`,
  # `${PC_CALL:-...}` and other `${PC_CALL<op>...}` expansions) in
  # command position runs the probe while every textual counter stays
  # blind (the name appears only as a variable), so each shape must
  # fail loudly here. Positions cover line start, `;{}&|()`
  # separators, the keyword/command prefixes that execute in the
  # current shell (`then`/`do`/`else`/`if`/`while`/`until`/`elif`,
  # `!`/`time`/`eval`/`command`/`coproc`), and env-prefixed commands
  # (`FOO=1 $PC_CALL ...`, where a space separates the value from the
  # command). Quoted separators are masked before matching (a
  # quote-aware pass turns `;`/`&`/`|`/`(`/`)` inside single quotes and
  # inside double quotes — except `$(...)`/backquote execution
  # contexts, which really run — into spaces), so quoted data uses
  # (`echo "; $PC_CALL"`, `printf ...` args, the assignment) never sit
  # in command position and stay clean — the `[$]`/`[{]` spellings keep
  # the pattern itself free of an expandable `$VAR` token. Full-line
  # comments are dropped BEFORE backslash continuations are joined: a
  # data argument on a continuation line belongs to its logical line
  # (`printf ...`), so it never looks command-positioned, while a
  # command split across lines still joins into one flaggable
  # command. Joining is comment-aware and quote-aware (`#` inside
  # quotes never starts a comment), and a trailing `\` inside a `#`
  # comment does not continue (the comment eats its own backslash) —
  # the next line then runs on its own and stays flaggable. Joining is
  # also parity-aware: an even trailing-backslash count (`printf x\\`)
  # is an escaped backslash, not a continuation, so the next line
  # stands alone and stays flaggable. `:` is a no-op builtin, never a
  # command position (and `:`-led prose like `echo "x: $VAR"` is
  # data): it is not a trigger. Redirect prefixes (`2>/dev/null
  # $PC_CALL ...`, `<<<x`, `{FD}>f`), `time -p`/`time --`,
  # `command` with options (`command -p`, `command --`), `exec` with
  # options (`exec -c`, `exec -a NAME`, `exec --`), the `env` command
  # (options `-i`/`-u NAME`/`-C`/`-S`/`--argv0`/`--` plus assignments),
  # backquote spans (`` `$PC_CALL` `` — always executed unless
  # single-quoted), `trap` actions (`trap '$PC_CALL ...' EXIT` runs at
  # the signal; list modes `trap -l`/`-p` never execute and stay
  # clean), empty-quote prefixes (`""$PC_CALL ...` joins into one
  # executing word; `"" $PC_CALL` with a space is a plain argument and
  # stays clean), re-parsed positions (an `eval` payload, a `trap`
  # action — including `eval` nested in `trap` and `trap` nested in
  # `eval` — and `bash -c`/`sh -c` payloads), and
  # quote/backslash/`$IFS`-obfuscated eval (`e''val`, `eval --`,
  # `eval$IFS...`, `'eval'` — normalization strips the disguise, then
  # a plain `eval` + variable match applies; `eval "echo $PC_CALL"`
  # runs echo, not the probe, and stays clean) are command positions
  # and must fail loudly. `trap` flags only when the variable sits in
  # command position inside the action (bare/quoted/braced word,
  # command-position `eval` whose first argument is the variable, a
  # backquote span carrying it, or a nested `trap` action): a mere
  # argument (`trap 'echo $PC_CALL'` — `echo` runs, the probe never
  # does) stays clean. Direct assignment (`Y=$PC_CALL`, no space)
  # carries no invocation marker and stays in the visible-in-review
  # residual class, pinned clean; so do a coproc NAME before a simple
  # command (the NAME is the command — `FOO: command not found`),
  # external wrappers (`sudo`, `timeout`), `command -v` (describes),
  # and bare `env` / `bash --help` / `bash file`. The scan's exit
  # convention matches every other scan here: 0 = the scan ran (hits,
  # if any, go to stdout; empty means clean), nonzero = the scan
  # itself crashed (traceback). The child runs the REAL scan and
  # must exit exactly 1 naming the variable; a scan crash exits 2
  # (propagated, never masked), and pre-fix (no scan) the child exits
  # 127 and the expectation goes red. Shapes already caught by the
  # previous scan are lock-in pins (flag pre- and post-fix).
  var_call_forms() {
    local file="$1" sc
    # Single python stage (no grep prefilter: a word-blind grep cannot
    # tell quoted data from command position and would keep flagging
    # `echo 'eval $PC_CALL'`). A python traceback exits nonzero and the
    # child fails loudly (exit 2, propagated, never masked).
    SCAN_TARGET="$file" python3 <<'PYEOF'
import os, re
path = os.environ["SCAN_TARGET"]
VM = "$" + "PC_CALL"
VB = "${" + "PC_CALL" + "}"
text = open(path).read().split("\n")
def commented(line):
    q = ""
    i = 0
    while i < len(line):
        c = line[i]
        if q:
            if c == "\\":
                i += 1
            elif c == q:
                q = ""
        elif c == "\"" or c == chr(39):
            q = c
        elif c == "#" and (i == 0 or line[i - 1] in " \t;&|()"):
            return True
        i += 1
    return False
def ansidecode(s):
    out = ""
    i = 0
    n = len(s)
    while i < n:
        if s[i] == "$" and i + 1 < n and (s[i + 1] == chr(39) or s[i + 1] == "\""):
            q = s[i + 1]
            j = i + 2
            buf = ""
            closed = False
            while j < n:
                c = s[j]
                if c == "\\" and j + 1 < n:
                    d = s[j + 1]
                    if d == "x" and j + 3 < n and all(k in "0123456789abcdefABCDEF" for k in s[j + 2:j + 4]):
                        buf += chr(int(s[j + 2:j + 4], 16))
                        j += 4
                    elif d == "u" and j + 5 < n and all(k in "0123456789abcdefABCDEF" for k in s[j + 2:j + 6]):
                        buf += chr(int(s[j + 2:j + 6], 16))
                        j += 6
                    elif d in "01234567":
                        k = j + 1
                        while k < n and k < j + 4 and s[k] in "01234567":
                            k += 1
                        buf += chr(int(s[j + 1:k], 8) % 256)
                        j = k
                    else:
                        buf += d
                        j += 2
                elif c == q:
                    closed = True
                    j += 1
                    break
                else:
                    buf += c
                    j += 1
            out += buf
            i = j if closed else n
        else:
            out += s[i]
            i += 1
    return out
def ifs_ansi(s):
    s = re.sub(r"\$\{IFS[^}]*\}", " ", s)
    return s.replace("$IFS", " ")
def resolved(s):
    return ifs_ansi(ansidecode(s))
# Position x prefix matrix (documented in the function comment above).
#
# Positions (where a command word executes): a top-level command segment;
# an eval payload (re-parsed by eval); a trap action (runs at the signal);
# a trap action that is itself an eval, and an eval payload that is
# itself a trap (one re-parse stage each way). Same-word nesting
# (eval-in-eval) recurses through the same machinery with no depth
# limit (verified: triple nesting flags), so there is no deeper-nesting
# residual on this side; a `bash`/`sh`/`dash`/`ksh`/`zsh -c` payload; and
# the interior of an execution context (backquote, $(...), <(...),
# >(...)), which is queued as its own segment.
# Backslash-escaped variables (`\$PC_CALL`, `\"\"$PC_CALL\"\"`) inside
# a re-parsed payload or action are the documented residual: the
# dequote model resolves quote-splitting, ANSI-C/`$IFS`, and
# continuations, but treats `\`-escaped characters as dead on sight —
# while the shell unescapes before re-parsing, so those shapes really
# execute (verified). Resolving escapes needs `\$`-vs-`\\$` liveness
# care (a wrong fix would certify data as code or silence live words),
# so it stays follow-up work, pinned silent below.
#
# Prefixes stripped before the command word, in any order and repeated:
# VAR=value assignments (quoted values consumed whole), redirections
# (>f, >>f, > f, 2>f, 2>>f, 2>&1, 2>&-, >&2, &>f, <f, <>f, <<<x, {FD}>f,
# fd-dup forms), command and options (command -p/--, describe-only -v/-V
# stays clean), builtin, exec and options (exec -c/-a NAME/--), the env
# command (env options plus assignments; --split-string values are
# judged as code, not dropped), coproc, time with any -p/-- order,
# transparent wrappers (timeout/nice/sudo/find -exec/stdbuf/setsid/
# nohup/ionice/taskset/flock/xargs: options plus the mandatory
# duration/find-predicate/file consumed, then the remainder runs and is
# judged; a builtin word under them provably fails, so it stays silent;
# flock -c/--command strings are queued as re-entered code), and the
# command-following reserved words
# if/then/else/elif/while/until/do. Attached empty quotes ("", $'', ...)
# joining the next word are transparent; spaced ones are arguments.
# This stripping core is AST-identical in the variable and carrier
# scans (pinned by the unification pin below, which compares parsed
# syntax trees and ignores comments): a one-sided fix re-opens the
# asymmetry by construction.
#
# Liveness: the dequoted first word carries a live mask (was the character
# expandable where it stood?). A $PC_CALL spelling counts only with a live
# $ ('$PC_CALL' is data; "$PC_CALL" expands; \$PC_CALL is escaped; ''$PC_CALL
# joins then expands). Shell keywords resolve quoted or not ("eval" runs),
# but reserved words and assignment/redirect structure require unquoted
# syntax ('FOO=1' is a literal command name, not an assignment).
# Cell index (position x rule -> pinning fixture; neg = must flag
# with the variable named, silent = must stay clean; hole-fix = the
# previous scan exits 0 here, lock-in = flagged pre- and post-fix;
# residual = accepted with a pin below):
# top-level, bare/quoted/braced/default spellings: bare, quoted,
# braced, quoted-braced, default-expansion (neg);
# top-level, keyword/command prefixes (then/if/!/time/eval/do/else/
# while/until/elif/command/coproc/time -p): *-position (neg);
# top-level, option-taking prefixes (command -p/--, time --): command-p,
# command-dd, time-dd (neg, hole-fix);
# top-level, env/redirect prefixes: env-prefixed, redirect-prefixed
# (neg); env-command, env -i, exec, exec -a, herestring-direct,
# fd-allocation (neg, hole-fix);
# top-level, quote-split word: quote-split eval (neg);
# eval payload (words may carry env/redirect/command/keyword
# prefixes and IFS/ANSI-C disguises; nested eval, eval→trap
# synthesis): eval-*, redirect-prefixed eval-payload,
# IFS-subscript eval-payload, env-prefixed eval(-payload), ANSI-C/IFS
# eval word, eval-action trap, eval herestring-payload (neg; keyword
# segments inside the payload are lock-ins);
# trap action (words may carry env/redirect/brace/keyword prefixes and
# split/ANSI-C disguises; braced/herestring actions; eval nested
# inside): trap-*, quote-split/ANSI-C trap word, trap
# herestring-action, trap braced-action, trap eval-nested (neg;
# keyword segments are lock-ins);
# trap→eval synthesis (eval nested in trap): trap eval-nested (neg,
# lock-in — the old scan already recursed this way);
# subshell/shellcode positions (bash -c payload, paren subshell, brace
# group): subshell call (neg, lock-in); subshell re-entry and -lc
# re-entry, subshell trap-action, eval-nested subshell re-entry (neg,
# hole-fix);
# wrapper/shell/prefix positions (timeout/nice/sudo/find strip to the
# core; time -p/--, pathed and option-taking shells, env -S values,
# and herestrings re-enter; bare/-s shells and sudo -s/-i fail closed;
# aliases smuggling the marker fail closed; trap redirect prefixes
# strip symmetrically): timeout/nice/sudo/find/time-combined/pathed/
# option/env-split/herestring/bare-stdin/sudo-mode/alias/trap-redirect
# calls (neg, round-11 hole-fixes);
# backslash-escape residuals (escaped-dollar and empty-quote-pair
# payloads): silent pins below with execution proofs;
# substitution interior (backquote): backquoted variable call (neg);
# command-position liveness: single/double-quoted and spaced
# empty-quote spellings (neg when live, silent when quoted — the
# silent pins below); quoted carrier-looking words and quoted
# brace-eval data (silent, old scan flagged them);
# accepted command-shape residuals (silent, each pinned with its
# reason): coproc-name argument, builtin words under sudo/timeout
# wrappers (shells under them flag), command describe, bare env,
# bash help/file, re-entered data arguments;
# comment/continuation joining: comment-continuation and
# even-backslash standalone calls (neg);
# count/stray scaffolding: probe-count, stray-shape, constant-
# definition and crash-propagation pins below;
# shared-name rebinding cells (neg, lock-in unless noted): semicolon/
# printf-v/evalled/compound/read-target/mid-line-export/subscript
# (round-9/10); for/select/mapfile/readarray/arith-inc/cfor-inc/
# attached-printf-v/getopts/coproc/exec-fd/nameref/function/prompt-read/
# dashdash-read/let-inc/quoted-let-inc (round-10); mapfile-count/
# attached-read/bare-fd/arith-and/let-copy/unset/function-kw/two-step-
# nameref (round-11); subscript-inc/bare-nameref (round-12);
# quoted mapfile/read/printf-v targets, env-prefixed/ANSI-C/split/
# bare/space-paren/process-subst redefinitions (round-14 hole-fixes);
# then/do/bang/3-keyword/4-keyword/time/until positions (lock-ins);
# bare mapfile/readarray (round-13 hole-fix);
# quoted eval/trap word cells (neg, round-13 hole-fixes): plain/double-
# quoted/prefixed/quote-split/empty-split/dashdash/IFS/IFS-brace/
# command/command-p/builtin/keyword-stack/time-p eval words, plain/
# split/ANSI-C trap words, ANSI-C eval words, eval-into-trap and
# trap-into-eval nesting (single/double-quoted/ANSI-C outer words);
# eval-payload-prefix (lock-in: the `;` rule already flags it);
# round-12 wrapper cells (neg, hole-fixes): stdbuf/nohup/ionice/
# taskset/flock-file/xargs/sudo-assign/nice-dd shells, flock -c code;
# round-12 shell-option cells (neg): -O/+O/+o/plus-cluster/lone-plus;
# round-12 position cells (neg, flock -c code hole-fix, rest lock-ins):
# fd-dup/spaced/herestring prefixes, eval env/redirect payloads, trap
# fd-dup prefix; round-12 query/invalid residuals (silent, executed):
# taskset/ionice -p queries, ionice/taskset invalid values, re-entered
# data, quoted separators;
# round-13 wrapper cells (neg, hole-fixes): setsid -w/-f and taskset
# mask shell calls (executed locally; the forked child echoes back);
# round-14 wrapper cells (neg, hole-fixes): setsid combined/reversed
# clusters, taskset combined-flag/stride-list/post-dashdash-mask,
# flock combined/combined-timeout clusters (each executed locally);
# shared-core unification: the var/carrier strip core must stay
# AST-identical here and in the guard file (all 27 shared functions
# plus the 7 shared constants pinned loud below).
# round-15 redirect-prefix redefinition cells (neg, hole-fixes with
# execution proofs): redirect/fd-brace/fd-dup-prefixed eval and
# redirect-prefixed mapfile (the pre-fix gates spell no leading
# redirect and exit 0; post-fix the shared redirect unit flags each);
# round-15 attached-option wrapper cells, variable-call side (neg,
# hole-fixes with execution proofs): timeout -k5/-sKILL, nice -n-5,
# sudo -uroot, xargs -n1 (the pre-fix short-cluster parser has no
# attached-value form and exits 0; post-fix each strips to the shell
# and flags). The carrier side pins the same shapes in the guard
# file; the shared strip core stays unified by the pin below.
# scan-crash propagation (neg, hole-fix): a crashing scan must exit
# the judge with status 2, never crushed to 1 (the pre-fix child
# maps every failure to 1); call-order meta-pin (structural): every
# pin helper called in this file must be defined at or before its
# call site, so a pin can never silently skip again.
# round-15 accepted residuals (silent, each executed with a pin):
# invalid taskset/ionice option forms (the tool fails, nothing runs),
# coproc-subshell redefinition (runs in a subshell, never rebinds the
# parent), the double-nested escaped redefinition, and the option-text
# /bare-arithmetic/value-copy/bare-nameref non-rebindings.
# round-16 wrapper/option cells, variable-call side (neg, hole-fixes
# with execution proofs): quoted/quoted-option/quote-split wrapper
# words, wrapper-option redirects, xargs -e/-i/--eof/-0n1, sudo
# long/classic/D forms, timeout abbreviations, quoted find-exec
# (lock-in), quoted stdbuf, sudo shell-mode and eval-nested sudo
# shell-mode (fail-closed); invalid timeout/taskset forms and the escaped
# depth-2 eval-trap-eval shape stay silent with pins (residuals);
# round-16 redefinition cells (neg, hole-fixes with execution
# proofs): fd-dup-prefixed eval/trap/split words (fd-alloc-dup is a
# lock-in), interior-redirect eval/trap/fd/fd-alloc words, and
# env-prefixed commands nested in single-quoted payloads (single,
# double, and trap-outer); bare-dup/bare-redirect/split-span shapes
# stay silent with pins (shell syntax errors, never executable);
# scan-crash propagation (neg): the var scan must exit 2 on an
# unscannable target (must_reject and clean-case children already
# fail loud on crashes; cmp_crash_case and stray_crash_case pin the
# other judges).
SEPS = set(";|&(){}:")
def bq_spans(line):
    spans = []
    q = ""
    bq = -1
    esc = False
    i = 0
    n = len(line)
    while i < n:
        c = line[i]
        if bq >= 0:
            if esc:
                esc = False
            elif c == "\\":
                esc = True
            elif c == "`":
                spans.append((bq, i))
                bq = -1
            i += 1
        elif q == chr(39):
            if c == chr(39):
                q = ""
            i += 1
        elif q == "\"":
            if c == "\\":
                i += 2
            elif c == "\"":
                q = ""
                i += 1
            elif c == "`":
                bq = i
                i += 1
            else:
                i += 1
        else:
            if c == chr(39):
                q = c
                i += 1
            elif c == "\"":
                q = c
                i += 1
            elif c == "`":
                bq = i
                i += 1
            else:
                i += 1
    return spans
def deblank_bq(line):
    spans = bq_spans(line)
    segs = []
    last = 0
    for a, b in spans:
        segs.append(line[last:a])
        segs.append("`:`")
        last = b + 1
    segs.append(line[last:])
    return "".join(segs), [line[a + 1:b] for a, b in spans]
def split_pieces(s):
    pieces = []
    cur = []
    q = ""
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if q == chr(39):
            cur.append(c)
            if c == chr(39):
                q = ""
            i += 1
        elif q == "\"":
            if c == "\\" and i + 1 < n:
                cur.append(c)
                cur.append(s[i + 1])
                i += 2
            else:
                cur.append(c)
                if c == "\"":
                    q = ""
                i += 1
        else:
            if c == chr(39) or c == "\"":
                q = c
                cur.append(c)
                i += 1
            elif c == "$" and i + 1 < n and s[i + 1] == "{":
                depth = 0
                qq = ""
                while i < n:
                    d = s[i]
                    cur.append(d)
                    if qq:
                        if d == "\\" and i + 1 < n:
                            cur.append(s[i + 1])
                            i += 2
                        elif d == qq:
                            qq = ""
                            i += 1
                        else:
                            i += 1
                    elif d == "\\" and i + 1 < n:
                        cur.append(s[i + 1])
                        i += 2
                    elif d == chr(39) or d == "\"":
                        qq = d
                        i += 1
                    elif d == "{":
                        depth += 1
                        i += 1
                    elif d == "}":
                        depth -= 1
                        i += 1
                        if depth == 0:
                            break
                    else:
                        i += 1
            elif c in SEPS:
                fm = re.match(r"^\{[A-Za-z_][A-Za-z0-9_]*\}(<<<|<<-?|<>|<(?!<)|>>?|[>&])", s[i:]) if c == "{" else None
                if fm:
                    # An fd-allocation redirect (`{K}>f`) is one lexical
                    # unit: splitting its braces destroys the evidence a
                    # nested scan judges, so keep it glued. Other braces
                    # still split (groups, expansions).
                    cur.append(s[i:i + fm.end()])
                    i += fm.end()
                elif c == "&" and (s[i - 1] == ">" if i > 0 else False):
                    cur.append(c)
                    i += 1
                elif c == "&" and i + 1 < n and (s[i + 1].isdigit() or s[i + 1] == "-"):
                    cur.append(c)
                    i += 1
                elif c == ":" and not (i + 1 >= n or s[i + 1] in " \t"):
                    cur.append(c)
                    i += 1
                else:
                    pieces.append("".join(cur))
                    cur = []
                    i += 1
            else:
                cur.append(c)
                i += 1
    pieces.append("".join(cur))
    return pieces
def read_word_raw(s, i):
    n = len(s)
    q = ""
    j = i
    while j < n:
        c = s[j]
        if q:
            if c == "\\" and j + 1 < n:
                j += 2
            elif c == q:
                q = ""
                j += 1
            else:
                j += 1
        elif c == "\\" and j + 1 < n:
            j += 2
        elif c == chr(39) or c == "\"":
            q = c
            j += 1
        elif c in " \t;&|(){}<>#":
            break
        elif c == "$" and j + 1 < n and s[j + 1] == "{":
            depth = 0
            k = j
            qq = ""
            while k < n:
                d = s[k]
                if qq:
                    if d == "\\" and k + 1 < n:
                        k += 2
                    elif d == qq:
                        qq = ""
                        k += 1
                    else:
                        k += 1
                elif d == "\\" and k + 1 < n:
                    k += 2
                elif d == chr(39) or d == "\"":
                    qq = d
                    k += 1
                elif d == "{":
                    depth += 1
                    k += 1
                elif d == "}":
                    depth -= 1
                    k += 1
                    if depth == 0:
                        break
                else:
                    k += 1
            j = k if depth == 0 else n
        else:
            j += 1
    return s[i:j], j
def analyze_word(w):
    out = []
    live = []
    i = 0
    n = len(w)
    sq = False
    dq = False
    while i < n:
        c = w[i]
        if sq:
            if c == chr(39):
                sq = False
            else:
                out.append(c)
                live.append(False)
            i += 1
        elif c == "\\" and i + 1 < n and not dq:
            if not out:
                pass
            out.append(w[i + 1])
            live.append(False)
            i += 2
        elif c == "\\" and i + 1 < n:
            out.append(w[i + 1])
            live.append(True)
            i += 2
        elif c == chr(39) and not dq:
            sq = True
            i += 1
        elif c == "\"" and not sq:
            dq = not dq
            i += 1
        elif c == chr(39):
            out.append(c)
            live.append(True)
            i += 1
        elif c == "\"":
            out.append(c)
            live.append(True)
            i += 1
        else:
            out.append(c)
            live.append(True)
            i += 1
    return "".join(out), live
def is_var_text(t):
    if t == VM or t == VB:
        return True
    if t.startswith("${" + "PC_CALL") and len(t) > len(VB) - 1:
        rest = t[len("${PC_CALL"):]
        if rest and not (rest[0].isalnum() or rest[0] == "_"):
            return rest.endswith("}")
    return False
ASSIGN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
REDIR = re.compile(r"^(?:[0-9]*<<<|[0-9]*>>?|[0-9]*<<-?|[0-9]*<>|[0-9]*<(?![<])|[0-9]*[>&]|&>|\{[A-Za-z_][A-Za-z0-9_]*\}(?:<<<|<<-?|<>|<(?!<)|>>?|[>&]))")
STRIP_ALWAYS = ("builtin", "coproc")
def _long_opt(word, table):
    # GNU long-option resolution against {name: takes_value}: `--sig=KILL`
    # resolves to --signal, `--user root` to --user with a separate
    # value, `--eof=X` to --eof with an attached value. Returns
    # (name, value, need_separate) or None when the word is not a long
    # option, matches nothing, or is ambiguous (`--e` could be --eof or
    # --exit): the shell would fail or misparse there, so the caller
    # ends its prefix run clean. `=` with an empty value counts as no
    # value (`--eof=` disables); a separate word is consumed only when
    # the option takes a value and none was attached.
    if not word.startswith("--") or word == "--":
        return None
    body = word[2:]
    if "=" in body:
        stem, eqval = body.split("=", 1)
        attached = True
    else:
        stem, eqval, attached = body, None, False
    cands = [n for n in table if n.startswith(stem)]
    if len(cands) != 1:
        return None
    name = cands[0]
    if not table[name]:
        if attached:
            return None
        return name, None, False
    if attached:
        return name, eqval, False
    return name, None, True
def _skip_redirs(r2):
    # Skip one shell redirect prefix unit the way the shell reads it:
    # an op (`>`, `2>`, `>>`, `<<<`, `>&`, `2>&1`, `<>`, `&>`, ...),
    # an fd-allocation target (`{fd}>file`, `{fd}<>file`), or a bare
    # fd-dup target (`&1`), each with its optional single source word
    # (quoted, split, or compound — read as one word exactly like the
    # shell), or a process substitution (`<(...)`, `>(...)`) with
    # balanced quotes and parens. Returns the remainder, or None when
    # no complete redirect unit leads: the caller leaves its text
    # alone then, so an incomplete redirect never hides a command.
    s = r2.lstrip(" \t")
    m = re.match(
        r"^([0-9]*<>|[0-9]*>>?|[0-9]*<<<|[0-9]*<<-?|[0-9]*<<?|[0-9]*>|&>>?|>&[0-9-]*|<&[0-9-]*|[0-9]+>&[0-9-]*|[0-9]+<&[0-9-]*)",
        s)
    if m:
        s = s[m.end():].lstrip(" \t")
        op = m.group(1)
        if op.startswith("&"):
            w, kj = read_word_raw(s, 0)
            if not w:
                return None
            return s[kj:].lstrip(" \t")
        if re.match(r"^&[0-9-]*", s):
            return re.sub(r"^&[0-9-]*", "", s).lstrip(" \t")
        if s.startswith("<(") or s.startswith(">("):
            depth = 1
            k = 2
            qq = ""
            n2 = len(s)
            while k < n2:
                ch = s[k]
                if qq:
                    if ch == "\\" and k + 1 < n2:
                        k += 2
                    elif ch == qq:
                        qq = ""
                        k += 1
                    else:
                        k += 1
                elif ch == "\\" and k + 1 < n2:
                    k += 2
                elif ch == "'" or ch == '"':
                    qq = ch
                    k += 1
                elif ch == "(":
                    depth += 1
                    k += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0:
                        break
                    k += 1
                else:
                    k += 1
            else:
                return None
            return s[k + 1:].lstrip(" \t")
        w, kj = read_word_raw(s, 0)
        if not w:
            return None
        return s[kj:].lstrip(" \t")
    m = re.match(r"^\{[A-Za-z_][A-Za-z0-9_]*\}[0-9]*(<>|>>?|<<-?|<<<|<|>|&>>?|>&[0-9-]*|<&[0-9-]*)", s)
    if m:
        rest = s[m.end():].lstrip(" \t")
        if re.match(r"^(&>>?|>&[0-9-]*|<&[0-9-]*)$", m.group(1)):
            return rest
        w, kj = read_word_raw(rest, 0)
        if not w:
            return None
        return rest[kj:].lstrip(" \t")
    return None
def _skip_all_redirs(r2):
    # Every leading redirect prefix unit, in a row: wrappers accept
    # redirects between their word, their options, and their operand
    # (`timeout >f -k5`, `-k5 >f bash`), and each skips exactly like
    # the shell. An incomplete trailing redirect stops the skip, so
    # the caller judges the remainder instead of hiding the command.
    while True:
        nr = _skip_redirs(r2)
        if nr is None or nr == r2:
            return r2
        r2 = nr
def _norm_opt(rest):
    # One in-place normalization for an option word: a quoted,
    # split, or backslash-escaped spelling of a single `-`-led word
    # (`"-k5"`, `-"v"`, `\-n`) rewrites to its dequoted form so the
    # unchanged option regexes below match it. Only single words
    # starting with `-` rewrite: quoted redirects (`">"`), values,
    # and data never do, and a dequoted form holding whitespace
    # (`"-k 5"`) is left alone for the value logic to consume.
    lead = rest[:len(rest) - len(rest.lstrip(" \t"))]
    rs = rest[len(lead):]
    if not rs:
        return rest
    w, k = read_word_raw(rs, 0)
    if not w or (w[0] != "'" and w[0] != '"' and w[0] != "\\"):
        return rest
    dw, _ = analyze_word(ansidecode(w))
    if not dw or not dw.startswith("-") or any(c in dw for c in " \t"):
        return rest
    return lead + dw + rs[k:]
def _split_words(text):
    # Whitespace-split honoring quotes: the `env -S` string becomes
    # argv words exactly like the shell splits them (quoted spans
    # stay whole; separators stay inside words for the code judge).
    out = []
    i = 0
    n = len(text)
    while i < n:
        while i < n and text[i] in " \t":
            i += 1
        if i >= n:
            break
        w, k = read_word_raw(text, i)
        if not w:
            break
        dw, _ = analyze_word(ansidecode(w))
        out.append(dw if dw else w)
        i = k
    return out
def _long_step(rest, table, vpat=None, optonly=()):
    # One GNU long option at the head of rest: unambiguous-prefix
    # resolution through _long_opt (`--sig=KILL` is --signal), with
    # an attached `=value` or a separate value word consumed when
    # the option takes one. Returns the new rest, or None when no
    # long option leads or its value is missing/invalid: the shell
    # fails there, so the caller ends its prefix run clean. A value
    # pattern (vpat) validates numeric operands the way the old
    # exact regexes did; callers without one stay as lenient as
    # their spaced forms already are. Names in optonly (xargs
    # `--eof`) take an attached `=value` only and never a separate
    # word: a separate word after them is the command, exactly
    # like the shell.
    rs = rest.lstrip(" \t")
    w, k = read_word_raw(rs, 0)
    if not w:
        return None
    dw, _ = analyze_word(ansidecode(w))
    r = _long_opt(dw or "", table)
    if r is None:
        return None
    name, val, need = r
    tail = rs[k:]
    pat = (vpat or {}).get(name)
    if val is not None:
        if pat is not None and not re.fullmatch(pat, val):
            return None
        return tail
    if name in optonly:
        return tail
    if need:
        rv = tail.lstrip(" \t")
        if not rv or rv[0] in ";|&(){}":
            return None
        vw, kj = read_word_raw(rv, 0)
        if pat is not None and not re.fullmatch(pat, vw):
            return None
        return rv[kj:]
    return tail
def _short_cluster(r2, flags, args, allow_eq=False, vpat=None,
                   optargs=()):
    # One short-option cluster for the shared wrapper prefix core:
    # r2 starts just after the leading `-`. Flag letters continue
    # (digits included: xargs `-0` is a flag, so `-0n1` must parse),
    # an argument letter consumes the rest of its cluster word as
    # an attached value (validated against vpat when one is given
    # for that letter) or — when the cluster ends there — `=value`
    # (only when allow_eq: timeout spells `-k=5`, sudo never does),
    # else the next whitespace-separated word. Letters in optargs
    # (xargs `-l`: deprecated, value optional) consume an attached
    # value but never a spaced one. Returns the remainder after
    # the consumed option run, or None when the cluster is invalid
    # or a value is missing: the command itself fails there, so
    # nothing runs and the caller ends its prefix run clean. args
    # maps each value-taking letter to True (any value) —
    # validation lives in vpat, so callers that never validated
    # (timeout durations, sudo names) stay exactly as lenient as
    # their spaced forms already are.
    m = re.match(r"^([A-Za-z0-9]+)", r2)
    if not m:
        return None
    letters = m.group(1)
    after = r2[m.end():]
    for j, c in enumerate(letters):
        if c in flags:
            continue
        if c in args:
            restw = letters[j + 1:]
            if restw:
                m2 = re.match(r"^([^ \t;&|(){}]*)", after)
                val = restw + m2.group(1)
                tail = after[m2.end():]
            elif allow_eq and after.startswith("="):
                m2 = re.match(r"^=([^ \t;&|(){}]+)", after)
                if not m2:
                    return None
                val = m2.group(1)
                tail = after[m2.end():]
            elif after == "" or after[0] in " \t":
                if c in optargs:
                    return after
                rv = after.lstrip(" \t")
                if not rv or rv[0] in ";|&(){}":
                    return None
                vw, kj = read_word_raw(rv, 0)
                pat = (vpat or {}).get(c)
                if pat is not None and not re.fullmatch(pat, vw):
                    return None
                return rv[kj:]
            elif after[0] in ";|&(){}":
                return None
            else:
                m2 = re.match(r"^([^ \t;&|(){}]+)", after)
                val = m2.group(1)
                tail = after[m2.end():]
            pat = (vpat or {}).get(c)
            if pat is not None and not re.fullmatch(pat, val):
                return None
            return tail
        return None
    return after


def strip_prefixes(seg, extra_segs):
    while True:
        s = seg.lstrip(" \t")
        if not s:
            return ""
        m = re.match(r"^&[0-9-]+", s)
        if m:
            seg = s[m.end():]
            continue
        # Quoted, split, or backslash-escaped head words that name a
        # command or a quoting-transparent builtin execute identically
        # to bare ones, so they normalize to the bare form and the
        # unchanged branches below judge them: `"timeout"`, `'sudo'`,
        # `time"out"`, `\timeout` enter the same branches as bare
        # words. Reserved words are excluded on purpose: a quoted
        # keyword (`"if"`, `"for"`) is a command lookup, not syntax
        # (`"time"` still strips: the keyword and /usr/bin/time both
        # execute the operand). Anything else quoted (`"FOO=1"`,
        # `">"`, `";"`)
        # stays opaque exactly as before, since quotes change the
        # meaning there. Bare words (raw spelling equal to the
        # dequoted form) skip this block untouched.
        hw, _ = read_word_raw(s, 0)
        if hw and (hw[0] == "'" or hw[0] == '"' or hw[0] == "\\" or '"' in hw or "'" in hw):
            w, j = read_word_raw(s, 0)
            if w:
                d, _ = analyze_word(ansidecode(w))
                if w != d and (d in STRIP_ALWAYS or d in WRAPPERS or d in ("time", "command", "exec", "builtin")):
                    seg = d + s[j:]
                    continue
                if w[0] == "'" or w[0] == '"' or w[0] == "\\":
                    return s
        m = re.match(r"^time(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Any order and repetition of -p/-- (`time -p --`).
            while True:
                dm = re.match(r"^[ \t]+(-p|--)(?=[ \t]|$)", rest)
                if not dm:
                    break
                rest = rest[dm.end():]
            seg = rest
            continue
        m = re.match(r"^!(?=\s*\S)|^!(?=\s*$)", s)
        if m:
            seg = s[m.end():]
            continue
        m = re.match(r"^(?:if|then|else|elif|while|until|do)(?=\s|;|$)", s)
        if m:
            seg = s[m.end():]
            continue
        m = re.match(r"^command(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Consume non-describe options (`-p`, `--`); a describe
            # option (`-v`/`-V` in the cluster) means the rest is never
            # executed, so leave the word for the clean path.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                om = re.match(r"^[ \t]+(-[A-Za-z]+)(?=[ \t]|$)", rest)
                if not om:
                    break
                if "v" in om.group(1) or "V" in om.group(1):
                    return s
                rest = rest[om.end():]
            dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
            if dm:
                rest = rest[dm.end():]
            seg = rest
            continue
        m = re.match(r"^exec(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # exec options: -c/-l clusters, -a with an attached or
            # separate argv0 name, and --. Anything else ends the
            # prefix run; the main loop judges the command word.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                om = re.match(r"^[ \t]+-(c|l)+(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                am = re.match(r"^[ \t]+-a([^ \t]*)(?=[ \t]|$)", rest)
                if am:
                    rest = rest[am.end():]
                    if not am.group(1):
                        stripped = rest.lstrip(" \t")
                        if stripped and stripped[0] not in ";|&(){}":
                            _, j = read_word_raw(stripped, 0)
                            rest = stripped[j:]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            seg = rest
            continue
        m = re.match(r"^timeout(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # timeout options (bare flags, -s/--signal and -k/
            # --kill-after with separate or `=` values, each long
            # resolved through unambiguous prefixes so `--sig=KILL`
            # behaves like --signal), then `--`, then the mandatory
            # duration word; the remainder really runs and is judged
            # normally.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"preserve-status": False,
                                       "foreground": False,
                                       "verbose": False,
                                       "signal": True,
                                       "kill-after": True})
                if lr is not None:
                    rest = lr
                    continue
                # Short -s/-k only here (longs resolve above, including
                # abbreviations); clusters follow below.
                om = re.match(r"^[ \t]+(-s|-k)(=([^ \t;&|(){}]+))?(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    if not om.group(2):
                        rs = rest.lstrip(" \t")
                        if not rs or rs[0] in ";|&(){}":
                            break
                        _, k = read_word_raw(rs, 0)
                        rest = rs[k:]
                    continue
                # Short-option clusters (verified: `-k5`, `-sKILL`,
                # `-vk5` all run the command): `-v` is a bare flag,
                # `-s`/`-k` take the rest of the cluster as an
                # attached value, `=value`, or the next word. Any
                # other letter ends the prefix run clean — an
                # invalid timeout option runs nothing.
                om = re.match(r"^[ \t]+-(?![-])", rest)
                if om:
                    cr = _short_cluster(rest[om.end():], "v",
                                        {"s": True, "k": True},
                                        allow_eq=True)
                    if cr is None:
                        break
                    rest = cr
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if not rs or rs[0] in ";|&(){}":
                return s
            _, k = read_word_raw(rs, 0)
            rs = rs[k:].lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^nice(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # -n with separate, `=` or glued value, --adjustment
            # likewise (unambiguous prefixes resolve too), and compat
            # `-N`; the remainder really runs.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"adjustment": True})
                if lr is not None:
                    rest = lr
                    continue
                # `-n-5` runs (verified): the adjustment may be
                # negative, attached or separate.
                om = re.match(r"^[ \t]+-n(-?[0-9]+)?(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    if not om.group(1):
                        rs = rest.lstrip(" \t")
                        if not rs or rs[0] in ";|&(){}":
                            break
                        _, k = read_word_raw(rs, 0)
                        rest = rs[k:]
                    continue
                om = re.match(r"^[ \t]+-[0-9]+(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^sudo(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Simple non-shell options only; anything else (including
            # -s/-i shell modes, loud at dispatch) returns the segment
            # unchanged. Only a shell (or a further wrapper/env chain)
            # continues: sudo cannot run builtins, so a builtin word
            # here provably fails instead of executing.
            # The scan judges the text against sudo's documented
            # option grammar (any implementation), not the CI
            # runner's own sudo: a flag the runner rejects still
            # strips when classic sudo runs it (`-D`/`--chdir`,
            # `-R`/`--chroot`, `-r`, `-t`, `-T`, `-C` all execute
            # elsewhere), and only options invalid everywhere stay
            # clean (`-c`, `-a`, `-P` exist on no sudo). Describe,
            # list, and edit options (`-V -K -v -l -h -U -e`,
            # `--version`, `--help`, ...) end the run clean.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, _SUDO_LONGS)
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-E|-n|-H)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                # Value options with a separate word: -u/-g (user,
                # group), -p (prompt), -D (chdir), -R (chroot), -r
                # (role), -t (type), -T (command timeout), -C
                # (close-from). Each runs the command on classic
                # sudo, so each strips here even though this image's
                # sudo-rs rejects several of them (pinned).
                om = re.match(r"^[ \t]+(-u|-g|-p|-D|-R|-r|-t|-T|-C)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    rs = rest.lstrip(" \t")
                    if not rs or rs[0] in ";|&(){}":
                        return s
                    _, k = read_word_raw(rs, 0)
                    rest = rs[k:]
                    continue
                # Short-option clusters: `-E -n -H -A -b -S -k`
                # are bare run-through flags; `-u -g -p -D -R -r
                # -t -T -C` take the rest of the cluster as an
                # attached value or the next word. Anything else
                # ends the prefix run clean: `-V`/`-K` exit or
                # refuse with a command, `-v`/`-l` refuse or only
                # list, `-s`/`-i` are shell modes the dispatch
                # judge owns, `-e` edits without executing, `-h`
                # helps, `-U` lists only, and `-c`/`-a`/`-P` are
                # invalid everywhere and run nothing.
                om = re.match(r"^[ \t]+-(?![-])", rest)
                if om:
                    cr = _short_cluster(rest[om.end():], "EnHAbSk",
                                        {"u": True, "g": True,
                                         "p": True, "D": True,
                                         "R": True, "r": True,
                                         "t": True, "T": True,
                                         "C": True})
                    if cr is None:
                        break
                    rest = cr
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            # sudo VAR=... assignments (sudo sets them, then runs the
            # command): consume like env, so `sudo FOO=1 bash -c ...`
            # strips to the shell instead of sailing through clean.
            # Anything else ends the prefix run.
            while True:
                rs2 = rest.lstrip(" \t")
                if not rs2 or rs2[0] in ";|&(){}":
                    break
                am = ASSIGN.match(rs2)
                if not am:
                    break
                j = am.end()
                if j < len(rs2) and rs2[j] in "\"'":
                    _, j = read_word_raw(rs2, j)
                else:
                    while j < len(rs2) and rs2[j] not in " \t;&|(){}":
                        j += 1
                rest = rs2[j:]
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^find(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Skip find predicates until an -exec/-execdir word in any
            # spelling: find matches the dequoted word, so quoted
            # spellings (`'-exec'`, `-''exec`) are the action too.
            # Only a shell (or wrapper/env chain) continues: find
            # execs externals, so a builtin word here provably fails
            # (verified rc=127).
            found = False
            while True:
                rs = rest.lstrip(" \t")
                if not rs or rs[0] in ";|&(){}":
                    break
                w, k = read_word_raw(rs, 0)
                dw, _ = analyze_word(ansidecode(w))
                if dw == "-exec" or dw == "-execdir":
                    rest = rs[k:]
                    found = True
                    break
                rest = rs[k:]
            if not found:
                return ""
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return ""
        m = re.match(r"^stdbuf(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # stdbuf buffers stdio and runs the command (verified: a
            # shell operand executes, an external runs, a builtin
            # fails): only a shell (or wrapper/env chain) continues;
            # anything else ends the prefix run and is judged as-is.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"output": True, "error": True,
                                       "input": True},
                                vpat={"output": r"[0-9]+[KM]?|[LM]",
                                      "error": r"[0-9]+[KM]?|[LM]",
                                      "input": r"[0-9]+[KM]?|[LM]"})
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-[oei])([0-9]+[KM]?|[LM])?(?=[ \t]|$)", rest)
                if om:
                    if om.group(2) is not None:
                        rest = rest[om.end():]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+[KM]?|[LM])(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^setsid(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # setsid forks the command into a new session (verified: a
            # shell operand executes): only a shell (or wrapper/env
            # chain) continues; anything else is judged as-is. Only
            # options verified to reach the command are consumed:
            # -w/--wait waits (rc 0), -f/--fork forks but still runs
            # the command (rc 0). -c/--ctty fail without a tty
            # (verified rc 1 here and in CI: no controlling terminal),
            # so nothing runs and they end the prefix run clean; the
            # nonexistent --force (verified: "unrecognized option",
            # rc 1) likewise never runs anything.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"wait": False, "fork": False})
                if lr is not None:
                    rest = lr
                    continue
                # Short-option clusters (verified: `setsid -wf cmd`
                # and `setsid -fw cmd` both run the command): every
                # letter must be a wait/fork flag - a cluster carrying
                # anything else (notably `-c`) ends the prefix run
                # clean, since a failing setsid runs nothing.
                om = re.match(r"^[ \t]+-([wf]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^nohup(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # nohup immunizes the command against hangup and runs it:
            # only a shell (or wrapper/env chain) continues; anything
            # else is judged as-is. Redirects between nohup, `--`,
            # and the operand strip through the loop-bottom REDIR
            # rule, so only `--` is consumed here.
            rest = _skip_all_redirs(rest)
            dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
            if dm:
                rest = rest[dm.end():]
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^ionice(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # ionice sets the IO class and runs the command (verified:
            # a shell operand executes): only a shell (or wrapper/env
            # chain) continues; anything else is judged as-is. A value
            # that fails to parse fails ionice itself, so misconsuming
            # one still ends clean.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"class": True,
                                       "classdata": True},
                                vpat={"class": r"[0-3]",
                                      "classdata": r"[0-7]"})
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-c)([0-3])?(?=[ \t]|$)", rest)
                if om:
                    if om.group(2) is not None:
                        rest = rest[om.end():]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-3])(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                om = re.match(r"^[ \t]+(-n)([0-7])?(?=[ \t]|$)", rest)
                if om:
                    if om.group(2) is not None:
                        rest = rest[om.end():]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-7])(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                om = re.match(r"^[ \t]+(-p)(?=[ \t]|$)", rest)
                if om:
                    # -p names a pid to operate on: no command slot
                    # follows, so consume the pid and stop (clean).
                    rv = rest[om.end():].lstrip(" \t")
                    if rv and rv[0] not in ";|&(){}":
                        _, kj = read_word_raw(rv, 0)
                        rest = rv[kj:]
                    return s
                om = re.match(r"^[ \t]+(-t|--ignore)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+--pid=([0-9]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    return s
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^taskset(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # taskset pins affinity and runs the command (verified: a
            # shell operand executes): only a shell (or wrapper/env
            # chain) continues; anything else is judged as-is. -p with
            # a non-numeric word fails taskset itself (a pid lookup),
            # so consuming it still ends clean. A bare hexadecimal
            # mask operand (`taskset 0x1 cmd`, verified rc 0) selects
            # the mask form and the command still runs; it is consumed
            # only before any cpu-list option (after `-c` the next
            # word is the command itself, and consuming it as a mask
            # would hide a real execution failure).
            seen_list = False
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lw, _ = read_word_raw(rest.lstrip(" \t"), 0)
                lw, _ = analyze_word(ansidecode(lw or ""))
                lr = _long_step(rest, {"cpu-list": True,
                                       "all-tasks": False},
                                vpat={"cpu-list": r"[0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*"})
                if lr is not None:
                    rest = lr
                    if (lw or "").startswith("--c"):
                        seen_list = True
                    continue
                # Short-option cluster ending in -c (`-ac`, verified:
                # `taskset -ac 0 cmd` runs): identical to `-a -c`, so
                # rewrite it to the separate form and re-enter the
                # loop, where the list (stride included) is consumed
                # below. A cluster with `c` anywhere else (`-ca`,
                # `-cc`) is not a valid option run and ends clean.
                om = re.match(r"^[ \t]+-(a+c)(?=[ \t]|$)", rest)
                if om:
                    rest = " -c" + rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(-a)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                if not seen_list:
                    mm = re.match(r"^[ \t]+(0[xX][0-9a-fA-F]+|[0-9a-fA-F]*[a-fA-F][0-9a-fA-F]*|[0-9]+)(?=[ \t]|$)", rest)
                    if mm:
                        rest = rest[mm.end():]
                        seen_list = "mask"
                        continue
                # Bare `-c` only: an attached list (`taskset -c0`) is
                # an invalid option (verified: the tool errors and
                # runs nothing), so it must end the prefix run clean
                # instead of stripping through to the payload.
                om = re.match(r"^[ \t]+(-c)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    seen_list = True
                    continue
                om = re.match(r"^[ \t]+(-p)(?=[ \t]|$)", rest)
                if om:
                    # -p operates on a pid: no command slot follows, so
                    # consume the pid and stop (clean).
                    rv = rest[om.end():].lstrip(" \t")
                    if rv and rv[0] not in ";|&(){}":
                        _, kj = read_word_raw(rv, 0)
                        rest = rv[kj:]
                    return s
                om = re.match(r"^[ \t]+--cpu-list=([0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    seen_list = True
                    continue
                om = re.match(r"^[ \t]+--pid=([0-9]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    return s
                om = re.match(r"^[ \t]+--(cpu-list)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    seen_list = True
                    continue
                om = re.match(r"^[ \t]+--(pid)(?=[ \t]|$)", rest)
                if om:
                    return s
                om = re.match(r"^[ \t]+(--all-tasks)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    # A mask after `--` (`taskset -- 0x1 cmd`,
                    # verified: the command still runs with that
                    # affinity) selects the mask form and the command
                    # still follows; a bare trailing mask only queries
                    # and ends the run.
                    mm = re.match(r"^[ \t]+(0[xX][0-9a-fA-F]+|[0-9a-fA-F]*[a-fA-F][0-9a-fA-F]*|[0-9]+)(?=[ \t]+[^ \t])", rest)
                    if mm:
                        rest = rest[mm.end():]
                        seen_list = "mask"
                        continue
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^flock(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # flock locks FILE then runs CMD (verified: a post-file -c
            # string runs through the shell). Leading options are
            # skipped (-c/--command captures its code string, which the
            # caller judges as re-entered code); then one FILE word is
            # skipped unless the remainder already starts with a shell
            # (or wrapper/env chain); post-file options and a second
            # -c are handled the same way. Anything else ends the
            # prefix run and is judged as-is.
            def _flock_opts(rv):
                while True:
                    rv = _norm_opt(" " + _skip_all_redirs(rv))
                    # --command (and its unambiguous prefixes) captures
                    # its code like the separate -c form, in `=` and
                    # separate spellings; handled before the generic
                    # long step so the code word is not lost.
                    fw, fk = read_word_raw(rv.lstrip(" \t"), 0)
                    fw, _ = analyze_word(ansidecode(fw or ""))
                    if (fw or "").split("=", 1)[0] in ("--command",
                                                       "--comman",
                                                       "--comma",
                                                       "--comm",
                                                       "--com"):
                        tail = rv.lstrip(" \t")[fk:]
                        if "=" in (fw or ""):
                            code = (fw or "").split("=", 1)[1]
                            if not code:
                                return None
                        else:
                            cw = tail.lstrip(" \t")
                            if not cw or cw[0] in ";|&(){}":
                                return None
                            code, kj = read_word_raw(cw, 0)
                            tail = cw[kj:]
                        extra_segs.append((code, True))
                        rv = tail
                        continue
                    lr = _long_step(rv, {"shared": False,
                                         "exclusive": False,
                                         "unlock": False,
                                         "nonblock": False,
                                         "close": False,
                                         "verbose": False,
                                         "fcntl": False,
                                         "no-fork": False,
                                         "timeout": True,
                                         "conflict-exit-code": True},
                                    vpat={"timeout": r"[0-9]+",
                                          "conflict-exit-code": r"[0-9]+"})
                    if lr is not None:
                        rv = lr
                        continue
                    # Short-option clusters (`-xn`, `-xw 5`, `-w5`):
                    # pure no-argument flags consume; a cluster with
                    # `-w`/`-E` consumes its attached digits or the
                    # numeric next word (a missing value fails flock
                    # itself, verified rc 64: nothing runs); `-c`
                    # captures its code like the separate form.
                    # Anything else ends the option run.
                    om = re.match(r"^[ \t]+-([A-Za-z]{2,})(?=[ \t]|$)", rv)
                    if om:
                        letters = om.group(1)
                        if re.fullmatch(r"[sxuno]+", letters):
                            rv = rv[om.end():]
                            continue
                        m2 = re.fullmatch(r"([sxuno]*)([wE])([0-9]+)", letters)
                        if m2:
                            rv = rv[om.end():]
                            continue
                        m3 = re.fullmatch(r"([sxuno]*)([wE])", letters)
                        if m3:
                            rv2 = rv[om.end():].lstrip(" \t")
                            vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv2)
                            if not vm:
                                return None
                            rv = rv2[vm.end():]
                            continue
                        m4 = re.fullmatch(r"([sxuno]*)(c)(.*)", letters)
                        if m4:
                            rv = rv[om.end():]
                            if m4.group(3):
                                extra_segs.append((m4.group(3), True))
                                continue
                            rv2 = rv.lstrip(" \t")
                            if not rv2 or rv2[0] in ";|&(){}":
                                return None
                            cw, kj = read_word_raw(rv2, 0)
                            extra_segs.append((cw, True))
                            rv = rv2[kj:]
                            continue
                        break
                    om = re.match(r"^[ \t]+(-[sxuno]|--shared|--exclusive|--unlock|--nonblock|--close|--verbose|--fcntl|--no-fork)(?=[ \t]|$)", rv)
                    if om:
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(-[wE])([0-9]+)(?=[ \t]|$)", rv)
                    if om:
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(--timeout=|--conflict-exit-code=)([0-9]+)(?=[ \t]|$)", rv)
                    if om:
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(-[wE]|--timeout|--conflict-exit-code)(?=[ \t]|$)", rv)
                    if om:
                        rv2 = rv[om.end():].lstrip(" \t")
                        vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv2)
                        if not vm:
                            return None
                        rv = rv2[vm.end():]
                        continue
                    om = re.match(r"^[ \t]+(--command)=([^ \t;&|(){}]+)(?=[ \t]|$)", rv)
                    if om:
                        extra_segs.append((om.group(2), True))
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(-c|--command)(?=[ \t]|$)", rv)
                    if om:
                        rv2 = rv[om.end():].lstrip(" \t")
                        if not rv2 or rv2[0] in ";|&(){}":
                            return None
                        cw, kj = read_word_raw(rv2, 0)
                        extra_segs.append((cw, True))
                        rv = rv2[kj:]
                        continue
                    dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rv)
                    if dm:
                        rv = rv[dm.end():]
                        break
                    break
                return rv
            rest = _flock_opts(rest)
            if rest is None:
                return s
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            if rs and rs[0] not in ";|&(){}":
                _, kj = read_word_raw(rs, 0)
                rest = _flock_opts(rs[kj:])
                if rest is None:
                    return s
                rs = rest.lstrip(" \t")
                if rs:
                    w, _ = read_word_raw(rs, 0)
                    d, _ = analyze_word(ansidecode(w))
                    if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                        seg = rs
                        continue
            return s
        m = re.match(r"^xargs(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # xargs builds a command line and runs it (verified: a
            # shell operand executes per input line): only a shell (or
            # wrapper/env chain) continues; anything else ends the
            # prefix run and is judged as-is.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"null": False,
                                       "open-tty": False,
                                       "verbose": False,
                                       "exit": False,
                                       "no-run-if-empty": False,
                                       "delimiter": True,
                                       "replace": True,
                                       "arg-file": True,
                                       "max-args": True,
                                       "max-procs": True,
                                       "max-lines": True,
                                       "max-chars": True,
                                       "eof": True},
                                vpat={"max-args": r"[0-9]+",
                                      "max-procs": r"[0-9]+",
                                      "max-lines": r"[0-9]+",
                                      "max-chars": r"[0-9]+"},
                                optonly=("eof",))
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-[0ortx]|--null|--open-tty|--verbose|--exit|--no-run-if-empty)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(-[dnPLIsa])(?=[ \t]|$)", rest)
                if om:
                    if om.group(1) in ("-d", "-I", "-a"):
                        rv = rest[om.end():].lstrip(" \t")
                        if not rv or rv[0] in ";|&(){}":
                            break
                        _, kj = read_word_raw(rv, 0)
                        rest = rv[kj:]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                om = re.match(r"^[ \t]+(--delimiter|--replace|--arg-file)=[^ \t;&|(){}]+(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(--max-args|--max-procs|--max-lines|--max-chars)=([0-9]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(--delimiter|--replace|--arg-file)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    if not rv or rv[0] in ";|&(){}":
                        break
                    _, kj = read_word_raw(rv, 0)
                    rest = rv[kj:]
                    continue
                om = re.match(r"^[ \t]+(--max-args|--max-procs|--max-lines|--max-chars)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                # Short-option clusters (verified: `-n1`, `-P2`,
                # `-s100`, `-d,`, `-Ix`, `-Efoo`, `-efoo`,
                # `-rn1` all run the payload): `0 o r t x` are
                # bare flags; `n P L s` take a number (attached
                # or separate, validated as before), `d I a E`
                # take a word, `-e`/`-l` take an optional attached
                # value only (a separate word after `-e` is the
                # command, verified: `xargs -e bash` runs bash),
                # `-i` is a bare flag with an optional attached
                # replace-string (`-iSTR` belongs to -i, while a
                # separate word after `-i` is the command).
                # Anything else ends the prefix run clean — an
                # invalid xargs option (like a `-p` with no tty
                # in CI) runs nothing.
                om = re.match(r"^[ \t]+-(?![-])", rest)
                if om:
                    cr = _short_cluster(
                        rest[om.end():], "0ortx",
                        {"n": True, "P": True, "L": True,
                         "s": True, "d": True, "I": True,
                         "a": True, "E": True, "e": True,
                         "l": True, "i": True},
                        vpat={"n": r"[0-9]+", "P": r"[0-9]+",
                              "L": r"[0-9]+", "s": r"[0-9]+",
                              "l": r"[0-9]*"},
                        optargs=("l", "e", "i"))
                    if cr is None:
                        break
                    rest = cr
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^env(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # env options (-i, -u/-C/-S with attached or separate
            # values, --opt=val, --argv0/--unset/--chdir/--split-string
            # with separate values, --null/--ignore-environment without)
            # then NAME=assignments, which the main loop consumes next.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                sm = re.match(r"^[ \t]+(-S|--split-string|--split-strin|--split-stri|--split-str|--split-st|--split-s|--split|--spli|--spl|--sp)", rest)
                if sm is not None:
                    # --split-string carries a whole command line: judge
                    # its words as code instead of dropping them
                    # silently. The value is one shell word (quoted
                    # values may nest the other quote kind, so read it;
                    # don't pre-split). The words become argv: each is
                    # judged, and when the first names a command (not
                    # an option or assignment) the words after -S
                    # belong to that command, so the value word is
                    # requeued ahead and option parsing stops instead
                    # of eating `-c`/operands as env options.
                    rv = rest[sm.end():]
                    if rv.startswith("="):
                        rv = rv[1:]
                    rv = rv.lstrip(" \t")
                    if not rv or rv[0] in ";|&(){}<>":
                        rest = rv
                        continue
                    wv = ""
                    while rv and rv[0] not in " \t;|&(){}<>":
                        w, kv = read_word_raw(rv, 0)
                        if not w:
                            break
                        wv += w
                        rv = rv[kv:]
                    if not wv:
                        rest = rv
                        continue
                    rest = rv
                    dqv = outer_dequote(wv)
                    if dqv is not None:
                        wv = dqv
                    sw = _split_words(wv)
                    if sw and not sw[0].startswith("-") and not sw[0].startswith("+") and not ASSIGN.match(sw[0]):
                        rest = " " + wv + rest
                        break
                    continue

                om = re.match(r"^[ \t]+(-[A-Za-z]+|--[A-Za-z0-9-]+)(=[^ \t;&|(){}]+)?(?=[ \t]|$)", rest)
                if not om:
                    break
                opt = om.group(1)
                rest = rest[om.end():]
                letters = opt.lstrip("-")
                if om.group(2):
                    continue
                if len(letters) > 1 and letters[0] in "uCS":
                    continue
                if opt == "--argv0" or any(c in letters for c in "uCS"):
                    if opt == "--null":
                        continue
                    stripped = rest.lstrip(" \t")
                    if stripped and stripped[0] not in ";|&(){}":
                        _, j = read_word_raw(stripped, 0)
                        rest = stripped[j:]
                    else:
                        break
                continue
            dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
            if dm:
                rest = rest[dm.end():]
            seg = rest
            continue
        for kw in STRIP_ALWAYS:
            if s == kw or s.startswith(kw + " ") or s.startswith(kw + "\t"):
                seg = s[len(kw):]
                break
        else:
            am = ASSIGN.match(s)
            if am:
                j = am.end()
                nseg = len(s)
                if j < nseg and (s[j] == "\"" or s[j] == chr(39)):
                    _, j = read_word_raw(s, j)
                else:
                    while j < nseg and s[j] not in " \t;&|(){}<>":
                        if s[j] == "$" and j + 1 < nseg and s[j + 1] == "{":
                            _, j = read_word_raw(s, j)
                        else:
                            j += 1
                seg = s[j:]
                continue
            rm = REDIR.match(s)
            if rm:
                j = rm.end()
                nseg = len(s)
                while j < nseg and s[j] in " \t":
                    j += 1
                if j < nseg and s[j] == "(":
                    depth = 0
                    k = j
                    qq = ""
                    while k < nseg:
                        d = s[k]
                        if qq:
                            if d == "\\" and k + 1 < nseg:
                                k += 2
                            elif d == qq:
                                qq = ""
                                k += 1
                            else:
                                k += 1
                        elif d == "\\" and k + 1 < nseg:
                            k += 2
                        elif d == chr(39) or d == "\"":
                            qq = d
                            k += 1
                        elif d == "(":
                            depth += 1
                            k += 1
                        elif d == ")":
                            depth -= 1
                            k += 1
                            if depth == 0:
                                break
                        else:
                            k += 1
                    extra_segs.append((s[j + 1:k - 1] if depth == 0 else s[j + 1:], False))
                    seg = s[k:] if depth == 0 else ""
                    continue
                if j < nseg and s[j] == "&" and j + 1 < nseg and (s[j + 1].isdigit() or s[j + 1] == "-"):
                    j += 1
                    if j < nseg and s[j] == "-":
                        j += 1
                    else:
                        while j < nseg and s[j].isdigit():
                            j += 1
                elif j < nseg and s[j] not in " \t;&|(){}":
                    _, j = read_word_raw(s, j)
                seg = s[j:]
                continue
            return s
        continue
def outer_dequote(s):
    t = s.strip(" \t")
    if len(t) >= 2 and t[0] == t[-1] and (t[0] == chr(39) or t[0] == "\""):
        q = t[0]
        depth = 0
        i = 0
        n = len(t)
        ok = True
        while i < n:
            c = t[i]
            if c == "\\" and i + 1 < n and q == "\"":
                i += 2
            elif c == q:
                depth += 1
                if depth == 2 and i != n - 1:
                    ok = False
                    break
                i += 1
            else:
                i += 1
        if ok and depth == 2:
            return t[1:-1]
    return None
def first_var_or_eval(core, extra_segs):
    s = core.lstrip(" \t")
    if not s:
        return None
    w, j = read_word_raw(s, 0)
    d, lv = analyze_word(w)
    if d and is_var_text(d) and lv and lv[0]:
        return ("var", "")
    if d == "eval":
        return ("eval", s[j:])
    return None
def scan_segments(s, extra_segs, depth, reparse, nested=False):
    flat, interiors = deblank_bq(s)
    for piece in split_pieces(flat) + interiors:
        if seg_hits(piece, extra_segs, depth, reparse, nested):
            return True
    return False
def payload_hits_var(r, extra_segs, depth, nested=False):
    rr = r.lstrip(" \t")
    if rr.startswith("--") and (len(rr) == 2 or rr[2] in " \t"):
        rr = rr[2:]
    cur = rr
    for _ in range(4):
        if trap_action_hits(cur, extra_segs, depth, nested):
            return True
        if scan_segments(cur, extra_segs, depth, True, nested):
            return True
        dq = outer_dequote(cur.strip(" \t"))
        if dq is None:
            return False
        cur = dq
    return False
def seg_hits_var(seg, extra_segs, depth, reparse=False, nested=False):
    core = strip_prefixes(seg, extra_segs)
    if not core:
        return False
    if sudo_shell_mode(core):
        return True
    w_al, _ = read_word_raw(core.lstrip(" \t"), 0)
    d_al, _ = analyze_word(w_al)
    if d_al == "alias":
        # An alias smuggling the variable-call marker past the scan.
        for val in alias_values(core):
            if VM in val or VB in val:
                return True
        return False
    got = first_var_or_eval(core, extra_segs)
    if got is not None and got[0] == "var":
        return True
    if got is not None and depth < 3:
        if payload_hits_var(got[1], extra_segs, depth, nested):
            return True
    code = shellcode_arg(core)
    if code is False:
        return True
    if code is not None and depth < 3:
        if scan_text(code, depth, True, True):
            return True
    if not reparse:
        return False
    dq = outer_dequote(core.strip(" \t"))
    if dq is None:
        return False
    for piece in split_pieces(dq):
        if seg_hits_var(piece, extra_segs, depth, True, nested):
            return True
    return False
seg_hits = seg_hits_var
def seg_is_trap(seg, extra):
    core = strip_prefixes(seg, extra)
    if not core:
        return None
    s2 = core.lstrip(" \t")
    w, j = read_word_raw(s2, 0)
    rest = s2[j:]
    d, _ = analyze_word(w)
    if d != "trap":
        return None
    return "trap " + rest
def trap_action_word(tseg):
    r = tseg[4:].lstrip(" \t")
    if r.startswith("--") and (len(r) == 2 or r[2] in " \t"):
        r = r[2:].lstrip(" \t")
    # Redirect prefixes between the trap word and its action
    # (`trap >f 'action'`) do not hide the action: skip them the
    # way the shell does before reading the action word.
    r = _skip_all_redirs(r)
    if not r or r[0] == "-" or r.startswith("''") or r.startswith('""'):
        return None
    w, _ = read_word_raw(r, 0)
    if not w:
        return None
    return w
def sudo_shell_mode(core):
    # `sudo -s`/`-i`/`--shell`/`--login` (anywhere among sudo
    # options) starts a shell whose code comes from invisible stdin,
    # or runs arguments through a shell. The line scan cannot judge
    # it, so dispatch fails loud. Describe-only options run nothing
    # and stay clean. The option vocabulary mirrors the strip
    # branch through the shared _SUDO_* tables, so the two never
    # skew: a value option one side consumes is invisible to the
    # other side's shell-mode search in exactly the same way.
    s = core.lstrip(" \t")
    if s != "sudo" and not s.startswith("sudo ") and not s.startswith("sudo\t"):
        return False
    rest = s[4:]
    while True:
        rest = _norm_opt(" " + _skip_all_redirs(rest))
        rs = rest.lstrip(" \t")
        if not rs or rs[0] in ";|&(){}":
            return False
        w, k = read_word_raw(rs, 0)
        dw, _ = analyze_word(ansidecode(w))
        if dw in ("-s", "-i", "--shell", "--login", "--sh",
                  "--she", "--shel"):
            return True
        if dw in ("-V", "-h", "-l", "--version", "--help") or dw == "--":
            return False
        if dw in ("-E", "-n", "-H"):
            rest = rs[k:]
            continue
        if dw in ("-u", "-g", "-p", "-D", "-R", "-r", "-t", "-T", "-C"):
            rest2 = rs[k:].lstrip(" \t")
            if not rest2 or rest2[0] in ";|&(){}":
                return False
            _, k2 = read_word_raw(rest2, 0)
            rest = rest2[k2:]
            continue
        # Attached values (`-D/tmp`, `-uroot`): the value belongs to
        # the option, so a shell mode after it (`-s`) is still found.
        # Without this, `sudo -D/tmp -s` would sail through silent
        # while really starting a shell.
        if re.match(r"^-(u|g|p|D|R|r|t|T|C)(.+)$", dw or ""):
            rest = rs[k:]
            continue
        lr = _long_step(rs, _SUDO_LONGS)
        if lr is not None:
            rest = lr
            continue
        if re.match(r"^--[A-Za-z0-9-]+$", dw or ""):
            rest = rs[k:]
            continue
        if re.match(r"^-[A-Za-z]+$", dw or ""):
            if "s" in dw[1:] or "i" in dw[1:]:
                return True
            rest = rs[k:]
            continue
        return False
def alias_values(core):
    # `alias NAME=VALUE ...`: the defined values as raw words. Each
    # dispatch judges them with its own vocabulary (carrier words vs
    # the variable-call marker).
    s = core.lstrip(" \t")
    if s != "alias" and not s.startswith("alias ") and not s.startswith("alias\t"):
        return []
    rest = s[5:]
    vals = []
    while True:
        rs = rest.lstrip(" \t")
        if not rs or rs[0] in ";|&(){}":
            break
        w, k = read_word_raw(rs, 0)
        rest = rs[k:]
        if "=" not in w:
            continue
        _name, val = w.split("=", 1)
        if val:
            vals.append(val)
    return vals
SHELLS = ("bash", "sh", "dash", "ksh", "zsh")
WRAPPERS = ("env", "timeout", "nice", "sudo", "stdbuf", "setsid",
            "nohup", "ionice", "taskset", "flock", "xargs", "find")
# Shared sudo long-option table (name: takes_value), used by both
# the strip branch and the shell-mode dispatch judge so the two
# never skew. Shell modes (--shell/--login) are deliberately
# absent: both sides refuse to strip through them, and the dispatch
# judge fails loud on them instead.
_SUDO_LONGS = {"user": True, "group": True, "prompt": True,
               "chdir": True, "chroot": True, "role": True,
               "type": True, "command-timeout": True,
               "other-user": True, "setenv": True,
               "login-class": True, "askpass": False,
               "background": False, "preserve-env": False,
               "set-home": False, "non-interactive": False,
               "stdin": False}
def shellcode_arg(core):
    # Extract the `-c` code string of an explicit subshell re-entry
    # (`bash -c '...'`, `sh -lc '...'`, attached `-c'...'`, shell paths
    # like `/bin/bash -c '...'`). Option clusters without `c` are
    # skipped; `-o`/`--rcfile`/`--init-file` consume their argument;
    # `-s` reads the script from invisible stdin and fails closed;
    # `-D`/`--help`/`--version` describe and yield nothing. A visible
    # herestring (`bash <<< '...'`) is judged as code. A script-file
    # operand is file indirection the line scan cannot see (accepted
    # residual, pinned per scan). Bare shells and other invisible
    # stdins have no visible code and fail closed instead of silence.
    s = core.lstrip(" \t")
    w, j = read_word_raw(s, 0)
    d, _ = analyze_word(ansidecode(w))
    if d.rsplit("/", 1)[-1] not in SHELLS:
        return None
    rest = s[j:].lstrip(" \t")
    if rest == "--help" or rest.startswith("--help ") or rest.startswith("--help\t"):
        return None
    if rest == "--version" or rest.startswith("--version ") or rest.startswith("--version\t"):
        return None
    while True:
        w2, k = read_word_raw(rest, 0)
        if not w2 or w2 == "--" or w2 == "++":
            break
        if not w2.startswith("-") and not w2.startswith("+"):
            break
        if w2 == "+":
            # A lone `+` is transparent (verified: `bash + -c ...`
            # executes its operand).
            rest = rest[k:].lstrip(" \t")
            continue
        if w2 == "-s":
            return False
        if w2 == "-D":
            return None
        if w2 in ("-o", "--rcfile", "--init-file", "-O", "+O", "+o"):
            # Shell option forms taking one word (`-o opt`, `-O name`,
            # `+o name`, `+O name` — all verified): skip the argument.
            # A missing argument ends the option run (the shell then
            # lists options and runs nothing: clean).
            rest2 = rest[k:].lstrip(" \t")
            if not rest2 or rest2[0] in ";|&(){}":
                break
            _, kj = read_word_raw(rest2, 0)
            rest = rest2[kj:].lstrip(" \t")
            continue
        m = re.match(r"^([+-][A-Za-z]+)(.*)$", w2, re.DOTALL)
        if not m:
            rest = rest[k:].lstrip(" \t")
            continue
        letters, attached = m.group(1)[1:], m.group(2)
        if "c" in letters:
            code = attached
            if not code:
                w3, _ = read_word_raw(rest[k:].lstrip(" \t"), 0)
                code = w3 or None
            if code is not None:
                # The `-c` operand is shell syntax: strip one layer of
                # outer quotes so a quoted trap command (or any quoted
                # payload) is judged as code, not as a quoted word.
                dq = outer_dequote(code)
                if dq is not None:
                    code = dq
            return code
        rest = rest[k:].lstrip(" \t")
    r = rest.lstrip(" \t")
    if r.startswith("<<<"):
        w3, _ = read_word_raw(r[3:].lstrip(" \t"), 0)
        if not w3:
            return None
        dq = outer_dequote(w3)
        return dq if dq is not None else w3
    if not r or r.startswith("<<") or r[0] == ">" or r[0] == "&":
        return False
    if r[0] == "<":
        if r.startswith("<&"):
            return False
        return None
    return None
def trap_action_hits(s, extra_segs, depth, nested=False):
    # Whole-string trap extraction: the action may span split pieces
    # (`trap "$PC_CALL" EXIT` splits into words), so this runs on the
    # unsplit segment; a leading `run:` YAML key is stripped first.
    # Only first-command traps match here — later commands are covered
    # per piece after separator splitting.
    t = re.sub(r"^run:[ \t]+", "", s.lstrip(" \t"))
    tseg = seg_is_trap(t, extra_segs)
    if tseg is None:
        return False
    act = trap_action_word(tseg)
    if not act:
        return False
    dq = outer_dequote(act)
    if dq is not None:
        act = dq
    return scan_text(act, depth, True, True)
def scan_text(top, depth, reparse, nested=False):
    rl = resolved(top)
    flat, interiors = deblank_bq(rl)
    queue = [(p, nested) for p in split_pieces(flat) + interiors]
    extra = []
    if trap_action_hits(flat, extra, depth, nested):
        return True
    for t, n in extra:
        queue.extend((p, n) for p in split_pieces(t))
    extra = []
    seen = 0
    while seen < len(queue):
        seg, sn = queue[seen]
        seen += 1
        # A re-entered segment is judged as code even when the
        # outer call does not re-parse: its outer quotes were
        # consumed by the outer shell, so dequoting models
        # runtime. Top-level segments keep the caller reparse.
        if seg_hits(seg, extra, depth, reparse or sn, sn):
            return True
        for t, n in extra:
            queue.extend((p, n) for p in split_pieces(t))
        extra = []
        tseg = seg_is_trap(seg, extra)
        for t, n in extra:
            queue.extend((p, n) for p in split_pieces(t))
        extra = []
        if tseg is None:
            continue
        act = trap_action_word(tseg)
        if not act:
            continue
        dq = outer_dequote(act)
        if dq is not None:
            act = dq
        if scan_text(act, depth, True, True):
            return True
    return False
buf = ""
start = 0
for num, line in enumerate(text, 1):
    if not buf:
        start = num
        buf = line
    else:
        buf += line
    cur = line
    m = re.search(r"""\\+$""", cur)
    if m and len(m.group(0)) % 2 == 1 and not commented(cur):
        buf = buf[:-1]
        continue
    if not re.match(r"""^[ \t]*#""", buf):
        try:
            hit = scan_text(buf, 0, False)
        except Exception:
            raise
        if hit:
            print("%d:%s" % (start, buf))
    buf = ""
PYEOF
    sc=$?
    return "$sc"
  }
  export -f var_call_forms
  PC_VAR_SELF="$(timeout 30 bash -c "var_call_forms \"\$1\"" _ "${BASH_SOURCE[0]:-$0}" 2>&1)"; PC_VAR_SELF_ST=$?
  if ((PC_VAR_SELF_ST != 0)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: indirect-invocation scan crashed on this file (status $PC_VAR_SELF_ST): [$PC_VAR_SELF]" >&2
  elif [[ -z $PC_VAR_SELF ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: indirect probe invocation in this file: [$PC_VAR_SELF]" >&2
  fi
  var_probe_case() {
    local desc="$1"
    local content="$2"
    local fix script out st
    fix="$(mktemp)"
    printf '%s\n' "$content" >"$fix"
    script="$(mktemp)"
    cat >"$script" <<'EOF'
hits="$(var_call_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: indirect-invocation scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: indirect probe invocation: [$hits]" >&2
exit 1
EOF
    out="$(timeout 10 bash "$script" "$fix" 2>&1)"
    st=$?
    rm -f "$fix" "$script"
    if ((st == 124)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: indirect-invocation detection timed out ($desc): the scan must fail fast, never hang" >&2
    elif ((st != 1)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: indirect-invocation detection must fail with exactly status 1 ($desc), got $st (out: $out)" >&2
    elif [[ $out != *'PC_CALL'* ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: indirect-invocation detection should name the variable ($desc), got [$out] (status $st)" >&2
    else
      PASS=$((PASS + 1))
    fi
  }
  # The fixtures are assembled from characters so the fixture builder
  # itself never spells the variable (the temp file alone carries it).
  var_probe_case "bare variable call is rejected" \
    "$(printf '  %cPC_CALL "a" "b" "c"' '$')"
  var_probe_case "quoted variable call is rejected" \
    "$(printf '  "%cPC_CALL" "a" "b" "c"' '$')"
  var_probe_case "braced variable call is rejected" \
    "$(printf '  %c{PC_CALL} "a" "b" "c"' '$')"
  var_probe_case "quoted braced variable call is rejected" \
    "$(printf '  "%c{PC_CALL}" "a" "b" "c"' '$')"
  var_probe_case "default-expansion variable call is rejected" \
    "$(printf '  %c{PC_CALL:-"a" "b" "c"}' '$')"
  var_probe_case "then-position variable call is rejected" \
    "$(printf 'then %cPC_CALL "a"' '$')"
  var_probe_case "if-position variable call is rejected" \
    "$(printf 'if %cPC_CALL "a"; then :; fi' '$')"
  var_probe_case "bang-position variable call is rejected" \
    "$(printf '! %cPC_CALL "a"' '$')"
  var_probe_case "time-position variable call is rejected" \
    "$(printf 'time %cPC_CALL "a"' '$')"
  var_probe_case "eval-position variable call is rejected" \
    "$(printf 'eval %cPC_CALL "a"' '$')"
  var_probe_case "env-prefixed variable call is rejected" \
    "$(printf 'FOO=1 %cPC_CALL "a"' '$')"
  var_probe_case "comment-continuation variable call is rejected" \
    "$(printf '# lead comment \\\n  %cPC_CALL "a"' '$')"
  var_probe_case "do-position variable call is rejected" \
    "$(printf 'for i in 1; do %cPC_CALL "a"; done' '$')"
  var_probe_case "else-position variable call is rejected" \
    "$(printf 'if x; then y; else %cPC_CALL "a"; fi' '$')"
  var_probe_case "while-position variable call is rejected" \
    "$(printf 'while %cPC_CALL "a"; do break; done' '$')"
  var_probe_case "until-position variable call is rejected" \
    "$(printf 'until %cPC_CALL "a"; do break; done' '$')"
  var_probe_case "elif-position variable call is rejected" \
    "$(printf 'if a; then b; elif %cPC_CALL "a"; then c; fi' '$')"
  var_probe_case "command-position variable call is rejected" \
    "$(printf 'command %cPC_CALL "a"' '$')"
  var_probe_case "coproc-position variable call is rejected" \
    "$(printf 'coproc %cPC_CALL "a"' '$')"
  var_probe_case "redirect-prefixed variable call is rejected" \
    "$(printf '2>/dev/null %cPC_CALL "a"' '$')"
  var_probe_case "time-p variable call is rejected" \
    "$(printf 'time -p %cPC_CALL "a"' '$')"
  var_probe_case "eval single-quoted variable call is rejected" \
    "$(printf 'eval '\''%cPC_CALL "a"'\''' '$')"
  var_probe_case "eval double-quoted variable call is rejected" \
    "$(printf 'eval "%cPC_CALL \\"a\\""' '$')"
  # Obfuscated-eval shapes (all execute the variable; the previous scan
  # only matched a literal `eval` word, so these are hole-fixes: the
  # previous scan exits 0 on them (empty output), the pre-fix child
  # exits 127, and post-fix the child exits 1 naming the variable).
  var_probe_case "quote-split eval variable call is rejected" \
    "$(printf 'e%c%cval %cPC_CALL "a"' "'" "'" '$')"
  var_probe_case "eval-dashdash variable call is rejected" \
    "$(printf 'eval -- %cPC_CALL "a"' '$')"
  var_probe_case "eval-IFS-joined variable call is rejected" \
    "$(printf 'eval%cIFS%cPC_CALL "a"' '$' '$')"
  # Backquote and trap positions (both execute; hole-fixes).
  var_probe_case "backquoted variable call is rejected" \
    "$(printf 'echo \x60%cPC_CALL "a"\x60' '$')"
  var_probe_case "trap-action variable call is rejected" \
    "$(printf 'trap '\''%cPC_CALL "a"'\'' EXIT' '$')"
  # Empty-quote prefix (hole-fix: joins into one executing word).
  var_probe_case "empty-quote-prefixed variable call is rejected" \
    "$(printf '\"\"%cPC_CALL "a"' '$')"
  # Quoted-eval spelling (lock-in: the previous scan already flags the
  # `eval'...` span; pins that behavior).
  var_probe_case "single-quoted eval word variable call is rejected" \
    "$(printf '%ceval%c %cPC_CALL "a"' "'" "'" '$')"
  # Even-backslash continuation (hole-fix: an even trailing-backslash
  # count is an escaped backslash, not a continuation — the previous
  # joiner merged the lines and the standalone call went silent).
  var_probe_case "even-backslash standalone call is rejected" \
    "$(printf 'printf x\\\\\n  %cPC_CALL "a"' '$')"
  # Mid-line comment continuation (lock-in: the previous joiner never
  # joined comment lines at all, so the standalone call already
  # flagged; pins that the comment-aware joiner keeps it standalone).
  var_probe_case "comment-continuation standalone call is rejected" \
    "$(printf 'printf x # comment \\\n  %cPC_CALL "a"' '$')"
  # Eval-payload shapes (hole-fixes: the variable reaches the probe only
  # after the eval word re-parses its arguments, so the old scan — no
  # payload walk, quote-blind word match — exits 0 with empty output).
  var_probe_case "eval-payload variable call is rejected" \
    "$(printf 'run: eval %cecho x; %cPC_CALL "a"%c' "'" '$' "'")"
  var_probe_case "redirect-prefixed eval-payload call is rejected" \
    "$(printf 'run: 2>f eval %cecho x; %cPC_CALL "a"%c' "'" '$' "'")"
  var_probe_case "IFS-subscript eval-payload call is rejected" \
    "$(printf 'run: eval%c{IFS:0:1}%cecho x; %cPC_CALL "a"%c' '$' "'" '$' "'")"
  # Env/redirect-prefixed eval words (the old word-boundary grep already
  # flags the bare shapes below, so these are lock-ins; the payload
  # walk now confirms them on the python stage too).
  var_probe_case "env-prefixed eval variable call is rejected" \
    "$(printf 'run: FOO=1 eval "%cPC_CALL" "a"' '$')"
  var_probe_case "env-prefixed eval-payload call is rejected" \
    "$(printf 'run: FOO=1 eval %cecho x; %cPC_CALL "a"%c' "'" '$' "'")"
  var_probe_case "redirect-prefixed eval call is rejected" \
    "$(printf 'run: 2>f eval "%cPC_CALL" "a"' '$')"
  # Disguised eval words (hole-fixes: the old normalization kept the
  # ANSI-C span and the IFS subscript literal, so the word never
  # matched and the old scan exits 0 with empty output).
  var_probe_case "ANSI-C eval word variable call is rejected" \
    "$(printf 'run: %c%ceval%c "%cPC_CALL" "a"' '$' "'" "'" '$')"
  # Trap-action prefixes and disguised trap words (all hole-fixes:
  # the old command-position check knew no env/command prefix, and
  # the old word match needed a literal trap word).
  var_probe_case "trap env-prefixed variable call is rejected" \
    "$(printf 'run: trap %cFOO=1 %cPC_CALL "a"%c EXIT' "'" '$' "'")"
  var_probe_case "trap command env-prefixed call is rejected" \
    "$(printf 'run: trap %ccommand FOO=1 %cPC_CALL "a"%c EXIT' "'" '$' "'")"
  var_probe_case "trap empty-quote-prefixed call is rejected" \
    "$(printf 'run: trap %c""%cPC_CALL "a"%c EXIT' "'" '$' "'")"
  var_probe_case "quote-split trap word call is rejected" \
    "$(printf 'run: t%c%crap %c%cPC_CALL "a"%c EXIT' "'" "'" "'" '$' "'")"
  var_probe_case "ANSI-C trap word call is rejected" \
    "$(printf 'run: %c%ctrap%c %c%cPC_CALL "a"%c EXIT' '$' "'" "'" "'" '$' "'")"
  # Lock-ins: the old scan already flags these (bare env/redirect eval
  # via the word-boundary grep, IFS-subscript direct eval via the `}`
  # anchor, trap command/braced via the raw word matches).
  var_probe_case "IFS-subscript eval word call is rejected" \
    "$(printf 'run: %c{IFS:0:1}eval "%cPC_CALL" "a"' '$' '$')"
  var_probe_case "IFS-subscript eval call is rejected" \
    "$(printf 'run: eval%c{IFS:0:1}%cPC_CALL "a"' '$' '$')"
  var_probe_case "trap command-prefixed call is rejected" \
    "$(printf 'run: trap %ccommand %cPC_CALL "a"%c EXIT' "'" '$' "'")"
  var_probe_case "trap braced variable call is rejected" \
    "$(printf 'run: trap %c%c{PC_CALL}%c "a"%c EXIT' "'" '$' "'" "'")"
  # Eval-to-trap synthesis, herestring prefixes, option-taking command
  # prefixes, and shell-replacing/env-executing prefixes (hole-fixes:
  # the pre-fix scan exits 0 on each and goes red).
  var_probe_case "eval-action trap call is rejected" \
    "$(printf 'run: eval \x27trap \"%cPC_CALL\" EXIT\x27' '$')"
  var_probe_case "herestring-prefixed call is rejected" \
    "$(printf 'run: <<<x %cPC_CALL \"a\"' '$')"
  var_probe_case "eval herestring-payload call is rejected" \
    "$(printf 'run: eval \x27<<<x %cPC_CALL \"a\"\x27' '$')"
  var_probe_case "trap herestring-action call is rejected" \
    "$(printf 'run: trap \x27<<<x %cPC_CALL \"a\"\x27 EXIT' '$')"
  var_probe_case "command -p call is rejected" \
    "$(printf 'run: command -p %cPC_CALL \"a\"' '$')"
  var_probe_case "command -- call is rejected" \
    "$(printf 'run: command -- %cPC_CALL \"a\"' '$')"
  var_probe_case "time -- call is rejected" \
    "$(printf 'run: time -- %cPC_CALL \"a\"' '$')"
  var_probe_case "exec call is rejected" \
    "$(printf 'run: exec %cPC_CALL \"a\"' '$')"
  var_probe_case "exec -a call is rejected" \
    "$(printf 'run: exec -a NAME %cPC_CALL \"a\"' '$')"
  var_probe_case "env-command call is rejected" \
    "$(printf 'run: env FOO=1 %cPC_CALL \"a\"' '$')"
  var_probe_case "env -i call is rejected" \
    "$(printf 'run: env -i %cPC_CALL \"a\"' '$')"
  # Lock-ins: the pre-fix scan already flags these (brace-split trap
  # actions and brace/paren-split coproc bodies, redirect-stripped
  # coproc commands, fd-allocation redirects, split subshells and
  # brace groups, keyword-segmented eval payloads and trap actions,
  # and eval nested in trap actions).
  var_probe_case "trap braced-action call is rejected" \
    "$(printf 'run: trap \x27{ %cPC_CALL \"a\"; }\x27 EXIT' '$')"
  var_probe_case "coproc named compound call is rejected" \
    "$(printf 'run: coproc FOO { %cPC_CALL \"a\"; }' '$')"
  var_probe_case "coproc named subshell call is rejected" \
    "$(printf 'run: coproc FOO ( %cPC_CALL \"a\" )' '$')"
  var_probe_case "coproc redirect-prefixed call is rejected" \
    "$(printf 'run: coproc >f %cPC_CALL \"a\"' '$')"
  var_probe_case "fd-allocation redirect call is rejected" \
    "$(printf 'run: {FD}>f %cPC_CALL \"a\"' '$')"
  var_probe_case "subshell call is rejected" \
    "$(printf 'run: ( %cPC_CALL \"a\" )' '$')"
  var_probe_case "eval keyword-segment call is rejected" \
    "$(printf 'run: eval \x27if x; then %cPC_CALL \"a\"; fi\x27' '$')"
  var_probe_case "trap keyword-segment call is rejected" \
    "$(printf 'run: trap \x27while %cPC_CALL \"a\"; do :; done\x27 EXIT' '$')"
  var_probe_case "trap eval-nested call is rejected" \
    "$(printf 'run: trap \x27eval \"%cPC_CALL\" \"a\"\x27 EXIT' '$')"
  # Subshell trap action (hole-fix: the pre-fix scan keeps the `-c`
  # operand quoted, so the trap inside never reads as a command and
  # the pre-fix scan exits 0 and goes red).
  var_probe_case "subshell trap-action call is rejected" \
    "$(printf 'run: bash -c \x27trap \"%cPC_CALL\" EXIT\x27' '$')"
  # Subshell re-entry (`bash -c` payloads are re-parsed code, like eval
  # payloads; hole-fixes — the pre-fix scan has no shellcode walk).
  var_probe_case "subshell re-entry call is rejected" \
    "$(printf 'run: bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "subshell -lc re-entry call is rejected" \
    "$(printf 'run: sh -lc \x27%cPC_CALL \"a\"\x27' '$')"
  # Eval-nested subshell re-entry (hole-fix: composition of the two
  # new walks; the pre-fix scan has neither and exits 0).
  var_probe_case "eval-nested subshell re-entry call is rejected" \
    "$(printf 'run: eval \"bash -c \x27eval %cPC_CALL\x27\"' '$')"
  # Round-11 wrapper, prefix, and stdin re-entry (hole-fixes: the
  # pre-fix scan exits 0 on each and goes red). Wrappers strip to the
  # judgable core; invisible stdins fail closed; builtins under
  # wrappers stay silent (verified rc=127), pinned via the carrier
  # residuals and the data-argument clean pin below.
  var_probe_case "timeout-wrapped shell call is rejected" \
    "$(printf 'run: timeout 10 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "nice-wrapped shell call is rejected" \
    "$(printf 'run: nice -n 5 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "sudo-wrapped shell call is rejected" \
    "$(printf 'run: sudo bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "find-exec shell call is rejected" \
    "$(printf 'run: find . -exec bash -c \x27%cPC_CALL \"a\"\x27 \\;' '$')"
  var_probe_case "time-combined shell call is rejected" \
    "$(printf 'run: time -p -- bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "pathed-shell call is rejected" \
    "$(printf 'run: /bin/bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "option-shell call is rejected" \
    "$(printf 'run: bash -o posix -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "env split-string shell call is rejected" \
    "$(printf 'run: env -S\x27bash -c \"eval %cPC_CALL a\"\x27' '$')"
  var_probe_case "herestring-stdin shell call is rejected" \
    "$(printf 'run: bash <<< \x27eval %cPC_CALL \"a\"\x27' '$')"
  var_probe_case "piped bare-shell call is rejected" \
    "$(printf 'run: echo %cPC_CALL | bash' '$')"
  var_probe_case "piped stdin-flag shell call is rejected" \
    "$(printf 'run: echo %cPC_CALL | bash -s' '$')"
  var_probe_case "piped sudo shell-mode call is rejected" \
    "$(printf 'run: echo %cPC_CALL | sudo -s' '$')"
  var_probe_case "alias-smuggled call is rejected" \
    "$(printf 'run: alias p=\x27eval %cPC_CALL \"a\"\x27' '$')"
  var_probe_case "trap redirect-prefixed call is rejected" \
    "$(printf 'run: trap \x27>f %cPC_CALL \"a\"\x27 EXIT' '$')"
  # Round-12 wrapper cells (hole-fixes: the pre-fix scan has no branch
  # for these wrappers and exits 0; post-fix each strips to the shell
  # and exits 1). Each shape below was executed locally to prove the
  # operand really runs before pinning the scan verdict.
  var_probe_case "stdbuf-wrapped shell call is rejected" \
    "$(printf 'run: stdbuf -o0 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "stdbuf long-option shell call is rejected" \
    "$(printf 'run: stdbuf --output=0 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "setsid-wrapped shell call is rejected" \
    "$(printf 'run: setsid --wait bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "nohup-wrapped shell call is rejected" \
    "$(printf 'run: nohup -- bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "ionice-wrapped shell call is rejected" \
    "$(printf 'run: ionice -c2 -n7 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "taskset-wrapped shell call is rejected" \
    "$(printf 'run: taskset -c 0 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "flock file-wrapped shell call is rejected" \
    "$(printf 'run: flock /tmp/x bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "flock -c code call is rejected" \
    "$(printf 'run: flock /tmp/x -c \x27eval %cPC_CALL \"a\"\x27' '$')"
  var_probe_case "xargs shell call is rejected" \
    "$(printf 'run: printf \x27a\\\\n\x27 | xargs -r bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "sudo assignment-wrapped shell call is rejected" \
    "$(printf 'run: sudo FOO=1 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "nice dashdash shell call is rejected" \
    "$(printf 'run: nice -- bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  # Round-13 wrapper cells (hole-fixes: the pre-fix scan has no branch
  # for the short setsid forms or the bare taskset mask and exits 0;
  # post-fix each strips to the shell and exits 1). Each shape below
  # was executed locally to prove the operand really runs (the forked
  # or affinity-pinned child echoes the marker back).
  var_probe_case "setsid short-wait shell call is rejected" \
    "$(printf 'run: setsid -w bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "setsid fork shell call is rejected" \
    "$(printf 'run: setsid -f bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "taskset mask shell call is rejected" \
    "$(printf 'run: taskset 0x1 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  # Round-14 wrapper cells (hole-fixes: the pre-fix prefix core has no
  # short-option clusters, no cpu-list stride, and no post-`--` mask,
  # so each shape below strips to the bare wrapper word and exits 0;
  # post-fix each strips to the shell and exits 1). Each shape below
  # was executed locally to prove the wrapped shell really runs.
  var_probe_case "setsid combined-flag shell call is rejected" \
    "$(printf 'run: setsid -wf bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "setsid reversed-cluster shell call is rejected" \
    "$(printf 'run: setsid -fw bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "taskset combined-flag shell call is rejected" \
    "$(printf 'run: taskset -ac 0 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "taskset stride-list shell call is rejected" \
    "$(printf 'run: taskset -c 0-1:1 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "taskset post-dashdash mask shell call is rejected" \
    "$(printf 'run: taskset -- 0x1 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "flock combined-flag shell call is rejected" \
    "$(printf 'run: flock -xn /tmp/x bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "flock combined timeout-flag shell call is rejected" \
    "$(printf 'run: flock -xw 5 /tmp/x bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  # Round-15 attached-option wrapper cells (hole-fixes: the pre-fix
  # short-cluster parser has no attached-value form, so each shape
  # below strips to the bare wrapper word and exits 0; post-fix each
  # strips to the shell and exits 1). Each shape was executed locally
  # to prove the wrapped shell really runs.
  var_probe_case "timeout attached kill-after shell call is rejected" \
    "$(printf 'run: timeout -k5 10 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "timeout attached signal shell call is rejected" \
    "$(printf 'run: timeout -sKILL 10 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "nice attached negative-adjustment shell call is rejected" \
    "$(printf 'run: nice -n-5 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "sudo attached user shell call is rejected" \
    "$(printf 'run: sudo -uroot bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "xargs attached max-args shell call is rejected" \
    "$(printf 'run: printf \x27a\x27 | xargs -n1 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  # Round-12 shell-option cells: -O/+O/+o take one word (verified
  # against bash), lone + is transparent, +clusters run like -ones.
  var_probe_case "shell -O option call is rejected" \
    "$(printf 'run: bash -O extglob -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "shell +O option call is rejected" \
    "$(printf 'run: bash +O extglob -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "shell +o option call is rejected" \
    "$(printf 'run: bash +o posix -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "shell plus-cluster call is rejected" \
    "$(printf 'run: bash +lc \x27%cPC_CALL \"a\"\x27' '$')"
  var_probe_case "shell lone-plus call is rejected" \
    "$(printf 'run: bash + -c \x27%cPC_CALL \"a\"\x27' '$')"
  # Round-12 position cells (all lock-ins except flock -c code:
  # the pre-fix scan already reaches direct variable calls through
  # the shared strip core, so these pin the positions against
  # regressions; flock -c code is the hole-fix).
  var_probe_case "fd-dup-prefixed call is rejected" \
    "$(printf 'run: 2>&1 %cPC_CALL \"a\"' '$')"
  var_probe_case "spaced-redirect-prefixed call is rejected" \
    "$(printf 'run: > f %cPC_CALL \"a\"' '$')"
  var_probe_case "herestring-prefixed call is rejected" \
    "$(printf 'run: <<<x %cPC_CALL \"a\"' '$')"
  var_probe_case "eval env-prefixed payload call is rejected" \
    "$(printf 'run: eval \x27FOO=1 %cPC_CALL \"a\"\x27' '$')"
  var_probe_case "eval redirect-prefixed payload call is rejected" \
    "$(printf 'run: eval \x27>f %cPC_CALL \"a\"\x27' '$')"
  var_probe_case "trap fd-dup-prefixed call is rejected" \
    "$(printf 'run: trap \x272>&1 %cPC_CALL \"a\"\x27 EXIT' '$')"
  # Round-16 wrapper/option cells (hole-fixes: the pre-fix scan has no
  # branch for these spellings and exits 0; post-fix each strips to
  # the shell and exits 1; the quoted find-exec shape is a lock-in
  # with both scans rejecting it). Each shape below was executed
  # locally to prove the wrapped shell really runs (sudo shapes with
  # a binary, since shell functions do not survive sudo).
  var_probe_case "quoted wrapper word shell call is rejected" \
    "$(printf 'run: "timeout" -k5 10 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "quoted wrapper option shell call is rejected" \
    "$(printf 'run: timeout "-k5" 10 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "quote-split wrapper word shell call is rejected" \
    "$(printf 'run: time"out" -k5 10 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "wrapper-option redirect shell call is rejected" \
    "$(printf 'run: timeout >f -k5 10 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "xargs short-flag shell call is rejected" \
    "$(printf 'run: echo x | xargs -e bash -c \x27%cPC_CALL \x22a\x22\x27 _' '$')"
  var_probe_case "xargs insert-flag shell call is rejected" \
    "$(printf 'run: echo x | xargs -i bash -c \x27%cPC_CALL \x22a\x22\x27 _' '$')"
  var_probe_case "xargs long-eof shell call is rejected" \
    "$(printf 'run: echo x | xargs --eof=e bash -c \x27%cPC_CALL \x22a\x22\x27 _' '$')"
  var_probe_case "xargs attached-cluster shell call is rejected" \
    "$(printf 'run: printf a | xargs -0n1 bash -c \x27%cPC_CALL \x22a\x22\x27 _' '$')"
  var_probe_case "sudo long-user shell call is rejected" \
    "$(printf 'run: sudo --user root bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "sudo classic-D shell call is rejected" \
    "$(printf 'run: sudo -D/tmp bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "timeout abbreviated long shell call is rejected" \
    "$(printf 'run: timeout --sig=KILL 5 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "quoted find-exec shell call is rejected" \
    "$(printf 'run: find /tmp -maxdepth 0 -exec "bash" -c \x27%cPC_CALL \x22a\x22\x27 _ \\;' '$')"
  var_probe_case "sudo shell-mode shell call is rejected" \
    "$(printf 'run: sudo --shell \x27eval %cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "eval-nested sudo shell-mode call is rejected" \
    "$(printf 'run: eval \x27sudo --shell %cPC_CALL \x22a\x22\x27' '$')"
  var_probe_case "quoted stdbuf shell call is rejected" \
    "$(printf 'run: "stdbuf" -o0 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  # Boundary pin (expects exit 0, passes pre- and post-fix): a direct
  # assignment carries no invocation marker, so the residual stays
  # clean. If the scan ever learns `=VAR`, this pin goes red and the
  # residual note must move with it.
  var_clean_case() {
    local desc="$1"
    local content="$2"
    local fix script out st
    fix="$(mktemp)"
    printf '%s\n' "$content" >"$fix"
    script="$(mktemp)"
    cat >"$script" <<'EOF'
hits="$(var_call_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: indirect-invocation scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: indirect probe invocation: [$hits]" >&2
exit 1
EOF
    out="$(timeout 10 bash "$script" "$fix" 2>&1)"
    st=$?
    rm -f "$fix" "$script"
    if ((st != 0)); then
      FAIL=$((FAIL + 1))
      echo "FAIL: accepted residual shape should stay outside the scan contract ($desc), got $st (out: $out)" >&2
    else
      PASS=$((PASS + 1))
    fi
  }
  var_clean_case "direct assignment stays clean" \
    "$(printf 'Y=%cPC_CALL' '$')"
  # Round-12 query-mode residuals (exit 0 pre and post): -p names a
  # pid to operate on, so no command slot follows and the scan stays
  # clean. Each was executed locally: the tool queries (or errors on
  # a bad pid) and never runs a trailing command.
  var_clean_case "taskset -p query stays clean" \
    "$(printf 'run: taskset -p 1 %cPC_CALL \"a\"' '$')"
  var_clean_case "ionice -p query stays clean" \
    "$(printf 'run: ionice -p 1 %cPC_CALL \"a\"' '$')"
  # Round-12 invalid-option residuals (exit 0 pre and post): a value
  # the tool rejects fails the tool itself, so nothing runs and the
  # scan stays clean instead of flagging dead text.
  var_clean_case "ionice invalid class stays clean" \
    "$(printf 'run: ionice -c 9 bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  var_clean_case "taskset invalid cpus stays clean" \
    "$(printf 'run: taskset -c x bash -c \x27%cPC_CALL \"a\"\x27' '$')"
  # Round-16 invalid-form residuals (exit 0 pre and post: the tool
  # itself rejects the arguments and runs nothing, so the scan
  # stays clean. Verified locally: timeout exits 125, taskset
  # exits 1 with 'invalid option'. If the scan ever flags one,
  # the pin goes red and the note moves with it.
  var_clean_case "timeout missing-duration stays clean" \
    "$(printf 'run: timeout -k 5 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_clean_case "timeout long missing-duration stays clean" \
    "$(printf 'run: timeout --kill-after=5 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  var_clean_case "taskset short-cluster invalid stays clean" \
    "$(printf 'run: taskset -ac0 bash -c \x27%cPC_CALL \x22a\x22\x27' '$')"
  # Round-16 depth-2 residual (accepted clean with a pin: an
  # escaped-quote payload nested twice (`eval 'trap "eval \..."'`
  # runs the probe at shell exit -- verified locally -- yet the
  # dequote model tracks one quote level and the escaped inner
  # quotes defeat it, the same accepted boundary the redefinition
  # judge pins for double nesting. The unescaped twin flags, so
  # the residual is exactly the escaped-quote confusion, not the
  # depth. If the dequote ever learns escaped quotes, this pin
  # goes red and the note moves with it.
  var_clean_case "escaped depth-2 eval-trap-eval stays silent" \
    "$(printf 'run: eval \x27trap \x22eval \\\x22%cPC_CALL\\\x22\x22 EXIT\x27' '$')"
  # Re-entered data stays data: `env -S` judges the value as code,
  # but a bare marker argument invokes nothing, so both stay clean.
  var_clean_case "re-entered data argument stays clean" \
    "$(printf 'run: env -S\x27echo %cPC_CALL\x27' '$')"
  # Quoted-separator data (the masking pass turns quoted `;`/`&`/`|`/
  # `(`/`)` into spaces, so these never sit in command position).
  var_clean_case "quoted-semicolon data stays clean" \
    "$(printf 'echo \"; %cPC_CALL\" \"a\"' '$')"
  var_clean_case "quoted-pipe data stays clean" \
    "$(printf 'echo \"a|%cPC_CALL\"' '$')"
  var_clean_case "quoted-paren data stays clean" \
    "$(printf 'echo \"(%cPC_CALL)\"' '$')"
  var_clean_case "single-quoted separator data stays clean" \
    "$(printf 'echo \x27; %cPC_CALL\x27' '$')"
  # Trap list modes and single-quoted backquotes never execute.
  var_clean_case "trap-print mode stays clean" \
    "trap -p"
  var_clean_case "trap-list mode stays clean" \
    "trap -l"
  # A trap action that only passes the variable as an argument
  # (`echo` runs; the probe itself never executes).
  var_clean_case "trap echo-argument stays clean" \
    "$(printf 'trap \x27echo %cPC_CALL\x27 EXIT' '$')"
  var_clean_case "single-quoted backquote data stays clean" \
    "$(printf 'echo \x27\x60%cPC_CALL\x60\x27' '$')"
  # Empty quotes plus a space separate the command from its argument.
  var_clean_case "spaced empty-quote argument stays clean" \
    "$(printf '\"\" %cPC_CALL \"a\"' '$')"
  # Quoted carrier-looking words are data, never command position: the
  # word-blind prefilter flagged `echo 'eval $PC_CALL'` (the comment on
  # the scan names this exact shape), and so did the old scan on the
  # double-quoted and brace-prefixed variants. Each exits 1 pre-fix.
  var_clean_case "single-quoted eval data stays clean" \
    "$(printf "echo 'eval %cPC_CALL'" '$')"
  var_clean_case "double-quoted eval data stays clean" \
    "$(printf 'echo "eval %cPC_CALL"' '$')"
  var_clean_case "quoted brace-eval data stays clean" \
    "$(printf "echo '} eval %cPC_CALL'" '$')"
  # Accepted command-shape residuals (each expects exit 0, pre and
  # post): a coproc NAME before a simple command is the command itself
  # — `coproc FOO ...` fails with `FOO: command not found` (pinned
  # below), so the variable is an argument there, never executed.
  # External wrappers (`sudo`, `timeout`) are outside the
  # shell-position contract: they never appear in ci.yml run steps,
  # and any introduction is visible in PR review. `command -v` only
  # describes (never executes); bare `env`, `bash --help`, and
  # `bash file` run no variable.
  var_clean_case "coproc-name argument stays clean" \
    "$(printf 'run: coproc FOO %cPC_CALL \"a\"' '$')"
  var_clean_case "sudo-wrapped call stays clean" \
    "$(printf 'run: sudo %cPC_CALL \"a\"' '$')"
  var_clean_case "timeout-wrapped call stays clean" \
    "$(printf 'run: timeout 5 %cPC_CALL \"a\"' '$')"
  var_clean_case "command describe stays clean" \
    "$(printf 'run: command -v %cPC_CALL' '$')"
  var_clean_case "bare env stays clean" \
    "run: env"
  var_clean_case "bash help stays clean" \
    "run: bash --help"
  var_clean_case "bash file stays clean" \
    "run: bash script.sh"
  # Backslash-escaped payload residuals (each expects exit 0, pre
  # and post): `eval \$PC_CALL` and `eval \"\"$PC_CALL\"\"` really run
  # the probe (verified: with `V='echo EXECUTED'`, both print
  # EXECUTED — the shell unescapes before eval re-parses), but the
  # scan's dead-on-sight escape model never sees a live variable.
  # Escape-aware unquoting needs `\$`-vs-`\\$` liveness care (a wrong
  # fix would certify data as code or silence live words), so it stays
  # follow-up work with these pins as its boundary. (`eval \"$V\"`
  # alone is correctly clean: it expands to one word, which the shell
  # reports as command-not-found — no execution.)
  var_clean_case "escaped-dollar payload stays clean" \
    "$(printf 'run: eval \\%cPC_CALL' '$')"
  var_clean_case "empty-quote-pair payload stays clean" \
    "$(printf 'run: eval \\\"\\\"%cPC_CALL\\\"\\\"' '$')"
  # Scan-crash propagation pin (round-16 hole-fix: var_clean_case
  # already fails loud when its scan crashes, but no pin proved a
  # crash reaches status 2 instead of a silent pass. A directory
  # is not a readable file, so the python stage errors on it; the
  # child maps any scan failure to status 2 and must exit exactly
  # 2. Pre-fix replay (a child masking the crash to 0/1) goes red.
  fci="$(mktemp -d)"; script="$(mktemp)"
  cat >"$script" <<'EOF'
hits="$(var_call_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: indirect-invocation scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: indirect probe invocation: [$hits]" >&2
exit 1
EOF
  out="$(timeout 10 bash "$script" "$fci" 2>&1)"; st=$?
  rm -rf "$fci" "$script"
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: var scan crash on an unscannable target timed out: the crash must fail fast, never hang"
  elif ((st != 2)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: var scan crash on an unscannable target must propagate with exactly status 2, got $st (out: $out)"
  else
    PASS=$((PASS + 1))
  fi
  # Execution meaning for the residuals above: the scan stays clean by
  # contract, not because the shapes are inert. `coproc FOO ...` fails
  # with `FOO: command not found` (the NAME is the command for simple
  # commands — the variable never runs), while `timeout` demonstrably
  # runs its command. `sudo` has no execution proof without privilege;
  # its acceptance rests on absence from ci.yml plus review visibility.
  if [[ $(timeout 10 bash -c 'coproc FOO echo hi; sleep 0.5; wait 2>/dev/null' 2>&1) == *"command not found"* ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: coproc NAME with a simple command must fail as not-found (no execution)" >&2
  fi
  if [[ $(timeout 10 bash -c 'timeout 5 echo TIMEOUT-RUNS') == "TIMEOUT-RUNS" ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: timeout must demonstrably run its command (residual is by contract)" >&2
  fi
  # Prefix-strip unification pin: the variable scan above and the
  # carrier scan in e2e/readiness-guard-test.sh share one
  # prefix-stripping core. The full shared intersection (every
  # function and constant present in both embedded programs) must
  # stay AST-identical: a fix applied to only one side re-opens the
  # asymmetry by construction, so drift fails loudly here.
  # Scan-specific dispatch (first_var_or_eval/is_var_text vs
  # carrier_hit_*/first_word_of and friends) is deliberately excluded:
  # different names, different jobs — the pin covers exactly the
  # machinery both scans execute. Comments are ignored by the
  # comparison, so prose may differ; code may not. Timeout-pinned like
  # every negative probe.
  if shared_core_diff="$(timeout 30 python3 - "${BASH_SOURCE[0]:-$0}" "$(dirname "${BASH_SOURCE[0]:-$0}")/../e2e/readiness-guard-test.sh" <<'UNIFYEOF'
import ast
import sys
SHARED_FNS = ["_flock_opts", "_short_cluster", "alias_values",
              "analyze_word", "ansidecode",
              "bq_spans", "commented", "deblank_bq", "ifs_ansi",
              "_long_opt", "_long_step", "_norm_opt",
              "outer_dequote", "read_word_raw", "resolved",
              "scan_segments", "scan_text", "seg_is_trap",
              "shellcode_arg", "_skip_all_redirs", "_skip_redirs",
              "_split_words", "split_pieces", "strip_prefixes",
              "sudo_shell_mode", "trap_action_hits",
              "trap_action_word"]
SHARED_CONSTS = ["ASSIGN", "REDIR", "STRIP_ALWAYS", "SHELLS",
                 "SEPS", "WRAPPERS", "_SUDO_LONGS"]
def program(path):
    lines = open(path).read().splitlines()
    i = next(n for n, l in enumerate(lines) if "<<'PYEOF'" in l)
    j = next(n for n, l in enumerate(lines) if l == "PYEOF")
    return "\n".join(lines[i + 1:j])
def table(path):
    tree = ast.parse(program(path))
    fns = {}
    consts = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in SHARED_FNS:
            if node.name in fns:
                sys.stdout.write("duplicate definition: %s in %s\n" % (node.name, path))
                sys.exit(1)
            fns[node.name] = ast.dump(node)
        elif isinstance(node, ast.Assign):
            for t in node.targets:
                if isinstance(t, ast.Name) and t.id in SHARED_CONSTS:
                    consts[t.id] = ast.dump(node)
    return fns, consts
fa, ca = table(sys.argv[1])
fb, cb = table(sys.argv[2])
ok = True
for name in SHARED_FNS:
    if name not in fa:
        sys.stdout.write("missing in %s: %s\n" % (sys.argv[1], name))
        ok = False
    elif name not in fb:
        sys.stdout.write("missing in %s: %s\n" % (sys.argv[2], name))
        ok = False
    elif fa[name] != fb[name]:
        sys.stdout.write("drift in shared function: %s\n" % name)
        ok = False
for name in SHARED_CONSTS:
    if name not in ca:
        sys.stdout.write("missing in %s: %s\n" % (sys.argv[1], name))
        ok = False
    elif name not in cb:
        sys.stdout.write("missing in %s: %s\n" % (sys.argv[2], name))
        ok = False
    elif ca[name] != cb[name]:
        sys.stdout.write("drift in shared constant: %s\n" % name)
        ok = False
sys.exit(0 if ok else 1)
UNIFYEOF
)"; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: shared prefix core drifted between the scans: [$shared_core_diff]" >&2
  fi
  : >"$PC_COUNT_FIX"
  if timeout 10 bash -c "set -o pipefail; probe_count \"\$1\" >/dev/null 2>&1" _ "$PC_COUNT_FIX"; then
    FAIL=$((FAIL + 1))
    echo "FAIL: probe_count should fail loudly on zero invocations, never return 0 as a budget" >&2
  else
    PASS=$((PASS + 1))
  fi
  rm -f "$PC_COUNT_FIX"
  PC_STUBS="$(mktemp -d)"
  PY3_REAL="$(command -v python3)"
  PC_PORTFILE="$(mktemp)"
  "$PY3_REAL" -c 'import socket,sys,time
s=socket.socket();s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
s.bind(("127.0.0.1",0));s.listen(5);s.settimeout(5)
open(sys.argv[1],"w").write(str(s.getsockname()[1]))
end=time.time()+int(sys.argv[2])
while time.time()<end:
    try:
        c,_=s.accept();c.close()
    except Exception:
        pass' "$PC_PORTFILE" "$PC_LISTENER_SECS" &
  PC_LISTENER_PID=$!
  for _ in $(seq 1 50); do
    if [[ -s $PC_PORTFILE ]]; then break; fi
    sleep 0.2
  done
  PC_RINE_PORT="$(cat "$PC_PORTFILE")"
  rm -f "$PC_PORTFILE"
  # compare_probe <desc> <needle1> <needle2>: perf-compare.sh must
  # exit nonzero (never via timeout) with both needles in the output.
  compare_probe() {
    local desc="$1" needle1="$2" needle2="$3"
    local out status
    out="$(timeout "$PC_PROBE_TIMEOUT" env PATH="$PC_STUBS:$PATH" BACKEND=sqlite \
      HEAD_RINE=/bin/true BASE_RINE=/bin/true REF_ETCD=/bin/true \
      WITH_REF=0 RUNS=1 RINE_PORT="$PC_RINE_PORT" \
      bash "$COMPARE_SH" 2>&1)"
    status=$?
    if [[ $status -eq 0 ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc should exit nonzero, exited 0 (out: $out)" >&2
    elif [[ $status -eq 124 ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc timed out: failure must be fast, never hang" >&2
    elif [[ $out != *"$needle1"* ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc output should contain [$needle1], got [$out] (status $status)" >&2
    elif [[ $out != *"$needle2"* ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc output should contain [$needle2], got [$out] (status $status)" >&2
    else
      PASS=$((PASS + 1))
    fi
    return 0
  }
  # Crash: the client fails after printing a marker — the tail must
  # reach the output with the failed run named.
  printf '#!/usr/bin/env bash\necho "fake-go: simulated client crash marker" >&2\nexit 1\n' >"$PC_STUBS/go"
  chmod +x "$PC_STUBS/go"
  compare_probe "crashing client run dumps the tail" "simulated client crash marker" "perf-compare run failed"
  # Zero rows: the client exits 0 but prints no PERFRESULT — the run
  # itself must fail with the tail, not the aggregation later.
  printf '#!/usr/bin/env bash\necho "fake-go: zero-row run marker" >&2\nexit 0\n' >"$PC_STUBS/go"
  compare_probe "zero-row run dumps the tail" "zero-row run marker" "produced 0 PERFRESULT lines"
  # RINE_PORT validation pin (TASK-21.1): perf-compare.sh must reject a
  # bad port fast and loudly, before burning the 120s wait_port budget
  # per start (the pre-fix shape: invalid RINE_PORT waited 120s, loud
  # but slow). Each probe runs under `timeout`: a validation
  # regression must fail the test, never hang the job. No listener or
  # stub is needed — validation precedes every start.
  PC_PORT_MSG="RINE_PORT must be"
  compare_fail() {
    local desc="$1"
    shift
    local out status
    out="$(timeout 10 env BACKEND=sqlite HEAD_RINE=/bin/true BASE_RINE=/bin/true \
      REF_ETCD=/bin/true WITH_REF=0 RUNS=1 "$@" bash "$COMPARE_SH" 2>&1)"
    status=$?
    if [[ $status -eq 0 ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc should exit nonzero, exited 0 (out: $out)" >&2
    elif [[ $status -eq 124 ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc timed out: invalid RINE_PORT must fail fast, never wait out wait_port" >&2
    elif [[ $out != *"$PC_PORT_MSG"* ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc output should contain [$PC_PORT_MSG], got [$out] (status $status)" >&2
    else
      PASS=$((PASS + 1))
    fi
    return 0
  }
  compare_fail "RINE_PORT=0 fails fast" RINE_PORT=0
  compare_fail "RINE_PORT=99999 fails fast" RINE_PORT=99999
  compare_fail "RINE_PORT empty fails fast" RINE_PORT=""
  compare_fail "RINE_PORT garbage fails fast" RINE_PORT=lots
  kill "$PC_LISTENER_PID" 2>/dev/null || true
  wait "$PC_LISTENER_PID" 2>/dev/null || true
  rm -rf "$PC_STUBS"
else
  FAIL=$((FAIL + 1))
  echo "FAIL: python3 missing, cannot run the perf-compare failure-evidence probes" >&2
fi
rm -f "$AGG_TSV" "$AGG_TSV.out" "$AGG_TSV.part"

# Meta-pin: every pin helper called in this file must be defined at or
# before its call site. Without `set -e`, a call placed before its
# definition fails with "command not found" yet the suite keeps going,
# silently skipping the pin. Only names that have a definition in this
# file are checked, so builtins and external commands are ignored.
SELF_SCRIPT="${BASH_SOURCE[0]:-$0}"
helper_order_bad=0
while IFS=: read -r callln callname; do
  defln="$(grep -nE "^[[:space:]]*${callname}\(\)" "$SELF_SCRIPT" | head -1 | cut -d: -f1)"
  if (( defln > callln )); then
    helper_order_bad=1
    echo "FAIL: helper $callname called at line $callln but defined at line $defln (pin would silently skip)"
  fi
done < <(grep -nE "^[[:space:]]*[a-z][a-z0-9_]+ " "$SELF_SCRIPT" | sed -E 's/^([0-9]+):[[:space:]]*([a-z][a-z0-9_]+) .*/\1:\2/' | while IFS=: read -r ln nm; do grep -qE "^[[:space:]]*${nm}\(\)" "$SELF_SCRIPT" && echo "$ln:$nm"; done | sort -t: -k1,1n -u)
if (( helper_order_bad )); then FAIL=$((FAIL + 1)); else PASS=$((PASS + 1)); fi
echo "perf-gate tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
