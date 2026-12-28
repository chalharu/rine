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
decide "" RUN scripts/perf-compare-guard.sh
decide "" RUN scripts/perf-sweep-xe.sh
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

echo "perf-gate tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
