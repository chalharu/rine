#!/usr/bin/env bash
# Negative/positive tests for scripts/perf-gate.sh: every direction the
# gate can decide must be pinned, so a pattern edit cannot silently
# widen the SKIP set (missed perf signal) or the RUN set (wasted 7 min).
# Runs anywhere with bash; CI runs it in the perf-gate job before deciding.
# (No `| head | grep -q` chains: grep -q closes the pipe early and trips
# SIGPIPE under pipefail. Capture first, compare after.)
set -uo pipefail

GATE="$(dirname "$0")/perf-gate.sh"
PASS=0
FAIL=0

first_line() {
  # Usage: first_line <command...> — stdout first line of the command.
  local out
  out="$("$@")"
  printf '%s' "${out%%$'\n'*}"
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

echo "perf-gate tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
