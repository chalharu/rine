#!/usr/bin/env bash
# Decide whether the perf-compare benchmark job must run for a change set.
#
# usage: perf-gate.sh --labels "perf,docs" < changed-files.txt
#    or: perf-gate.sh --labels "" file1 file2 ...
#
# Reads newline-separated repository-relative paths (one per line) from
# stdin when no file arguments are given. Prints `RUN` or `SKIP` on the
# first stdout line and a human `reason: ...` on the second; exit status
# is always 0 so a broken invocation degrades to an explicit decision,
# never to a silent CI error.
#
# Contract with the caller (CI job): undeterminable input — a failed file
# listing, an unreachable base — must never reach this script as an empty
# list. The caller runs perf-compare directly in that case. An actually
# empty change set (nothing changed) skips, with the reason saying so.
#
# Perf-relevant paths (when in doubt, the path is listed: a missed run is
# worse than a redundant 7 minutes):
# - crates/rine-store-*/ — storage engines: every commit and read flows here
# - crates/rine-etcd/ — etcd API layer (KV, watch): request path shape
# - crates/rine/ — server binary wiring
# - e2e/ — the performance client itself
# - any Cargo.toml / Cargo.lock — dependency changes can shift codegen/perf
# - .github/workflows/ — this gating and the harness must be exercised
# - scripts/perf-compare.sh, scripts/perf-gate*.sh,
#   scripts/perf-compare-guard.sh, scripts/perf-sweep-xe.sh,
#   scripts/xe-reset*.py — harness changes must be exercised by the harness
# Anything else (docs, conformance-only helpers, unrelated scripts) skips.
# A `perf` label forces a run regardless of paths.
set -uo pipefail

LABELS=""
FILES=()
while [[ $# -gt 0 ]]; do
  case "$1" in
  --labels)
    LABELS="${2:-}"
    shift 2
    ;;
  --)
    shift
    while [[ $# -gt 0 ]]; do
      FILES+=("$1")
      shift
    done
    ;;
  -*)
    echo "RUN"
    echo "reason: unknown option $1; failing open"
    exit 0
    ;;
  *)
    FILES+=("$1")
    shift
    ;;
  esac
done

if [[ ${#FILES[@]} -eq 0 ]]; then
  # shellcheck disable=SC2162
  while IFS= read -r line || [[ -n $line ]]; do
    # Skip blank lines; an actually empty input means nothing changed.
    [[ -z ${line//[[:space:]]/} ]] && continue
    FILES+=("$line")
  done
fi

# A `perf` label forces the run, whatever the paths say.
if [[ ",$LABELS," == *",perf,"* ]]; then
  echo "RUN"
  echo "reason: perf label present"
  exit 0
fi

if [[ ${#FILES[@]} -eq 0 ]]; then
  echo "SKIP"
  echo "reason: no changed files"
  exit 0
fi

MATCHED=""
for f in "${FILES[@]}"; do
  case "$f" in
  crates/rine-store-*/* | crates/rine-etcd/* | crates/rine/* | e2e/* | \
    Cargo.toml | Cargo.lock | */Cargo.toml | */Cargo.lock | \
    .github/workflows/* | scripts/perf-compare.sh | scripts/perf-gate.sh | \
    scripts/perf-compare-guard.sh | scripts/perf-sweep-xe.sh | \
    scripts/perf-gate-test.sh | scripts/xe-reset.py | scripts/xe-reset-guard-test.py)
    MATCHED="$f"
    break
    ;;
  # Anything else is not perf-relevant; the empty-MATCHED check below
  # turns that into SKIP (explicit default for S131).
  *) ;;
  esac
done

if [[ -n $MATCHED ]]; then
  echo "RUN"
  echo "reason: perf-relevant path changed ($MATCHED)"
else
  echo "SKIP"
  echo "reason: no perf-relevant paths changed (${#FILES[@]} file(s): $(printf '%s' "${FILES[0]}" | head -c 120))"
fi
