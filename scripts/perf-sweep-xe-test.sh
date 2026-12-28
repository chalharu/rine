#!/usr/bin/env bash
# Negative/positive tests for scripts/perf-sweep-xe.sh env validation:
# every malformed knob must fail fast with a loud ERROR before any XE
# time is spent. Needs no Oracle: validation runs before the first
# reset, and `--validate-only` runs nothing at all.
set -uo pipefail

SWEEP="$(dirname "$0")/perf-sweep-xe.sh"
PASS=0
FAIL=0

# expect_fail <needle> [ENV=val ...]: the sweep must exit nonzero with
# <needle> on stderr without touching XE.
expect_fail() {
  local needle="$1"
  shift
  local out status
  out="$(env HEAD_RINE=/bin/true "$@" bash "$SWEEP" 2>&1)"
  status=$?
  if [[ $status -eq 0 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] should exit nonzero, exited 0 (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] stderr should contain [$needle], got [$out] (status $status)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}

# Zero widths/pools would silently measure the default under a wrong
# label; over-ceiling ones would panic mid-run at the server's startup
# refusal. Both must fail here instead.
expect_fail "width must be 1..64" SWEEP_POINTS="0x16"
expect_fail "pool must be 1..64" SWEEP_POINTS="4x0"
expect_fail "width must be 1..64" SWEEP_POINTS="65x16"
expect_fail "pool must be 1..64" SWEEP_POINTS="4x65"
expect_fail "width must be 1..64" SWEEP_POINTS="999999x999999"
# Malformed entries and duplicates are typos, not extra coverage.
expect_fail "want WIDTHxPOOL" SWEEP_POINTS="abc"
expect_fail "want WIDTHxPOOL" SWEEP_POINTS="4x"
expect_fail "want WIDTHxPOOL" SWEEP_POINTS="x16"
expect_fail "want WIDTHxPOOL" SWEEP_POINTS="4X16"
expect_fail "duplicate SWEEP_POINTS entry" SWEEP_POINTS="4x16 4x16"
# Repeat and shape knobs must be sane integers.
expect_fail "RUNS must be a positive integer" RUNS="0"
expect_fail "RUNS must be a positive integer" RUNS="lots"
expect_fail "TXNWIDE_KEYS must be a positive integer" TXNWIDE_KEYS="0"
expect_fail "TXNWIDE_KEYS must be a positive integer" TXNWIDE_KEYS="lots"
expect_fail "TXNWIDE_WARMUP must be a non-negative integer" TXNWIDE_WARMUP="-1"
# No binary configured: the usage error names the variable.
if out="$(env -u HEAD_RINE bash "$SWEEP" 2>&1)"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: unset HEAD_RINE should exit nonzero"
elif [[ $out == *"HEAD_RINE"* ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: unset HEAD_RINE should name HEAD_RINE, got [$out]"
fi
# Unknown options are malformed invocations, not silent defaults.
if out="$(env HEAD_RINE=/bin/true bash "$SWEEP" --bogus 2>&1)"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: --bogus should exit nonzero"
elif [[ $out == *"unknown option"* ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: --bogus should name the unknown option, got [$out]"
fi
# --validate-only pins the positive path without XE: sane env passes.
if out="$(env HEAD_RINE=/bin/true SWEEP_POINTS="2x16 4x16 8x16 4x32" RUNS=4 bash "$SWEEP" --validate-only 2>&1)"; then
  if [[ $out == *"sweep env OK"* ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: --validate-only should print OK, got [$out]"
  fi
else
  FAIL=$((FAIL + 1))
  echo "FAIL: --validate-only on sane env should exit 0, got [$out]"
fi
# --validate-only still rejects bad points without running anything.
if out="$(env HEAD_RINE=/bin/true SWEEP_POINTS="0x16" bash "$SWEEP" --validate-only 2>&1)"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: --validate-only on bad points should exit nonzero"
elif [[ $out == *"width must be 1..64"* ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: --validate-only on bad points should name the bound, got [$out]"
fi

echo "perf-sweep-xe tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
