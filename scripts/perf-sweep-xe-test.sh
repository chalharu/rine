#!/usr/bin/env bash
# Negative/positive tests for scripts/perf-sweep-xe.sh env validation:
# every malformed knob must fail fast with a loud ERROR before any XE
# time is spent. Needs no Oracle: validation runs before the first
# reset, and `--validate-only` runs nothing at all.
#
# Every invocation is wrapped in `timeout`: a validation regression must
# fail the test, never hang the job (the pre-fix missing-value bug hung
# forever on an unshifted argument).
set -uo pipefail

SWEEP="$(dirname "$0")/perf-sweep-xe.sh"
PASS=0
FAIL=0
# Shared needles (Sonar S1192: no duplicated string literals).
RUNS_MSG="RUNS must be 1..64"
KEYS_MSG="TXNWIDE_KEYS must be 1..100000"
WARMUP_MSG="TXNWIDE_WARMUP must be 0..100000"
SEED_MSG="SWEEP_SEED must be"
PORT_MSG="RINE_PORT must be"
LONG_MSG="over-long digits"
SHAPE_MSG="want WIDTHxPOOL"
WIDTH_MSG="width must be 1..64"

# expect_fail <needle> [ENV=val ...] [-- args...]: the sweep must exit
# nonzero within 10 s with <needle> on stderr without touching XE.
# A trailing `--` separates env assignments from script arguments.
expect_fail() {
  local needle="$1"
  shift
  local -a envs=() args=()
  while [[ $# -gt 0 ]]; do
    # Sonar S7679: name the positional parameter instead of using $1 raw.
    local tok="$1"
    if [[ $tok == "--" ]]; then
      shift
      args=("$@")
      break
    fi
    envs+=("$tok")
    shift
  done
  local out status
  out="$(timeout 10 env HEAD_RINE=/bin/true "${envs[@]}" bash "$SWEEP" "${args[@]}" 2>&1)"
  status=$?
  if [[ $status -eq 0 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [${envs[*]} -- ${args[*]}] should exit nonzero, exited 0 (out: $out)"
  elif [[ $status -eq 124 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [${envs[*]} -- ${args[*]}] timed out: validation must fail fast, never hang"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [${envs[*]} -- ${args[*]}] stderr should contain [$needle], got [$out] (status $status)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}

# Zero widths/pools would silently measure the default under a wrong
# label; over-ceiling ones would panic mid-run at the server's startup
# refusal. Both must fail here instead.
expect_fail "$WIDTH_MSG" SWEEP_POINTS="0x16"
expect_fail "pool must be 1..64" SWEEP_POINTS="4x0"
expect_fail "$WIDTH_MSG" SWEEP_POINTS="65x16"
expect_fail "pool must be 1..64" SWEEP_POINTS="4x65"
expect_fail "1..64" SWEEP_POINTS="999999x999999"
# Over-long digits must fail before arithmetic: 2^64+4 wraps bash's
# 64-bit arithmetic back to 4 and would otherwise sweep the default
# under a giant label.
expect_fail "$LONG_MSG" SWEEP_POINTS="18446744073709551620x16"
expect_fail "$LONG_MSG" SWEEP_POINTS="4x18446744073709551620"
expect_fail "$LONG_MSG" SWEEP_POINTS="123x16"
# Leading zeros normalize: "04x16" is "4x16", so repeating it is a
# duplicate; "00" is zero, not a width.
expect_fail "duplicate SWEEP_POINTS entry" SWEEP_POINTS="04x16 4x16"
expect_fail "$WIDTH_MSG" SWEEP_POINTS="00x16"
# Malformed entries and duplicates are typos, not extra coverage.
expect_fail "$SHAPE_MSG" SWEEP_POINTS="abc"
expect_fail "$SHAPE_MSG" SWEEP_POINTS="4x"
expect_fail "$SHAPE_MSG" SWEEP_POINTS="x16"
expect_fail "$SHAPE_MSG" SWEEP_POINTS="4X16"
expect_fail "duplicate SWEEP_POINTS entry" SWEEP_POINTS="4x16 4x16"
# Repeat and shape knobs are bounded integers, not open-ended ones.
expect_fail "$RUNS_MSG" RUNS="0"
expect_fail "$RUNS_MSG" RUNS="lots"
expect_fail "$RUNS_MSG" RUNS="65"
expect_fail "$RUNS_MSG" RUNS="1000000"
expect_fail "$KEYS_MSG" TXNWIDE_KEYS="0"
expect_fail "$KEYS_MSG" TXNWIDE_KEYS="lots"
expect_fail "$KEYS_MSG" TXNWIDE_KEYS="500000"
expect_fail "$KEYS_MSG" TXNWIDE_KEYS="10000000000"
expect_fail "$WARMUP_MSG" TXNWIDE_WARMUP="-1"
expect_fail "$WARMUP_MSG" TXNWIDE_WARMUP="100001"
expect_fail "$SEED_MSG" SWEEP_SEED="lots"
expect_fail "$SEED_MSG" SWEEP_SEED="123456"
expect_fail "$PORT_MSG" RINE_PORT="0"
expect_fail "$PORT_MSG" RINE_PORT="99999"
# Explicitly empty values are malformed, not defaults: an empty export
# must not silently become 4 runs / 500 keys / a random seed.
expect_fail "$RUNS_MSG" RUNS=""
expect_fail "$KEYS_MSG" TXNWIDE_KEYS=""
expect_fail "$WARMUP_MSG" TXNWIDE_WARMUP=""
expect_fail "$SEED_MSG" SWEEP_SEED=""
expect_fail "$PORT_MSG" RINE_PORT=""
expect_fail "SWEEP_POINTS is empty" SWEEP_POINTS=""
# Extra arguments are typos, never ignored.
expect_fail "unexpected argument" -- foo
expect_fail "unknown option" -- --bogus
# No binary configured: the usage error names the variable.
if out="$(timeout 10 env -u HEAD_RINE bash "$SWEEP" 2>&1)"; then
  FAIL=$((FAIL + 1))
  echo "FAIL: unset HEAD_RINE should exit nonzero"
elif [[ $out == *"HEAD_RINE"* ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: unset HEAD_RINE should name HEAD_RINE, got [$out]"
fi
# --validate-only pins the positive path without XE or HEAD_RINE: sane
# env passes, bad points still fail.
if out="$(timeout 10 env -u HEAD_RINE SWEEP_POINTS="2x16 4x16 8x16 4x32" RUNS=4 bash "$SWEEP" --validate-only 2>&1)"; then
  if [[ $out == *"sweep env OK"* ]]; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: --validate-only should print OK, got [$out]"
  fi
else
  FAIL=$((FAIL + 1))
  echo "FAIL: --validate-only on sane env should exit 0 without HEAD_RINE, got [$out]"
fi
if out="$(timeout 10 env -u HEAD_RINE SWEEP_POINTS="0x16" bash "$SWEEP" --validate-only 2>&1)"; then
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
