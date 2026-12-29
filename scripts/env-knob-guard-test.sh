#!/usr/bin/env bash
# Startup refusal for over-ceiling measurement knobs: the real binary
# must exit nonzero naming the knob. RINE_PREFETCH_WIDTH is validated in
# KvService construction on every backend (sqlite here: no DB needed);
# RINE_POOL_MAX_SESSIONS is validated before the first DB round trip
# (oracle with an unreachable DB still names the knob, proving the check
# precedes connect). A valid-knob boot proves no false positive.
#
# usage: RINE_BIN=./target/debug/rine bash scripts/env-knob-guard-test.sh
set -uo pipefail

RINE_BIN="${RINE_BIN:?set RINE_BIN to the rine binary under test}"
PASS=0
FAIL=0

# Effective timeout for refusal probes: must be a positive integer.
# `timeout 0` disables the deadline entirely, so 0/empty/non-numeric
# values fall back to 60 instead of silently removing the hang guard.
knob_timeout() {
  local raw="${KNOB_TIMEOUT:-60}"
  case "$raw" in
  '' | *[!0-9]* | 0*) printf '60' ;;
  *) printf '%s' "$raw" ;;
  esac
}

# expect_refusal <needle> [ENV=val ...]: the server must exit nonzero
# within the timeout with <needle> on combined output. A timeout (exit
# 124) is an explicit FAIL: partial output may already contain the
# needle when the hang starts, so 124 must be checked before the
# needle, never classified as a pass.
expect_refusal() {
  local needle="$1"
  shift
  local out status
  out="$(timeout "$(knob_timeout)" env "$@" "$RINE_BIN" 2>&1)"
  status=$?
  if [[ $status -eq 124 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] timed out: refusal must fail fast, never hang (out: $out)"
  elif [[ $status -eq 0 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] should exit nonzero, exited 0 (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: [$*] output should contain [$needle], got [$out] (status $status)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}

TMPDIR_TEST="$(mktemp -d)"
trap 'rm -rf "$TMPDIR_TEST"' EXIT
# Shared address (Sonar S1192: no duplicated string literals).
LOCALHOST0=127.0.0.1:0

# Over-ceiling prefetch width refuses at startup on the sqlite backend
# (no Oracle involved at all).
expect_refusal "RINE_PREFETCH_WIDTH" \
  RINE_BACKEND=sqlite RINE_SQLITE_PATH="$TMPDIR_TEST/knob.db" \
  RINE_LISTEN="$LOCALHOST0" RINE_PREFETCH_WIDTH=1000000

# Over-ceiling pool size refuses before connecting: the DB here is a
# closed localhost port (refuses fast on every runner — TEST-NET-1 can
# blackhole SYN on some networks and stall), so naming the knob proves
# validation precedes the first round trip.
expect_refusal "RINE_POOL_MAX_SESSIONS" \
  RINE_BACKEND=oracle RINE_ORACLE_CONNECT="127.0.0.1:1/XE" \
  RINE_ORACLE_USER=rine RINE_ORACLE_PASSWORD=x \
  RINE_LISTEN="$LOCALHOST0" RINE_POOL_MAX_SESSIONS=1000000

# A valid non-default pool size passes validation and reaches the
# network: with the same unreachable DB the failure must be a connect
# error (anyhow `Error:`, no knob name), never a knob refusal. This is
# the pool-side positive — the sqlite boot below cannot cover it, since
# sqlite never reads the pool knob.
pool_out="$(timeout 30 env RINE_BACKEND=oracle RINE_ORACLE_CONNECT="127.0.0.1:1/XE" \
  RINE_ORACLE_USER=rine RINE_ORACLE_PASSWORD=x \
  RINE_LISTEN="$LOCALHOST0" RINE_POOL_MAX_SESSIONS=32 "$RINE_BIN" 2>&1)"
pool_status=$?
if [[ $pool_status -eq 124 ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: valid pool size probe timed out: connect failure must fail fast, never hang"
elif [[ $pool_status -eq 0 ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: unreachable DB should exit nonzero, exited 0"
elif [[ $pool_out == *"RINE_POOL_MAX_SESSIONS"* ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: valid pool size must pass validation, got knob refusal: [$pool_out]"
elif [[ $pool_out == *"Error:"* ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: valid pool size should fail at connect, got [$pool_out] (status $pool_status)"
fi

# Valid non-default knobs boot and serve health on sqlite (no false
# positive from the new validation). The port is picked free at runtime
# so a fixed test port can never collide with a parallel run.
PORT="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
RINE_BACKEND=sqlite RINE_SQLITE_PATH="$TMPDIR_TEST/ok.db" \
  RINE_LISTEN="127.0.0.1:$PORT" RINE_PREFETCH_WIDTH=8 \
  RINE_POOL_MAX_SESSIONS=32 \
  timeout 60 "$RINE_BIN" >"$TMPDIR_TEST/rine.log" 2>&1 &
SRVPID=$!
ok=""
for _ in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:$PORT/health" >/dev/null 2>&1; then ok=1; break; fi
  sleep 2
done
kill "$SRVPID" 2>/dev/null || true
wait "$SRVPID" 2>/dev/null || true
if [[ -n $ok ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: valid knobs (8/32) should boot and serve /health; log:"
  cat "$TMPDIR_TEST/rine.log"
fi

# Timeout pin: a binary that prints the needle then hangs must NOT pass.
# The pre-fix classifier checked the needle before the status, so 124
# with partial output counted as a pass. This replays that shape through
# the real expect_refusal path with a 1s timeout (KNOB_TIMEOUT): after
# the fix the inner call records FAIL, which this pin converts to one
# PASS; on a regression it records PASS and this pin records FAIL.
# Bounded by the inner timeout throughout, never hanging the job.
HANG_STUB="$TMPDIR_TEST/hang-bin"
printf '#!/usr/bin/env bash\necho "RINE_PREFETCH_WIDTH"\nsleep 30\n' >"$HANG_STUB"
chmod +x "$HANG_STUB"
pin_fail_before=$FAIL
pin_pass_before=$PASS
KNOB_TIMEOUT=1 RINE_BIN="$HANG_STUB" expect_refusal "RINE_PREFETCH_WIDTH" \
  RINE_BACKEND=sqlite RINE_SQLITE_PATH="$TMPDIR_TEST/pin.db" \
  RINE_LISTEN="$LOCALHOST0" >/dev/null 2>&1
if [[ $FAIL -eq $((pin_fail_before + 1)) && $PASS -eq $pin_pass_before ]]; then
  FAIL=$pin_fail_before
  PASS=$((pin_pass_before + 1))
else
  FAIL=$((pin_fail_before + 1))
  PASS=$pin_pass_before
  echo "FAIL: hanging binary must fail on timeout (124), never pass"
fi

# Sanitize pin: KNOB_TIMEOUT=0 must not disable the deadline (`timeout 0`
# means no deadline, so the hang guard would silently vanish). The
# checks run in a `timeout`-bounded child (functions exported): 0/empty/
# garbage must all fall back to 60 while a valid value passes through,
# and a regression fails fast instead of hanging the job.
sanitize_checks() {
  local t
  t="$(KNOB_TIMEOUT=0 knob_timeout)"
  [[ $t == 60 ]] || return 1
  t="$(KNOB_TIMEOUT='' knob_timeout)"
  [[ $t == 60 ]] || return 1
  t="$(KNOB_TIMEOUT=bogus knob_timeout)"
  [[ $t == 60 ]] || return 1
  t="$(KNOB_TIMEOUT=00 knob_timeout)"
  [[ $t == 60 ]] || return 1
  t="$(KNOB_TIMEOUT=7 knob_timeout)"
  [[ $t == 7 ]] || return 1
  return 0
}
export -f knob_timeout sanitize_checks
if timeout 10 bash -c 'sanitize_checks'; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: KNOB_TIMEOUT=0/empty/garbage must fall back to 60, never disable the deadline"
fi

echo "env-knob-guard tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
