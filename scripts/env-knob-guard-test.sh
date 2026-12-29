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

# expect_refusal <needle> [ENV=val ...]: the server must exit nonzero
# within the timeout with <needle> on combined output.
expect_refusal() {
  local needle="$1"
  shift
  local out status
  out="$(timeout 60 env "$@" "$RINE_BIN" 2>&1)"
  status=$?
  if [[ $status -eq 0 ]]; then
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
if [[ $pool_status -eq 0 ]]; then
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

echo "env-knob-guard tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
