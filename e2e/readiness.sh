#!/usr/bin/env bash
# DB-touching readiness for rine e2e: member list plus put/get/del warmup.
#
# A TCP-open check, GET /health, and even `member list` never touch the
# database (member list folds backend errors into revision 1), so the
# first real write pays for the first connection, schema init, and pool
# warmup. On a slow runner or XE that exceeds etcdctl's default 5s
# deadline and flakes the run with DeadlineExceeded. This probe does a
# real put/get/del round with bounded retries before the main test, so
# the warmup lands here — loudly on exhaustion — instead of on the
# first conformance write.
#
# usage:
#   ENDPOINT=127.0.0.1:2379 ETCDCTL=/path/to/etcdctl bash e2e/readiness.sh
#
# TLS honors the same env as e2e/etcdctl.sh: TLS_CA plus optional
# TLS_CERT/TLS_KEY. Knobs (all fail fast when malformed — including
# set-but-empty, which is malformed rather than the default — never hang):
#   READINESS_ATTEMPTS (default 8, 1..60): put/get/del rounds to try
#   READINESS_INTERVAL (default 3, 0..60): seconds between rounds
#   READINESS_TIMEOUT  (default 15, 5..120): per-etcdctl-call seconds
#
# Worst-case budget: ATTEMPTS x (3 calls x CALL_TIMEOUT + INTERVAL)
# plus one CALL_TIMEOUT for the member list — 8 x (45 + 3) + 15 = 399s,
# under half of the 20-minute e2e job timeout (the budget pin in
# e2e/readiness-guard-test.sh enforces this mechanically).
set -euo pipefail

EP="${ENDPOINT:-127.0.0.1:2379}"
CTL="${ETCDCTL:?set ETCDCTL to the etcdctl binary}"
export ETCDCTL_API=3

ATTEMPTS="${READINESS_ATTEMPTS-8}"
INTERVAL="${READINESS_INTERVAL-3}"
CALL_TIMEOUT="${READINESS_TIMEOUT-15}"

if [[ ! $ATTEMPTS =~ ^[0-9]+$ ]] || ((10#$ATTEMPTS < 1 || 10#$ATTEMPTS > 60)); then
  echo "ERROR: READINESS_ATTEMPTS must be 1..60, got $ATTEMPTS" >&2
  exit 1
fi
if [[ ! $INTERVAL =~ ^[0-9]+$ ]] || ((10#$INTERVAL < 0 || 10#$INTERVAL > 60)); then
  echo "ERROR: READINESS_INTERVAL must be 0..60, got $INTERVAL" >&2
  exit 1
fi
if [[ ! $CALL_TIMEOUT =~ ^[0-9]+$ ]] || ((10#$CALL_TIMEOUT < 5 || 10#$CALL_TIMEOUT > 120)); then
  echo "ERROR: READINESS_TIMEOUT must be 5..120, got $CALL_TIMEOUT" >&2
  exit 1
fi
if [[ ! -x $CTL ]]; then
  echo "ERROR: ETCDCTL is not executable: $CTL" >&2
  exit 1
fi

# TLS: same env as e2e/etcdctl.sh (ENDPOINT uses the https:// scheme then).
if [[ -n "${TLS_CA:-}" ]]; then
  TLS_FLAGS=(--cacert="$TLS_CA")
  if [[ -n "${TLS_CERT:-}" ]]; then
    TLS_FLAGS+=(--cert="$TLS_CERT" --key="$TLS_KEY")
  fi
else
  TLS_FLAGS=()
fi

# The member list is the fast fail: a server that is not up at all must
# not burn the warmup budget. It does not prove the database, so a pass
# here never ends the probe on its own.
if ! MEMBERS="$(timeout "$CALL_TIMEOUT" "$CTL" --endpoints="$EP" "${TLS_FLAGS[@]}" member list 2>&1)"; then
  echo "ERROR: readiness member list failed (server not up): $MEMBERS" >&2
  exit 1
fi
if ! grep -q "127.0.0.1:${EP##*:}" <<<"$MEMBERS"; then
  echo "ERROR: readiness member list missing $EP: $MEMBERS" >&2
  exit 1
fi
echo "ok: readiness member list"

# One warmup round: put, read back, delete. The value carries the round
# number so a stale read (rather than our write) cannot pass.
KEY="__readiness__"
warm_round() {
  local round="$1" got
  timeout "$CALL_TIMEOUT" "$CTL" --endpoints="$EP" "${TLS_FLAGS[@]}" \
    put "$KEY" "warmup-$round" >/dev/null 2>&1 || return 1
  got="$(timeout "$CALL_TIMEOUT" "$CTL" --endpoints="$EP" "${TLS_FLAGS[@]}" \
    get "$KEY" --print-value-only 2>/dev/null)" || return 1
  [[ $got == "warmup-$round" ]] || return 1
  timeout "$CALL_TIMEOUT" "$CTL" --endpoints="$EP" "${TLS_FLAGS[@]}" \
    del "$KEY" >/dev/null 2>&1 || return 1
  return 0
}

for ((round = 1; round <= 10#$ATTEMPTS; round++)); do
  if warm_round "$round"; then
    echo "ok: readiness DB warmup put/get/del (round $round/$ATTEMPTS)"
    exit 0
  fi
  echo "readiness: DB warmup attempt $round/$ATTEMPTS failed, retrying in ${INTERVAL}s" >&2
  sleep "$INTERVAL"
done
echo "ERROR: readiness DB warmup failed after $ATTEMPTS attempt(s): database unreachable or too slow" >&2
exit 1
