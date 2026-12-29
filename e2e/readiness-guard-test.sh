#!/usr/bin/env bash
# Guard pins for e2e/readiness.sh (DB-touching readiness with retry).
#
# The bug shape: TCP-open / /health / `member list` never touch the
# database, so the first real write pays for first connection, schema
# init, and pool warmup — past etcdctl's 5s deadline on a slow runner
# or XE (TASK-23: official client e2e on Oracle flaked exactly here).
# The probe must therefore (a) refuse to report success while puts
# fail, (b) absorb transient first-write slowness via bounded retry,
# and (c) fail fast and loudly on malformed knobs.
#
# Needs no server or database: a stub ETCDCTL replays member-list,
# put, get, and del against files. Every probe runs under `timeout`:
# a validation regression must fail the test, never hang the job.
# Pre-fix (member-list-only readiness) the always-fail probe reports
# success; post-fix it reports failure — verified by replaying the old
# member-list-only check against the same stub (the "hole shape" pin).
set -uo pipefail

READINESS="$(dirname "$0")/readiness.sh"
PASS=0
FAIL=0

# Stub ETCDCTL states live per probe in STUB_STATE; STUB_MODE picks the
# database shape: ok | put-fail | member-fail | flaky (STUB_FAIL_PUTS
# first puts fail, then the DB accepts writes — the cold-start shape).
STUBS="$(mktemp -d)"
trap 'rm -rf "$STUBS"' EXIT
cat >"$STUBS/etcdctl" <<'EOF'
#!/usr/bin/env bash
# Minimal etcdctl shape: flags skipped, first bare token is the command.
sub=""; args=()
for a in "$@"; do
  case "$a" in
  -*) continue ;;
  *)
    if [[ -z $sub ]]; then sub="$a"; else args+=("$a"); fi
    ;;
  esac
done
state="${STUB_STATE:?stub needs STUB_STATE}"
case "$sub" in
member)
  if [[ ${STUB_MODE:?} == member-fail ]]; then
    echo "stub: member list refused (server not up)" >&2
    exit 1
  fi
  echo "1e3, started, rine, http://127.0.0.1:2379, http://127.0.0.1:2379, false"
  ;;
put)
  if [[ $STUB_MODE == put-fail ]]; then
    echo "stub: put DeadlineExceeded (cold database)" >&2
    exit 1
  fi
  if [[ $STUB_MODE == flaky ]]; then
    n="$(cat "$state/fails-left")"
    if ((n > 0)); then
      echo $((n - 1)) >"$state/fails-left"
      echo "stub: put DeadlineExceeded (cold database)" >&2
      exit 1
    fi
  fi
  printf '%s' "${args[1]}" >"$state/value"
  ;;
get)
  [[ -f $state/value ]] && cat "$state/value"
  ;;
del)
  rm -f "$state/value"
  ;;
*)
  echo "stub: unknown command [$sub]" >&2
  exit 2
  ;;
esac
EOF
chmod +x "$STUBS/etcdctl"

# ready_state [flaky [n]]: fresh state dir under the stub dir (so the
# EXIT trap cleans it), prints it.
ready_state() {
  local d
  d="$(mktemp -d "$STUBS/state.XXXXXX")"
  echo 0 >"$d/fails-left"
  if [[ ${1:-} == flaky ]]; then
    echo "${2:-1}" >"$d/fails-left"
  fi
  printf '%s' "$d"
}

# probe <desc> <want_rc> <needle> [ENV=val ...]: readiness.sh must exit
# <want_rc> with <needle> on combined output, never via timeout.
probe() {
  local desc="$1" want_rc="$2" needle="$3"
  shift 3
  local out status
  out="$(timeout 30 env ENDPOINT=127.0.0.1:2379 ETCDCTL="$STUBS/etcdctl" "$@" bash "$READINESS" 2>&1)"
  status=$?
  if [[ $status -eq 124 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: readiness must be bounded, never hang"
  elif [[ $status -ne "$want_rc" ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc: expected exit $want_rc, got $status (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc: output should contain [$needle], got [$out] (status $status)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}

STUB_STATE="$(ready_state ok)"; export STUB_STATE
STUB_MODE=ok; export STUB_MODE
# Positive: a live database passes with the warmup named.
probe "live database passes" 0 "ok: readiness DB warmup"

# Cold start: the first two puts time out, the third lands. A single
# immediate put (the pre-fix shape) fails here; the retry absorbs it.
STUB_STATE="$(ready_state flaky 2)"; export STUB_STATE
STUB_MODE=flaky; export STUB_MODE
out="$(timeout 60 env ENDPOINT=127.0.0.1:2379 ETCDCTL="$STUBS/etcdctl" \
  STUB_STATE="$STUB_STATE" STUB_MODE=flaky \
  READINESS_INTERVAL=1 bash "$READINESS" 2>&1)"
status=$?
if [[ $status -eq 124 ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: cold start timed out: retry must absorb it, never hang"
elif [[ $status -ne 0 ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: cold start should succeed after retry, got $status (out: $out)"
elif [[ $out != *"attempt 1/12 failed"* || $out != *"ok: readiness DB warmup"* ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: cold start should show a failed attempt then success, got [$out]"
else
  PASS=$((PASS + 1))
fi

# Dead database: puts always fail. Readiness must NOT report success —
# this is the TASK-23 pin (pre-fix member-list-only logic passes here).
STUB_STATE="$(ready_state put-fail)"; export STUB_STATE
STUB_MODE=put-fail; export STUB_MODE
probe "dead database is not success" 1 "failed after 3 attempt" \
  STUB_STATE="$STUB_STATE" STUB_MODE=put-fail \
  READINESS_ATTEMPTS=3 READINESS_INTERVAL=1

# Hole shape: the old member-list-only check succeeds against the same
# dead-database stub — the evidence that TCP/member-list readiness
# cannot gate the database. (Always passes; it documents the hole the
# pin above closes, and guards this file's own stub assumption.)
hole_out="$(timeout 10 env STUB_STATE="$STUB_STATE" STUB_MODE=put-fail \
  "$STUBS/etcdctl" --endpoints=127.0.0.1:2379 member list 2>/dev/null)"
if grep -q "127.0.0.1:2379" <<<"$hole_out"; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: hole-shape replay: member list should succeed while puts fail"
fi

# Server not up at all: fast loud failure, no warmup budget burned.
STUB_STATE="$(ready_state member-fail)"; export STUB_STATE
STUB_MODE=member-fail; export STUB_MODE
probe "member list failure fails fast" 1 "member list failed" \
  STUB_STATE="$STUB_STATE" STUB_MODE=member-fail \
  READINESS_ATTEMPTS=12 READINESS_INTERVAL=5

# Malformed knobs fail fast and loudly, never hang or silently default.
STUB_STATE="$(ready_state ok)"; export STUB_STATE
STUB_MODE=ok; export STUB_MODE
probe "zero attempts fails fast" 1 "READINESS_ATTEMPTS must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_ATTEMPTS=0
probe "non-numeric attempts fails fast" 1 "READINESS_ATTEMPTS must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_ATTEMPTS=lots
probe "over-ceiling attempts fails fast" 1 "READINESS_ATTEMPTS must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_ATTEMPTS=61
probe "bad interval fails fast" 1 "READINESS_INTERVAL must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_INTERVAL=61
probe "under-floor call timeout fails fast" 1 "READINESS_TIMEOUT must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_TIMEOUT=1
probe "missing etcdctl binary fails fast" 1 "not executable" \
  ETCDCTL=/nonexistent/etcdctl

echo "readiness-guard tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
