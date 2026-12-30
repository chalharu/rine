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
elif [[ $out != *"attempt 1/8 failed"* || $out != *"ok: readiness DB warmup"* ]]; then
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
# Set-but-empty is malformed, never the default: an explicit empty must
# not silently become 8 attempts / 3s sleeps / a 15s deadline.
probe "empty attempts fails fast" 1 "READINESS_ATTEMPTS must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_ATTEMPTS=""
probe "empty interval fails fast" 1 "READINESS_INTERVAL must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_INTERVAL=""
probe "empty call timeout fails fast" 1 "READINESS_TIMEOUT must be" \
  STUB_STATE="$STUB_STATE" STUB_MODE=ok READINESS_TIMEOUT=""
probe "missing etcdctl binary fails fast" 1 "not executable" \
  ETCDCTL=/nonexistent/etcdctl

# --- Warmup budget pins: worst case must fit the job timeout ---
# Worst case = every call burns its full `timeout` and every sleep is
# taken (a hanging server, not a fast refusal). The 50% rule leaves
# room for setup (build, XE wait, downloads) and for the loud failure
# itself to be observed before the job timeout kills the run. Every
# input is read from the scripts and ci.yml themselves, never
# hand-copied, so the pins track future edits. Pre-fix defaults
# (12x(90+5)+30 = 1170s vs 1200s; k8s 12x(240+5) = 2940s vs 1800s)
# fail the 50% rule; post-fix budgets (399s, 625s) pass it.
# budget_ok <worst_secs> <job_secs>: worst must be at most half the job.
budget_ok() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local worst="$1" job="$2"
  ((worst * 2 <= job))
}
export -f budget_ok
K8S_SH="$(dirname "$0")/../scripts/k8s-apiserver-e2e.sh"
CI_YML="$(dirname "$0")/../.github/workflows/ci.yml"
# num_or_fail <label> <value>: a broken extraction fails the suite
# loudly instead of computing on garbage.
num_or_fail() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local label="$1" value="$2"
  if [[ $value =~ ^[0-9]+$ ]]; then
    printf '%s' "$value"
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: budget extraction broken for $label (got [$value])" >&2
    printf '0'
  fi
  return 0
}
# job_minutes <job-key>: timeout-minutes straight from ci.yml.
job_minutes() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local want="$1"
  timeout 30 python3 - "$CI_YML" "$want" <<'EOF'
import sys


def main():
    path, want = sys.argv[1], sys.argv[2]
    job, in_jobs = None, False
    with open(path) as f:
        for raw in f:
            line = raw.rstrip("\n")
            indent = len(line) - len(line.lstrip(" "))
            s = line.strip()
            if indent == 0 and s == "jobs:":
                in_jobs = True
                continue
            if not in_jobs:
                continue
            if indent == 2 and s.endswith(":"):
                job = s[:-1]
            if job == want and s.startswith("timeout-minutes:"):
                print(s.split(":")[1].strip())
                return
    print("MISSING")


main()
EOF
}
# default_of <NAME> <file>: the -form default for a VAR, e.g.
# default_of READINESS_ATTEMPTS e2e/readiness.sh -> 8. The caller's
# name expands (double quotes); the file's own $VARS never appear in
# our patterns, so no single-quoted expansions exist to misread.
default_of() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local name="$1" file="$2"
  grep -o "$name-[0-9]*" "$file" | grep -o '[0-9]*$'
}
# round_calls <file> <TNAME>: `timeout "$T" calls per warm_round.
round_calls() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local file="$1" tname="$2"
  sed -n '/^warm_round/,/^}/p' "$file" | grep -cF "timeout \"\$$tname\""
}
R_ATTEMPTS="$(num_or_fail "READINESS_ATTEMPTS default" "$(default_of READINESS_ATTEMPTS "$READINESS")")"
R_INTERVAL="$(num_or_fail "READINESS_INTERVAL default" "$(default_of READINESS_INTERVAL "$READINESS")")"
R_TIMEOUT="$(num_or_fail "READINESS_TIMEOUT default" "$(default_of READINESS_TIMEOUT "$READINESS")")"
R_ROUND_CALLS="$(num_or_fail "readiness calls/round" "$(round_calls "$READINESS" CALL_TIMEOUT)")"
R_ONCE_CALLS="$(num_or_fail "readiness member-list calls" "$(grep -c 'member list 2>&1' "$READINESS")")"
R_WORST=$((R_ATTEMPTS * (R_ROUND_CALLS * R_TIMEOUT + R_INTERVAL) + R_ONCE_CALLS * R_TIMEOUT))
K_ATTEMPTS="$(num_or_fail "WARMUP_ATTEMPTS default" "$(default_of WARMUP_ATTEMPTS "$K8S_SH")")"
K_INTERVAL="$(num_or_fail "WARMUP_INTERVAL default" "$(default_of WARMUP_INTERVAL "$K8S_SH")")"
K_TIMEOUT="$(num_or_fail "WARMUP_CALL_TIMEOUT default" "$(default_of WARMUP_CALL_TIMEOUT "$K8S_SH")")"
K_ROUND_CALLS="$(num_or_fail "k8s calls/round" "$(round_calls "$K8S_SH" WARMUP_CALL_TIMEOUT)")"
K_WORST=$((K_ATTEMPTS * (K_ROUND_CALLS * K_TIMEOUT + K_INTERVAL)))
E2E_ORACLE_SECS=$(( $(num_or_fail "etcdctl-e2e timeout" "$(job_minutes etcdctl-e2e)") * 60 ))
E2E_SQLITE_SECS=$(( $(num_or_fail "sqlite-e2e timeout" "$(job_minutes sqlite-e2e)") * 60 ))
K8S_SQLITE_SECS=$(( $(num_or_fail "k8s-apiserver-sqlite timeout" "$(job_minutes k8s-apiserver-sqlite)") * 60 ))
K8S_ORACLE_SECS=$(( $(num_or_fail "k8s-apiserver-oracle timeout" "$(job_minutes k8s-apiserver-oracle)") * 60 ))
echo "budget: readiness worst ${R_WORST}s vs e2e jobs ${E2E_ORACLE_SECS}s/${E2E_SQLITE_SECS}s; k8s worst ${K_WORST}s vs k8s jobs ${K8S_SQLITE_SECS}s/${K8S_ORACLE_SECS}s"
# budget_pin <desc> <worst> <job>: the pin itself (positive direction).
budget_pin() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local desc="$1" worst="$2" job="$3"
  if budget_ok "$worst" "$job"; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc worst case ${worst}s exceeds half the job budget ${job}s"
  fi
  return 0
}
budget_pin "readiness.sh vs etcdctl-e2e (Oracle)" "$R_WORST" "$E2E_ORACLE_SECS"
budget_pin "readiness.sh vs sqlite-e2e" "$R_WORST" "$E2E_SQLITE_SECS"
budget_pin "k8s warmup vs k8s-apiserver-sqlite" "$K_WORST" "$K8S_SQLITE_SECS"
budget_pin "k8s warmup vs k8s-apiserver-oracle" "$K_WORST" "$K8S_ORACLE_SECS"
# Negative (timeout-pinned; pure arithmetic, bounded by construction):
# an over-budget config must fail the check.
if timeout 60 bash -c 'budget_ok 99999 1200'; then
  FAIL=$((FAIL + 1))
  echo "FAIL: over-budget config (99999s vs 1200s job) must fail the budget check"
else
  PASS=$((PASS + 1))
fi

# --- k8s warmup knob validation: fails fast before downloads ---
# The validation block sits at the top of the script (before any
# download or server), so these probes need no network and prove the
# typo path burns seconds, never setup minutes.
k8s_knob_fail() {
  local desc="$1" needle="$2"
  shift 2
  local out status
  out="$(timeout 30 env "$@" bash "$K8S_SH" 2>&1)"
  status=$?
  if [[ $status -eq 0 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc should exit nonzero, exited 0 (out: $out)"
  elif [[ $status -eq 124 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: knob validation must fail fast, never hang"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc output should contain [$needle], got [$out] (status $status)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
k8s_knob_fail "bad WARMUP_ATTEMPTS fails fast" "WARMUP_ATTEMPTS must be" WARMUP_ATTEMPTS=bogus
k8s_knob_fail "empty WARMUP_ATTEMPTS fails fast" "WARMUP_ATTEMPTS must be" WARMUP_ATTEMPTS=""
k8s_knob_fail "bad WARMUP_CALL_TIMEOUT fails fast" "WARMUP_CALL_TIMEOUT must be" WARMUP_CALL_TIMEOUT=1

echo "readiness-guard tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
