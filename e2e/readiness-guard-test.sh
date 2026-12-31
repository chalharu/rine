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
# default_of <NAME> <file>: the -form default for a VAR, e.g.
# default_of READINESS_ATTEMPTS e2e/readiness.sh -> 8. Pure: prints the
# digits on stdout (nothing on failure); the exit status tells the
# caller. The caller's name expands (double quotes); the file's own
# $VARS never appear in our patterns.
default_of() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local name="$1" file="$2"
  grep -o "$name-[0-9]*" "$file" | grep -o '[0-9]*$'
}
export -f default_of
# round_calls <file> <TNAME>: `timeout "$T" calls per warm_round.
# Pure: prints the count on stdout (grep -c prints 0 with status 1 when
# nothing matches). A zero count does NOT fail here on its own — "0"
# passes the digit check in compute_budgets — so compute_budgets
# rejects a zero count loudly there: a warmup with zero timed calls
# (renamed function, dropped probe) means the budget model is broken
# and must never silently under-compute the worst case.
round_calls() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local file="$1" tname="$2"
  sed -n '/^warm_round/,/^}/p' "$file" | grep -cF "timeout \"\$$tname\""
}
export -f round_calls
# job_minutes <ci_yml> <job-key>: timeout-minutes straight from ci.yml.
# Pure: prints minutes on stdout; prints MISSING to stderr and returns
# 1 when the job or the key is absent.
job_minutes() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local ci="$1" want="$2"
  timeout 30 python3 - "$ci" "$want" <<'EOF'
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
    print("MISSING", file=sys.stderr)
    sys.exit(1)


main()
EOF
}
export -f job_minutes
# compute_budgets <readiness_sh> <k8s_sh> <ci_yml>: print
#   R_WORST K_WORST E2E_ORACLE_SECS E2E_SQLITE_SECS K8S_SQLITE_SECS K8S_ORACLE_SECS
# (space-separated, machine format) on stdout and return 0; on ANY
# extraction failure print the loud reason to stderr and return 1.
# Pure by design: every FAIL verdict is owned by the caller in the
# parent shell — a FAIL recorded inside $(...) would die in the
# subshell and the pin would silently pass (the bug this replaces).
compute_budgets() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local readiness="$1" k8s="$2" ci="$3"
  local r_a r_i r_t r_c r_o k_a k_i k_t k_c e_o e_s k_s k_o v
  r_a="$(default_of READINESS_ATTEMPTS "$readiness")"
  r_i="$(default_of READINESS_INTERVAL "$readiness")"
  r_t="$(default_of READINESS_TIMEOUT "$readiness")"
  r_c="$(round_calls "$readiness" CALL_TIMEOUT)"
  r_o="$(grep -c 'member list 2>&1' "$readiness")"
  k_a="$(default_of WARMUP_ATTEMPTS "$k8s")"
  k_i="$(default_of WARMUP_INTERVAL "$k8s")"
  k_t="$(default_of WARMUP_CALL_TIMEOUT "$k8s")"
  k_c="$(round_calls "$k8s" WARMUP_CALL_TIMEOUT)"
  e_o="$(job_minutes "$ci" etcdctl-e2e)"
  e_s="$(job_minutes "$ci" sqlite-e2e)"
  k_s="$(job_minutes "$ci" k8s-apiserver-sqlite)"
  k_o="$(job_minutes "$ci" k8s-apiserver-oracle)"
  for pair in "READINESS_ATTEMPTS:$r_a" "READINESS_INTERVAL:$r_i" \
    "READINESS_TIMEOUT:$r_t" "readiness calls/round:$r_c" \
    "readiness member-list calls:$r_o" "WARMUP_ATTEMPTS:$k_a" \
    "WARMUP_INTERVAL:$k_i" "WARMUP_CALL_TIMEOUT:$k_t" \
    "k8s calls/round:$k_c" "etcdctl-e2e timeout:$e_o" \
    "sqlite-e2e timeout:$e_s" "k8s-apiserver-sqlite timeout:$k_s" \
    "k8s-apiserver-oracle timeout:$k_o"; do
    v="${pair#*:}"
    if [[ ! $v =~ ^[0-9]+$ ]]; then
      echo "FAIL: budget extraction broken for ${pair%%:*} (got [$v])" >&2
      return 1
    fi
  done
  # A zero call count passes the digit check above but means the
  # extraction found nothing (renamed warm_round, dropped member-list
  # probe): the worst case would under-compute toward 0 and every
  # budget pin would pass vacuously. Reject zero loudly here.
  for pair in "readiness calls/round:$r_c" \
    "readiness member-list calls:$r_o" "k8s calls/round:$k_c"; do
    v="${pair#*:}"
    if ((10#$v < 1)); then
      echo "FAIL: budget extraction found zero ${pair%%:*} (pattern missing?)" >&2
      return 1
    fi
  done
  # A zero attempts/timeout/job-timeout likewise passes the digit
  # check but under-computes toward 0 (attempts 0 reads worst ~one
  # member-list call, and the pins pass while the real warmup fails
  # its own validation loudly). The intervals are exempt: 0s between
  # rounds is a valid no-sleep warmup.
  for pair in "READINESS_ATTEMPTS:$r_a" "READINESS_TIMEOUT:$r_t" \
    "WARMUP_ATTEMPTS:$k_a" "WARMUP_CALL_TIMEOUT:$k_t" \
    "etcdctl-e2e timeout:$e_o" "sqlite-e2e timeout:$e_s" \
    "k8s-apiserver-sqlite timeout:$k_s" "k8s-apiserver-oracle timeout:$k_o"; do
    v="${pair#*:}"
    if ((10#$v < 1)); then
      echo "FAIL: budget extraction found zero ${pair%%:*} (refusing to under-compute toward 0)" >&2
      return 1
    fi
  done
  printf '%s %s %s %s %s %s\n' \
    "$((r_a * (r_c * r_t + r_i) + r_o * r_t))" \
    "$((k_a * (k_c * k_t + k_i)))" \
    "$((e_o * 60))" "$((e_s * 60))" "$((k_s * 60))" "$((k_o * 60))"
  return 0
}
export -f compute_budgets
if budget_line="$(compute_budgets "$READINESS" "$K8S_SH" "$CI_YML")"; then
  read -r R_WORST K_WORST E2E_ORACLE_SECS E2E_SQLITE_SECS K8S_SQLITE_SECS K8S_ORACLE_SECS <<<"$budget_line"
else
  FAIL=$((FAIL + 1))
  echo "FAIL: warmup budget extraction failed; refusing to compute on garbage"
  R_WORST=0 K_WORST=0
  E2E_ORACLE_SECS=1 E2E_SQLITE_SECS=1 K8S_SQLITE_SECS=1 K8S_ORACLE_SECS=1
fi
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
export -f budget_pin
budget_pin "readiness.sh vs etcdctl-e2e (Oracle)" "$R_WORST" "$E2E_ORACLE_SECS"
budget_pin "readiness.sh vs sqlite-e2e" "$R_WORST" "$E2E_SQLITE_SECS"
budget_pin "k8s warmup vs k8s-apiserver-sqlite" "$K_WORST" "$K8S_SQLITE_SECS"
budget_pin "k8s warmup vs k8s-apiserver-oracle" "$K_WORST" "$K8S_ORACLE_SECS"
# Negative fixture pins (timeout-pinned; strict status 1): each fixture
# drives the REAL extraction+pin chain and must fail with exactly
# status 1 — anything else fails the expectation: a hang (124), or a
# pre-fix child whose extraction is missing (exit 0: `|| true` absorbs
# the command-not-found and the empty result takes the exit-0 path).
# The child prints its evidence; the parent checks status and
# needle. Broken format (hardcoded value, no -form default) fails in
# extraction; raised defaults (100 attempts) fail in the budget rule.
neg_budget_fixture() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local desc="$1" needle="$2" fr="$3" fk="$4" fci="$5"
  local out st script
  # The child script goes through a quoted-heredoc file (the same
  # pattern as the stub ETCDCTL above), so its $VARS stay literal here
  # and read from the fixture paths it is given.
  script="$(mktemp "$STUBS/negbudget.XXXXXX")"
  cat >"$script" <<'EOF'
FAIL=0; PASS=0
line="$(compute_budgets "$@")" || exit 1
read -r r k eo es ks ko <<<"$line"
budget_pin "readiness.sh vs etcdctl-e2e (Oracle)" "$r" "$eo"
budget_pin "readiness.sh vs sqlite-e2e" "$r" "$es"
budget_pin "k8s warmup vs k8s-apiserver-sqlite" "$k" "$ks"
budget_pin "k8s warmup vs k8s-apiserver-oracle" "$k" "$ko"
((FAIL == 0))
EOF
  out="$(timeout 60 bash "$script" "$fr" "$fk" "$fci" 2>&1)"
  st=$?
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: budget fixtures must fail fast, never hang"
  elif ((st != 1)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc must fail with exactly status 1, got $st (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc output should contain [$needle], got [$out] (status $st)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
FIXD="$(mktemp -d "$STUBS/fixture.XXXXXX")"
sed 's/READINESS_ATTEMPTS-8}/READINESS_ATTEMPTS}/' "$READINESS" >"$FIXD/readiness-broken.sh"
sed 's/WARMUP_ATTEMPTS-5}/WARMUP_ATTEMPTS-100}/' "$K8S_SH" >"$FIXD/k8s-raised.sh"
neg_budget_fixture "broken default format fails extraction" "extraction broken" \
  "$FIXD/readiness-broken.sh" "$K8S_SH" "$CI_YML"
neg_budget_fixture "raised defaults fail the budget rule" "exceeds half the job budget" \
  "$READINESS" "$FIXD/k8s-raised.sh" "$CI_YML"
# Zero-count fixtures (TASK-24.1): a renamed warm_round or a dropped
# member-list probe extracts as 0, which passes the digit check but
# must fail loudly instead of under-computing the worst case toward 0
# (the pre-fix shape sailed through and every budget pin passed
# vacuously). Each fixture renames/deletes only the extracted pattern;
# the script stays self-consistent, so only the extraction breaks.
# NOTE: the replacement name must not start with `warm_round` — the
# extractor matches the `/^warm_round/` prefix, so a `warm_round_*`
# rename would still extract and the fixture would prove nothing.
sed 's/warm_round/lukewarm_round/g' "$READINESS" >"$FIXD/readiness-renamed.sh"
sed '/member list 2>&1/d' "$READINESS" >"$FIXD/readiness-nomember.sh"
sed 's/warm_round/lukewarm_round/g' "$K8S_SH" >"$FIXD/k8s-renamed.sh"
neg_budget_fixture "renamed warm_round fails extraction" "found zero readiness calls/round" \
  "$FIXD/readiness-renamed.sh" "$K8S_SH" "$CI_YML"
neg_budget_fixture "dropped member list fails extraction" "found zero readiness member-list calls" \
  "$FIXD/readiness-nomember.sh" "$K8S_SH" "$CI_YML"
neg_budget_fixture "renamed k8s warm_round fails extraction" "found zero k8s calls/round" \
  "$READINESS" "$FIXD/k8s-renamed.sh" "$CI_YML"
# Zero-value fixture (TASK-25.4): attempts 0 passes the digit check but
# under-computes the worst case toward ~one member-list call, and every
# budget pin passes vacuously while the real warmup fails its own
# validation loudly. The pre-fix shape (digit check only) sails
# through here.
sed 's/READINESS_ATTEMPTS-8}/READINESS_ATTEMPTS-0}/' "$READINESS" >"$FIXD/readiness-zero.sh"
neg_budget_fixture "zero attempts fail extraction" "found zero READINESS_ATTEMPTS" \
  "$FIXD/readiness-zero.sh" "$K8S_SH" "$CI_YML"

# --- ci.yml knob-override pin (TASK-24.2, hardened TASK-25.3): the
# budget pins above read only the scripts' -form defaults. A ci.yml
# `env:` override (e.g. READINESS_ATTEMPTS: "100") would raise the real
# worst case past the pinned budgets without touching any script, so
# every pin would pass while the job itself blows its timeout. ci.yml
# currently sets none of these knobs (the clean pin below proves it);
# any future override must fail loudly here, forcing the budgets to be
# re-pinned.
# Pure: prints offending `line:content` hits on stdout, nothing when
# clean (grep status 1 on no match is the clean signal, not an error).
# The match is deliberately unanchored: the pre-fix shape anchored the
# knob to the line start with a trailing colon
# (`^[space]*(KNOB)[space]*:`), so a flow mapping
# (`env: {READINESS_ATTEMPTS: "100"}`), a `run:`-block export
# (`export READINESS_ATTEMPTS=100`), or an inline assignment
# (`READINESS_ATTEMPTS=100 bash ...`) sailed through while the real
# worst case blew past the pinned budgets. Block mappings (`KNOB:`),
# flow mappings (quoted or not), shell assignments (`KNOB=...`,
# `export KNOB=...`, bare `export KNOB`), and `$GITHUB_ENV` heredoc
# appends (`KNOB<<EOF`, which carry no `=` or `:`) all match anywhere
# on the line now.
ci_knob_overrides() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local ci="$1" st
  grep -nE "(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[[:space:]]*[\"']?[[:space:]]*([:=<]|[+*/%-]=)|export[[:space:]]+(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$)|\(\([[:space:]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[[:space:]]*(\+\+|--)|(^|[;&|(){}:])[[:space:]]*let[[:space:]]+(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[[:space:]]*(\+\+|--)|mapfile([^A-Za-z0-9_]|$)[^;&|#\n]*[[:space:]](READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$)" "$ci"
  st=$?
  ((st == 1)) && return 0
  return "$st"
}
export -f ci_knob_overrides
# ci_flow_env_forms <ci_yml>: `env:` flow mappings (`env: {...}`,
# quoted or not) pack overrides onto one line where line-anchored
# readers cannot attribute them to a job. The knob scan above already
# matches knob literals inside flow mappings, but the form itself stays
# rejected loudly: a mapping that could smuggle a knob past a stricter
# future reader must expand to block form instead of sailing through
# silently. Pure: prints offending lines, nothing when clean.
ci_flow_env_forms() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local ci="$1" st
  grep -nE '^[[:space:]]*["'"'"']?env["'"'"']?[[:space:]]*:[[:space:]]*\{' "$ci"
  st=$?
  ((st == 1)) && return 0
  return "$st"
}
export -f ci_flow_env_forms
override_hits="$(timeout 30 bash -c "ci_knob_overrides \"\$1\"" _ "$CI_YML" 2>&1)"; override_st=$?
if ((override_st != 0)); then
  FAIL=$((FAIL + 1))
  echo "FAIL: knob scan crashed on ci.yml (status $override_st, out: $override_hits)"
elif [[ -z $override_hits ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: ci.yml sets warmup knobs the budget pins cannot see (override bypass): [$override_hits]"
fi
flow_hits="$(timeout 30 bash -c "ci_flow_env_forms \"\$1\"" _ "$CI_YML" 2>&1)"; flow_st=$?
if ((flow_st != 0)); then
  FAIL=$((FAIL + 1))
  echo "FAIL: flow scan crashed on ci.yml (status $flow_st, out: $flow_hits)"
elif [[ -z $flow_hits ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: ci.yml uses flow-mapping env, which line-anchored scans cannot attribute: [$flow_hits]"
fi
# Negative fixtures (strict status 1, timeout-pinned): each drives the
# REAL scan chain (knob + flow-form reject) and must fail with exactly
# status 1 — anything else fails the expectation: a hang (124), a scan
# crash (exit 2, propagated, never masked), or a pre-fix child whose
# scan is missing (exit 127: the command is not found and the status-1
# expectation goes red).
# The child prints its evidence; the parent checks status and
# needle. Pre-fix (line-start-anchored knob scan, no flow-form reject)
# the flow/export/inline probes have nothing to fail on: the child
# exits 0 and the status-1 expectation goes red.
neg_ci_fixture() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local desc="$1" needle="$2" fci="$3"
  local out st script
  script="$(mktemp "$STUBS/negci.XXXXXX")"
  cat >"$script" <<'EOF'
hits="$(ci_knob_overrides "$1")"; st=$?
flow="$(ci_flow_env_forms "$1")"; fs=$?
if ((st != 0 || fs != 0)); then echo "FAIL: knob/flow scan crashed (knob=$st flow=$fs): [$hits$flow]" >&2; exit 2; fi
if [[ -z $hits && -z $flow ]]; then exit 0; fi
[[ -n $hits ]] && echo "FAIL: ci.yml sets warmup knobs the budget pins cannot see: [$hits]" >&2
[[ -n $flow ]] && echo "FAIL: ci.yml uses flow-mapping env the scans cannot attribute: [$flow]" >&2
exit 1
EOF
  out="$(timeout 30 bash "$script" "$fci" 2>&1)"
  st=$?
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: the scan must fail fast, never hang"
  elif ((st != 1)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc must fail with exactly status 1, got $st (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc output should contain [$needle], got [$out] (status $st)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
# Shared knob for the override fixtures below (Sonar S1192: one
# literal, not one per fixture/needle).
OVERRIDE_KNOB="READINESS_ATTEMPTS"
WARMUP_KNOB="WARMUP_ATTEMPTS"
OVERRIDE_CI="$(mktemp "$STUBS/ci-override.XXXXXX")"
sed '0,/^env:/s//env:\n  READINESS_ATTEMPTS: "100"/' "$CI_YML" >"$OVERRIDE_CI"
neg_ci_fixture "block-mapping override is detected" "$OVERRIDE_KNOB" "$OVERRIDE_CI"
FLOW_CI="$(mktemp "$STUBS/ci-flow.XXXXXX")"
cp "$CI_YML" "$FLOW_CI"
printf '\n  env: {READINESS_ATTEMPTS: "100"}\n' >>"$FLOW_CI"
neg_ci_fixture "flow-mapping override is detected" "$OVERRIDE_KNOB" "$FLOW_CI"
EXPORT_CI="$(mktemp "$STUBS/ci-export.XXXXXX")"
cp "$CI_YML" "$EXPORT_CI"
printf '          export READINESS_ATTEMPTS=100\n' >>"$EXPORT_CI"
neg_ci_fixture "run-block export override is detected" "$OVERRIDE_KNOB" "$EXPORT_CI"
INLINE_CI="$(mktemp "$STUBS/ci-inline.XXXXXX")"
cp "$CI_YML" "$INLINE_CI"
printf '          run: READINESS_ATTEMPTS=100 bash e2e/readiness.sh\n' >>"$INLINE_CI"
neg_ci_fixture "inline assignment override is detected" "$OVERRIDE_KNOB" "$INLINE_CI"
# A `$GITHUB_ENV` heredoc append (`KNOB<<EOF`) carries no `=` or `:`,
# so the `[:=]`-only shape sails through while the job inherits the
# override for every later step. The pre-fix shape exits 0 here.
HEREDOC_CI="$(mktemp "$STUBS/ci-heredoc.XXXXXX")"
cp "$CI_YML" "$HEREDOC_CI"
printf "          echo \"%s<<EOF\" >> \"\$GITHUB_ENV\"\n" "$OVERRIDE_KNOB" >>"$HEREDOC_CI"
neg_ci_fixture "GITHUB_ENV heredoc override is detected" "$OVERRIDE_KNOB" "$HEREDOC_CI"
# A quoted `"env": {...}` flow mapping sails past the unquoted form
# reject while packing the same unattributable override. The pre-fix
# shape exits 0 here.
QFLOW_CI="$(mktemp "$STUBS/ci-qflow.XXXXXX")"
cp "$CI_YML" "$QFLOW_CI"
printf '\n  "env": {NOT_A_KNOB: "1"}\n' >>"$QFLOW_CI"
neg_ci_fixture "quoted flow-mapping env is rejected" "flow-mapping" "$QFLOW_CI"
# A flow-mapping env with no warmup knob still fails loudly on the
# form itself: the shape is unscannable-by-construction, never silently
# clean. Pre-fix (no form reject) the child exits 0 and goes red here.
BAREFLOW_CI="$(mktemp "$STUBS/ci-bareflow.XXXXXX")"
cp "$CI_YML" "$BAREFLOW_CI"
printf '\n  env: {NOT_A_KNOB: "1"}\n' >>"$BAREFLOW_CI"
neg_ci_fixture "bare flow-mapping env is rejected" "flow-mapping" "$BAREFLOW_CI"
# Unscannable-carrier reject (TASK-25 follow-up): the knob scan is a
# textual scan, so a knob assembled at runtime (variable expansion or
# concatenation, e.g. `export ${K}_ATTEMPTS=100`, `source ./env.sh`,
# `declare -n`) or smuggled through a YAML alias (`<<: *common`,
# `env: *preset`) carries no knob literal and can never match. These
# carriers are enumerable, so the forms themselves are rejected loudly
# instead of sailing through silently. Anchors as such stay allowed:
# ci.yml legitimately uses `&checkout` / `*checkout` as sequence
# items — only the alias-smuggling shapes (merge keys, aliases as
# mapping values, including `_`- or digit-leading anchor names) and
# the shell carriers (`eval`, `${!` indirection, `source`/dot-source
# in any statement position — line start, `;{}&|()` separators,
# `then`/`do`/`else`/`if`/`elif`/`while`/`until`, `!`/`command`/
# `builtin`/`time`/`coproc` prefixes, `$(...)` substitution, backquote
# spans, `trap` actions), env prefixes (`FOO=1 source ...`, including
# stacked `FOO=1 BAR=2` and quoted values `FOO="a b"`, but NOT
# `FOO=1 echo source` where the carrier word is the command's argument),
# redirect prefixes (`2>/dev/null source ...`, `> f source`, stacked
# `2> f 3> g`, env-combined `FOO=1 2>f`, mid-command `echo a > f source`),
# `read` with an assignment target (a quote-aware walk skips option
# clusters and their arguments, so a bare `read` or an option-only
# `read -r` / `read -p "prompt"` sets only REPLY and stays clean),
# `printf -v` (including env/redirect-prefixed),
# `declare`/`typeset`/`local` namerefs (`-n`) and exports (`-x`, with
# optional `--`), `readonly` assignments, `export $NAME` and quoted
# `export "K=V"` / `export 'K=V'` (with optional `--`)) are rejected.
# Quote/backslash/`$IFS`/ANSI-C obfuscation (`e""val`, `s\ource`, `'.'`,
# `"printf"`, `sou''rce`, `source$IFS`, `$'source'`, `$"eval"`,
# `$'\x73ource'`) and continuation-split words (`sou\` + `rce`) are
# caught by normalization: ANSI-C `$'...'`/`$"..."` spans are decoded
# first, lines are joined comment-aware AND parity-aware (a `\` inside
# a `#` comment does not continue; an even trailing-backslash count is
# an escaped backslash, not a continuation), quotes/single-backslashes
# are stripped and `$IFS` (including `${IFS:...}` subscripts) becomes
# a space, then plain words match — the tolerant raw spellings stay as
# defense in depth. Quoted separators are masked before matching (a
# quote-aware pass turns `;`/`&`/`|`/`(`/`)`/`=` inside single quotes
# and inside double quotes — except `$(...)`/backquote execution
# contexts, which really run — into spaces), so quoted data
# (`echo '; source'`, `echo 'eval'`, `echo '${!x}'`) never sits in
# command position and stays clean; the tolerant raw grep reads masked
# input. Bare-word `eval` and `${!` live in the normalized python
# match (command-position `eval`, squote-aware `${!`), not in the raw
# grep, so quoted data never trips a word-boundary alternative. `trap`
# actions are walked quote-aware on the ANSI-C/`$IFS`-resolved line:
# env/redirection/`command` prefixes are skipped, then the first word
# must be a carrier (`eval`, `source`/dot, target-carrying `read`,
# `printf -v`) in any command of the action, or a `$(...)` span must
# carry one; list modes (`-l`/`-p`) and carrier-free actions
# (`trap "echo hi"`) stay clean.
# Backquote spans are collected quote-aware (single-quoted backquotes
# are data and stay clean). `command -v`/`-V` (describe-only, never executes)
# stays clean, as does a literal-name assignment (`export FOO='bar'`,
# `let FOO=1+2`, `FOO=source`): those carry the knob literal, so the
# KNOB scan owns them (pinned by the split pins below, which also prove
# the knob scan fires). Full-line `#`
# comments are dropped, so prose mentioning these words (e.g.
# `above). The`) never counts — only code positions do. Pure: prints
# `line:content` hits, nothing when clean.
ci_unscannable_forms() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local ci="$1"
  local masked st
  masked="$(mktemp)" || return 2
  python3 -c '
import sys
SEPS = set(";|&()")
QSEPS = set(";|&()=")
def mask_line(s):
    out = []
    stack = ["code"]
    i = 0
    n = len(s)
    DQ = chr(34)
    SQ = chr(39)
    BQ = chr(96)
    BS = chr(92)
    while i < n:
        c = s[i]
        mode = stack[-1]
        if mode == "sq":
            if c == SQ:
                out.append(c)
                stack.pop()
            elif c in QSEPS:
                out.append(" ")
            else:
                out.append(c)
            i += 1
        elif mode == "bq":
            if c == BS and i + 1 < n:
                out.append(c)
                out.append(s[i + 1])
                i += 2
            elif c == BQ:
                out.append(c)
                stack.pop()
                i += 1
            else:
                out.append(c)
                i += 1
        elif mode == "dq":
            if c == BS and i + 1 < n:
                out.append(c)
                out.append(s[i + 1])
                i += 2
            elif c == DQ:
                out.append(c)
                stack.pop()
                i += 1
            elif c == BQ:
                out.append(c)
                stack.append("bq")
                i += 1
            elif c == "$" and i + 1 < n and s[i + 1] == "(":
                out.append(c)
                out.append("(")
                stack.append("code")
                i += 2
            elif c in QSEPS:
                out.append(" ")
                i += 1
            else:
                out.append(c)
                i += 1
        else:
            if c == BS and i + 1 < n:
                out.append(c)
                out.append(s[i + 1])
                i += 2
            elif c == SQ:
                out.append(c)
                stack.append("sq")
                i += 1
            elif c == DQ:
                out.append(c)
                stack.append("dq")
                i += 1
            elif c == BQ:
                out.append(c)
                stack.append("bq")
                i += 1
            elif c == "$" and i + 1 < n and s[i + 1] == "(":
                out.append(c)
                out.append("(")
                stack.append("code")
                i += 2
            elif c == ")" and len(stack) > 1:
                out.append(c)
                stack.pop()
                i += 1
            else:
                out.append(c)
                i += 1
    return "".join(out)
for line in sys.stdin:
    sys.stdout.write(mask_line(line.rstrip("\n")) + "\n")
' <"$ci" >"$masked" || { rm -f "$masked"; return 2; }
  { grep -nE '<<:|:[[:space:]]*\*[-_A-Za-z0-9]+|(^|[;&|:(}){]|then[[:space:]]+|do[[:space:]]+|else[[:space:]]+|if[[:space:]]+|elif[[:space:]]+|while[[:space:]]+|until[[:space:]]+|![[:space:]]+|command[[:space:]]+|builtin[[:space:]]+|time[[:space:]]+|coproc[[:space:]]+)[[:space:]]*["]?\?e["]*v["]*a["]*l["]?([[:space:]]|$|[$])|(^|[;&|:(}){]|then[[:space:]]+|do[[:space:]]+|else[[:space:]]+|if[[:space:]]+|elif[[:space:]]+|while[[:space:]]+|until[[:space:]]+|![[:space:]]+|command[[:space:]]+|builtin[[:space:]]+|time[[:space:]]+|coproc[[:space:]]+)[[:space:]]*["]?\\?s["]*o["]*u["]*r["]*c["]*e["]?([[:space:]]|$|[$])|(^|[;&|:(}){]|then[[:space:]]+|do[[:space:]]+|else[[:space:]]+|if[[:space:]]+|elif[[:space:]]+|while[[:space:]]+|until[[:space:]]+|![[:space:]]+|command[[:space:]]+|builtin[[:space:]]+|time[[:space:]]+|coproc[[:space:]]+)[[:space:]]*["]?[.]["]?[[:space:]]+\S|(^|[^A-Za-z0-9_=-])(declare|typeset|local)([[:space:]]+\-\-)?[[:space:]]+[^;&|]*-[A-Za-z]*[nx]|(^|[^A-Za-z0-9_=-])(declare|typeset|local|readonly)([[:space:]]+\-\-)?[[:space:]]+[^;&|]*=|(^|[;&|:(}){]|then[[:space:]]+|do[[:space:]]+|else[[:space:]]+|if[[:space:]]+|elif[[:space:]]+|while[[:space:]]+|until[[:space:]]+|![[:space:]]+|command[[:space:]]+|builtin[[:space:]]+|time[[:space:]]+|coproc[[:space:]]+)[[:space:]]*printf[[:space:]]+-[A-Za-z]*v|export([[:space:]]+\-\-)?[[:space:]]+([$"]|[^;&|]*[$])' "$masked" || (( $? == 1 )) || exit 2
    grep -nE "(^|[;&|:(}){]|then[[:space:]]+|do[[:space:]]+|else[[:space:]]+|if[[:space:]]+|elif[[:space:]]+|while[[:space:]]+|until[[:space:]]+|![[:space:]]+|command[[:space:]]+|builtin[[:space:]]+|time[[:space:]]+|coproc[[:space:]]+)[[:space:]]*'?s'*o'*u'*r'*c'*e'*([[:space:]]|$|[\\$])|(^|[;&|:(}){]|then[[:space:]]+|do[[:space:]]+|else[[:space:]]+|if[[:space:]]+|elif[[:space:]]+|while[[:space:]]+|until[[:space:]]+|![[:space:]]+|command[[:space:]]+|builtin[[:space:]]+|time[[:space:]]+|coproc[[:space:]]+)[[:space:]]*'?e'*v'*a'*l'*([[:space:]]|$|[\\$])|export([[:space:]]+\-\-)?[[:space:]]+'" "$masked" || (( $? == 1 )) || exit 2
    SCAN_TARGET="$ci" python3 <<'PYEOF'
import os, re
path = os.environ["SCAN_TARGET"]
text = open(path).read().split("\n")
pos = r"(?:^|[;&|(){}:]|!(?=\s)|\$\(|(?<![A-Za-z0-9_])(?:then|do|else|if|elif|while|until|command|builtin|time|coproc)(?:\s+(?:-p|--))*(?![A-Za-z0-9_]))"
cmdline = r"(?:eval|source|\.|printf\s+-[A-Za-z]*v)"
cmdany = r"(?:eval|source|\.|read|printf\s+-[A-Za-z]*v)"
envpfx = r"[A-Za-z_][A-Za-z0-9_]*=(?:[^;&|\s]|\"[^\"]*\"|'[^']*')*"
p_cmd = re.compile(pos + r"\s*" + cmdline + r"(?=\s|$)")
p_env = re.compile(r"(?:^|[;&|(){}:])\s*(?:" + envpfx + r"\s+)+" + cmdany + r"(?=\s|$)")
p_red = re.compile(r"(?:^|[;&|(){}:])\s*(?:[^;&|]*?\s+)?(?:(?:" + envpfx + r"|[0-9]*[<>]+\s*\S*)\s+)+" + cmdany + r"(?=\s|$)")
sep = r"(?:^|[;&|(){}:]|!(?=\s)|\$\()"
kw = r"(?<![A-Za-z0-9_])(?:then|do|else|if|elif|while|until|command|builtin|time|coproc)(?:\s+(?:-p|--))*(?![A-Za-z0-9_])"
pos2 = r"(?:" + sep + "|" + kw + ")"
p_decl = re.compile(r"(?<![A-Za-z0-9_=-])(?:declare|typeset|local)(?:\s+--)?\s+[^;&|]*-[A-Za-z]*[nx]|(?<![A-Za-z0-9_=-])(?:declare|typeset|local|readonly)(?:\s+--)?\s+[^;&|]*=")
p_expdyn = re.compile(r"(?<![A-Za-z0-9_=-])export(?:\s+--)?\s+(?:[$]|[^;&|]*[$])")
p_printf = re.compile(pos + r"\s*printf\s+-[A-Za-z]*v")
p_readword = re.compile(pos2 + r"\s*read(?![A-Za-z0-9_])")
def read_word(s, i):
    n = len(s)
    parts = []
    q = ""
    j = i
    while j < n:
        c = s[j]
        if q:
            if c == "\\" and j + 1 < n:
                parts.append(s[j + 1])
                j += 2
            elif c == q:
                q = ""
                j += 1
            else:
                parts.append(c)
                j += 1
        elif c == "\\" and j + 1 < n:
            parts.append(s[j + 1])
            j += 2
        elif c == "'" or c == '"':
            q = c
            j += 1
        elif c in " \t;&|()":
            break
        else:
            parts.append(c)
            j += 1
    return "".join(parts), j
def read_has_target(rest):
    i = 0
    n = len(rest)
    opts = True
    while True:
        while i < n and rest[i] in " \t":
            i += 1
        if i >= n:
            return False
        if rest[i] in ";|&()#":
            return False
        word, i = read_word(rest, i)
        if opts and len(word) > 1 and word[0] == "-" and word != "--" and re.match(r"^[A-Za-z-]+$", word[1:]):
            body = word[1:]
            k = 0
            while k < len(body) and body[k] in "ersa":
                k += 1
            if k < len(body) and body[k] in "pdnNtu":
                if k == len(body) - 1:
                    while i < n and rest[i] in " \t":
                        i += 1
                    if i < n and rest[i] not in ";|&()#":
                        _, i = read_word(rest, i)
            elif k < len(body):
                if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", body[k:]):
                    return True
                return False
            continue
        if opts and word == "--":
            opts = False
            continue
        opts = False
        if re.match(r"^[0-9]*[<>]+", word):
            while i < n and rest[i] in " \t":
                i += 1
            if i < n and rest[i] not in ";|&()#":
                _, i = read_word(rest, i)
            continue
        if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", word):
            return True
        return False
def indir_hit(line):
    q = ""
    i = 0
    n = len(line)
    while i < n:
        c = line[i]
        if q == "'":
            if c == "'":
                q = ""
            i += 1
        elif q == '"':
            if c == "\\" and i + 1 < n:
                i += 2
            elif c == '"':
                q = ""
                i += 1
            elif c == "$" and line[i:i + 3] == "${!":
                return True
            else:
                i += 1
        elif c == "'":
            q = "'"
            i += 1
        elif c == '"':
            q = '"'
            i += 1
        elif c == "$" and line[i:i + 3] == "${!":
            return True
        else:
            i += 1
    return False
def skip_spaces(s, i):
    n = len(s)
    while i < n and s[i] in " \t":
        i += 1
    return i
def redir_span(s, i):
    m = re.match(r"[0-9]*[<>]+", s[i:])
    if not m:
        return None
    j = skip_spaces(s, i + len(m.group(0)))
    if j >= len(s) or s[j] in ";|&()#":
        return None
    _, j = read_word(s, j)
    return j
def action_has_carrier(core):
    i = 0
    n = len(core)
    cmd_start = True
    while True:
        i = skip_spaces(core, i)
        if i >= n:
            return False
        if core[i] in ";|&()":
            cmd_start = True
            i += 1
            continue
        if core[i] == "#":
            return False
        if not cmd_start:
            _, i = read_word(core, i)
            continue
        while True:
            i = skip_spaces(core, i)
            rs = redir_span(core, i)
            if rs is not None:
                i = rs
                continue
            w, k = read_word(core, i)
            raw = core[i:k]
            if re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", raw):
                if re.search(r"\$\(\s*(eval|source|\.)", w):
                    return True
                i = k
                continue
            if w == "command":
                i = k
                continue
            break
        if w in ("eval", "source", "."):
            return True
        if w == "printf" and re.match(r"\s+-[A-Za-z]*v(?![A-Za-z])", core[k:]):
            return True
        if w == "read" and read_has_target(core[k:]):
            return True
        cmd_start = False
        i = k
def action_core(rest):
    i = skip_spaces(rest, 0)
    if i < len(rest) and rest[i] in "'\"":
        w, _ = read_word(rest, i)
        return w
    return rest[i:]
def trap_action_hit(rl):
    for m in re.finditer(pos2 + r"\s*", rl):
        i = m.end()
        while True:
            i = skip_spaces(rl, i)
            if i >= len(rl):
                i = -1
                break
            rs = redir_span(rl, i)
            if rs is not None:
                i = rs
                continue
            w, k = read_word(rl, i)
            raw = rl[i:k]
            if re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", raw):
                if re.search(r"\$\(\s*(eval|source|\.)", w):
                    return True
                i = k
                continue
            if w == "command":
                i = k
                continue
            break
        if i == -1:
            continue
        if w != "trap":
            continue
        rest = rl[k:]
        if re.match(r"\s*--(?=\s|$)", rest):
            rest = re.sub(r"^\s*--", "", rest)
        if re.match(r"""\s*(-|""|'')(\s|$)""", rest) or re.match(r"""\s*-[lLp](\s|$)""", rest):
            continue
        if re.search(r"\$\(\s*(eval|source|\.)", rest):
            return True
        if action_has_carrier(action_core(rest)):
            return True
    return False
p_trap = re.compile(r"""\btrap(?:\s+--)?\s+""")
p_bqspan = re.compile(r"(?:^|[;&|()])\s*(?:" + cmdany + r")(?=\s|$)")
def commented(line):
    q = ""
    i = 0
    while i < len(line):
        c = line[i]
        if q:
            if c == "\\":
                i += 1
            elif c == q:
                q = ""
        elif c == "\"" or c == chr(39):
            q = c
        elif c == "#" and (i == 0 or line[i - 1] in " \t;&|()"):
            return True
        i += 1
    return False
def ansidecode(s):
    out = ""
    i = 0
    n = len(s)
    while i < n:
        if s[i] == "$" and i + 1 < n and (s[i + 1] == chr(39) or s[i + 1] == "\""):
            q = s[i + 1]
            j = i + 2
            buf = ""
            closed = False
            while j < n:
                c = s[j]
                if c == "\\" and j + 1 < n:
                    d = s[j + 1]
                    if d == "x" and j + 3 < n and all(k in "0123456789abcdefABCDEF" for k in s[j + 2:j + 4]):
                        buf += chr(int(s[j + 2:j + 4], 16))
                        j += 4
                    elif d == "u" and j + 5 < n and all(k in "0123456789abcdefABCDEF" for k in s[j + 2:j + 6]):
                        buf += chr(int(s[j + 2:j + 6], 16))
                        j += 6
                    elif d in "01234567":
                        k = j + 1
                        while k < n and k < j + 4 and s[k] in "01234567":
                            k += 1
                        buf += chr(int(s[j + 1:k], 8) % 256)
                        j = k
                    else:
                        buf += d
                        j += 2
                elif c == q:
                    closed = True
                    j += 1
                    break
                else:
                    buf += c
                    j += 1
            out += buf
            i = j if closed else n
        else:
            out += s[i]
            i += 1
    return out
def maskline(s):
    qseps = set(";|&()=")
    out = ""
    stack = ["code"]
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        mode = stack[-1]
        if mode == "sq":
            if c == chr(39):
                out += c
                stack.pop()
            elif c in qseps:
                out += " "
            else:
                out += c
            i += 1
        elif mode == "bq":
            if c == "\\" and i + 1 < n:
                out += c + s[i + 1]
                i += 2
            elif c == "`":
                out += c
                stack.pop()
                i += 1
            else:
                out += c
                i += 1
        elif mode == "dq":
            if c == "\\" and i + 1 < n:
                out += c + s[i + 1]
                i += 2
            elif c == "\"":
                out += c
                stack.pop()
                i += 1
            elif c == "`":
                out += c
                stack.append("bq")
                i += 1
            elif c == "$" and i + 1 < n and s[i + 1] == "(":
                out += c + "("
                stack.append("code")
                i += 2
            elif c in qseps:
                out += " "
                i += 1
            else:
                out += c
                i += 1
        else:
            if c == "\\" and i + 1 < n:
                out += c + s[i + 1]
                i += 2
            elif c == chr(39):
                out += c
                stack.append("sq")
                i += 1
            elif c == "\"":
                out += c
                stack.append("dq")
                i += 1
            elif c == "`":
                out += c
                stack.append("bq")
                i += 1
            elif c == "$" and i + 1 < n and s[i + 1] == "(":
                out += c + "("
                stack.append("code")
                i += 2
            elif c == ")" and len(stack) > 1:
                out += c
                stack.pop()
                i += 1
            else:
                out += c
                i += 1
    return out
def stripquotes(s):
    out = ""
    i = 0
    while i < len(s):
        c = s[i]
        if c == "\\" and i + 1 < len(s) and s[i + 1] != " ":
            out += s[i + 1]
            i += 2
        elif c == "\"" or c == chr(39):
            i += 1
        else:
            out += c
            i += 1
    return out
def resolved(s):
    s = ansidecode(s)
    return re.sub(r"\$\{IFS[^}]*\}", " ", s).replace("$IFS", " ")
def norm(s):
    return stripquotes(maskline(resolved(s)))
def masked(s):
    return maskline(resolved(s))
def bq_spans(line):
    spans = []
    q = ""
    bq = -1
    esc = False
    i = 0
    n = len(line)
    while i < n:
        c = line[i]
        if bq >= 0:
            if esc:
                esc = False
            elif c == "\\":
                esc = True
            elif c == "`":
                spans.append(line[bq + 1:i])
                bq = -1
            i += 1
        elif q == chr(39):
            if c == chr(39):
                q = ""
            i += 1
        elif q == "\"":
            if c == "\\":
                i += 2
            elif c == "\"":
                q = ""
                i += 1
            elif c == "`":
                bq = i
                i += 1
            else:
                i += 1
        else:
            if c == chr(39):
                q = c
                i += 1
            elif c == "\"":
                q = c
                i += 1
            elif c == "`":
                bq = i
                i += 1
            else:
                i += 1
    return spans
def trap_core(line):
    m = p_trap.search(line)
    if not m:
        return ""
    rest = line[m.end():]
    if re.match(r"""\s*(-|""|'')(\s|$)""", rest):
        return ""
    if re.match(r"""\s*-[lLp](\s|$)""", rest):
        return ""
    s = rest.lstrip()
    out = []
    i = 0
    n = len(s)
    while i < n and not s[i] in " \t":
        if s[i] == "\"" or s[i] == chr(39):
            q = s[i]
            j = i + 1
            while j < n:
                if s[j] == "\\" and j + 1 < n:
                    j += 2
                elif s[j] == q:
                    break
                else:
                    j += 1
            out.append(s[i + 1:j])
            i = j + 1 if j < n else n
        elif s[i] == "\\" and i + 1 < n:
            out.append(s[i + 1])
            i += 2
        else:
            out.append(s[i])
            i += 1
    return "".join(out)
def trailing_bs(s):
    m = re.search(r"""\\+$""", s)
    return len(m.group(0)) if m else 0
buf = ""
start = 0
for n, line in enumerate(text, 1):
    if not buf:
        start = n
        buf = line
    else:
        buf += line
    cur = line
    if trailing_bs(cur) % 2 == 1 and not commented(cur):
        buf = buf[:-1]
        continue
    if not re.match(r"""^[ \t]*#""", buf):
        nl = norm(buf)
        ml = masked(buf)
        rl = resolved(buf)
        hit = False
        if p_cmd.search(nl) or p_env.search(ml) or p_red.search(ml) or p_decl.search(nl) or p_expdyn.search(nl) or p_printf.search(nl) or indir_hit(buf):
            hit = True
        if not hit:
            rm = p_readword.search(ml)
            if rm and read_has_target(ml[rm.end():]):
                hit = True
        if not hit:
            for span in bq_spans(buf):
                if p_bqspan.search(norm(span)):
                    hit = True
                    break
        if not hit:
            if trap_action_hit(rl):
                hit = True
        if not hit:
            act = trap_core(buf)
            if act:
                for span in bq_spans(act):
                    if p_bqspan.search(norm(span)):
                        hit = True
                        break
        if hit:
            print("%d:%s" % (start, buf))
    buf = ""
PYEOF
    s3=$?
    exit "$s3"
  } | grep -vE '^[0-9]+:[[:space:]]*#'
  st="${PIPESTATUS[0]}"
  rm -f "$masked"
  return "$st"
}
export -f ci_unscannable_forms
carrier_hits="$(timeout 30 bash -c "ci_unscannable_forms \"\$1\"" _ "$CI_YML" 2>&1)"; carrier_st=$?
if ((carrier_st != 0)); then
  FAIL=$((FAIL + 1))
  echo "FAIL: carrier scan crashed on ci.yml (status $carrier_st, out: $carrier_hits)"
elif [[ -z $carrier_hits ]]; then
  PASS=$((PASS + 1))
else
  FAIL=$((FAIL + 1))
  echo "FAIL: ci.yml uses unscannable override carriers (merge key, alias value, eval, indirection): [$carrier_hits]"
fi
# Negative fixtures (strict status 1, timeout-pinned): each carrier
# shape must fail loudly with its own text named. A scan crash exits 2
# (propagated, never masked); pre-fix (no carrier scan) every child
# exits 127 and the status-1 expectation goes red.
neg_carrier_fixture() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local desc="$1" needle="$2" fci="$3"
  local out st script
  script="$(mktemp "$STUBS/negcarrier.XXXXXX")"
  cat >"$script" <<'EOF'
hits="$(ci_unscannable_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: carrier scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: ci.yml uses unscannable override carriers: [$hits]" >&2
exit 1
EOF
  out="$(timeout 30 bash "$script" "$fci" 2>&1)"
  st=$?
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: the scan must fail fast, never hang"
  elif ((st != 1)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc must fail with exactly status 1, got $st (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc output should contain [$needle], got [$out] (status $st)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
MERGE_CI="$(mktemp "$STUBS/ci-merge.XXXXXX")"
cp "$CI_YML" "$MERGE_CI"
printf '          <<: *common_env\n' >>"$MERGE_CI"
neg_carrier_fixture "merge-key carrier is rejected" "<<:" "$MERGE_CI"
ALIAS_CI="$(mktemp "$STUBS/ci-alias.XXXXXX")"
cp "$CI_YML" "$ALIAS_CI"
printf '          env: *preset_env\n' >>"$ALIAS_CI"
neg_carrier_fixture "alias-value carrier is rejected" "*preset_env" "$ALIAS_CI"
EVAL_CI="$(mktemp "$STUBS/ci-eval.XXXXXX")"
cp "$CI_YML" "$EVAL_CI"
printf "          run: eval \"export \${K}_ATTEMPTS=100\"\n" >>"$EVAL_CI"
neg_carrier_fixture "eval carrier is rejected" "eval" "$EVAL_CI"
EVALSPLIT_CI="$(mktemp "$STUBS/ci-evalsplit.XXXXXX")"
cp "$CI_YML" "$EVALSPLIT_CI"
printf "          run: e''val \"export \${K}_ATTEMPTS=100\"\n" >>"$EVALSPLIT_CI"
neg_carrier_fixture "quote-split eval carrier is rejected" "e''val" "$EVALSPLIT_CI"
# (`"eval"` and `\eval` need no fixture: the scan flags both,
# verified by replay on the current scan.)
INDIRECT_CI="$(mktemp "$STUBS/ci-indirect.XXXXXX")"
cp "$CI_YML" "$INDIRECT_CI"
printf "          run: export \${!PREFIX_*}\n" >>"$INDIRECT_CI"
neg_carrier_fixture "indirect-expansion carrier is rejected" "\${!" "$INDIRECT_CI"
# Anchor names may legally start with `_` or a digit, so the carrier
# reject must not assume a leading letter (the letter-only shape
# sails past both).
USCORE_CI="$(mktemp "$STUBS/ci-uscore.XXXXXX")"
cp "$CI_YML" "$USCORE_CI"
printf '          env: *_preset_env\n' >>"$USCORE_CI"
neg_carrier_fixture "underscore-leading alias carrier is rejected" "*_preset_env" "$USCORE_CI"
DIGIT_CI="$(mktemp "$STUBS/ci-digit.XXXXXX")"
cp "$CI_YML" "$DIGIT_CI"
printf '          env: *2preset\n' >>"$DIGIT_CI"
neg_carrier_fixture "digit-leading alias carrier is rejected" "*2preset" "$DIGIT_CI"
# Sourced files and namerefs assemble the environment off-scan:
# `source`/dot-source can set any knob from an unlisted file and
# `declare -n` aliases one name onto another, all with no knob
# literal on the ci.yml line. All three are rejected loudly.
SOURCE_CI="$(mktemp "$STUBS/ci-source.XXXXXX")"
cp "$CI_YML" "$SOURCE_CI"
printf '          run: source ./env.sh\n' >>"$SOURCE_CI"
neg_carrier_fixture "source carrier is rejected" "source ./env.sh" "$SOURCE_CI"
DOTSRC_CI="$(mktemp "$STUBS/ci-dotsrc.XXXXXX")"
cp "$CI_YML" "$DOTSRC_CI"
printf '          run: . ./env.sh\n' >>"$DOTSRC_CI"
neg_carrier_fixture "dot-source carrier is rejected" ". ./env.sh" "$DOTSRC_CI"
DECLNAREF_CI="$(mktemp "$STUBS/ci-declnref.XXXXXX")"
cp "$CI_YML" "$DECLNAREF_CI"
printf '          run: declare -n ref=WARMUP_X\n' >>"$DECLNAREF_CI"
neg_carrier_fixture "declare-nameref carrier is rejected" "declare -n" "$DECLNAREF_CI"
EXPDOLLAR_CI="$(mktemp "$STUBS/ci-expdollar.XXXXXX")"
cp "$CI_YML" "$EXPDOLLAR_CI"
printf "          run: export \$KNOB_NAME=100\n" >>"$EXPDOLLAR_CI"
neg_carrier_fixture "indirect-export carrier is rejected" 'export $' "$EXPDOLLAR_CI"
# Statement positions and synonyms (TASK-25 round 4): a `source` tucked
# inside a subshell/group opener or after a keyword/command prefix runs
# in (or for `(`, may mask) the current shell, and `local`/`typeset`
# spell the same nameref as `declare`. All must fail loudly.
SUBSHELL_CI="$(mktemp "$STUBS/ci-subshell.XXXXXX")"
cp "$CI_YML" "$SUBSHELL_CI"
printf '          run: (source ./env.sh)\n' >>"$SUBSHELL_CI"
neg_carrier_fixture "subshell source carrier is rejected" "(source" "$SUBSHELL_CI"
SUBDOT_CI="$(mktemp "$STUBS/ci-subdot.XXXXXX")"
cp "$CI_YML" "$SUBDOT_CI"
printf '          run: (. ./env.sh)\n' >>"$SUBDOT_CI"
neg_carrier_fixture "subshell dot-source carrier is rejected" "(. ." "$SUBDOT_CI"
THENSRC_CI="$(mktemp "$STUBS/ci-thensrc.XXXXXX")"
cp "$CI_YML" "$THENSRC_CI"
printf '          run: if [ -f ./env.sh ]; then source ./env.sh; fi\n' >>"$THENSRC_CI"
neg_carrier_fixture "then-position source carrier is rejected" "then source" "$THENSRC_CI"
DOSRC_CI="$(mktemp "$STUBS/ci-dosrc.XXXXXX")"
cp "$CI_YML" "$DOSRC_CI"
printf '          run: for f in ./env.sh; do source "%cf"; done\n' '$' >>"$DOSRC_CI"
neg_carrier_fixture "do-position source carrier is rejected" "do source" "$DOSRC_CI"
ELSESRC_CI="$(mktemp "$STUBS/ci-elsesrc.XXXXXX")"
cp "$CI_YML" "$ELSESRC_CI"
printf '          run: if [ -f ./a.sh ]; then :; else source ./env.sh; fi\n' >>"$ELSESRC_CI"
neg_carrier_fixture "else-position source carrier is rejected" "else source" "$ELSESRC_CI"
LOCALN_CI="$(mktemp "$STUBS/ci-localn.XXXXXX")"
cp "$CI_YML" "$LOCALN_CI"
printf '          run: local -n ref=WARMUP_X\n' >>"$LOCALN_CI"
neg_carrier_fixture "local-nameref carrier is rejected" "local -n" "$LOCALN_CI"
TYPESN_CI="$(mktemp "$STUBS/ci-typesn.XXXXXX")"
cp "$CI_YML" "$TYPESN_CI"
printf '          run: typeset -n ref=WARMUP_X\n' >>"$TYPESN_CI"
neg_carrier_fixture "typeset-nameref carrier is rejected" "typeset -n" "$TYPESN_CI"
EXPQ_CI="$(mktemp "$STUBS/ci-expq.XXXXXX")"
cp "$CI_YML" "$EXPQ_CI"
printf '          run: export "WARMUP_ATTEMPTS=1"\n' >>"$EXPQ_CI"
neg_carrier_fixture "double-quoted export carrier is rejected" 'export "' "$EXPQ_CI"
EXPSQ_CI="$(mktemp "$STUBS/ci-expsq.XXXXXX")"
cp "$CI_YML" "$EXPSQ_CI"
printf "          run: export 'WARMUP_ATTEMPTS=1'\n" >>"$EXPSQ_CI"
neg_carrier_fixture "single-quoted export carrier is rejected" "export '" "$EXPSQ_CI"
# Statement positions, word obfuscation, and declaration synonyms
# (TASK-25 round 5): each shape executes in the current shell with no
# knob literal, so each must fail loudly. Pre-fix shapes (statement
# positions beyond `;`/`&`/`|`/`:`, quoted/backslash/`$IFS` source
# words, `-x`/`--`/`printf -v`/`readonly`) exit 0 on the previous scan;
# the status-1 expectation goes red there and green here.
IFSRC_CI="$(mktemp "$STUBS/ci-ifsrc.XXXXXX")"
cp "$CI_YML" "$IFSRC_CI"
printf '          run: if source ./env.sh; then :; fi\n' >>"$IFSRC_CI"
neg_carrier_fixture "if-position source carrier is rejected" "if source" "$IFSRC_CI"
ELIFSRC_CI="$(mktemp "$STUBS/ci-elifsrc.XXXXXX")"
cp "$CI_YML" "$ELIFSRC_CI"
printf '          run: if a; then b; elif source ./env.sh; then c; fi\n' >>"$ELIFSRC_CI"
neg_carrier_fixture "elif-position source carrier is rejected" "elif source" "$ELIFSRC_CI"
WHILESRC_CI="$(mktemp "$STUBS/ci-whilesrc.XXXXXX")"
cp "$CI_YML" "$WHILESRC_CI"
printf '          run: while source ./env.sh; do break; done\n' >>"$WHILESRC_CI"
neg_carrier_fixture "while-position source carrier is rejected" "while source" "$WHILESRC_CI"
UNTILSRC_CI="$(mktemp "$STUBS/ci-untilsrc.XXXXXX")"
cp "$CI_YML" "$UNTILSRC_CI"
printf '          run: until source ./env.sh; do break; done\n' >>"$UNTILSRC_CI"
neg_carrier_fixture "until-position source carrier is rejected" "until source" "$UNTILSRC_CI"
CASESRC_CI="$(mktemp "$STUBS/ci-casesrc.XXXXXX")"
cp "$CI_YML" "$CASESRC_CI"
printf '          run: case x in a) source ./env.sh;; esac\n' >>"$CASESRC_CI"
neg_carrier_fixture "case-branch source carrier is rejected" ") source" "$CASESRC_CI"
BRACESRC_CI="$(mktemp "$STUBS/ci-bracesrc.XXXXXX")"
cp "$CI_YML" "$BRACESRC_CI"
printf '          run: { source ./env.sh; }\n' >>"$BRACESRC_CI"
neg_carrier_fixture "brace-group source carrier is rejected" "{ source" "$BRACESRC_CI"
QSRC_CI="$(mktemp "$STUBS/ci-qsrc.XXXXXX")"
cp "$CI_YML" "$QSRC_CI"
printf '          run: "source" ./env.sh\n' >>"$QSRC_CI"
neg_carrier_fixture "quoted-word source carrier is rejected" '"source"' "$QSRC_CI"
BSSRC_CI="$(mktemp "$STUBS/ci-bssrc.XXXXXX")"
cp "$CI_YML" "$BSSRC_CI"
printf '          run: \\source ./env.sh\n' >>"$BSSRC_CI"
neg_carrier_fixture "backslash-word source carrier is rejected" '\source' "$BSSRC_CI"
SPLITSRC_CI="$(mktemp "$STUBS/ci-splitsrc.XXXXXX")"
cp "$CI_YML" "$SPLITSRC_CI"
printf "          run: sou''rce ./env.sh\n" >>"$SPLITSRC_CI"
neg_carrier_fixture "quote-split source carrier is rejected" "sou" "$SPLITSRC_CI"
IFSSRC_CI="$(mktemp "$STUBS/ci-ifssrc.XXXXXX")"
cp "$CI_YML" "$IFSSRC_CI"
printf "          run: source\$IFS./env.sh\n" >>"$IFSSRC_CI"
neg_carrier_fixture "IFS-split source carrier is rejected" 'source$' "$IFSSRC_CI"
DECLX_CI="$(mktemp "$STUBS/ci-declx.XXXXXX")"
cp "$CI_YML" "$DECLX_CI"
printf '          run: declare -x WARMUP_ATTEMPTS=1\n' >>"$DECLX_CI"
neg_carrier_fixture "declare-export carrier is rejected" "declare -x" "$DECLX_CI"
DECLDD_CI="$(mktemp "$STUBS/ci-decldd.XXXXXX")"
cp "$CI_YML" "$DECLDD_CI"
printf '          run: declare -- -x WARMUP_ATTEMPTS=1\n' >>"$DECLDD_CI"
neg_carrier_fixture "declare-dashdash carrier is rejected" "declare --" "$DECLDD_CI"
PRINTFV_CI="$(mktemp "$STUBS/ci-printfv.XXXXXX")"
cp "$CI_YML" "$PRINTFV_CI"
printf '          run: printf -v WARMUP_ATTEMPTS value\n' >>"$PRINTFV_CI"
neg_carrier_fixture "printf-v carrier is rejected" "printf -v" "$PRINTFV_CI"
READONLY_CI="$(mktemp "$STUBS/ci-readonly.XXXXXX")"
cp "$CI_YML" "$READONLY_CI"
printf '          run: readonly WARMUP_ATTEMPTS=1\n' >>"$READONLY_CI"
neg_carrier_fixture "readonly-assignment carrier is rejected" "readonly" "$READONLY_CI"
EXPDD_CI="$(mktemp "$STUBS/ci-expdd.XXXXXX")"
cp "$CI_YML" "$EXPDD_CI"
printf "          run: export -- \$KNOB_NAME\n" >>"$EXPDD_CI"
neg_carrier_fixture "dashdash indirect-export carrier is rejected" "export --" "$EXPDD_CI"
EXPDDQ_CI="$(mktemp "$STUBS/ci-expddq.XXXXXX")"
cp "$CI_YML" "$EXPDDQ_CI"
printf '          run: export -- "WARMUP_ATTEMPTS=1"\n' >>"$EXPDDQ_CI"
neg_carrier_fixture "dashdash quoted-export carrier is rejected" 'export -- "' "$EXPDDQ_CI"
# Obfuscation and extended positions (TASK-25 round 6): quote/backslash/
# `$IFS` spellings, continuation-split words, `coproc`/`command`
# positions, `time -p`, env/redirect-prefixed sources, `read`
# assignments, and `$(...)` evals all execute with no knob literal, so
# each must fail loudly. Pre-fix shapes (raw word scan only) exit 0 on
# the previous scan; the status-1 expectation goes red there and green
# here.
QQEVAL_CI="$(mktemp "$STUBS/ci-qqeval.XXXXXX")"
cp "$CI_YML" "$QQEVAL_CI"
printf "          run: e\"\"val \"export \${K}_ATTEMPTS=100\"\n" >>"$QQEVAL_CI"
neg_carrier_fixture "double-quote-split eval carrier is rejected" 'e""val' "$QQEVAL_CI"
WBSRC_CI="$(mktemp "$STUBS/ci-wbsrc.XXXXXX")"
cp "$CI_YML" "$WBSRC_CI"
printf '          run: s\\ource ./env.sh\n' >>"$WBSRC_CI"
neg_carrier_fixture "mid-word backslash source carrier is rejected" 's\ource' "$WBSRC_CI"
DQSRC_CI="$(mktemp "$STUBS/ci-dqsrc.XXXXXX")"
cp "$CI_YML" "$DQSRC_CI"
printf "          run: '.' ./env.sh\n" >>"$DQSRC_CI"
neg_carrier_fixture "single-quoted dot-source carrier is rejected" "'.'" "$DQSRC_CI"
DQDOTSRC_CI="$(mktemp "$STUBS/ci-dqdotsrc.XXXXXX")"
cp "$CI_YML" "$DQDOTSRC_CI"
printf '          run: "." ./env.sh\n' >>"$DQDOTSRC_CI"
neg_carrier_fixture "double-quoted dot-source carrier is rejected" '"."' "$DQDOTSRC_CI"
ENVSRC_CI="$(mktemp "$STUBS/ci-envsrc.XXXXXX")"
cp "$CI_YML" "$ENVSRC_CI"
printf '          run: FOO=1 source ./env.sh\n' >>"$ENVSRC_CI"
neg_carrier_fixture "env-prefixed source carrier is rejected" "FOO=1 source" "$ENVSRC_CI"
REDIRSRC_CI="$(mktemp "$STUBS/ci-redirsrc.XXXXXX")"
cp "$CI_YML" "$REDIRSRC_CI"
printf '          run: 2>/dev/null source ./env.sh\n' >>"$REDIRSRC_CI"
neg_carrier_fixture "redirect-prefixed source carrier is rejected" "2>/dev/null source" "$REDIRSRC_CI"
CONTSRC_CI="$(mktemp "$STUBS/ci-contsrc.XXXXXX")"
cp "$CI_YML" "$CONTSRC_CI"
printf '          run: sou\\\n' >>"$CONTSRC_CI"
printf 'rce ./env.sh\n' >>"$CONTSRC_CI"
neg_carrier_fixture "continuation-split source carrier is rejected" "source ./env.sh" "$CONTSRC_CI"
COPSRC_CI="$(mktemp "$STUBS/ci-copsrc.XXXXXX")"
cp "$CI_YML" "$COPSRC_CI"
printf '          run: coproc source ./env.sh\n' >>"$COPSRC_CI"
neg_carrier_fixture "coproc-position source carrier is rejected" "coproc source" "$COPSRC_CI"
CMDSRC_CI="$(mktemp "$STUBS/ci-cmdsrc.XXXXXX")"
cp "$CI_YML" "$CMDSRC_CI"
printf '          run: command source ./env.sh\n' >>"$CMDSRC_CI"
neg_carrier_fixture "command-position source carrier is rejected" "command source" "$CMDSRC_CI"
TIMEPSRC_CI="$(mktemp "$STUBS/ci-timepsrc.XXXXXX")"
cp "$CI_YML" "$TIMEPSRC_CI"
printf '          run: time -p source ./env.sh\n' >>"$TIMEPSRC_CI"
neg_carrier_fixture "time-p source carrier is rejected" "time -p source" "$TIMEPSRC_CI"
READSRC_CI="$(mktemp "$STUBS/ci-readsrc.XXXXXX")"
cp "$CI_YML" "$READSRC_CI"
printf '          run: read -r WARMUP_ATTEMPTS\n' >>"$READSRC_CI"
neg_carrier_fixture "read-assignment carrier is rejected" "read -r" "$READSRC_CI"
QDECL_CI="$(mktemp "$STUBS/ci-qdecl.XXXXXX")"
cp "$CI_YML" "$QDECL_CI"
printf "          run: dec''lare -x WARMUP_ATTEMPTS=1\n" >>"$QDECL_CI"
neg_carrier_fixture "quote-split declare carrier is rejected" "dec''lare" "$QDECL_CI"
QEXP_CI="$(mktemp "$STUBS/ci-qexp.XXXXXX")"
cp "$CI_YML" "$QEXP_CI"
printf "          run: expo''rt \$KNOB_NAME=100\n" >>"$QEXP_CI"
neg_carrier_fixture "quote-split dynamic-export carrier is rejected" "expo''rt" "$QEXP_CI"
QCOPROC_CI="$(mktemp "$STUBS/ci-qcoproc.XXXXXX")"
cp "$CI_YML" "$QCOPROC_CI"
printf "          run: cop''roc source ./env.sh\n" >>"$QCOPROC_CI"
neg_carrier_fixture "quote-split coproc carrier is rejected" "cop''roc" "$QCOPROC_CI"
SUBEVAL_CI="$(mktemp "$STUBS/ci-subeval.XXXXXX")"
cp "$CI_YML" "$SUBEVAL_CI"
printf "          run: \$(eval echo hi)\n" >>"$SUBEVAL_CI"
neg_carrier_fixture "subshell eval carrier is rejected" "\$(eval" "$SUBEVAL_CI"
PFSPLIT_CI="$(mktemp "$STUBS/ci-pfsplit.XXXXXX")"
cp "$CI_YML" "$PFSPLIT_CI"
printf "          run: prin''tf -v WARMUP_ATTEMPTS value\n" >>"$PFSPLIT_CI"
neg_carrier_fixture "quote-split printf-v carrier is rejected" "prin''tf" "$PFSPLIT_CI"
# ANSI-C quoting decodes to a live word (hole-fixes: the previous scan
# kept `$'...'`/`$"..."` literal, so no word ever matched).
ANSISRC_CI="$(mktemp "$STUBS/ci-ansisrc.XXXXXX")"
cp "$CI_YML" "$ANSISRC_CI"
printf "          run: \$'source' ./env.sh\n" >>"$ANSISRC_CI"
neg_carrier_fixture "ansi-c quoted source carrier is rejected" "\$'source'" "$ANSISRC_CI"
ANSIDQ_CI="$(mktemp "$STUBS/ci-ansidq.XXXXXX")"
cp "$CI_YML" "$ANSIDQ_CI"
printf '          run: $"source" ./env.sh\n' >>"$ANSIDQ_CI"
neg_carrier_fixture "ansi-c locale-quoted source carrier is rejected" '$"source"' "$ANSIDQ_CI"
ANSIDOT_CI="$(mktemp "$STUBS/ci-ansidot.XXXXXX")"
cp "$CI_YML" "$ANSIDOT_CI"
printf "          run: \$'.' ./env.sh\n" >>"$ANSIDOT_CI"
neg_carrier_fixture "ansi-c quoted dot-source carrier is rejected" "\$'.'" "$ANSIDOT_CI"
ANSIHEX_CI="$(mktemp "$STUBS/ci-ansihex.XXXXXX")"
cp "$CI_YML" "$ANSIHEX_CI"
printf "          run: \$'\\\\x73ource' ./env.sh\n" >>"$ANSIHEX_CI"
neg_carrier_fixture "ansi-c hex-escape source carrier is rejected" "x73ource" "$ANSIHEX_CI"
# Redirect combinations with blanks, multiples, and env (hole-fixes:
# the previous single-redirect pattern needed `>file` with no space).
REDIRSP_CI="$(mktemp "$STUBS/ci-redirsp.XXXXXX")"
cp "$CI_YML" "$REDIRSP_CI"
printf '          run: > f source ./env.sh\n' >>"$REDIRSP_CI"
neg_carrier_fixture "spaced-redirect source carrier is rejected" "> f source" "$REDIRSP_CI"
REDIRMULTI_CI="$(mktemp "$STUBS/ci-redirmulti.XXXXXX")"
cp "$CI_YML" "$REDIRMULTI_CI"
printf '          run: 2> f 3> g source ./env.sh\n' >>"$REDIRMULTI_CI"
neg_carrier_fixture "stacked-redirect source carrier is rejected" "3> g source" "$REDIRMULTI_CI"
REDIRPF_CI="$(mktemp "$STUBS/ci-redirpf.XXXXXX")"
cp "$CI_YML" "$REDIRPF_CI"
printf '          run: >f printf -v WARMUP_ATTEMPTS value\n' >>"$REDIRPF_CI"
neg_carrier_fixture "redirect-prefixed printf-v carrier is rejected" ">f printf -v" "$REDIRPF_CI"
ENVPF_CI="$(mktemp "$STUBS/ci-envpf.XXXXXX")"
cp "$CI_YML" "$ENVPF_CI"
printf '          run: FOO=1 printf -v WARMUP_ATTEMPTS value\n' >>"$ENVPF_CI"
neg_carrier_fixture "env-prefixed printf-v carrier is rejected" "FOO=1 printf -v" "$ENVPF_CI"
MIDREDIR_CI="$(mktemp "$STUBS/ci-midredir.XXXXXX")"
cp "$CI_YML" "$MIDREDIR_CI"
printf '          run: echo a > f source ./env.sh\n' >>"$MIDREDIR_CI"
neg_carrier_fixture "mid-command redirect source carrier is rejected" "> f source" "$MIDREDIR_CI"
# Trap actions run at the signal (hole-fixes: the previous scan never
# looked inside `trap` actions).
TRAPSRC_CI="$(mktemp "$STUBS/ci-trapsrc.XXXXXX")"
cp "$CI_YML" "$TRAPSRC_CI"
printf "          run: trap 'source ./env.sh' EXIT\n" >>"$TRAPSRC_CI"
neg_carrier_fixture "trap-action source carrier is rejected" "trap 'source" "$TRAPSRC_CI"
TRAPSPLIT_CI="$(mktemp "$STUBS/ci-trapsplit.XXXXXX")"
cp "$CI_YML" "$TRAPSPLIT_CI"
printf "          run: trap sou''rce ./env.sh EXIT\n" >>"$TRAPSPLIT_CI"
neg_carrier_fixture "trap-action quote-split source carrier is rejected" "sou" "$TRAPSPLIT_CI"
# Lock-in pins (flagged by the previous scan too; they pin the verdict
# while the mechanism moved): ANSI-C eval, env+redirect combos, the
# full-word quote spellings, trap eval/`$(...)`/backquote actions, and
# backquote printf-v. The quoted-value env shape pins the tightening:
# `FOO=1 echo source` stays clean while `FOO="a b" source` still flags.
ANSIEVAL_CI="$(mktemp "$STUBS/ci-ansieval.XXXXXX")"
cp "$CI_YML" "$ANSIEVAL_CI"
printf "          run: \$'eval' \"export X=1\"\n" >>"$ANSIEVAL_CI"
neg_carrier_fixture "ansi-c quoted eval carrier is rejected" "\$'eval'" "$ANSIEVAL_CI"
ENVREDIR_CI="$(mktemp "$STUBS/ci-envredir.XXXXXX")"
cp "$CI_YML" "$ENVREDIR_CI"
printf '          run: FOO=1 2>f source ./env.sh\n' >>"$ENVREDIR_CI"
neg_carrier_fixture "env-plus-redirect source carrier is rejected" "FOO=1 2>f source" "$ENVREDIR_CI"
QENV_CI="$(mktemp "$STUBS/ci-qenv.XXXXXX")"
cp "$CI_YML" "$QENV_CI"
printf '          run: FOO="a b" source ./env.sh\n' >>"$QENV_CI"
neg_carrier_fixture "quoted-value env source carrier is rejected" 'FOO="a b" source' "$QENV_CI"
QEVAL_CI="$(mktemp "$STUBS/ci-qeval.XXXXXX")"
cp "$CI_YML" "$QEVAL_CI"
printf '          run: "eval" "export X=1"\n' >>"$QEVAL_CI"
neg_carrier_fixture "full-word quoted eval carrier is rejected" '"eval"' "$QEVAL_CI"
QDECLW_CI="$(mktemp "$STUBS/ci-qdeclw.XXXXXX")"
cp "$CI_YML" "$QDECLW_CI"
printf '          run: "declare" -n ref\n' >>"$QDECLW_CI"
neg_carrier_fixture "full-word quoted declare carrier is rejected" '"declare"' "$QDECLW_CI"
QPFW_CI="$(mktemp "$STUBS/ci-qpfw.XXXXXX")"
cp "$CI_YML" "$QPFW_CI"
printf '          run: "printf" -v WARMUP_ATTEMPTS v\n' >>"$QPFW_CI"
neg_carrier_fixture "full-word quoted printf-v carrier is rejected" '"printf"' "$QPFW_CI"
QEXPD_CI="$(mktemp "$STUBS/ci-qexpd.XXXXXX")"
cp "$CI_YML" "$QEXPD_CI"
printf "          run: \"export\" \$X\\n" >>"$QEXPD_CI"
neg_carrier_fixture "full-word quoted dynamic-export carrier is rejected" '"export"' "$QEXPD_CI"
TRAPEVAL_CI="$(mktemp "$STUBS/ci-trapeval.XXXXXX")"
cp "$CI_YML" "$TRAPEVAL_CI"
printf "          run: trap 'eval \"export X=1\"' EXIT\n" >>"$TRAPEVAL_CI"
neg_carrier_fixture "trap-action eval carrier is rejected" "trap 'eval" "$TRAPEVAL_CI"
TRAPSUB_CI="$(mktemp "$STUBS/ci-trapsub.XXXXXX")"
cp "$CI_YML" "$TRAPSUB_CI"
printf "          run: trap 'echo \$(source x)' EXIT\\n" >>"$TRAPSUB_CI"
neg_carrier_fixture "trap-action command-substitution carrier is rejected" "trap 'echo \$(source" "$TRAPSUB_CI"
TRAPBQ_CI="$(mktemp "$STUBS/ci-trapbq.XXXXXX")"
cp "$CI_YML" "$TRAPBQ_CI"
printf "          run: trap '\`source ./env.sh\`' EXIT\n" >>"$TRAPBQ_CI"
neg_carrier_fixture "trap-action backquote carrier is rejected" "trap '\`source" "$TRAPBQ_CI"
BQPF_CI="$(mktemp "$STUBS/ci-bqpf.XXXXXX")"
cp "$CI_YML" "$BQPF_CI"
printf "          run: \`printf -v WARMUP_ATTEMPTS v\`\n" >>"$BQPF_CI"
neg_carrier_fixture "backquote printf-v carrier is rejected" "printf -v" "$BQPF_CI"
# Redirect-then-env and trap-action prefixes (TASK-25 round 8): the old
# env/redirect match only allowed env words BEFORE redirections and the
# old trap check knew no prefixes, so every shape below exits 0 there
# (hole-fixes) while the merged loop and the quote-aware trap walk flag
# them here.
REDIRENV_CI="$(mktemp "$STUBS/ci-redirenv.XXXXXX")"
cp "$CI_YML" "$REDIRENV_CI"
printf '          run: >f FOO=1 source ./env.sh\n' >>"$REDIRENV_CI"
neg_carrier_fixture "redirect-then-env source carrier is rejected" ">f FOO=1 source" "$REDIRENV_CI"
TRAPENV_CI="$(mktemp "$STUBS/ci-trapenv.XXXXXX")"
cp "$CI_YML" "$TRAPENV_CI"
printf "          run: trap 'FOO=1 source ./env.sh' EXIT\n" >>"$TRAPENV_CI"
neg_carrier_fixture "trap-action env-prefixed source carrier is rejected" "trap 'FOO=1 source" "$TRAPENV_CI"
TRAPREDIR_CI="$(mktemp "$STUBS/ci-trapredir.XXXXXX")"
cp "$CI_YML" "$TRAPREDIR_CI"
printf "          run: trap '>f source ./env.sh' EXIT\n" >>"$TRAPREDIR_CI"
neg_carrier_fixture "trap-action redirect-prefixed source carrier is rejected" "trap '>f source" "$TRAPREDIR_CI"
TRAPANSI_CI="$(mktemp "$STUBS/ci-trapansi.XXXXXX")"
cp "$CI_YML" "$TRAPANSI_CI"
printf "          run: $'trap' 'source ./env.sh' EXIT\n" >>"$TRAPANSI_CI"
neg_carrier_fixture "ANSI-C trap word carrier is rejected" "$'trap'" "$TRAPANSI_CI"
TRAPSPLITW_CI="$(mktemp "$STUBS/ci-trapsplitw.XXXXXX")"
cp "$CI_YML" "$TRAPSPLITW_CI"
printf "          run: t''rap 'source ./env.sh' EXIT\n" >>"$TRAPSPLITW_CI"
neg_carrier_fixture "quote-split trap word carrier is rejected" "t''rap" "$TRAPSPLITW_CI"
TRAPANSIACT_CI="$(mktemp "$STUBS/ci-trapansiact.XXXXXX")"
cp "$CI_YML" "$TRAPANSIACT_CI"
printf "          run: trap $'source ./env.sh' EXIT\n" >>"$TRAPANSIACT_CI"
neg_carrier_fixture "ANSI-C trap action carrier is rejected" "$'source" "$TRAPANSIACT_CI"
# `${IFS:...}` subscript plus ANSI-C (hole-fix: the old normalization
# knew only the bare `${IFS}`/`$IFS` spellings, and only the bare word
# reaches the old grep, so the composed shape below exits 0 there).
IFSANSI_CI="$(mktemp "$STUBS/ci-ifsansi.XXXXXX")"
cp "$CI_YML" "$IFSANSI_CI"
printf "          run: $'source'\${IFS:0:1}./env.sh\n" >>"$IFSANSI_CI"
neg_carrier_fixture "ANSI-C plus IFS-subscript source carrier is rejected" "$'source'\${IFS" "$IFSANSI_CI"
# Lock-ins (flagged by the previous scan too, via the raw grep): the
# `${IFS:...}` subscript next to a bare word, and the trap forms with
# one, already trip the old word match; these pin that the normalized
# python stage confirms them too.
IFSSUB_CI="$(mktemp "$STUBS/ci-ifssub.XXXXXX")"
cp "$CI_YML" "$IFSSUB_CI"
printf "          run: \${IFS:0:1}source ./env.sh\\n" >>"$IFSSUB_CI"
neg_carrier_fixture "IFS-subscript source carrier is rejected" "\${IFS:0:1}source" "$IFSSUB_CI"
TRAPIFS_CI="$(mktemp "$STUBS/ci-trapifs.XXXXXX")"
cp "$CI_YML" "$TRAPIFS_CI"
printf "          run: trap '\${IFS:0:1}source ./env.sh' EXIT\n" >>"$TRAPIFS_CI"
neg_carrier_fixture "trap-action IFS-subscript carrier is rejected" "\${IFS:0:1}source" "$TRAPIFS_CI"
TRAPIFSSUB_CI="$(mktemp "$STUBS/ci-trapifssub.XXXXXX")"
cp "$CI_YML" "$TRAPIFSSUB_CI"
printf "          run: trap 'source\${IFS:0:1}./env.sh' EXIT\n" >>"$TRAPIFSSUB_CI"
neg_carrier_fixture "trap-action IFS-subscript separator carrier is rejected" "source\${IFS" "$TRAPIFSSUB_CI"
# Boundary pin (expects exit 0, passes pre- and post-fix): literal-name
# assignments carry their knob literal, so the KNOB scan (not the
# carrier scan) owns them. Each pin proves BOTH halves on the same
# file: the carrier scan stays silent (exit 0) AND the knob scan fires
# (exit 0 with the knob named) — if the carrier scan ever learns
# literal names, or the knob scan ever drops them, the pin goes red.
carrier_clean_case() {
  local desc="$1" fci="$2" knob="$3"
  local out st script
  script="$(mktemp "$STUBS/carrierclean.XXXXXX")"
  cat >"$script" <<'EOF'
hits="$(ci_unscannable_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: carrier scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: ci.yml uses unscannable override carriers: [$hits]" >&2
exit 1
EOF
  out="$(timeout 30 bash "$script" "$fci" 2>&1)"
  st=$?
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: the scan must fail fast, never hang"
  elif ((st != 0)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: accepted split shape should stay outside the carrier contract ($desc), got $st (out: $out)"
  else
    script="$(mktemp "$STUBS/knobfires.XXXXXX")"
    cat >"$script" <<'EOF'
hits="$(ci_knob_overrides "$1")"; st=$?
if ((st != 0)); then echo "FAIL: knob scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -n $hits ]]; then echo "$hits"; exit 0; fi
echo "FAIL: ci.yml knob overrides: expected a hit" >&2
exit 1
EOF
    out="$(timeout 30 bash "$script" "$fci" 2>&1)"
    st=$?
    if ((st != 0)) || [[ $out != *"$knob"* ]]; then
      FAIL=$((FAIL + 1))
      echo "FAIL: $desc: the knob scan must fire and name [$knob], got st=$st (out: $out)"
    else
      PASS=$((PASS + 1))
    fi
    rm -f "$script"
  fi
  return 0
}
LITEXP_CI="$(mktemp "$STUBS/ci-litexp.XXXXXX")"
cp "$CI_YML" "$LITEXP_CI"
printf "          run: export WARMUP_ATTEMPTS='bar'\n" >>"$LITEXP_CI"
carrier_clean_case "literal export stays carrier-clean (knob scan owns it)" "$LITEXP_CI" "WARMUP_ATTEMPTS"
LITLET_CI="$(mktemp "$STUBS/ci-litlet.XXXXXX")"
cp "$CI_YML" "$LITLET_CI"
printf '          run: let WARMUP_ATTEMPTS=1+2\n' >>"$LITLET_CI"
carrier_clean_case "literal let-assignment stays carrier-clean (knob scan owns it)" "$LITLET_CI" "WARMUP_ATTEMPTS"
# Literal-name knob assignments the old scan misses (hole-fixes): the
# old `[:=<]`-anchored match sees no assignment in `mapfile` targets,
# `((...))` arithmetic, or operator-assignments, so each shape below
# exits 0 there. The carrier scan stays silent on all five (no carrier
# word), and the extended knob scan fires — pinned by the split pins.
MAPFILE_CI="$(mktemp "$STUBS/ci-mapfile.XXXXXX")"
cp "$CI_YML" "$MAPFILE_CI"
printf '          run: mapfile -t %s\n' "$WARMUP_KNOB" >>"$MAPFILE_CI"
carrier_clean_case "literal mapfile-assignment stays carrier-clean (knob scan owns it)" "$MAPFILE_CI" "$WARMUP_KNOB"
ARITHOP_CI="$(mktemp "$STUBS/ci-arithop.XXXXXX")"
cp "$CI_YML" "$ARITHOP_CI"
printf '          run: (( %s += 5 ))\n' "$WARMUP_KNOB" >>"$ARITHOP_CI"
carrier_clean_case "literal arithmetic-assignment stays carrier-clean (knob scan owns it)" "$ARITHOP_CI" "$WARMUP_KNOB"
ARITHPP_CI="$(mktemp "$STUBS/ci-arithpp.XXXXXX")"
cp "$CI_YML" "$ARITHPP_CI"
printf '          run: (( %s++ ))\n' "$WARMUP_KNOB" >>"$ARITHPP_CI"
carrier_clean_case "literal arithmetic-increment stays carrier-clean (knob scan owns it)" "$ARITHPP_CI" "$WARMUP_KNOB"
BAREOP_CI="$(mktemp "$STUBS/ci-bareop.XXXXXX")"
cp "$CI_YML" "$BAREOP_CI"
printf '          run: %s+=5\n' "$WARMUP_KNOB" >>"$BAREOP_CI"
carrier_clean_case "literal operator-assignment stays carrier-clean (knob scan owns it)" "$BAREOP_CI" "$WARMUP_KNOB"
LETPP_CI="$(mktemp "$STUBS/ci-letpp.XXXXXX")"
cp "$CI_YML" "$LETPP_CI"
printf '          run: let %s++\n' "$WARMUP_KNOB" >>"$LETPP_CI"
carrier_clean_case "literal let-increment stays carrier-clean (knob scan owns it)" "$LETPP_CI" "$WARMUP_KNOB"
# Accepted residual, pinned at its boundary. Each EXECUTING shape below
# was verified to REALLY EXECUTE (see the execution proofs after this
# probe) yet carries no knob literal and none of the carrier syntaxes
# above, so every scan stays silent on it by design:
# - fully variable-built content (e.g. `echo "$A" >> $GITHUB_ENV` where
#   the payload is assembled across lines, so even the carrier line
#   carries no marker);
# - describe-only `command -v`/`-V` (never executes);
# - a bare `read` with no assignment target (sets only REPLY, which a
#   pipeline subshell discards anyway, never a knob), including
#   option-only forms (`read -r`, `read -t 5`, `read -p "prompt"` — a
#   multi-word prompt stays loud: quote-stripping merges it with the
#   following word, so the scan cannot tell it from a target);
# - dynamic shell assignments with no literal name: `let $A=...`,
#   `(( $A ... ))`, `env $A=... cmd`, `mapfile -t LINES` (the target
#   array is a lowercase shell variable, never a knob literal).
#   Literal-name forms (`mapfile -t WARMUP_ATTEMPTS`,
#   `(( WARMUP_ATTEMPTS += 5 ))`, `(( WARMUP_ATTEMPTS++ ))`,
#   `WARMUP_ATTEMPTS+=5`, `let WARMUP_ATTEMPTS++`) are NOT residual —
#   they assign the knob, so the KNOB scan rejects them (pinned by the
#   knob negs below). `read` with a target (`read -r X`, `read -a $A`)
#   stays REJECTED — it assigns.
# - quoted separator data (`echo '; source ...'`) and quoted carrier
#   words (`echo 'eval'`, `echo "eval"`, `echo '${!x}'`): quotes are
#   never command positions (pinned by the masking pass, no execution
#   proof needed — `echo` obviously runs).
# A `coproc` prefix with no carrier word is accepted on the same basis
# (no knob literal, no carrier word); the earlier "subshell" rationale
# was wrong — a coproc CAN redirect-append to a file — so acceptance
# rests only on the absence of a knob literal and a carrier word, and
# any `coproc <carrier>` shape is rejected loudly by the scan.
# Literal-name assignments (`export FOO='bar'`, `let FOO=1+2`) are NOT
# residual — they carry the knob literal, so the KNOB scan owns them;
# the carrier scan stays silent on them by design, pinned by the split
# pins above. ci.yml is one short file and every change is PR-reviewed,
# so such a construction would be positive evidence in the diff itself;
# the scan contract covers every form that carries a knob literal plus
# the carrier syntaxes above. This probe pins the boundary: the
# residual shape stays clean under EACH scan (exit 0) — extending the
# scan later must consciously update this probe. Each scan runs on its
# own (no `&&` chain), so a clean knob result cannot mask a carrier or
# flow hit the probe is meant to prove absent.
RESIDUAL_CI="$(mktemp "$STUBS/ci-residual.XXXXXX")"
cp "$CI_YML" "$RESIDUAL_CI"
{
printf "          run: echo \"\$A\" >> \$GITHUB_ENV\n"
printf '          run: command -v source\n'
printf '          run: command -V source\n'
printf '          run: read\n'
printf '          run: date | read\n'
printf '          run: coproc echo hi\n'
printf "          run: A=WARMUP_ATTEMPTS; let \"\$A=1+2\"\\n"
printf "          run: A=WARMUP_ATTEMPTS; (( \$A += 5 ))\\n"
printf "          run: A=WARMUP_ATTEMPTS; env \"\$A=42\" bash -c \"exit 0\"\\n"
printf '          run: printf "a\\nb\\n" | mapfile -t LINES\n'
printf '          run: printf "hi\\n" | { read; }\n'
printf "          run: echo '; source ./env.sh'\n"
printf "          run: echo 'eval'\n"
printf '          run: echo "eval"\n'
printf "          run: echo '\${!x}'\n"
printf '          run: read -r\n'
printf '          run: read -t 5\n'
printf "          run: read -p \"prompt\"\n"
printf '          run: date | read -r\n'
} >>"$RESIDUAL_CI"
residual_script="$(mktemp "$STUBS/residual.XXXXXX")"
cat >"$residual_script" <<'EOF'
k="$(ci_knob_overrides "$1" 2>&1)"; ks=$?
f="$(ci_flow_env_forms "$1" 2>&1)"; fs=$?
c="$(ci_unscannable_forms "$1" 2>&1)"; cs=$?
if ((ks != 0 || fs != 0 || cs != 0)); then echo "FAIL: residual scan crashed (knob=$ks flow=$fs carrier=$cs): [$k$f$c]" >&2; exit 2; fi
hits="$k$f$c"; [[ -z $hits ]]
EOF
residual_out="$(timeout 30 bash "$residual_script" "$RESIDUAL_CI" 2>&1)"
residual_st=$?
if ((residual_st != 0)); then
  FAIL=$((FAIL + 1))
  echo "FAIL: documented residual shape should stay outside the scan contract (exit 0), got $residual_st (out: $residual_out)"
else
  PASS=$((PASS + 1))
fi
# Execution proofs for the accepted residual: every shape above REALLY
# RUNS (the scans stay silent by design, not because the shape is dead
# syntax). Each proof executes the shape with a dynamic name and checks
# the effect; a silent no-op fails here, not silently.
residual_exec="$(mktemp "$STUBS/residualexec.XXXXXX")"
cat >"$residual_exec" <<'EOF'
set -u
A=WARMUP_ATTEMPTS
let "$A=1+2"
[[ ${!A} == 3 ]] || exit 10
(( $A += 5 ))
[[ ${!A} == 8 ]] || exit 11
env "$A=42" bash -c '[[ $WARMUP_ATTEMPTS == 42 ]]' || exit 12
printf 'a\nb\n' | { mapfile -t LINES; [[ ${#LINES[@]} == 2 ]]; } || exit 13
printf 'hi\n' | { read; [[ $REPLY == hi ]]; } || exit 14
printf 'hi\n' | { read -r; [[ $REPLY == hi ]]; } || exit 17
printf 'hi\n' | { read -t 5; [[ $REPLY == hi ]]; } || exit 18
read -p "prompt" <<< "hi" || exit 19
[[ $REPLY == hi ]] || exit 20
command -V echo >/dev/null || exit 15
command -v echo >/dev/null || exit 16
EOF
residual_exec_out="$(timeout 30 bash "$residual_exec" 2>&1)"
residual_exec_st=$?
if ((residual_exec_st != 0)); then
  FAIL=$((FAIL + 1))
  echo "FAIL: residual execution proof failed (exit $residual_exec_st, out: $residual_exec_out): the accepted shape must really execute"
else
  PASS=$((PASS + 1))
fi
rm -f "$residual_exec"

# --- Go waitReady budget pin (TASK-24.2): the Go suites warm the
# database through waitReady/retryReady/readyRound in e2e/readiness.go
# (const attempts, 1s interval, one 10s round timeout), not through
# the shell probes above. Its bound is the `go test -timeout` of the
# CI jobs: an overrun panics the binary loudly (never a silent hang),
# and this pin keeps the warmup alone from consuming that whole
# budget. worst (8 x (10 + 1) = 88s) is read from readiness.go and the
# smallest `-timeout=` from ci.yml itself — including the 2m no-server
# unit job, which is stricter than the waitReady-running jobs need —
# so raising the consts or shortening a timeout fails loudly here.
GO_READY="$(dirname "$0")/readiness.go"
# go_attempts <go_file>: `const attempts = N` from readiness.go.
go_attempts() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local go="$1"
  grep -oE 'const attempts = [0-9]+' "$go" | grep -oE '[0-9]+$'
}
export -f go_attempts
# go_round_timeout <go_file>: seconds in WithTimeout(parent, N*time.Second).
go_round_timeout() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local go="$1"
  grep -oE 'WithTimeout\(parent, [0-9]+\*time\.Second\)' "$go" | grep -oE '[0-9]+' | head -1
}
export -f go_round_timeout
# go_interval_secs <go_file>: seconds in `const interval = time.<Unit>`.
# Only Second/Minute are mapped: any other unit fails the extraction
# loudly, forcing this pin to be updated rather than silently
# under-reading a sub-second sleep as 0.
go_interval_secs() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local go="$1" unit
  unit="$(grep -oE 'const interval = time\.[A-Za-z]+' "$go" | grep -oE 'time\.[A-Za-z]+$')"
  case "$unit" in
  time.Second) printf '1' ;;
  time.Minute) printf '60' ;;
  *) return 1 ;;
  esac
}
export -f go_interval_secs
# go_timeout_min <ci_yml>: smallest `go test -timeout=` in seconds.
# Pure: prints seconds; loud failure when none is found or a value is
# malformed (a missing timeout means the bound this pin assumes is gone).
go_timeout_min() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local ci="$1" tok num unit secs min=""
  while IFS= read -r tok; do
    # Sonar S7679: the loop variable is already named.
    tok="${tok#-timeout=}"
    unit="${tok: -1}"
    num="${tok%?}"
    if [[ ! $num =~ ^[0-9]+$ ]]; then
      echo "FAIL: malformed go test timeout [$tok] in $ci" >&2
      return 1
    fi
    case "$unit" in
    s) secs="$num" ;;
    m) secs="$((num * 60))" ;;
    h) secs="$((num * 3600))" ;;
    *)
      echo "FAIL: unknown go test timeout unit [$tok] in $ci" >&2
      return 1
      ;;
    esac
    if [[ -z $min ]] || ((secs < min)); then min="$secs"; fi
  done < <(grep -oE '\-timeout=[0-9]+[smh]' "$ci")
  if [[ -z $min ]]; then
    echo "FAIL: no go test -timeout found in $ci" >&2
    return 1
  fi
  printf '%s' "$min"
}
export -f go_timeout_min
# compute_go_budget <go_file> <ci_yml>: print "WORST MIN_SECS" or fail
# loudly on ANY extraction failure (same subshell-trap contract as
# compute_budgets: the caller owns the verdict).
compute_go_budget() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local go="$1" ci="$2"
  local g_a g_r g_i g_m v
  g_a="$(go_attempts "$go")"
  g_r="$(go_round_timeout "$go")"
  g_i="$(go_interval_secs "$go")"
  g_m="$(go_timeout_min "$ci")"
  for pair in "go attempts:$g_a" "go round timeout:$g_r" \
    "go interval:$g_i" "go test timeout:$g_m"; do
    v="${pair#*:}"
    if [[ ! $v =~ ^[0-9]+$ ]]; then
      echo "FAIL: Go budget extraction broken for ${pair%%:*} (got [$v])" >&2
      return 1
    fi
  done
  # A zero attempts/round-timeout/test-timeout passes the digit check
  # but under-computes the worst case toward 0 (attempts 0 reads worst
  # 0, and the pin passes vacuously while the real warmup either fails
  # loudly or burns its budget). Reject zero loudly here. The interval
  # is exempt: 0s between rounds is a valid no-sleep warmup, and the
  # mapper never yields 0 for it anyway.
  for pair in "go attempts:$g_a" "go round timeout:$g_r" \
    "go test timeout:$g_m"; do
    v="${pair#*:}"
    if ((10#$v < 1)); then
      echo "FAIL: Go budget extraction found zero ${pair%%:*} (refusing to under-compute toward 0)" >&2
      return 1
    fi
  done
  printf '%s %s\n' "$((g_a * (g_r + g_i)))" "$g_m"
  return 0
}
export -f compute_go_budget
# go_budget_pin <worst> <min>: the warmup alone must fit the smallest
# go test timeout (full budget, not the shell half rule: the timeout
# kill itself is the loud bound, this pin only keeps the warmup from
# eating all of it).
go_budget_pin() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local worst="$1" min="$2"
  if ((worst <= min)); then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: Go waitReady worst case ${worst}s exceeds smallest go test timeout ${min}s"
  fi
  return 0
}
export -f go_budget_pin
if go_line="$(compute_go_budget "$GO_READY" "$CI_YML")"; then
  read -r GO_WORST GO_MIN <<<"$go_line"
else
  FAIL=$((FAIL + 1))
  echo "FAIL: Go budget extraction failed; refusing to compute on garbage"
  GO_WORST=0 GO_MIN=1
fi
echo "budget: Go waitReady worst ${GO_WORST}s vs smallest go test timeout ${GO_MIN}s"
go_budget_pin "$GO_WORST" "$GO_MIN"
# Negative fixtures (strict status 1, timeout-pinned): raised consts
# must fail the budget rule, a deleted const must fail the extraction.
# Pre-fix (no Go pin at all) the child exits 0 and the status-1
# expectation goes red.
neg_go_fixture() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local desc="$1" needle="$2" fr="$3" fci="$4"
  local out st script
  script="$(mktemp "$STUBS/neggo.XXXXXX")"
  cat >"$script" <<'EOF'
FAIL=0; PASS=0
line="$(compute_go_budget "$@")" || exit 1
read -r w m <<<"$line"
go_budget_pin "$w" "$m"
((FAIL == 0))
EOF
  out="$(timeout 60 bash "$script" "$fr" "$fci" 2>&1)"
  st=$?
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: budget fixtures must fail fast, never hang"
  elif ((st != 1)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc must fail with exactly status 1, got $st (out: $out)"
  elif [[ $out != *"$needle"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc output should contain [$needle], got [$out] (status $st)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
sed 's/const attempts = 8/const attempts = 100/' "$GO_READY" >"$FIXD/go-raised.go"
sed '/const attempts = /d' "$GO_READY" >"$FIXD/go-noattempts.go"
neg_go_fixture "raised Go attempts fail the budget rule" "exceeds smallest go test timeout" \
  "$FIXD/go-raised.go" "$CI_YML"
neg_go_fixture "missing Go attempts fail extraction" "extraction broken" \
  "$FIXD/go-noattempts.go" "$CI_YML"
# Zero-value fixtures (TASK-25.4): attempts/round-timeout 0 passes the
# digit check but under-computes the worst case toward 0 (worst 0 and
# worst 8, both far under the 120s bound), so the pin passes vacuously
# while the real warmup either fails loudly or burns its budget. The
# pre-fix shape (digit check only) sails through both.
sed 's/const attempts = 8/const attempts = 0/' "$GO_READY" >"$FIXD/go-zero.go"
neg_go_fixture "zero Go attempts fail extraction" "found zero go attempts" \
  "$FIXD/go-zero.go" "$CI_YML"
sed 's/10\*time\.Second/0*time.Second/' "$GO_READY" >"$FIXD/go-zeroround.go"
neg_go_fixture "zero Go round timeout fails extraction" "found zero go round timeout" \
  "$FIXD/go-zeroround.go" "$CI_YML"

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

# --- k8s warmup body pins (TASK-24.4): the retry loop itself, not
# just its knobs ---
# The knob probes above never execute warm_round: a body that
# swallowed kubectl failures (always-ok warmup) would sail through
# them while a dead apiserver->rine->DB path reports success. These
# probes extract warm_round and its retry loop from the script under
# test itself (never hand-copied, so a rename breaks loudly instead
# of testing a stale copy) and drive them with a stub kubectl — no
# downloads, no server, no DB. Every probe runs under `timeout`.
STUBK="$(mktemp -d "$STUBS/kubectl.XXXXXX")"
cat >"$STUBK/kubectl" <<'EOF'
#!/usr/bin/env bash
# Minimal kubectl shape for the warmup round: delete/create/get/del
# of one ConfigMap. FAIL mode refuses everything (dead DB path); ok
# mode persists one key in the state dir.
set -uo pipefail
mode="${KUBECTL_STUB_MODE:?stub needs KUBECTL_STUB_MODE}"
state="${KUBECTL_STUB_STATE:?stub needs KUBECTL_STUB_STATE}"
if [[ $mode == fail ]]; then
  echo "stub-kubectl: simulated apiserver failure" >&2
  exit 1
fi
verb="${1:?stub needs a verb}"
if [[ $verb == get ]]; then
  if [[ -f $state/created ]]; then printf 'v'; else echo "not found" >&2; exit 1; fi
elif [[ $verb == create ]]; then
  : >"$state/created"
fi
exit 0
EOF
chmod +x "$STUBK/kubectl"
# k8s_warmup_body <fixture_k8s_sh>: the warm_round function plus its
# retry loop, extracted from the script under test.
k8s_warmup_body() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local k8s="$1"
  sed -n '/^warm_round()/,/^}/p' "$k8s"
  sed -n '/^warm_ok=""/,/^fi$/p' "$k8s"
}
export -f k8s_warmup_body
# k8s_body_probe <desc> <want_rc> <needle> [ENV=val ...]: drive the
# extracted body with the stub kubectl; strict status, never via
# timeout.
k8s_body_probe() {
  local desc="$1" want_rc="$2" needle="$3"
  shift 3
  local state script out status
  state="$(mktemp -d "$STUBK/state.XXXXXX")"
  script="$(mktemp "$STUBK/body.XXXXXX")"
  {
    echo 'set -uo pipefail'
    echo 'WARMUP_ATTEMPTS=3'
    echo 'WARMUP_INTERVAL=0'
    echo 'WARMUP_CALL_TIMEOUT=5'
    echo "K=$STUBK/kubectl"
    k8s_warmup_body "$K8S_SH"
  } >"$script"
  out="$(timeout 60 env KUBECTL_STUB_STATE="$state" "$@" bash "$script" 2>&1)"
  status=$?
  if [[ $status -eq 124 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: the warmup body must be bounded, never hang"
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
# Negative: a dead apiserver->rine->DB path must fail loudly after
# exactly 3 attempts, never report success and never hang.
k8s_body_probe "k8s warmup dead DB fails loud" 1 "failed after 3 attempt(s)" \
  KUBECTL_STUB_MODE=fail
# Positive: a live path passes with the warmup named (proves the
# extraction drives the real body rather than a vacuous stub).
k8s_body_probe "k8s warmup live DB passes" 0 "warmup ok:" \
  KUBECTL_STUB_MODE=ok
# Hole shape: the same dead stub against a warmup that swallows
# kubectl failures reports success — the evidence that only the loud
# exhaustion above gates the database. (Always passes; it documents
# the hole the negative probe closes.)
SWALLOW_BODY="$(mktemp "$STUBK/swallow.XXXXXX")"
{
  echo 'set -uo pipefail'
  echo 'WARMUP_ATTEMPTS=3'
  echo 'WARMUP_INTERVAL=0'
  echo 'WARMUP_CALL_TIMEOUT=5'
  echo "K=$STUBK/kubectl"
  k8s_warmup_body "$K8S_SH" | sed 's/|| return 1/|| true/g'
} >"$SWALLOW_BODY"
swallow_state="$(mktemp -d "$STUBK/state.XXXXXX")"
swallow_out="$(timeout 60 env KUBECTL_STUB_STATE="$swallow_state" KUBECTL_STUB_MODE=fail \
  bash "$SWALLOW_BODY" 2>&1)"
swallow_st=$?
if [[ $swallow_st -ne 0 ]] || [[ $swallow_out != *"warmup ok"* ]]; then
  FAIL=$((FAIL + 1))
  echo "FAIL: hole-shape replay: swallowing warmup should succeed while kubectl fails (status $swallow_st, out: $swallow_out)"
else
  PASS=$((PASS + 1))
fi

echo "readiness-guard tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
