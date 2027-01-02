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
# Single pattern source for the knob line scan: the raw line
# hits below and the normalized-synthetic hits both match this.
# shellcheck disable=SC2089 # literal ERE stored for quoted reuse below
KNOB_LINE_RE="(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[[:space:]]*[\"']?[[:space:]]*([:=<]|>>=|<<=|[+*/%&|^]=)|export[[:space:]]+(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$)|\(\([[:space:]]*[^()]*((\+\+|--)[[:space:]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[[:space:]]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=]))[^()]*|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*let([[:space:]]+--)?[[:space:]]+([^;&|#]*[[:space:]]+)?[\"']?([A-Za-z_][A-Za-z0-9_]*=)?((\+\+|--)[[:space:]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[[:space:]]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=]))[\"']?|(^|[;&|(){}:])([ \t]*(if|then|elif|else|while|until|do|!|time([ \t]+(-p|--))*)[^A-Za-z0-9_])?([ \t]*(if|then|elif|else|while|until|do|!|time([ \t]+(-p|--))*)[^A-Za-z0-9_])?[ \t]*let([ \t]+--)?[ \t]+([^;&|#]*[ \t]+)?[\"']?[A-Za-z_][A-Za-z0-9_]*\[([^]]*((\+\+|--)[ \t]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[ \t]*(\+\+|--))[^]]*|[^]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[^A-Za-z0-9_][^]]*|[^]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT))\][\"']?|(mapfile|readarray)([ \t]+([^;&|#<>]*[ \t]+)?|[^A-Za-z0-9_ \t&|;(){}<>#][^;&|#<>]*[ \t]+)(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$)|(\+\+|--)(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)(\[[A-Za-z0-9_+$:{}.() *?-]*\])?([^A-Za-z0-9_]|$)|(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\[[A-Za-z0-9_+$:{}.() *?-]*\][[:space:]]*([-+*/%&|^]?=|>>=|<<=|(\+\+|--))|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*(for|select)[[:space:]]+(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$)|for[[:space:]]*\(\([^()]*((\+\+|--)[[:space:]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[[:space:]]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=]))[^()]*\)\)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*exec[[:space:]]+\{(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\}([^A-Za-z0-9_]|$)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*coproc[[:space:]]+(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*getopts[[:space:]]+[^;&|#]+[[:space:]](READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*printf[[:space:]]+(-[A-Za-z]*v[[:space:]]*((READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|\"(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\"|'(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)')(\[[A-Za-z0-9_+$:{}.() *?-]*\])?|-v((READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|\"(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\"|'(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)'))([^A-Za-z0-9_]|$)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*read([[:space:]]+(-[b-zA-Z]*[dintNpu]([A-Za-z]+|[0-9]+|\"[^\"]*\"|'[^']*')|-[b-zA-Z]*[dintNpu][[:space:]]+(\"[^\"]*\"|'[^']*'|[^[:space:];|&()]+)|-[ABCE-MO-Zbcefghjklmoqrsvwxz]+))*([[:space:]]+--)?([[:space:]]+[^[:space:];|&()-][^[:space:];|&()]*)*[[:space:]]+((READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|\"(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\"|'(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)')([^A-Za-z0-9_]|$)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*read([[:space:]]+(-[b-zA-Z]*[dintNpu]([A-Za-z]+|[0-9]+|\"[^\"]*\"|'[^']*')|-[b-zA-Z]*[dintNpu][[:space:]]+(\"[^\"]*\"|'[^']*'|[^[:space:];|&()]+)|-[ABCE-MO-Zbcefghjklmoqrsvwxz]+))*[[:space:]]+-[A-Za-z]*a[A-Za-z]*[[:space:]]+((READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|\"(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\"|'(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)')([^A-Za-z0-9_]|$)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*read([[:space:]]+(-[b-zA-Z]*[dintNpu]([A-Za-z]+|[0-9]+|\"[^\"]*\"|'[^']*')|-[b-zA-Z]*[dintNpu][[:space:]]+(\"[^\"]*\"|'[^']*'|[^[:space:];|&()]+)|-[ABCE-MO-Zbcefghjklmoqrsvwxz]+))*[[:space:]]+-[A-Za-z]*a((READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)|\"(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\"|'(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)')([^A-Za-z0-9_]|$)|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*[A-Za-z_][A-Za-z0-9_]*\[[^]]*(\+\+|--)(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)[^]]*\]|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*[A-Za-z_][A-Za-z0-9_]*\[[^]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)(\+\+|--)[^]]*\]|(^|[;&|(){}:])([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?([[:space:]]*(if|then|elif|else|while|until|do|!|time([[:space:]]+(-p|--))*)[^A-Za-z0-9_])?[[:space:]]*\{(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)\}(<<<|<<-?|<>|<|>>?|[>&])|[A-Za-z_][A-Za-z0-9_]*\+?=\([^()]*\[[^]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)(\+\+|--|>>=|<<=|[+*/%&|^]=)|((declare|typeset|local)([ \t]+-[A-Za-z]+)*[ \t]+[A-Za-z_][A-Za-z0-9_]*\[[^]]*(READINESS_ATTEMPTS|READINESS_INTERVAL|READINESS_TIMEOUT|WARMUP_ATTEMPTS|WARMUP_INTERVAL|WARMUP_CALL_TIMEOUT)([^A-Za-z0-9_]|$))"
# shellcheck disable=SC2090 # export of a literal pattern is intended
export KNOB_LINE_RE
read -r -d '' SCAN_PROGRAM <<'PYEOF' || true
import os, re
path = os.environ["SCAN_TARGET"]
text = open(path).read().split("\n")
SEPS = set(";|&(){}:")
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
def ifs_ansi(s):
    s = re.sub(r"\$\{IFS[^}]*\}", " ", s)
    return s.replace("$IFS", " ")
def resolved(s):
    return ifs_ansi(ansidecode(s))
# Position x prefix matrix (documented in the function comment above).
#
# Positions (where a carrier word executes): a top-level command segment;
# an eval payload (re-parsed by eval, trap actions included, and
# trap actions re-parse nested evals — recursion through the same
# machinery, dequote re-parse bounded to 4 rounds per payload); a
# `bash`/`sh`/`dash`/`ksh`/`zsh -c` payload (paths and option-taking
# forms included), a visible herestring, and an env --split-string value;
# and the interior of an execution context (backquote, $(...), <(...),
# >(...)), which is queued as its own segment. Re-entered positions
# carry the nested flag, which is how the carrier owns knob-blind spots.
# Bare shells, `-s` stdins, and sudo -s/-i carry invisible code and fail
# closed instead. Backslash-escaped variables inside a re-parsed payload
# or action are the documented residual (see the function comment).
#
# Prefixes stripped before the command word, in any order and repeated:
# VAR=value assignments (quoted values consumed whole), redirections
# (>f, >>f, > f, 2>f, 2>>f, 2>&1, 2>&-, >&2, &>f, <f, < f, <>f, <<<x,
# {FD}>f, {FD}<f, fd-dup and spaced forms), command and options
# (command -p/--, describe-only -v/-V stays clean), builtin, exec and
# options (exec -c/-a NAME/--), the env command (env options plus
# assignments; --split-string values are judged as code, not dropped),
# coproc, time with any -p/-- order, transparent wrappers
# (timeout/nice/sudo/find -exec/stdbuf/setsid/nohup/ionice/taskset/
# flock/xargs: options plus the mandatory duration/find-predicate/file
# consumed, then the remainder runs and is judged; a builtin word under
# them provably fails, so it stays silent; flock -c/--command strings
# are queued as re-entered code), sudo VAR=value assignments, and the
# command-following reserved words if/then/else/elif/while/until/do.
# Attached empty quotes ("", $'', ...) joining the next word are
# transparent; spaced ones are arguments.
# Shell option words (-o OPT, -O/-+o NAME, bare -/+ clusters) are
# consumed the way the shells parse them (verified: -s reads stdin and
# stays silent, -D describes and stays silent); a lone + is
# transparent. This stripping core is AST-identical in the variable
# and carrier scans (pinned by the unification pin in the perf-gate
# suite, which compares parsed syntax trees and ignores comments):
# a one-sided fix re-opens the asymmetry by construction.
#
# A carrier word counts only in command position: quoted separators are
# masked first, so quoted data (`echo '; source'`, `echo 'eval'`) never
# sits in command position and stays clean, while execution contexts
# (`$(...)`/backquotes, which really run) are queued as own segments.
# Shell keywords resolve quoted or not ("eval" runs), but reserved
# words and assignment/redirect structure require unquoted syntax
# ('FOO=1' is a literal command name, not an assignment).
# Cell index (position x rule -> pinning fixture; neg = must flag,
# silent = must stay clean; residual = accepted with a pin below):
# top-level, bare carrier: SOURCE/DOTSRC/EVAL/INDIRECT (neg);
# top-level, keyword/command prefixes (then/do/else/subshell/command/
# builtin/time/coproc/!/brace): THENSRC/DOSRC/ELSESRC/SUBSHELL/SUBDOT/
# CMDSRC/TIMEPSRC/COPROC (neg; knob-owned coproc names at top level),
# coproc-without-carrier (residual); TRAPBRACE lives under trap action
# where its brace-group fixture belongs;
# top-level, env prefix (incl. stacked/quoted values): ENVSRC/QENV/
# ENVREDIR (neg), FOO=1-echo (silent);
# top-level, lead redirect/fd-dup: TRAPREDIR-pattern at top level via
# ENVREDIR, ENV-combined FOO=1 2>f (neg);
# top-level, mid-command redirect: MIDREDIR/MIDREDIRATT (neg),
# REDIRSQ/REDIRDQ/REDIRESC/REDIRLONE (silent);
# top-level, quote-split command word: WBSRC/DQSRC/DQDOTSRC/QEXP/
# QCOPROC/QDECL/QDECLW/PFSPLIT/QEVAL/ANSIEVAL/EVALSPLIT/QSRC (neg),
# QECHOSAFE/BRACEEVAL/FOOECHO (silent);
# eval payload (incl. quote-split eval word): EVAL/EVALSPLIT/TRAPEVAL (neg);
# trap action (same rules as top level): TRAPSRC/TRAPENV/TRAPREDIR/
# TRAPFDDUP/TRAPSPLIT/TRAPSPLITW/TRAPANSI/TRAPANSIACT/TRAPIFS/TRAPIFSSUB/
# TRAPBRACE (neg); trap-action eval/nesting: TRAPEVAL/TRAPSUB/TRAPBQ/
# EVALTRAPSRC/TRAPKWSRC (neg, round-10 lock-ins — the pre-fix scan
# already flags both);
# re-entered knob mechanisms, knob-blind here (quoted) so the carrier
# judges (TRAPFORKNOB/TRAPSELECTKNOB/TRAPEXECFDKNOB/TRAPCOPROCKNOB/
# TRAPGETOPTSKNOB/TRAPLETKNOB/TRAPMAPFILEKNOB neg, round-11 hole-fixes;
# R14TRAPEVALMAPC/R14EVALTRAPMAPC synthesis lock-ins, round-14;
# trap-for/exec-fd knob-clean split pins stay silent by construction);
# subshell re-entry (`bash -c` payloads): SUBSHCODE/SUBLCSHCODE/
# SUBTRAPSRC (neg, round-10 hole-fixes);
# wrapper/shell re-entry (timeout/nice/sudo/find strip to the core;
# shell paths, option-taking shells, env -S values, and herestrings
# re-enter; bare/-s shells and sudo -s/-i fail closed; aliases binding
# carrier vocabulary fail closed): TIMEOUTBASH/NICEBASH/SUDOBASH/
# FINDBASH/TIMEPDEVAL/SHELLPATH/SHELLOPT/ENVSPLIT/HERESHELL/BAREBASH/
# BASHDASHES/SUDOS/SUDOI/ALIASSRC (neg, round-11 hole-fixes);
# export quoted assignment: EXPSQ/EXPSQDD (neg), LITEXP/EXPVALQ (silent);
# declare/readonly literal assignment: DECLX/TRAPREDIR-family (neg),
# object-literal knob forms stay knob-owned (silent split pins);
# knob-literal mechanisms: OVERRIDE/FLOW/EXPORT/INLINE/HEREDOC (neg),
# ARITHPRE/LETPRE/SUBASSIGN/READARR (neg), FORLOOP/SELECT/CFORINC/
# EXECFD/COPROC/GETOPTS/PRINTFV/PRINTFATT/SUBDOLLAR/SUBBLANK/READKNOB/
# READOPT/READDD (neg, round-10 hole-fixes with execution proofs),
# quoted `let` (knob-owned too), quoted/duplicate-key YAML
# forms: QFLOW/BAREFLOW (neg); literal arithmetic/mapfile/operator/let
# assignments (silent split pins proving the knob scan fires);
# round-14 knob cells (neg, hole-fixes with execution proofs):
# R14MAPDQ/R14MAPSQ/R14MAPSPLIT/R14MAPANSI/R14MAPESC (quoted mapfile
# targets), R14READARRQ (quoted readarray), R14LETMULTI (multi-arg
# let-subscript), R14LETDD (dashdash let-subscript), R14ARRLIT
# (array-literal subscript), R14DECLSUB (declaration subscripts),
# R14TRAPFD (trap-action prefixed fd-alloc), R14EVALMAP/R14TRAPMAP
# (quoted mapfile targets in eval payloads and trap actions),
# R14TRAPEVALMAP/R14EVALTRAPMAP (same-shell synthesis lock-ins);
# env-prefixed eval position: R14EVALENV (carrier neg);
# round-14 wrapper cells (carrier neg, hole-fixes with execution
# proofs): R14SETWF/R14SETFW (setsid clusters), R14TASKAC (taskset
# cluster), R14TASKST (cpu-list stride), R14TASKDD (post-`--` mask),
# R14FLOCKXN/R14FLOCKXW (flock clusters); setsid -c/--ctty stay silent
# in RESIDUAL_CI with a no-execution proof (no controlling terminal);
# read with target: READSRC/READPTARG (neg); targetless read: READI/
# READRI plus the residual-block forms (silent, with execution proof);
# flow-mapping form: QFLOW/BAREFLOW (neg, form-level reject).
# accepted carrier residuals (silent): coproc-name source, sudo/timeout
# builtins under wrappers, script-file operands, benign aliases, sudo
# external commands, mid-command brace redirects, bash help,
# backslash-escaped shellcode (each pinned with its reason near the
# pins; NICEBUILTIN/FINDBUILTIN/SCRIPTFILE/SCRIPTREDIR/ALIASBENIGN/
# SUDONORMAL/ECHOFD are round-11 boundary pins).
# round-11 keyword-position knob cells (neg): KWTHENFOR/KWBANGWHILE/
# KWTIMEPD/KWTHENLET/KWIFREAD/KWTHENPRINTFV (keyword-led mechanisms),
# KWBAREFD/KWARITHOR/KWARITHPLAIN/KWARITHINTERIOR/KWLETX/KWLETPLAIN/
# KWMAPFILEN/KWREADARRAYN/KWREADATT/KWIDXPOST/KWCFORINIT/KWCFOROR
# (mechanism gaps); assignment proofs beside each group.
# round-12 prefix x mechanism cells (neg, local table at the R12 block):
# R12-ENV-ATT/R12-REDIR-ATT/R12-FDLT/R12-HERE/R12-CMD-ATT/R12-BLTN/
# R12-COPROC-ATT/R12-KW3/R12-KWLET/R12-KWFIN (R12-BLTN is a lock-in);
# QFLOW/BAREFLOW (neg, form-level reject); R12SILENT residuals (silent,
# with noassign execution proofs).
# round-13 knob cells (neg): R13MAPBARE (bare mapfile target),
# R13FDPFX (env-prefixed fd-alloc evidence), R13LETSUB (let-subscript
# increment), R13READARR (bare readarray, lock-in); R13WRAPSILENT
# (silent): fork/exec wrapper knob reads stay
# knob-clean with a sentinel noassign proof (the child assigns, never
# the parent); wrappers are pinned loud on the variable-call side
# (perf gate), where execution is the verdict.
# round-15 target cells (neg, hole-fixes with execution proofs):
# R15MAPDD (dashdash quoted mapfile), R15MAPRED (redirect quoted
# mapfile), R15MAPREDLIT (redirect literal mapfile), R15MAPQOPT
# (quoted-option mapfile, lock-in — the pre-fix pattern already
# spells it), R15READQ/R15READDQ/R15READAQ (quoted, dashdash-quoted,
# attached-quoted read), R15PRINTQ/R15PRINTAQ (quoted, attached-quoted
# printf -v); invalid mapfile options stay a documented raw-pattern
# over-match (no pin: pre-existing, separate cell) while the shared
# target parser validates and stays silent; trap-position targets:
# R15TRAPMAPDD/R15TRAPMAPRED (carrier neg, nested-parser hole-fixes),
# R15TRAPMAPLIT (carrier neg, hole-fix — the pre-fix carrier scan is
# silent here while the knob scan already flags the literal; post-fix
# the unconditional trap-action canonical emit flags it carrier-loud
# too. The direct `mapfile "-t"` shape stays carrier-silent by split
# ownership: the knob scan owns quoted options at top level).
# round-15 wrapper attached-option cells (carrier neg, hole-fixes with
# execution proofs): R15TOUTK/R15TOUTS (timeout -k5/-sKILL),
# R15NICEN (nice -n-5), R15SUDOU (sudo -uroot), R15XARGSN (xargs -n1);
# COPEVAL (coproc-subshell eval lock-in); taskset attached lists stay
# silent in R15TSKAC0/R15TSKC0 (invalid options, verified tool
# failures with nothing executed). The variable-call side pins the
# round-16 target cells (neg, hole-fixes with execution proofs):
# R16MAPFD/R16READFD (fd-alloc redirect targets), R16PRINTQOPT/
# R16PRINTRED (quoted-option and redirect-prefixed printf -v),
# R16MAPCOMP (compound-word redirect source, lock-in), R16READDD/
# R16READRED/R16READQOPT (readarray dashdash/redirect/quoted-option,
# lock-ins), R16READQOPTQ (readarray quoted target); R16MAPINVAL
# (invalid mapfile option over-match, lock-in — safe direction);
# round-16 wrapper cells (carrier neg, hole-fixes with execution
# proofs): R16WQWORD/R16WQOPT/R16WQSPLIT (quoted/quoted-option/
# quote-split wrapper words), R16WREDIR (wrapper-option redirect),
# R16XXE/R16XXI/R16XXEOF/R16X0C (xargs -e/-i/--eof/-0n1),
# R16SUDOLONG/R16SUDOD/R16SUDOC/R16SUDOA (sudo long/classic forms),
# R16TOUTABBR (timeout abbreviation), R16FINDEXECQ (quoted
# find-exec), R16TRAPPRED/R16SUDOSH/R16SUDOSHD (trap-redirect and
# sudo shell-mode synthesis);
# crash propagation (neg): knob/flow/carrier scans must exit 2 on
# an unscannable target, never a silent pass (scan_crash_case pins);
# call-order meta-pin now covers separator, keyword/bang/time, and
# command-substitution positions besides line starts (assignment-
# prefixed and backquote calls stay a documented residual).
# same attached shapes in the perf gate; call-order meta-pin
# (structural, at the end of this file): every pin helper called here
# must be defined at or before its call site, so a pin can never
# silently skip again (one R15 pin escaped that way before the pin).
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
                spans.append((bq, i))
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
def deblank_bq(line):
    spans = bq_spans(line)
    segs = []
    last = 0
    for a, b in spans:
        segs.append(line[last:a])
        segs.append("`:`")
        last = b + 1
    segs.append(line[last:])
    return "".join(segs), [line[a + 1:b] for a, b in spans]
def split_pieces(s):
    pieces = []
    cur = []
    q = ""
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if q == chr(39):
            cur.append(c)
            if c == chr(39):
                q = ""
            i += 1
        elif q == "\"":
            if c == "\\" and i + 1 < n:
                cur.append(c)
                cur.append(s[i + 1])
                i += 2
            else:
                cur.append(c)
                if c == "\"":
                    q = ""
                i += 1
        else:
            if c == chr(39) or c == "\"":
                q = c
                cur.append(c)
                i += 1
            elif c == "$" and i + 1 < n and s[i + 1] == "{":
                depth = 0
                qq = ""
                while i < n:
                    d = s[i]
                    cur.append(d)
                    if qq:
                        if d == "\\" and i + 1 < n:
                            cur.append(s[i + 1])
                            i += 2
                        elif d == qq:
                            qq = ""
                            i += 1
                        else:
                            i += 1
                    elif d == "\\" and i + 1 < n:
                        cur.append(s[i + 1])
                        i += 2
                    elif d == chr(39) or d == "\"":
                        qq = d
                        i += 1
                    elif d == "{":
                        depth += 1
                        i += 1
                    elif d == "}":
                        depth -= 1
                        i += 1
                        if depth == 0:
                            break
                    else:
                        i += 1
            elif c in SEPS:
                fm = re.match(r"^\{[A-Za-z_][A-Za-z0-9_]*\}(<<<|<<-?|<>|<(?!<)|>>?|[>&])", s[i:]) if c == "{" else None
                if fm:
                    # An fd-allocation redirect (`{K}>f`) is one lexical
                    # unit: splitting its braces destroys the evidence a
                    # nested scan judges, so keep it glued. Other braces
                    # still split (groups, expansions).
                    cur.append(s[i:i + fm.end()])
                    i += fm.end()
                elif c == "&" and (s[i - 1] == ">" if i > 0 else False):
                    cur.append(c)
                    i += 1
                elif c == "&" and i + 1 < n and (s[i + 1].isdigit() or s[i + 1] == "-"):
                    cur.append(c)
                    i += 1
                elif c == ":" and not (i + 1 >= n or s[i + 1] in " \t"):
                    cur.append(c)
                    i += 1
                else:
                    pieces.append("".join(cur))
                    cur = []
                    i += 1
            else:
                cur.append(c)
                i += 1
    pieces.append("".join(cur))
    return pieces
def read_word_raw(s, i):
    n = len(s)
    q = ""
    j = i
    while j < n:
        c = s[j]
        if q:
            if c == "\\" and j + 1 < n:
                j += 2
            elif c == q:
                q = ""
                j += 1
            else:
                j += 1
        elif c == "\\" and j + 1 < n:
            j += 2
        elif c == chr(39) or c == "\"":
            q = c
            j += 1
        elif c in " \t;&|(){}<>#":
            break
        elif c == "$" and j + 1 < n and s[j + 1] == "{":
            depth = 0
            k = j
            qq = ""
            while k < n:
                d = s[k]
                if qq:
                    if d == "\\" and k + 1 < n:
                        k += 2
                    elif d == qq:
                        qq = ""
                        k += 1
                    else:
                        k += 1
                elif d == "\\" and k + 1 < n:
                    k += 2
                elif d == chr(39) or d == "\"":
                    qq = d
                    k += 1
                elif d == "{":
                    depth += 1
                    k += 1
                elif d == "}":
                    depth -= 1
                    k += 1
                    if depth == 0:
                        break
                else:
                    k += 1
            j = k if depth == 0 else n
        else:
            j += 1
    return s[i:j], j
def analyze_word(w):
    out = []
    live = []
    i = 0
    n = len(w)
    sq = False
    dq = False
    while i < n:
        c = w[i]
        if sq:
            if c == chr(39):
                sq = False
            else:
                out.append(c)
                live.append(False)
            i += 1
        elif c == "\\" and i + 1 < n and not dq:
            if not out:
                pass
            out.append(w[i + 1])
            live.append(False)
            i += 2
        elif c == "\\" and i + 1 < n:
            out.append(w[i + 1])
            live.append(True)
            i += 2
        elif c == chr(39) and not dq:
            sq = True
            i += 1
        elif c == "\"" and not sq:
            dq = not dq
            i += 1
        elif c == chr(39):
            out.append(c)
            live.append(True)
            i += 1
        elif c == "\"":
            out.append(c)
            live.append(True)
            i += 1
        else:
            out.append(c)
            live.append(True)
            i += 1
    return "".join(out), live
ASSIGN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
REDIR = re.compile(r"^(?:[0-9]*<<<|[0-9]*>>?|[0-9]*<<-?|[0-9]*<>|[0-9]*<(?![<])|[0-9]*[>&]|&>|\{[A-Za-z_][A-Za-z0-9_]*\}(?:<<<|<<-?|<>|<(?!<)|>>?|[>&]))")
STRIP_ALWAYS = ("builtin", "coproc")
def strip_prefixes(seg, extra_segs):
    while True:
        s = seg.lstrip(" \t")
        if not s:
            return ""
        m = re.match(r"^&[0-9-]+", s)
        if m:
            seg = s[m.end():]
            continue
        # Quoted, split, or backslash-escaped head words that name a
        # command or a quoting-transparent builtin execute identically
        # to bare ones, so they normalize to the bare form and the
        # unchanged branches below judge them: `"timeout"`, `'sudo'`,
        # `time"out"`, `\timeout` enter the same branches as bare
        # words. Reserved words are excluded on purpose: a quoted
        # keyword (`"if"`, `"for"`) is a command lookup, not syntax
        # (`"time"` still strips: the keyword and /usr/bin/time both
        # execute the operand). Anything else quoted (`"FOO=1"`,
        # `">"`, `";"`)
        # stays opaque exactly as before, since quotes change the
        # meaning there. Bare words (raw spelling equal to the
        # dequoted form) skip this block untouched.
        hw, _ = read_word_raw(s, 0)
        if hw and (hw[0] == "'" or hw[0] == '"' or hw[0] == "\\" or '"' in hw or "'" in hw):
            w, j = read_word_raw(s, 0)
            if w:
                d, _ = analyze_word(ansidecode(w))
                if w != d and (d in STRIP_ALWAYS or d in WRAPPERS or d in ("time", "command", "exec", "builtin")):
                    seg = d + s[j:]
                    continue
                if w[0] == "'" or w[0] == '"' or w[0] == "\\":
                    return s
        m = re.match(r"^time(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Any order and repetition of -p/-- (`time -p --`).
            while True:
                dm = re.match(r"^[ \t]+(-p|--)(?=[ \t]|$)", rest)
                if not dm:
                    break
                rest = rest[dm.end():]
            seg = rest
            continue
        m = re.match(r"^!(?=\s*\S)|^!(?=\s*$)", s)
        if m:
            seg = s[m.end():]
            continue
        m = re.match(r"^(?:if|then|else|elif|while|until|do)(?=\s|;|$)", s)
        if m:
            seg = s[m.end():]
            continue
        m = re.match(r"^command(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Consume non-describe options (`-p`, `--`); a describe
            # option (`-v`/`-V` in the cluster) means the rest is never
            # executed, so leave the word for the clean path.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                om = re.match(r"^[ \t]+(-[A-Za-z]+)(?=[ \t]|$)", rest)
                if not om:
                    break
                if "v" in om.group(1) or "V" in om.group(1):
                    return s
                rest = rest[om.end():]
            dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
            if dm:
                rest = rest[dm.end():]
            seg = rest
            continue
        m = re.match(r"^exec(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # exec options: -c/-l clusters, -a with an attached or
            # separate argv0 name, and --. Anything else ends the
            # prefix run; the main loop judges the command word.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                om = re.match(r"^[ \t]+-(c|l)+(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                am = re.match(r"^[ \t]+-a([^ \t]*)(?=[ \t]|$)", rest)
                if am:
                    rest = rest[am.end():]
                    if not am.group(1):
                        stripped = rest.lstrip(" \t")
                        if stripped and stripped[0] not in ";|&(){}":
                            _, j = read_word_raw(stripped, 0)
                            rest = stripped[j:]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            seg = rest
            continue
        m = re.match(r"^timeout(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # timeout options (bare flags, -s/--signal and -k/
            # --kill-after with separate or `=` values, each long
            # resolved through unambiguous prefixes so `--sig=KILL`
            # behaves like --signal), then `--`, then the mandatory
            # duration word; the remainder really runs and is judged
            # normally.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"preserve-status": False,
                                       "foreground": False,
                                       "verbose": False,
                                       "signal": True,
                                       "kill-after": True})
                if lr is not None:
                    rest = lr
                    continue
                # Short -s/-k only here (longs resolve above, including
                # abbreviations); clusters follow below.
                om = re.match(r"^[ \t]+(-s|-k)(=([^ \t;&|(){}]+))?(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    if not om.group(2):
                        rs = rest.lstrip(" \t")
                        if not rs or rs[0] in ";|&(){}":
                            break
                        _, k = read_word_raw(rs, 0)
                        rest = rs[k:]
                    continue
                # Short-option clusters (verified: `-k5`, `-sKILL`,
                # `-vk5` all run the command): `-v` is a bare flag,
                # `-s`/`-k` take the rest of the cluster as an
                # attached value, `=value`, or the next word. Any
                # other letter ends the prefix run clean — an
                # invalid timeout option runs nothing.
                om = re.match(r"^[ \t]+-(?![-])", rest)
                if om:
                    cr = _short_cluster(rest[om.end():], "v",
                                        {"s": True, "k": True},
                                        allow_eq=True)
                    if cr is None:
                        break
                    rest = cr
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if not rs or rs[0] in ";|&(){}":
                return s
            _, k = read_word_raw(rs, 0)
            rs = rs[k:].lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^nice(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # -n with separate, `=` or glued value, --adjustment
            # likewise (unambiguous prefixes resolve too), and compat
            # `-N`; the remainder really runs.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"adjustment": True})
                if lr is not None:
                    rest = lr
                    continue
                # `-n-5` runs (verified): the adjustment may be
                # negative, attached or separate.
                om = re.match(r"^[ \t]+-n(-?[0-9]+)?(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    if not om.group(1):
                        rs = rest.lstrip(" \t")
                        if not rs or rs[0] in ";|&(){}":
                            break
                        _, k = read_word_raw(rs, 0)
                        rest = rs[k:]
                    continue
                om = re.match(r"^[ \t]+-[0-9]+(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^sudo(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Simple non-shell options only; anything else (including
            # -s/-i shell modes, loud at dispatch) returns the segment
            # unchanged. Only a shell (or a further wrapper/env chain)
            # continues: sudo cannot run builtins, so a builtin word
            # here provably fails instead of executing.
            # The scan judges the text against sudo's documented
            # option grammar (any implementation), not the CI
            # runner's own sudo: a flag the runner rejects still
            # strips when classic sudo runs it (`-D`/`--chdir`,
            # `-R`/`--chroot`, `-r`, `-t`, `-T`, `-C` all execute
            # elsewhere), and only options invalid everywhere stay
            # clean (`-c`, `-a`, `-P` exist on no sudo). Describe,
            # list, and edit options (`-V -K -v -l -h -U -e`,
            # `--version`, `--help`, ...) end the run clean.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, _SUDO_LONGS)
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-E|-n|-H)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                # Value options with a separate word: -u/-g (user,
                # group), -p (prompt), -D (chdir), -R (chroot), -r
                # (role), -t (type), -T (command timeout), -C
                # (close-from). Each runs the command on classic
                # sudo, so each strips here even though this image's
                # sudo-rs rejects several of them (pinned).
                om = re.match(r"^[ \t]+(-u|-g|-p|-D|-R|-r|-t|-T|-C)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    rs = rest.lstrip(" \t")
                    if not rs or rs[0] in ";|&(){}":
                        return s
                    _, k = read_word_raw(rs, 0)
                    rest = rs[k:]
                    continue
                # Short-option clusters: `-E -n -H -A -b -S -k`
                # are bare run-through flags; `-u -g -p -D -R -r
                # -t -T -C` take the rest of the cluster as an
                # attached value or the next word. Anything else
                # ends the prefix run clean: `-V`/`-K` exit or
                # refuse with a command, `-v`/`-l` refuse or only
                # list, `-s`/`-i` are shell modes the dispatch
                # judge owns, `-e` edits without executing, `-h`
                # helps, `-U` lists only, and `-c`/`-a`/`-P` are
                # invalid everywhere and run nothing.
                om = re.match(r"^[ \t]+-(?![-])", rest)
                if om:
                    cr = _short_cluster(rest[om.end():], "EnHAbSk",
                                        {"u": True, "g": True,
                                         "p": True, "D": True,
                                         "R": True, "r": True,
                                         "t": True, "T": True,
                                         "C": True})
                    if cr is None:
                        break
                    rest = cr
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            # sudo VAR=... assignments (sudo sets them, then runs the
            # command): consume like env, so `sudo FOO=1 bash -c ...`
            # strips to the shell instead of sailing through clean.
            # Anything else ends the prefix run.
            while True:
                rs2 = rest.lstrip(" \t")
                if not rs2 or rs2[0] in ";|&(){}":
                    break
                am = ASSIGN.match(rs2)
                if not am:
                    break
                j = am.end()
                if j < len(rs2) and rs2[j] in "\"'":
                    _, j = read_word_raw(rs2, j)
                else:
                    while j < len(rs2) and rs2[j] not in " \t;&|(){}":
                        j += 1
                rest = rs2[j:]
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^find(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # Skip find predicates until an -exec/-execdir word in any
            # spelling: find matches the dequoted word, so quoted
            # spellings (`'-exec'`, `-''exec`) are the action too.
            # Only a shell (or wrapper/env chain) continues: find
            # execs externals, so a builtin word here provably fails
            # (verified rc=127).
            found = False
            while True:
                rs = rest.lstrip(" \t")
                if not rs or rs[0] in ";|&(){}":
                    break
                w, k = read_word_raw(rs, 0)
                dw, _ = analyze_word(ansidecode(w))
                if dw == "-exec" or dw == "-execdir":
                    rest = rs[k:]
                    found = True
                    break
                rest = rs[k:]
            if not found:
                return ""
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return ""
        m = re.match(r"^stdbuf(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # stdbuf buffers stdio and runs the command (verified: a
            # shell operand executes, an external runs, a builtin
            # fails): only a shell (or wrapper/env chain) continues;
            # anything else ends the prefix run and is judged as-is.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"output": True, "error": True,
                                       "input": True},
                                vpat={"output": r"[0-9]+[KM]?|[LM]",
                                      "error": r"[0-9]+[KM]?|[LM]",
                                      "input": r"[0-9]+[KM]?|[LM]"})
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-[oei])([0-9]+[KM]?|[LM])?(?=[ \t]|$)", rest)
                if om:
                    if om.group(2) is not None:
                        rest = rest[om.end():]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+[KM]?|[LM])(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^setsid(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # setsid forks the command into a new session (verified: a
            # shell operand executes): only a shell (or wrapper/env
            # chain) continues; anything else is judged as-is. Only
            # options verified to reach the command are consumed:
            # -w/--wait waits (rc 0), -f/--fork forks but still runs
            # the command (rc 0). -c/--ctty fail without a tty
            # (verified rc 1 here and in CI: no controlling terminal),
            # so nothing runs and they end the prefix run clean; the
            # nonexistent --force (verified: "unrecognized option",
            # rc 1) likewise never runs anything.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"wait": False, "fork": False})
                if lr is not None:
                    rest = lr
                    continue
                # Short-option clusters (verified: `setsid -wf cmd`
                # and `setsid -fw cmd` both run the command): every
                # letter must be a wait/fork flag - a cluster carrying
                # anything else (notably `-c`) ends the prefix run
                # clean, since a failing setsid runs nothing.
                om = re.match(r"^[ \t]+-([wf]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^nohup(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # nohup immunizes the command against hangup and runs it:
            # only a shell (or wrapper/env chain) continues; anything
            # else is judged as-is. Redirects between nohup, `--`,
            # and the operand strip through the loop-bottom REDIR
            # rule, so only `--` is consumed here.
            rest = _skip_all_redirs(rest)
            dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
            if dm:
                rest = rest[dm.end():]
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^ionice(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # ionice sets the IO class and runs the command (verified:
            # a shell operand executes): only a shell (or wrapper/env
            # chain) continues; anything else is judged as-is. A value
            # that fails to parse fails ionice itself, so misconsuming
            # one still ends clean.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"class": True,
                                       "classdata": True},
                                vpat={"class": r"[0-3]",
                                      "classdata": r"[0-7]"})
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-c)([0-3])?(?=[ \t]|$)", rest)
                if om:
                    if om.group(2) is not None:
                        rest = rest[om.end():]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-3])(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                om = re.match(r"^[ \t]+(-n)([0-7])?(?=[ \t]|$)", rest)
                if om:
                    if om.group(2) is not None:
                        rest = rest[om.end():]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-7])(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                om = re.match(r"^[ \t]+(-p)(?=[ \t]|$)", rest)
                if om:
                    # -p names a pid to operate on: no command slot
                    # follows, so consume the pid and stop (clean).
                    rv = rest[om.end():].lstrip(" \t")
                    if rv and rv[0] not in ";|&(){}":
                        _, kj = read_word_raw(rv, 0)
                        rest = rv[kj:]
                    return s
                om = re.match(r"^[ \t]+(-t|--ignore)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+--pid=([0-9]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    return s
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^taskset(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # taskset pins affinity and runs the command (verified: a
            # shell operand executes): only a shell (or wrapper/env
            # chain) continues; anything else is judged as-is. -p with
            # a non-numeric word fails taskset itself (a pid lookup),
            # so consuming it still ends clean. A bare hexadecimal
            # mask operand (`taskset 0x1 cmd`, verified rc 0) selects
            # the mask form and the command still runs; it is consumed
            # only before any cpu-list option (after `-c` the next
            # word is the command itself, and consuming it as a mask
            # would hide a real execution failure).
            seen_list = False
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lw, _ = read_word_raw(rest.lstrip(" \t"), 0)
                lw, _ = analyze_word(ansidecode(lw or ""))
                lr = _long_step(rest, {"cpu-list": True,
                                       "all-tasks": False},
                                vpat={"cpu-list": r"[0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*"})
                if lr is not None:
                    rest = lr
                    if (lw or "").startswith("--c"):
                        seen_list = True
                    continue
                # Short-option cluster ending in -c (`-ac`, verified:
                # `taskset -ac 0 cmd` runs): identical to `-a -c`, so
                # rewrite it to the separate form and re-enter the
                # loop, where the list (stride included) is consumed
                # below. A cluster with `c` anywhere else (`-ca`,
                # `-cc`) is not a valid option run and ends clean.
                om = re.match(r"^[ \t]+-(a+c)(?=[ \t]|$)", rest)
                if om:
                    rest = " -c" + rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(-a)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                if not seen_list:
                    mm = re.match(r"^[ \t]+(0[xX][0-9a-fA-F]+|[0-9a-fA-F]*[a-fA-F][0-9a-fA-F]*|[0-9]+)(?=[ \t]|$)", rest)
                    if mm:
                        rest = rest[mm.end():]
                        seen_list = "mask"
                        continue
                # Bare `-c` only: an attached list (`taskset -c0`) is
                # an invalid option (verified: the tool errors and
                # runs nothing), so it must end the prefix run clean
                # instead of stripping through to the payload.
                om = re.match(r"^[ \t]+(-c)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    seen_list = True
                    continue
                om = re.match(r"^[ \t]+(-p)(?=[ \t]|$)", rest)
                if om:
                    # -p operates on a pid: no command slot follows, so
                    # consume the pid and stop (clean).
                    rv = rest[om.end():].lstrip(" \t")
                    if rv and rv[0] not in ";|&(){}":
                        _, kj = read_word_raw(rv, 0)
                        rest = rv[kj:]
                    return s
                om = re.match(r"^[ \t]+--cpu-list=([0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    seen_list = True
                    continue
                om = re.match(r"^[ \t]+--pid=([0-9]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    return s
                om = re.match(r"^[ \t]+--(cpu-list)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+(-[0-9]+(:[0-9]+)?)?(,[0-9]+(-[0-9]+(:[0-9]+)?)?)*)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    seen_list = True
                    continue
                om = re.match(r"^[ \t]+--(pid)(?=[ \t]|$)", rest)
                if om:
                    return s
                om = re.match(r"^[ \t]+(--all-tasks)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    # A mask after `--` (`taskset -- 0x1 cmd`,
                    # verified: the command still runs with that
                    # affinity) selects the mask form and the command
                    # still follows; a bare trailing mask only queries
                    # and ends the run.
                    mm = re.match(r"^[ \t]+(0[xX][0-9a-fA-F]+|[0-9a-fA-F]*[a-fA-F][0-9a-fA-F]*|[0-9]+)(?=[ \t]+[^ \t])", rest)
                    if mm:
                        rest = rest[mm.end():]
                        seen_list = "mask"
                        continue
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^flock(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # flock locks FILE then runs CMD (verified: a post-file -c
            # string runs through the shell). Leading options are
            # skipped (-c/--command captures its code string, which the
            # caller judges as re-entered code); then one FILE word is
            # skipped unless the remainder already starts with a shell
            # (or wrapper/env chain); post-file options and a second
            # -c are handled the same way. Anything else ends the
            # prefix run and is judged as-is.
            def _flock_opts(rv):
                while True:
                    rv = _norm_opt(" " + _skip_all_redirs(rv))
                    # --command (and its unambiguous prefixes) captures
                    # its code like the separate -c form, in `=` and
                    # separate spellings; handled before the generic
                    # long step so the code word is not lost.
                    fw, fk = read_word_raw(rv.lstrip(" \t"), 0)
                    fw, _ = analyze_word(ansidecode(fw or ""))
                    if (fw or "").split("=", 1)[0] in ("--command",
                                                       "--comman",
                                                       "--comma",
                                                       "--comm",
                                                       "--com"):
                        tail = rv.lstrip(" \t")[fk:]
                        if "=" in (fw or ""):
                            code = (fw or "").split("=", 1)[1]
                            if not code:
                                return None
                        else:
                            cw = tail.lstrip(" \t")
                            if not cw or cw[0] in ";|&(){}":
                                return None
                            code, kj = read_word_raw(cw, 0)
                            tail = cw[kj:]
                        extra_segs.append((code, True))
                        rv = tail
                        continue
                    lr = _long_step(rv, {"shared": False,
                                         "exclusive": False,
                                         "unlock": False,
                                         "nonblock": False,
                                         "close": False,
                                         "verbose": False,
                                         "fcntl": False,
                                         "no-fork": False,
                                         "timeout": True,
                                         "conflict-exit-code": True},
                                    vpat={"timeout": r"[0-9]+",
                                          "conflict-exit-code": r"[0-9]+"})
                    if lr is not None:
                        rv = lr
                        continue
                    # Short-option clusters (`-xn`, `-xw 5`, `-w5`):
                    # pure no-argument flags consume; a cluster with
                    # `-w`/`-E` consumes its attached digits or the
                    # numeric next word (a missing value fails flock
                    # itself, verified rc 64: nothing runs); `-c`
                    # captures its code like the separate form.
                    # Anything else ends the option run.
                    om = re.match(r"^[ \t]+-([A-Za-z]{2,})(?=[ \t]|$)", rv)
                    if om:
                        letters = om.group(1)
                        if re.fullmatch(r"[sxuno]+", letters):
                            rv = rv[om.end():]
                            continue
                        m2 = re.fullmatch(r"([sxuno]*)([wE])([0-9]+)", letters)
                        if m2:
                            rv = rv[om.end():]
                            continue
                        m3 = re.fullmatch(r"([sxuno]*)([wE])", letters)
                        if m3:
                            rv2 = rv[om.end():].lstrip(" \t")
                            vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv2)
                            if not vm:
                                return None
                            rv = rv2[vm.end():]
                            continue
                        m4 = re.fullmatch(r"([sxuno]*)(c)(.*)", letters)
                        if m4:
                            rv = rv[om.end():]
                            if m4.group(3):
                                extra_segs.append((m4.group(3), True))
                                continue
                            rv2 = rv.lstrip(" \t")
                            if not rv2 or rv2[0] in ";|&(){}":
                                return None
                            cw, kj = read_word_raw(rv2, 0)
                            extra_segs.append((cw, True))
                            rv = rv2[kj:]
                            continue
                        break
                    om = re.match(r"^[ \t]+(-[sxuno]|--shared|--exclusive|--unlock|--nonblock|--close|--verbose|--fcntl|--no-fork)(?=[ \t]|$)", rv)
                    if om:
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(-[wE])([0-9]+)(?=[ \t]|$)", rv)
                    if om:
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(--timeout=|--conflict-exit-code=)([0-9]+)(?=[ \t]|$)", rv)
                    if om:
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(-[wE]|--timeout|--conflict-exit-code)(?=[ \t]|$)", rv)
                    if om:
                        rv2 = rv[om.end():].lstrip(" \t")
                        vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv2)
                        if not vm:
                            return None
                        rv = rv2[vm.end():]
                        continue
                    om = re.match(r"^[ \t]+(--command)=([^ \t;&|(){}]+)(?=[ \t]|$)", rv)
                    if om:
                        extra_segs.append((om.group(2), True))
                        rv = rv[om.end():]
                        continue
                    om = re.match(r"^[ \t]+(-c|--command)(?=[ \t]|$)", rv)
                    if om:
                        rv2 = rv[om.end():].lstrip(" \t")
                        if not rv2 or rv2[0] in ";|&(){}":
                            return None
                        cw, kj = read_word_raw(rv2, 0)
                        extra_segs.append((cw, True))
                        rv = rv2[kj:]
                        continue
                    dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rv)
                    if dm:
                        rv = rv[dm.end():]
                        break
                    break
                return rv
            rest = _flock_opts(rest)
            if rest is None:
                return s
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            if rs and rs[0] not in ";|&(){}":
                _, kj = read_word_raw(rs, 0)
                rest = _flock_opts(rs[kj:])
                if rest is None:
                    return s
                rs = rest.lstrip(" \t")
                if rs:
                    w, _ = read_word_raw(rs, 0)
                    d, _ = analyze_word(ansidecode(w))
                    if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                        seg = rs
                        continue
            return s
        m = re.match(r"^xargs(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # xargs builds a command line and runs it (verified: a
            # shell operand executes per input line): only a shell (or
            # wrapper/env chain) continues; anything else ends the
            # prefix run and is judged as-is.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                lr = _long_step(rest, {"null": False,
                                       "open-tty": False,
                                       "verbose": False,
                                       "exit": False,
                                       "no-run-if-empty": False,
                                       "delimiter": True,
                                       "replace": True,
                                       "arg-file": True,
                                       "max-args": True,
                                       "max-procs": True,
                                       "max-lines": True,
                                       "max-chars": True,
                                       "eof": True},
                                vpat={"max-args": r"[0-9]+",
                                      "max-procs": r"[0-9]+",
                                      "max-lines": r"[0-9]+",
                                      "max-chars": r"[0-9]+"},
                                optonly=("eof",))
                if lr is not None:
                    rest = lr
                    continue
                om = re.match(r"^[ \t]+(-[0ortx]|--null|--open-tty|--verbose|--exit|--no-run-if-empty)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(-[dnPLIsa])(?=[ \t]|$)", rest)
                if om:
                    if om.group(1) in ("-d", "-I", "-a"):
                        rv = rest[om.end():].lstrip(" \t")
                        if not rv or rv[0] in ";|&(){}":
                            break
                        _, kj = read_word_raw(rv, 0)
                        rest = rv[kj:]
                        continue
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                om = re.match(r"^[ \t]+(--delimiter|--replace|--arg-file)=[^ \t;&|(){}]+(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(--max-args|--max-procs|--max-lines|--max-chars)=([0-9]+)(?=[ \t]|$)", rest)
                if om:
                    rest = rest[om.end():]
                    continue
                om = re.match(r"^[ \t]+(--delimiter|--replace|--arg-file)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    if not rv or rv[0] in ";|&(){}":
                        break
                    _, kj = read_word_raw(rv, 0)
                    rest = rv[kj:]
                    continue
                om = re.match(r"^[ \t]+(--max-args|--max-procs|--max-lines|--max-chars)(?=[ \t]|$)", rest)
                if om:
                    rv = rest[om.end():].lstrip(" \t")
                    vm = re.match(r"^([0-9]+)(?=[ \t]|$)", rv)
                    if not vm:
                        break
                    rest = rv[vm.end():]
                    continue
                # Short-option clusters (verified: `-n1`, `-P2`,
                # `-s100`, `-d,`, `-Ix`, `-Efoo`, `-efoo`,
                # `-rn1` all run the payload): `0 o r t x` are
                # bare flags; `n P L s` take a number (attached
                # or separate, validated as before), `d I a E`
                # take a word, `-e`/`-l` take an optional attached
                # value only (a separate word after `-e` is the
                # command, verified: `xargs -e bash` runs bash),
                # `-i` is a bare flag with an optional attached
                # replace-string (`-iSTR` belongs to -i, while a
                # separate word after `-i` is the command).
                # Anything else ends the prefix run clean — an
                # invalid xargs option (like a `-p` with no tty
                # in CI) runs nothing.
                om = re.match(r"^[ \t]+-(?![-])", rest)
                if om:
                    cr = _short_cluster(
                        rest[om.end():], "0ortx",
                        {"n": True, "P": True, "L": True,
                         "s": True, "d": True, "I": True,
                         "a": True, "E": True, "e": True,
                         "l": True, "i": True},
                        vpat={"n": r"[0-9]+", "P": r"[0-9]+",
                              "L": r"[0-9]+", "s": r"[0-9]+",
                              "l": r"[0-9]*"},
                        optargs=("l", "e", "i"))
                    if cr is None:
                        break
                    rest = cr
                    continue
                dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
                if dm:
                    rest = rest[dm.end():]
                    break
                break
            rs = rest.lstrip(" \t")
            if rs:
                w, _ = read_word_raw(rs, 0)
                d, _ = analyze_word(ansidecode(w))
                if d.rsplit("/", 1)[-1] in SHELLS or d in WRAPPERS:
                    seg = rs
                    continue
            return s
        m = re.match(r"^env(?=\s|$)", s)
        if m:
            rest = s[m.end():]
            # env options (-i, -u/-C/-S with attached or separate
            # values, --opt=val, --argv0/--unset/--chdir/--split-string
            # with separate values, --null/--ignore-environment without)
            # then NAME=assignments, which the main loop consumes next.
            while True:
                rest = _norm_opt(" " + _skip_all_redirs(rest))
                sm = re.match(r"^[ \t]+(-S|--split-string|--split-strin|--split-stri|--split-str|--split-st|--split-s|--split|--spli|--spl|--sp)", rest)
                if sm is not None:
                    # --split-string carries a whole command line: judge
                    # its words as code instead of dropping them
                    # silently. The value is one shell word (quoted
                    # values may nest the other quote kind, so read it;
                    # don't pre-split). The words become argv: each is
                    # judged, and when the first names a command (not
                    # an option or assignment) the words after -S
                    # belong to that command, so the value word is
                    # requeued ahead and option parsing stops instead
                    # of eating `-c`/operands as env options.
                    rv = rest[sm.end():]
                    if rv.startswith("="):
                        rv = rv[1:]
                    rv = rv.lstrip(" \t")
                    if not rv or rv[0] in ";|&(){}<>":
                        rest = rv
                        continue
                    wv = ""
                    while rv and rv[0] not in " \t;|&(){}<>":
                        w, kv = read_word_raw(rv, 0)
                        if not w:
                            break
                        wv += w
                        rv = rv[kv:]
                    if not wv:
                        rest = rv
                        continue
                    rest = rv
                    dqv = outer_dequote(wv)
                    if dqv is not None:
                        wv = dqv
                    sw = _split_words(wv)
                    if sw and not sw[0].startswith("-") and not sw[0].startswith("+") and not ASSIGN.match(sw[0]):
                        rest = " " + wv + rest
                        break
                    continue

                om = re.match(r"^[ \t]+(-[A-Za-z]+|--[A-Za-z0-9-]+)(=[^ \t;&|(){}]+)?(?=[ \t]|$)", rest)
                if not om:
                    break
                opt = om.group(1)
                rest = rest[om.end():]
                letters = opt.lstrip("-")
                if om.group(2):
                    continue
                if len(letters) > 1 and letters[0] in "uCS":
                    continue
                if opt == "--argv0" or any(c in letters for c in "uCS"):
                    if opt == "--null":
                        continue
                    stripped = rest.lstrip(" \t")
                    if stripped and stripped[0] not in ";|&(){}":
                        _, j = read_word_raw(stripped, 0)
                        rest = stripped[j:]
                    else:
                        break
                continue
            dm = re.match(r"^[ \t]+--(?=[ \t]|$)", rest)
            if dm:
                rest = rest[dm.end():]
            seg = rest
            continue
        for kw in STRIP_ALWAYS:
            if s == kw or s.startswith(kw + " ") or s.startswith(kw + "\t"):
                seg = s[len(kw):]
                break
        else:
            am = ASSIGN.match(s)
            if am:
                j = am.end()
                nseg = len(s)
                if j < nseg and (s[j] == "\"" or s[j] == chr(39)):
                    _, j = read_word_raw(s, j)
                else:
                    while j < nseg and s[j] not in " \t;&|(){}<>":
                        if s[j] == "$" and j + 1 < nseg and s[j + 1] == "{":
                            _, j = read_word_raw(s, j)
                        else:
                            j += 1
                seg = s[j:]
                continue
            rm = REDIR.match(s)
            if rm:
                j = rm.end()
                nseg = len(s)
                while j < nseg and s[j] in " \t":
                    j += 1
                if j < nseg and s[j] == "(":
                    depth = 0
                    k = j
                    qq = ""
                    while k < nseg:
                        d = s[k]
                        if qq:
                            if d == "\\" and k + 1 < nseg:
                                k += 2
                            elif d == qq:
                                qq = ""
                                k += 1
                            else:
                                k += 1
                        elif d == "\\" and k + 1 < nseg:
                            k += 2
                        elif d == chr(39) or d == "\"":
                            qq = d
                            k += 1
                        elif d == "(":
                            depth += 1
                            k += 1
                        elif d == ")":
                            depth -= 1
                            k += 1
                            if depth == 0:
                                break
                        else:
                            k += 1
                    extra_segs.append((s[j + 1:k - 1] if depth == 0 else s[j + 1:], False))
                    seg = s[k:] if depth == 0 else ""
                    continue
                if j < nseg and s[j] == "&" and j + 1 < nseg and (s[j + 1].isdigit() or s[j + 1] == "-"):
                    j += 1
                    if j < nseg and s[j] == "-":
                        j += 1
                    else:
                        while j < nseg and s[j].isdigit():
                            j += 1
                elif j < nseg and s[j] not in " \t;&|(){}":
                    _, j = read_word_raw(s, j)
                seg = s[j:]
                continue
            return s
        continue
def outer_dequote(s):
    t = s.strip(" \t")
    if len(t) >= 2 and t[0] == t[-1] and (t[0] == chr(39) or t[0] == "\""):
        q = t[0]
        depth = 0
        i = 0
        n = len(t)
        ok = True
        while i < n:
            c = t[i]
            if c == "\\" and i + 1 < n and q == "\"":
                i += 2
            elif c == q:
                depth += 1
                if depth == 2 and i != n - 1:
                    ok = False
                    break
                i += 1
            else:
                i += 1
        if ok and depth == 2:
            return t[1:-1]
    return None

CARRIERS = ("eval", "source", ".")
DECLSY = ("declare", "typeset", "local")
# Knob literals, duplicated from the ci_knob_overrides grep (which owns
# literal detection): the carrier scan only consults them to tell a
# quote-wrapped assignment (`export 'K=1'`) from a quoted value
# (`export K='bar'`, which stays carrier-clean).
KNOBS = ("READINESS_ATTEMPTS", "READINESS_INTERVAL", "READINESS_TIMEOUT",
         "WARMUP_ATTEMPTS", "WARMUP_INTERVAL", "WARMUP_CALL_TIMEOUT")
KNOB_QUOTED_ASSIGN = re.compile(
    "['\"][^'\"\\\\]*(?:" + "|".join(KNOBS) + ")\\s*=")
# A command word that dequotes to shell vocabulary but is not spelled
# literally is an obfuscation attempt: quote-split keywords are inert
# in bash (reserved words need literal spelling, verified: cop''roc,
# i''f and ti''me all fail with "command not found"), yet the scan
# refuses to certify intent-by-spelling and fails loud. Quote-split
# builtins (s''ource, e''val, c''ommand, t''rap) really execute, so
# both halves of the class are loud through this one rule. Plain
# data words ('echo', quoted paths) dequote outside this set and stay
# clean, as do unobfuscated words (raw spelling equals dequoted form).
LOUD_DEQUOTED = ("eval", "source", ".", "command", "builtin", "coproc",
                 "time", "declare", "typeset", "local", "readonly",
                 "export", "trap", "read", "printf", "let", "mapfile",
                 "readarray", "if", "then", "else", "elif", "fi",
                 "while", "until", "do", "done", "case", "function",
                 "select", "for")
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
        elif c == "$" and j + 1 < n and s[j + 1] == "{":
            w, j = read_word_raw(s, j)
            parts.append(w)
        else:
            parts.append(c)
            j += 1
    return "".join(parts), j
def read_target_live_dollar(s, start):
    # A `$` inside a read target is indirection (`read "$b"`,
    # `read -a $arr`): the shell expands it to the real variable
    # name and assigns it. Single-quoted or backslash-escaped `$`
    # (`read '$b'`) is a literal name the shell rejects, never an
    # assignment. analyze_word's liveness flags tell the two apart.
    raw, _ = read_word_raw(s, start)
    d, lv = analyze_word(raw)
    return any(c == "$" and live for c, live in zip(d, lv))
def read_has_target(rest):
    OPTARGS = set("adinNptu")
    NOARGS = set("ers")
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
        tstart = i
        word, i = read_word(rest, tstart)
        if opts and len(word) > 1 and word[0] == "-" and word != "--" and re.match(r"^[A-Za-z0-9_-]+$", word[1:]):
            body = word[1:]
            k = 0
            bad = False
            while k < len(body):
                c = body[k]
                if c in NOARGS:
                    k += 1
                elif c in OPTARGS:
                    if c == "a" and k + 1 < len(body):
                        return bool(re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", body[k + 1:]))
                    if k + 1 < len(body):
                        k = len(body)
                    else:
                        while i < n and rest[i] in " \t":
                            i += 1
                        if i >= n or rest[i] in ";|&()#":
                            return False
                        astart = i
                        arg, i = read_word(rest, astart)
                        if c == "a":
                            if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", arg):
                                return True
                            if "$" in arg and read_target_live_dollar(rest, astart):
                                return True
                            return False
                    k = len(body)
                else:
                    bad = True
                    break
            if bad:
                return False
            continue
        if opts and word == "--":
            opts = False
            continue
        opts = False
        if re.match(r"^[0-9]*[<>]+", word):
            if re.match(r"^[0-9]*[<>]+$", word):
                while i < n and rest[i] in " \t":
                    i += 1
                if i >= n or rest[i] in ";|&()#":
                    continue
                _, i = read_word(rest, i)
            continue
        if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", word):
            return True
        # A live `$` in a read target is indirection (execution-proved:
        # `read "$b"` / `read -a $arr` assign through the expansion),
        # so the carrier scan fails loud. A single-quoted or escaped
        # `$` is a literal name the shell rejects and stays silent.
        if "$" in word and read_target_live_dollar(rest, tstart):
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
def first_word_of(core):
    s = core.lstrip(" \t")
    if not s:
        return "", None, ""
    w, j = read_word_raw(s, 0)
    d, lv = analyze_word(w)
    return d, lv, s[j:]
def _nested_arith_has_knob_assign(text):
    # An arithmetic context assigning a knob literal: ++/-- either
    # side, or a plain/compound assignment operator. Bare reads
    # (`(( K ))`, `(( x + K ))`, comparisons) stay clean.
    for k in KNOBS:
        if re.search(r"(^|[^A-Za-z0-9_])(\+\+|--)[ \t]*" + k + r"([^A-Za-z0-9_]|$)", text):
            return True
        if re.search(r"(^|[^A-Za-z0-9_])" + k + r"[ \t]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=])", text):
            return True
        if re.search(r"(^|[^A-Za-z0-9_])" + k + r"\[[^\]]*\][ \t]*(\+\+|--|>>=|<<=|[+*/%&|^]?=[^=])", text):
            return True
    return False
def _short_cluster(r2, flags, args, allow_eq=False, vpat=None,
                   optargs=()):
    # One short-option cluster for the shared wrapper prefix core:
    # r2 starts just after the leading `-`. Flag letters continue
    # (digits included: xargs `-0` is a flag, so `-0n1` must parse),
    # an argument letter consumes the rest of its cluster word as
    # an attached value (validated against vpat when one is given
    # for that letter) or — when the cluster ends there — `=value`
    # (only when allow_eq: timeout spells `-k=5`, sudo never does),
    # else the next whitespace-separated word. Letters in optargs
    # (xargs `-l`: deprecated, value optional) consume an attached
    # value but never a spaced one. Returns the remainder after
    # the consumed option run, or None when the cluster is invalid
    # or a value is missing: the command itself fails there, so
    # nothing runs and the caller ends its prefix run clean. args
    # maps each value-taking letter to True (any value) —
    # validation lives in vpat, so callers that never validated
    # (timeout durations, sudo names) stay exactly as lenient as
    # their spaced forms already are.
    m = re.match(r"^([A-Za-z0-9]+)", r2)
    if not m:
        return None
    letters = m.group(1)
    after = r2[m.end():]
    for j, c in enumerate(letters):
        if c in flags:
            continue
        if c in args:
            restw = letters[j + 1:]
            if restw:
                m2 = re.match(r"^([^ \t;&|(){}]*)", after)
                val = restw + m2.group(1)
                tail = after[m2.end():]
            elif allow_eq and after.startswith("="):
                m2 = re.match(r"^=([^ \t;&|(){}]+)", after)
                if not m2:
                    return None
                val = m2.group(1)
                tail = after[m2.end():]
            elif after == "" or after[0] in " \t":
                if c in optargs:
                    return after
                rv = after.lstrip(" \t")
                if not rv or rv[0] in ";|&(){}":
                    return None
                vw, kj = read_word_raw(rv, 0)
                pat = (vpat or {}).get(c)
                if pat is not None and not re.fullmatch(pat, vw):
                    return None
                return rv[kj:]
            elif after[0] in ";|&(){}":
                return None
            else:
                m2 = re.match(r"^([^ \t;&|(){}]+)", after)
                val = m2.group(1)
                tail = after[m2.end():]
            pat = (vpat or {}).get(c)
            if pat is not None and not re.fullmatch(pat, val):
                return None
            return tail
        return None
    return after
def _long_opt(word, table):
    # GNU long-option resolution against {name: takes_value}: `--sig=KILL`
    # resolves to --signal, `--user root` to --user with a separate
    # value, `--eof=X` to --eof with an attached value. Returns
    # (name, value, need_separate) or None when the word is not a long
    # option, matches nothing, or is ambiguous (`--e` could be --eof or
    # --exit): the shell would fail or misparse there, so the caller
    # ends its prefix run clean. `=` with an empty value counts as no
    # value (`--eof=` disables); a separate word is consumed only when
    # the option takes a value and none was attached.
    if not word.startswith("--") or word == "--":
        return None
    body = word[2:]
    if "=" in body:
        stem, eqval = body.split("=", 1)
        attached = True
    else:
        stem, eqval, attached = body, None, False
    cands = [n for n in table if n.startswith(stem)]
    if len(cands) != 1:
        return None
    name = cands[0]
    if not table[name]:
        if attached:
            return None
        return name, None, False
    if attached:
        return name, eqval, False
    return name, None, True
def _skip_redirs(r2):
    # Skip one shell redirect prefix unit the way the shell reads it:
    # an op (`>`, `2>`, `>>`, `<<<`, `>&`, `2>&1`, `<>`, `&>`, ...),
    # an fd-allocation target (`{fd}>file`, `{fd}<>file`), or a bare
    # fd-dup target (`&1`), each with its optional single source word
    # (quoted, split, or compound — read as one word exactly like the
    # shell), or a process substitution (`<(...)`, `>(...)`) with
    # balanced quotes and parens. Returns the remainder, or None when
    # no complete redirect unit leads: the caller leaves its text
    # alone then, so an incomplete redirect never hides a command.
    s = r2.lstrip(" \t")
    m = re.match(
        r"^([0-9]*<>|[0-9]*>>?|[0-9]*<<<|[0-9]*<<-?|[0-9]*<<?|[0-9]*>|&>>?|>&[0-9-]*|<&[0-9-]*|[0-9]+>&[0-9-]*|[0-9]+<&[0-9-]*)",
        s)
    if m:
        s = s[m.end():].lstrip(" \t")
        op = m.group(1)
        if op.startswith("&"):
            w, kj = read_word_raw(s, 0)
            if not w:
                return None
            return s[kj:].lstrip(" \t")
        if re.match(r"^&[0-9-]*", s):
            return re.sub(r"^&[0-9-]*", "", s).lstrip(" \t")
        if s.startswith("<(") or s.startswith(">("):
            depth = 1
            k = 2
            qq = ""
            n2 = len(s)
            while k < n2:
                ch = s[k]
                if qq:
                    if ch == "\\" and k + 1 < n2:
                        k += 2
                    elif ch == qq:
                        qq = ""
                        k += 1
                    else:
                        k += 1
                elif ch == "\\" and k + 1 < n2:
                    k += 2
                elif ch == "'" or ch == '"':
                    qq = ch
                    k += 1
                elif ch == "(":
                    depth += 1
                    k += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0:
                        break
                    k += 1
                else:
                    k += 1
            else:
                return None
            return s[k + 1:].lstrip(" \t")
        w, kj = read_word_raw(s, 0)
        if not w:
            return None
        return s[kj:].lstrip(" \t")
    m = re.match(r"^\{[A-Za-z_][A-Za-z0-9_]*\}[0-9]*(<>|>>?|<<-?|<<<|<|>|&>>?|>&[0-9-]*|<&[0-9-]*)", s)
    if m:
        rest = s[m.end():].lstrip(" \t")
        if re.match(r"^(&>>?|>&[0-9-]*|<&[0-9-]*)$", m.group(1)):
            return rest
        w, kj = read_word_raw(rest, 0)
        if not w:
            return None
        return rest[kj:].lstrip(" \t")
    return None
def _skip_all_redirs(r2):
    # Every leading redirect prefix unit, in a row: wrappers accept
    # redirects between their word, their options, and their operand
    # (`timeout >f -k5`, `-k5 >f bash`), and each skips exactly like
    # the shell. An incomplete trailing redirect stops the skip, so
    # the caller judges the remainder instead of hiding the command.
    while True:
        nr = _skip_redirs(r2)
        if nr is None or nr == r2:
            return r2
        r2 = nr
def _norm_opt(rest):
    # One in-place normalization for an option word: a quoted,
    # split, or backslash-escaped spelling of a single `-`-led word
    # (`"-k5"`, `-"v"`, `\-n`) rewrites to its dequoted form so the
    # unchanged option regexes below match it. Only single words
    # starting with `-` rewrite: quoted redirects (`">"`), values,
    # and data never do, and a dequoted form holding whitespace
    # (`"-k 5"`) is left alone for the value logic to consume.
    lead = rest[:len(rest) - len(rest.lstrip(" \t"))]
    rs = rest[len(lead):]
    if not rs:
        return rest
    w, k = read_word_raw(rs, 0)
    if not w or (w[0] != "'" and w[0] != '"' and w[0] != "\\"):
        return rest
    dw, _ = analyze_word(ansidecode(w))
    if not dw or not dw.startswith("-") or any(c in dw for c in " \t"):
        return rest
    return lead + dw + rs[k:]
def _split_words(text):
    # Whitespace-split honoring quotes: the `env -S` string becomes
    # argv words exactly like the shell splits them (quoted spans
    # stay whole; separators stay inside words for the code judge).
    out = []
    i = 0
    n = len(text)
    while i < n:
        while i < n and text[i] in " \t":
            i += 1
        if i >= n:
            break
        w, k = read_word_raw(text, i)
        if not w:
            break
        dw, _ = analyze_word(ansidecode(w))
        out.append(dw if dw else w)
        i = k
    return out
def _long_step(rest, table, vpat=None, optonly=()):
    # One GNU long option at the head of rest: unambiguous-prefix
    # resolution through _long_opt (`--sig=KILL` is --signal), with
    # an attached `=value` or a separate value word consumed when
    # the option takes one. Returns the new rest, or None when no
    # long option leads or its value is missing/invalid: the shell
    # fails there, so the caller ends its prefix run clean. A value
    # pattern (vpat) validates numeric operands the way the old
    # exact regexes did; callers without one stay as lenient as
    # their spaced forms already are. Names in optonly (xargs
    # `--eof`) take an attached `=value` only and never a separate
    # word: a separate word after them is the command, exactly
    # like the shell.
    rs = rest.lstrip(" \t")
    w, k = read_word_raw(rs, 0)
    if not w:
        return None
    dw, _ = analyze_word(ansidecode(w))
    r = _long_opt(dw or "", table)
    if r is None:
        return None
    name, val, need = r
    tail = rs[k:]
    pat = (vpat or {}).get(name)
    if val is not None:
        if pat is not None and not re.fullmatch(pat, val):
            return None
        return tail
    if name in optonly:
        return tail
    if need:
        rv = tail.lstrip(" \t")
        if not rv or rv[0] in ";|&(){}":
            return None
        vw, kj = read_word_raw(rv, 0)
        if pat is not None and not re.fullmatch(pat, vw):
            return None
        return rv[kj:]
    return tail


def _mapfile_knob_target(rest):
    # Target word of a mapfile/readarray command, dequoted the way the
    # shell reads it: ANSI-C quoting resolves first, then quotes,
    # quote-splits, and backslash escapes. Returns (dequoted, raw);
    # ("","") when no target word is present. Used by the nested
    # carrier branch, the top-level obfuscated-target rule, and the
    # knob synth canonicalizer — one parser for all three, so a fix
    # in one place reaches every judge.
    # Skipped the way the shell skips them, in order: redirect
    # prefixes through the shared skipper (op plus one source word —
    # quoted, split, or compound — self-contained fd-dups like `2>&1`,
    # fd-allocation units like `{fd}>f`, process substitutions), a
    # bare `--` end-of-options, and option clusters — each option word
    # dequoted first, so quoted spellings (`"-t"`, `-''t`) behave
    # exactly like bare ones, and an unknown option letter fails the
    # whole command (returns silent: nothing is assigned). An option
    # letter taking an argument consumes the rest of its cluster as
    # an attached value, else the next word.
    r2 = rest.lstrip(" \t")
    while True:
        # Redirect prefixes (op plus one source word, self-contained
        # fd-dups, fd-allocation units, process substitutions) skip
        # through the shared skipper — one mechanism for every judge,
        # so `{fd}>f`, `2>&1`, and compound source words behave exactly
        # like bare `>f`. An incomplete redirect ends the search
        # silent: the command itself is broken and assigns nothing.
        nr = _skip_redirs(r2)
        if nr is not None and nr != r2:
            r2 = nr
            continue
        if r2 == "--" or r2.startswith("-- ") or r2.startswith("--\t"):
            r2 = r2[2:].lstrip(" \t")
            continue
        w, kj = read_word_raw(r2, 0)
        if not w:
            break
        dw, _ = analyze_word(ansidecode(w))
        m = re.match(r"^-([A-Za-z]+)(.*)$", dw or "")
        if not m:
            break
        letters, attached = m.group(1), m.group(2)
        r2 = r2[kj:].lstrip(" \t")
        ok = True
        arg_taken = False
        for k, c in enumerate(letters):
            if c == "t":
                continue
            if c in "dnOscCu":
                if k + 1 < len(letters) or attached:
                    pass
                else:
                    if not r2 or r2[0] in ";|&(){}":
                        return "", ""
                    _, aj = read_word_raw(r2, 0)
                    r2 = r2[aj:].lstrip(" \t")
                arg_taken = True
                break
            ok = False
            break
        if not ok or (attached and not arg_taken):
            return "", ""
        continue
    w2, _ = read_word_raw(r2, 0)
    if not w2:
        return "", ""
    dd, _ = analyze_word(ansidecode(w2))
    return dd, w2
def _printf_knob_target(rest):
    # Target word of a `printf -v` command, dequoted the way the shell
    # reads it: redirect prefixes skip through the shared skipper,
    # each option word is dequoted first (so `"-v"`, `-''v`, and
    # `>f -v` behave exactly like bare `-v`), and `-v` takes its
    # target attached (`-vK`) or as the next word. Returns (dequoted,
    # raw); ("","") when no `-v` target is present. Used by the nested
    # carrier branch, the top-level printf rule, and the knob synth
    # canonicalizer — one parser for all three, so a fix in one place
    # reaches every judge.
    r2 = rest.lstrip(" \t")
    while True:
        nr = _skip_redirs(r2)
        if nr is not None and nr != r2:
            r2 = nr
            continue
        break
    w, kj = read_word_raw(r2, 0)
    if not w:
        return "", ""
    dw, _ = analyze_word(ansidecode(w))
    m = re.match(r"^-([A-Za-z]*v)(.*)$", dw or "")
    if not m:
        return "", ""
    letters, attached = m.group(1), m.group(2)
    if attached:
        dd, _ = analyze_word(ansidecode(attached))
        return dd, attached
    r2 = r2[kj:].lstrip(" \t")
    w2, _ = read_word_raw(r2, 0)
    if not w2:
        return "", ""
    dd, _ = analyze_word(ansidecode(w2))
    return dd, w2
def carrier_hit_on_core(core, nested=False):
    d, lv, rest = first_word_of(core)
    if nested:
        # Re-entered payloads only (trap/eval/shell/wrapper/herestring/
        # env -S): the knob text scan is blind inside quotes, so the
        # carrier judges the literal knob mechanisms the knob scan owns
        # at file-text statement positions. Anything else falls through
        # to the shared checks below (never silenced here, so eval and
        # shell re-entry still fire from nested positions).
        if d in ("for", "select"):
            rw = rest.lstrip(" \t")
            if rw.startswith("(("):
                if _nested_arith_has_knob_assign(rw):
                    return True
            else:
                w2, _ = read_word_raw(rw, 0)
                dd, _ = analyze_word(w2)
                if dd in KNOBS:
                    return True
        elif d == "getopts":
            r2 = rest.lstrip(" \t")
            _, k1 = read_word_raw(r2, 0)
            w3, _ = read_word_raw(r2[k1:].lstrip(" \t"), 0)
            dd, _ = analyze_word(w3)
            if dd in KNOBS:
                return True
        elif d == "let":
            if _nested_arith_has_knob_assign(rest):
                return True
        elif d in ("mapfile", "readarray"):
            dd, _ = _mapfile_knob_target(rest)
            if dd in KNOBS:
                return True
        elif d == "printf":
            # The shared printf parser resolves the `-v` target in
            # every spelling (attached `-vK`, separate `-v K`,
            # quoted `"-v" "K"`, redirect-prefixed `>f -v K`): in a
            # nested payload the line scan cannot see the name, so a
            # knob target flags here. Top level stays as-is (the knob
            # scan owns literal knobs there; see the split pins).
            dd, w2 = _printf_knob_target(rest)
            if dd in KNOBS:
                return True
        elif core.lstrip(" \t").startswith("(("):
            if _nested_arith_has_knob_assign(core):
                return True
    if d in ("mapfile", "readarray"):
        # Top-level literally-spelled targets are the knob scan's own
        # (silent split pin): only an obfuscated spelling — the raw
        # word differing from its dequoted form — flags here, since
        # the knob line scan is blind to it. Anything else falls
        # through to the shared checks below.
        dd, w2 = _mapfile_knob_target(rest)
        if dd in KNOBS and w2 != dd:
            return True
    if d == "alias":
        # An alias binding carrier vocabulary (`alias s=source`)
        # smuggles later uses past the command-position scan.
        for val in alias_values(core):
            dq = outer_dequote(val)
            probe = dq if dq is not None else val
            w2, _ = read_word_raw(probe, 0)
            dd, _ = analyze_word(w2)
            if dd in CARRIERS or dd.rsplit("/", 1)[-1] in SHELLS:
                return True
        return False
    if sudo_shell_mode(core):
        return True
    if d in CARRIERS:
        return True
    if d == "printf":
        # A separate `-v` option in any spelling (bare, quoted,
        # redirect-prefixed) flags whatever the target names; an
        # attached `-vK` flags only when obfuscated (raw word
        # differing from its dequoted form, mirroring the mapfile
        # rule above) and knob — a literal knob stays knob-owned
        # (split pin). A bare `printf -v` with no target word
        # errors out and assigns nothing, so it stays silent.
        r2 = rest
        while True:
            nr = _skip_redirs(r2)
            if nr is None or nr == r2:
                break
            r2 = nr
        w, _ = read_word_raw(r2.lstrip(" \t"), 0)
        dw, _ = analyze_word(ansidecode(w or ""))
        if re.fullmatch(r"-[A-Za-z]*v", dw or ""):
            return True
        dd, w2 = _printf_knob_target(rest)
        if dd in KNOBS and w2 != dd:
            return True
        return False
    if d == "read":
        return read_has_target(rest)
    if d in DECLSY:
        r = rest.split("#")[0]
        if re.search(r"(?:^|\s)--?(?:[A-Za-z]*[nx])(?![A-Za-z])", " " + r):
            return True
        if "=" in r:
            return True
        return False
    if d == "readonly":
        if "=" in rest.split("#")[0]:
            return True
        return False
    if d == "export":
        r = rest.split("#")[0]
        r = re.sub(r"(?:^|\s)--(?=\s|$)", " ", r, count=1)
        if re.match(r'\s*"', r):
            return True
        if "$" in r:
            return True
        # A quote-wrapped assignment (`export 'K=1'`, `export -- "K=1"`)
        # hides the knob name from naive literal scans, so the carrier
        # scan fails loud too. A quoted VALUE (`export K='bar'`, pinned
        # carrier-clean below) carries no knob assignment and stays
        # clean, as does a quoted non-knob name (`export FOO='K=V'`
        # never assigns K).
        if KNOB_QUOTED_ASSIGN.search(r):
            return True
        return False
    return None
def first_obfuscated(core):
    s = core.lstrip(" \t")
    if not s:
        return False
    w, _ = read_word_raw(s, 0)
    if not w:
        return False
    d, _ = analyze_word(w)
    return w != d and d in LOUD_DEQUOTED
def midredir_hit(core, nested=False):
    # A mid-command unquoted redirect (`echo a > f source ...`,
    # attached `a>f`, fd-dups `2>&1`) performs a filesystem side effect
    # the scan cannot bound, so with a carrier word later on the same
    # segment the scan fails loud instead of certifying the trailing
    # words as mere arguments. Quoted or escaped operators (`'>f'`,
    # `">f"`, `\>f`) are data and never arm the rule, and a quoted
    # trailing word (`> f 'source'`) stays an argument, so quoted data
    # stays clean. A lone redirect (`echo a > f`) with no carrier word
    # after it stays clean, matching the previous scan.
    s = core.lstrip(" \t")
    if not s:
        return False
    _, j = read_word_raw(s, 0)
    n = len(s)
    i = j
    redir = False
    while i < n:
        c = s[i]
        if c == chr(39) or c == '"':
            _, i = read_word_raw(s, i)
            continue
        if c == "\\" and i + 1 < n:
            i += 2
            continue
        if c == "<" or c == ">":
            redir = True
            i += 1
            continue
        if c in " \t":
            i += 1
            continue
        w, k = read_word_raw(s, i)
        if not w:
            i += 1
            continue
        if not redir:
            i = k
            continue
        if "'" in w or '"' in w or "\\" in w:
            i = k
            continue
        if carrier_hit_on_core(s[i:], nested) is True:
            return True
        i = k
    return False
_NESTED_BND = r"(?:^|[;&|(){}:])(?:[ \t]*(?:if|then|elif|else|while|until|do|!|time(?:[ \t]+(?:-p|--))*)(?=[^A-Za-z0-9_])){0,2}[ \t]*"
def _nested_stripped_shape(seg):
    # Nested fd-allocations and coproc names are consumed by shared
    # prefix stripping (`coproc` is a subshell prefix; `{K}>f` is a
    # lead redirect), so the stripped core carries no evidence. Judge
    # them here from the segment: `exec {K}>f` (or bare `{K}>f`) and
    # `coproc K` assign a knob literal in the re-entered shell.
    if re.search(_NESTED_BND + r"(?:exec[ \t]+)?\{(?:" + "|".join(KNOBS) + r")\}(<<<|<<-?|<>|<|>>?|[>&])", seg):
        return True
    if re.search(_NESTED_BND + r"coproc[ \t]+(?:" + "|".join(KNOBS) + r")(?![A-Za-z0-9_])", seg):
        return True
    return False
def seg_hits_carrier(seg, extra_segs, depth, reparse, nested=False):
    if nested and _nested_stripped_shape(seg):
        return True
    core = strip_prefixes(seg, extra_segs)
    if not core:
        return False
    if first_obfuscated(core):
        return True
    hit = carrier_hit_on_core(core, nested)
    if hit is True:
        return True
    if midredir_hit(core, nested):
        return True
    if hit is None:
        d, _, rest = first_word_of(core)
        if d == "eval" and depth < 3:
            if payload_hits_carrier(rest, extra_segs, depth, nested):
                return True
    code = shellcode_arg(core)
    if code is False:
        return True
    if code is not None and depth < 3:
        if scan_text(code, depth, True, True):
            return True
    if not reparse:
        return False
    dq = outer_dequote(core.strip(" \t"))
    if dq is None:
        return False
    for piece in split_pieces(dq):
        if seg_hits_carrier(piece, extra_segs, depth, True, nested):
            return True
    return False
def scan_segments(s, extra_segs, depth, reparse, nested=False):
    flat, interiors = deblank_bq(s)
    for piece in split_pieces(flat) + interiors:
        if seg_hits(piece, extra_segs, depth, reparse, nested):
            return True
    return False
def payload_hits_carrier(r, extra_segs, depth, nested=False):
    rr = r.lstrip(" \t")
    if rr.startswith("--") and (len(rr) == 2 or rr[2] in " \t"):
        rr = rr[2:]
    cur = rr
    for _ in range(4):
        if trap_action_hits(cur, extra_segs, depth, nested):
            return True
        if scan_segments(cur, extra_segs, depth, True, nested):
            return True
        dq = outer_dequote(cur.strip(" \t"))
        if dq is None:
            return False
        cur = dq
    return False
seg_hits = seg_hits_carrier
def seg_is_trap(seg, extra):
    core = strip_prefixes(seg, extra)
    if not core:
        return None
    s2 = core.lstrip(" \t")
    w, j = read_word_raw(s2, 0)
    rest = s2[j:]
    d, _ = analyze_word(w)
    if d != "trap":
        return None
    return "trap " + rest
def trap_action_word(tseg):
    r = tseg[4:].lstrip(" \t")
    if r.startswith("--") and (len(r) == 2 or r[2] in " \t"):
        r = r[2:].lstrip(" \t")
    # Redirect prefixes between the trap word and its action
    # (`trap >f 'action'`) do not hide the action: skip them the
    # way the shell does before reading the action word.
    r = _skip_all_redirs(r)
    if not r or r[0] == "-" or r.startswith("''") or r.startswith('""'):
        return None
    w, _ = read_word_raw(r, 0)
    if not w:
        return None
    return w
def sudo_shell_mode(core):
    # `sudo -s`/`-i`/`--shell`/`--login` (anywhere among sudo
    # options) starts a shell whose code comes from invisible stdin,
    # or runs arguments through a shell. The line scan cannot judge
    # it, so dispatch fails loud. Describe-only options run nothing
    # and stay clean. The option vocabulary mirrors the strip
    # branch through the shared _SUDO_* tables, so the two never
    # skew: a value option one side consumes is invisible to the
    # other side's shell-mode search in exactly the same way.
    s = core.lstrip(" \t")
    if s != "sudo" and not s.startswith("sudo ") and not s.startswith("sudo\t"):
        return False
    rest = s[4:]
    while True:
        rest = _norm_opt(" " + _skip_all_redirs(rest))
        rs = rest.lstrip(" \t")
        if not rs or rs[0] in ";|&(){}":
            return False
        w, k = read_word_raw(rs, 0)
        dw, _ = analyze_word(ansidecode(w))
        if dw in ("-s", "-i", "--shell", "--login", "--sh",
                  "--she", "--shel"):
            return True
        if dw in ("-V", "-h", "-l", "--version", "--help") or dw == "--":
            return False
        if dw in ("-E", "-n", "-H"):
            rest = rs[k:]
            continue
        if dw in ("-u", "-g", "-p", "-D", "-R", "-r", "-t", "-T", "-C"):
            rest2 = rs[k:].lstrip(" \t")
            if not rest2 or rest2[0] in ";|&(){}":
                return False
            _, k2 = read_word_raw(rest2, 0)
            rest = rest2[k2:]
            continue
        # Attached values (`-D/tmp`, `-uroot`): the value belongs to
        # the option, so a shell mode after it (`-s`) is still found.
        # Without this, `sudo -D/tmp -s` would sail through silent
        # while really starting a shell.
        if re.match(r"^-(u|g|p|D|R|r|t|T|C)(.+)$", dw or ""):
            rest = rs[k:]
            continue
        lr = _long_step(rs, _SUDO_LONGS)
        if lr is not None:
            rest = lr
            continue
        if re.match(r"^--[A-Za-z0-9-]+$", dw or ""):
            rest = rs[k:]
            continue
        if re.match(r"^-[A-Za-z]+$", dw or ""):
            if "s" in dw[1:] or "i" in dw[1:]:
                return True
            rest = rs[k:]
            continue
        return False
def alias_values(core):
    # `alias NAME=VALUE ...`: the defined values as raw words. Each
    # dispatch judges them with its own vocabulary (carrier words vs
    # the variable-call marker).
    s = core.lstrip(" \t")
    if s != "alias" and not s.startswith("alias ") and not s.startswith("alias\t"):
        return []
    rest = s[5:]
    vals = []
    while True:
        rs = rest.lstrip(" \t")
        if not rs or rs[0] in ";|&(){}":
            break
        w, k = read_word_raw(rs, 0)
        rest = rs[k:]
        if "=" not in w:
            continue
        _name, val = w.split("=", 1)
        if val:
            vals.append(val)
    return vals
SHELLS = ("bash", "sh", "dash", "ksh", "zsh")
# Wrapper commands that execute their operand (so stripping continues
# through them) rather than interpreting it (which would end stripping).
# Builtin words (`command`, `exec`, `coproc`) are NOT here: a wrapper
# cannot run them, so reaching one means failure, not execution.
WRAPPERS = ("env", "timeout", "nice", "sudo", "stdbuf", "setsid",
            "nohup", "ionice", "taskset", "flock", "xargs", "find")
# Shared sudo long-option table (name: takes_value), used by both
# the strip branch and the shell-mode dispatch judge so the two
# never skew. Shell modes (--shell/--login) are deliberately
# absent: both sides refuse to strip through them, and the dispatch
# judge fails loud on them instead.
_SUDO_LONGS = {"user": True, "group": True, "prompt": True,
               "chdir": True, "chroot": True, "role": True,
               "type": True, "command-timeout": True,
               "other-user": True, "setenv": True,
               "login-class": True, "askpass": False,
               "background": False, "preserve-env": False,
               "set-home": False, "non-interactive": False,
               "stdin": False}
def shellcode_arg(core):
    # Extract the `-c` code string of an explicit subshell re-entry
    # (`bash -c '...'`, `sh -lc '...'`, attached `-c'...'`, shell paths
    # like `/bin/bash -c '...'`). Option clusters without `c` are
    # skipped; `-o`/`--rcfile`/`--init-file` consume their argument;
    # `-s` reads the script from invisible stdin and fails closed;
    # `-D`/`--help`/`--version` describe and yield nothing. A visible
    # herestring (`bash <<< '...'`) is judged as code. A script-file
    # operand is file indirection the line scan cannot see (accepted
    # residual, pinned per scan). Bare shells and other invisible
    # stdins have no visible code and fail closed instead of silence.
    s = core.lstrip(" \t")
    w, j = read_word_raw(s, 0)
    d, _ = analyze_word(ansidecode(w))
    if d.rsplit("/", 1)[-1] not in SHELLS:
        return None
    rest = s[j:].lstrip(" \t")
    if rest == "--help" or rest.startswith("--help ") or rest.startswith("--help\t"):
        return None
    if rest == "--version" or rest.startswith("--version ") or rest.startswith("--version\t"):
        return None
    while True:
        w2, k = read_word_raw(rest, 0)
        if not w2 or w2 == "--" or w2 == "++":
            break
        if not w2.startswith("-") and not w2.startswith("+"):
            break
        if w2 == "+":
            # A lone `+` is transparent (verified: `bash + -c ...`
            # executes its operand).
            rest = rest[k:].lstrip(" \t")
            continue
        if w2 == "-s":
            return False
        if w2 == "-D":
            return None
        if w2 in ("-o", "--rcfile", "--init-file", "-O", "+O", "+o"):
            # Shell option forms taking one word (`-o opt`, `-O name`,
            # `+o name`, `+O name` — all verified): skip the argument.
            # A missing argument ends the option run (the shell then
            # lists options and runs nothing: clean).
            rest2 = rest[k:].lstrip(" \t")
            if not rest2 or rest2[0] in ";|&(){}":
                break
            _, kj = read_word_raw(rest2, 0)
            rest = rest2[kj:].lstrip(" \t")
            continue
        m = re.match(r"^([+-][A-Za-z]+)(.*)$", w2, re.DOTALL)
        if not m:
            rest = rest[k:].lstrip(" \t")
            continue
        letters, attached = m.group(1)[1:], m.group(2)
        if "c" in letters:
            code = attached
            if not code:
                w3, _ = read_word_raw(rest[k:].lstrip(" \t"), 0)
                code = w3 or None
            if code is not None:
                # The `-c` operand is shell syntax: strip one layer of
                # outer quotes so a quoted trap command (or any quoted
                # payload) is judged as code, not as a quoted word.
                dq = outer_dequote(code)
                if dq is not None:
                    code = dq
            return code
        rest = rest[k:].lstrip(" \t")
    r = rest.lstrip(" \t")
    if r.startswith("<<<"):
        w3, _ = read_word_raw(r[3:].lstrip(" \t"), 0)
        if not w3:
            return None
        dq = outer_dequote(w3)
        return dq if dq is not None else w3
    if not r or r.startswith("<<") or r[0] == ">" or r[0] == "&":
        return False
    if r[0] == "<":
        if r.startswith("<&"):
            return False
        return None
    return None
def trap_action_hits(s, extra_segs, depth, nested=False):
    # Whole-string trap extraction: the action may span split pieces
    # (`trap 'source ./env.sh' EXIT` splits into words), so this runs
    # on the unsplit segment; a leading `run:` YAML key is stripped
    # first.
    # Only first-command traps match here — later commands are covered
    # per piece after separator splitting.
    t = re.sub(r"^run:[ \t]+", "", s.lstrip(" \t"))
    tseg = seg_is_trap(t, extra_segs)
    if tseg is None:
        return False
    act = trap_action_word(tseg)
    if not act:
        return False
    dq = outer_dequote(act)
    if dq is not None:
        act = dq
    return scan_text(act, depth, True, True)
def scan_text(top, depth, reparse, nested=False):
    rl = resolved(top)
    flat, interiors = deblank_bq(rl)
    queue = [(p, nested) for p in split_pieces(flat) + interiors]
    extra = []
    if trap_action_hits(flat, extra, depth, nested):
        return True
    for t, n in extra:
        queue.extend((p, n) for p in split_pieces(t))
    extra = []
    seen = 0
    while seen < len(queue):
        seg, sn = queue[seen]
        seen += 1
        # A re-entered segment is judged as code even when the
        # outer call does not re-parse: its outer quotes were
        # consumed by the outer shell, so dequoting models
        # runtime. Top-level segments keep the caller reparse.
        if seg_hits(seg, extra, depth, reparse or sn, sn):
            return True
        for t, n in extra:
            queue.extend((p, n) for p in split_pieces(t))
        extra = []
        tseg = seg_is_trap(seg, extra)
        for t, n in extra:
            queue.extend((p, n) for p in split_pieces(t))
        extra = []
        if tseg is None:
            continue
        act = trap_action_word(tseg)
        if not act:
            continue
        dq = outer_dequote(act)
        if dq is not None:
            act = dq
        if scan_text(act, depth, True, True):
            return True
    return False
def trailing_bs(s):
    m = re.search(r"""\\+$""", s)
    return len(m.group(0)) if m else 0
# Keyword runs that the line-pattern scan tolerates (at most two layers):
# collapsing them lets the same pattern judge N-keyword compositions
# (`then then read K` judges as `read K`). `!` collapses only with a
# following space (`!=` is untouched, so `[ "$a" != "$b" ]` is safe);
# `for`/`select`/`coproc` are mechanisms, never collapsed.
_KW = r"(?:if|then|elif|else|while|until|do|time(?:[ \t]+(?:-p|--))*|![ \t]*)"
KW_COLLAPSE = re.compile(r"(^|[;&|(){}:])([ \t]*" + _KW + r"[ \t]+)+")
_FD_KNOB_RE = re.compile(r"\{(?:%s)\}(<<<|<<-?|<>|<(?!<)|>>?|[>&])" % "|".join(KNOBS))
def _blank_quoted(s):
    # Length-preserving quote/escape blanker: quoted spans and
    # backslash escapes become spaces, so matches found on the
    # blanked text are real code positions with identical offsets
    # in the original. `$(...)` stays code (it executes here).
    out = []
    q = ""
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if q == "'" or q == '"' or q == "`":
            if c == "\\" and i + 1 < n:
                out.extend([" ", " "])
                i += 2
            elif c == q:
                out.append(" ")
                q = ""
                i += 1
            else:
                out.append(" ")
                i += 1
        else:
            if c == "\\" and i + 1 < n:
                out.extend([" ", " "])
                i += 2
            elif c == "'" or c == '"' or c == "`":
                out.append(" ")
                q = c
                i += 1
            else:
                out.append(c)
                i += 1
    return "".join(out)
def _knob_nested_payloads(piece):
    # Same-shell re-entered code carrying knob assignments the raw
    # line scan cannot attribute: a trap action runs in the current
    # shell on signal, and an eval payload re-parses in the current
    # shell. Other-shell re-entry (bash -c, wrappers, $(...)) stays
    # carrier-owned and is never descended into here.
    pay = []
    t = re.sub(r"^run:[ \t]+", "", piece.lstrip(" \t"))
    tseg = seg_is_trap(t, [])
    if tseg is not None:
        act = trap_action_word(tseg)
        if act:
            dq = outer_dequote(act)
            pay.append(dq if dq is not None else act)
    core = strip_prefixes(t, [])
    if core:
        d, _, rest = first_word_of(core)
        if d == "eval":
            r = rest.lstrip(" \t")
            if r.startswith("--") and (len(r) == 2 or r[2] in " \t"):
                r = r[2:].lstrip(" \t")
            if r:
                # The payload re-parses after the outer shell consumes
                # one quote layer (same as the trap action above), so
                # judge the dequoted form: recursion handles the rest.
                dq = outer_dequote(r)
                pay.append(dq if dq is not None else r)
    return pay
def _knob_canonical_target(piece, depth=0):
    # Canonical doppelganger for a knob-naming mapfile/readarray or
    # `printf -v` target: the shared target parser skips the shell's
    # own non-target words (redirect prefixes, `--`, options with their
    # arguments — each dequoted first, exactly like the shell), then
    # dequotes the target (quotes, quote-splits, backslash escapes,
    # ANSI-C quoting). Whenever it names a knob, the canonical
    # `mapfile K` / `printf -v K` form is emitted for the unchanged
    # line pattern — including literally-spelled targets behind
    # prefixes (`-- K`, `< f K`, `"-t" K`, `>f -v K`, `"-v" K`), which
    # the raw line pattern cannot see through the prefix. Literally-
    # spelled bare targets (`mapfile K`) emit a duplicate of what the
    # raw scan already flags: same boolean verdict, so no double
    # report. The printf half runs only at statement depth: a nested
    # `printf -v` payload is carrier-owned by the split pins, so the
    # knob scan stays clean there by design.
    s = re.sub(r"^run:[ \t]+", "", piece.lstrip(" \t"))
    core = strip_prefixes(s, [])
    if not core:
        return ""
    d, _, rest = first_word_of(core)
    if d in ("mapfile", "readarray"):
        dd, w2 = _mapfile_knob_target(rest)
        if dd in KNOBS:
            return "mapfile " + dd
        return ""
    if d == "printf" and depth == 0:
        dd, w2 = _printf_knob_target(rest)
        if dd in KNOBS:
            return "printf -v " + dd
        return ""
    return ""
def knob_synth_lines(buf, depth=0):
    # Normalized doppelgangers of one logical line for the knob line
    # scan: stripped command remainders (one per piece; the shared
    # prefix core already removed env/redirect/command/builtin/keyword
    # layers, so the unchanged line pattern matches with zero layers
    # used) plus the keyword-collapsed line (for paren-spanning glued
    # forms like c-style `for` under N keywords). Quoted/nested content
    # never leaks: quote-led pieces strip to themselves (emitted only
    # when stripping changed the text, so they are skipped), and
    # shell/other-shell payloads stay carrier-owned (extra_segs dropped
    # here), but same-shell trap actions and eval payloads recurse
    # below: they run in the current shell, so a knob assignment in
    # them is a real override. A knob fd-allocation the strip core consumes as a redirect
    # prefix (`FOO=1 exec {K}>f`: the `{K}>f` unit is evidence, not a
    # disposable prefix) is re-emitted as its own doppelganger, so the
    # unchanged fd-allocation alternative still fires on it. The match
    # is located on the quote-blanked piece (escapes blanked too), so
    # quoted/data spans (`FOO="{K}>f"`, `echo "{K}>f"`) never emit.
    # Nested payloads (depth >= 1) emit only position-independent
    # evidence: the fd-unit re-emission and the canonical target. The
    # line pattern owns statement positions, and a re-entered payload
    # is not a statement position of the outer line: collapsing or
    # stripping a nested payload into a statement-shaped doppelganger
    # (`for K ...`, `read K`) would drag statement mechanisms across
    # the carrier-owned nested boundary the round-11/12 split pins
    # contract (the nested carrier re-parses them as code). The two
    # nested emits are token-level evidence needing no statement
    # context: an fd-unit the core consumed as a prefix, and an
    # obfuscated spelling canonicalized to the literal the shell
    # assigns. Literally-spelled nested statements stay carrier-owned.
    out = []
    if depth == 0:
        collapsed = buf
        for _ in range(10):
            nxt = KW_COLLAPSE.sub(lambda m: m.group(1), collapsed)
            if nxt == collapsed:
                break
            collapsed = nxt
        if collapsed != buf:
            out.append(collapsed)
    for piece in split_pieces(buf):
        ex = []
        core = strip_prefixes(piece, ex)
        if depth == 0 and core and core.strip(" \t") != piece.strip(" \t"):
            out.append(core)
        blanked = _blank_quoted(piece)
        for fm in _FD_KNOB_RE.finditer(blanked):
            if piece[fm.start():fm.end()] not in core:
                out.append(piece[fm.start():fm.end()])
        canon = _knob_canonical_target(piece, depth)
        if canon:
            out.append(canon)
        if depth < 3:
            for payload in _knob_nested_payloads(piece):
                for synth in knob_synth_lines(payload, depth + 1):
                    out.append(synth)
    return out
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
        if os.environ.get("KNOB_SYNTH") == "1":
            for synth in knob_synth_lines(buf):
                print("%d:%s" % (start, synth))
            buf = ""
            continue
        hit = False
        if indir_hit(buf):
            hit = True
        if not hit:
            if scan_text(buf, 0, False):
                hit = True
        if hit:
            print("%d:%s" % (start, buf))
    buf = ""
PYEOF
export SCAN_PROGRAM

ci_knob_overrides() {
  # Sonar S7679: name positional parameters instead of using $1 raw.
  local ci="$1" st raw syn ss synth_hits
  # shellcheck disable=SC2090 # literal ERE reuse is intended
  raw="$(grep -nE "$KNOB_LINE_RE" "$ci")"; st=$?
  ((st != 0 && st != 1)) && return "$st"
  # Second stage: normalized doppelgangers (stripped remainders after
  # shared-core prefix stripping, plus the keyword-collapsed line) are
  # judged with the same pattern, so env/redirect/command/builtin
  # prefixes and N-keyword nesting cannot hide a knob assignment the
  # text pattern owns. A scan crash propagates its own status and
  # output, never a silent pass.
  syn="$(SCAN_TARGET="$ci" KNOB_SYNTH=1 python3 <<<"$SCAN_PROGRAM" 2>&1)"; ss=$?
  ((ss != 0)) && { printf '%s\n' "$syn"; return "$ss"; }
  [[ -n "$raw" ]] && printf '%s\n' "$raw"
  if [[ -n "$syn" ]]; then
    # shellcheck disable=SC2090 # literal ERE reuse is intended
    synth_hits="$(grep -nE "$KNOB_LINE_RE" <<<"$syn")"; st=$?
    ((st != 0 && st != 1)) && return "$st"
    [[ -n "$synth_hits" ]] && printf '%s\n' "$synth_hits"
  fi
  return 0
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
# Knob-clean pin (expects exit 0, pre and post): the knob scan must
# stay silent on a shape that carries a knob literal without
# assigning it. The child runs the real knob scan and must print
# nothing; a scan crash fails loudly, like every clean child.
knob_clean_case() {
  local desc="$1" fci="$2"
  local out st script
  script="$(mktemp "$STUBS/knobclean.XXXXXX")"
  cat >"$script" <<'EOF'
hits="$(ci_knob_overrides "$1")"; st=$?
if ((st != 0)); then echo "FAIL: knob scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: knob scan flags a non-assigning shape: [$hits]" >&2
exit 1
EOF
  out="$(timeout 30 bash "$script" "$fci" 2>&1)"
  st=$?
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: the scan must fail fast, never hang"
  elif ((st != 0)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc must stay clean with exactly status 0, got $st (out: $out)"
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
# Knob-literal assignment mechanisms (round 9): the pre-fix scan only
# sees `=`/`:`/`export K`/suffix-`++`/`--`/`let`-suffix/`mapfile`, so a
# prefix increment (`(( ++K ))`, `let ++K`), an array-element store
# (`K[0]=99`, with `+=`/`++` siblings), and `readarray` (the `mapfile`
# twin) all sail through with no hit. Each exits 0 pre-fix and 1 here.
ARITHPRE_CI="$(mktemp "$STUBS/ci-arithpre.XXXXXX")"
cp "$CI_YML" "$ARITHPRE_CI"
printf '          run: (( ++%s ))\n' "$WARMUP_KNOB" >>"$ARITHPRE_CI"
neg_ci_fixture "arithmetic prefix-increment override is detected" "$WARMUP_KNOB" "$ARITHPRE_CI"
LETPRE_CI="$(mktemp "$STUBS/ci-letpre.XXXXXX")"
cp "$CI_YML" "$LETPRE_CI"
printf '          run: let ++%s\n' "$WARMUP_KNOB" >>"$LETPRE_CI"
neg_ci_fixture "let prefix-increment override is detected" "$WARMUP_KNOB" "$LETPRE_CI"
SUBASSIGN_CI="$(mktemp "$STUBS/ci-subassign.XXXXXX")"
cp "$CI_YML" "$SUBASSIGN_CI"
printf '          run: %s[0]=99\n' "$WARMUP_KNOB" >>"$SUBASSIGN_CI"
neg_ci_fixture "subscript assignment override is detected" "$WARMUP_KNOB" "$SUBASSIGN_CI"
READARR_CI="$(mktemp "$STUBS/ci-readarr.XXXXXX")"
cp "$CI_YML" "$READARR_CI"
printf '          run: readarray -t %s\n' "$WARMUP_KNOB" >>"$READARR_CI"
neg_ci_fixture "readarray assignment override is detected" "$WARMUP_KNOB" "$READARR_CI"
# Knob-literal assignment mechanisms (round 10): loop variables
# (`for`/`select`), C-style-for `++`/`--`, fd-allocation
# (`exec {K}>f`), coproc names, `getopts`, `printf -v` (detached and
# attached spellings), subscripts with expansions (`K[$i]`, with
# blanks), and `read` targets (bare, with options, after `--`) all
# assign the knob while carrying its literal. The pre-fix scan sees
# none of them: each exits 0 pre-fix and 1 here. (`printf -v K` and
# `read K` already fail loudly on the carrier side — defense in
# depth, not a knob hole — so their pins below prove the knob owns
# them too.)
FORLOOP_CI="$(mktemp "$STUBS/ci-forloop.XXXXXX")"
cp "$CI_YML" "$FORLOOP_CI"
printf '          run: for %s in 1 2; do :; done\n' "$WARMUP_KNOB" >>"$FORLOOP_CI"
neg_ci_fixture "for-loop override is detected" "$WARMUP_KNOB" "$FORLOOP_CI"
SELECT_CI="$(mktemp "$STUBS/ci-select.XXXXXX")"
cp "$CI_YML" "$SELECT_CI"
printf '          run: select %s in a; do break; done\n' "$WARMUP_KNOB" >>"$SELECT_CI"
neg_ci_fixture "select override is detected" "$WARMUP_KNOB" "$SELECT_CI"
CFORINC_CI="$(mktemp "$STUBS/ci-cforinc.XXXXXX")"
cp "$CI_YML" "$CFORINC_CI"
printf '          run: for (( ; ; %s++ )); do break; done\n' "$WARMUP_KNOB" >>"$CFORINC_CI"
neg_ci_fixture "c-style-for increment override is detected" "$WARMUP_KNOB" "$CFORINC_CI"
EXECFD_CI="$(mktemp "$STUBS/ci-execfd.XXXXXX")"
cp "$CI_YML" "$EXECFD_CI"
printf '          run: exec {%s}>f\n' "$WARMUP_KNOB" >>"$EXECFD_CI"
neg_ci_fixture "exec-fd override is detected" "$WARMUP_KNOB" "$EXECFD_CI"
COPROC_CI="$(mktemp "$STUBS/ci-coproc.XXXXXX")"
cp "$CI_YML" "$COPROC_CI"
printf '          run: coproc %s { :; }\n' "$WARMUP_KNOB" >>"$COPROC_CI"
neg_ci_fixture "coproc-name override is detected" "$WARMUP_KNOB" "$COPROC_CI"
GETOPTS_CI="$(mktemp "$STUBS/ci-getopts.XXXXXX")"
cp "$CI_YML" "$GETOPTS_CI"
printf '          run: getopts ab %s\n' "$WARMUP_KNOB" >>"$GETOPTS_CI"
neg_ci_fixture "getopts override is detected" "$WARMUP_KNOB" "$GETOPTS_CI"
PRINTFV_CI="$(mktemp "$STUBS/ci-printfv.XXXXXX")"
cp "$CI_YML" "$PRINTFV_CI"
printf '          run: printf -v %s x\n' "$WARMUP_KNOB" >>"$PRINTFV_CI"
neg_ci_fixture "printf-v override is detected" "$WARMUP_KNOB" "$PRINTFV_CI"
PRINTFATT_CI="$(mktemp "$STUBS/ci-printfatt.XXXXXX")"
cp "$CI_YML" "$PRINTFATT_CI"
printf '          run: printf -v%s x\n' "$WARMUP_KNOB" >>"$PRINTFATT_CI"
neg_ci_fixture "printf-v-attached override is detected" "$WARMUP_KNOB" "$PRINTFATT_CI"
SUBDOLLAR_CI="$(mktemp "$STUBS/ci-subdollar.XXXXXX")"
cp "$CI_YML" "$SUBDOLLAR_CI"
printf "          run: %s[\$i]=99\\n" "$WARMUP_KNOB" >>"$SUBDOLLAR_CI"
neg_ci_fixture "expansion-subscript override is detected" "$WARMUP_KNOB" "$SUBDOLLAR_CI"
SUBBLANK_CI="$(mktemp "$STUBS/ci-subblank.XXXXXX")"
cp "$CI_YML" "$SUBBLANK_CI"
printf "          run: %s[ \$i ]=99\\n" "$WARMUP_KNOB" >>"$SUBBLANK_CI"
neg_ci_fixture "blank-subscript override is detected" "$WARMUP_KNOB" "$SUBBLANK_CI"
READKNOB_CI="$(mktemp "$STUBS/ci-readknob.XXXXXX")"
cp "$CI_YML" "$READKNOB_CI"
printf '          run: read %s\n' "$WARMUP_KNOB" >>"$READKNOB_CI"
neg_ci_fixture "read-target override is detected" "$WARMUP_KNOB" "$READKNOB_CI"
READOPT_CI="$(mktemp "$STUBS/ci-readopt.XXXXXX")"
cp "$CI_YML" "$READOPT_CI"
printf '          run: read -r %s\n' "$WARMUP_KNOB" >>"$READOPT_CI"
neg_ci_fixture "read-with-option override is detected" "$WARMUP_KNOB" "$READOPT_CI"
READDD_CI="$(mktemp "$STUBS/ci-readdd.XXXXXX")"
cp "$CI_YML" "$READDD_CI"
printf '          run: read -- %s\n' "$WARMUP_KNOB" >>"$READDD_CI"
neg_ci_fixture "read-after-dashdash override is detected" "$WARMUP_KNOB" "$READDD_CI"
READARRKNOB_CI="$(mktemp "$STUBS/ci-readarrknob.XXXXXX")"
cp "$CI_YML" "$READARRKNOB_CI"
printf '          run: read -a %s\n' "$WARMUP_KNOB" >>"$READARRKNOB_CI"
neg_ci_fixture "array read override is detected" "$WARMUP_KNOB" "$READARRKNOB_CI"
READLATER_CI="$(mktemp "$STUBS/ci-readlater.XXXXXX")"
cp "$CI_YML" "$READLATER_CI"
printf '          run: read first %s\n' "$WARMUP_KNOB" >>"$READLATER_CI"
neg_ci_fixture "later-target read override is detected" "$WARMUP_KNOB" "$READLATER_CI"
# Array mode ignores later names (`read -a arr K` leaves K unset,
# verified by the execution proof below), so the knob scan stays
# silent on it by design — while the carrier scan still flags the
# read-target syntax (split of responsibilities, pinned both sides).
READIGNORED_CI="$(mktemp "$STUBS/ci-readignored.XXXXXX")"
cp "$CI_YML" "$READIGNORED_CI"
printf '          run: read -a arr %s\n' "$WARMUP_KNOB" >>"$READIGNORED_CI"
knob_clean_case "array-ignored knob stays knob-clean" "$READIGNORED_CI"

# Round-11 nested split (statement mechanisms spelled literally inside
# quotes stay knob-silent by construction: the carrier re-parses them
# as code and judges them instead, pinned loud above. The knob synth
# recurses into trap/eval payloads only for position-independent token
# evidence — fd-units the core consumed as prefixes and obfuscated
# spellings canonicalized to the literal — never for statement-shaped
# doppelgangers, so this split holds for `for`/`select`/attached forms).
TRAPFORKNOBCLEAN_CI="$(mktemp "$STUBS/ci-trapforknobclean.XXXXXX")"
cp "$CI_YML" "$TRAPFORKNOBCLEAN_CI"
printf "          run: trap 'for %s in 1; do :; done' EXIT\n" "$WARMUP_KNOB" >>"$TRAPFORKNOBCLEAN_CI"
knob_clean_case "trap-action for-loop stays knob-clean" "$TRAPFORKNOBCLEAN_CI"
LETQUOTED_CI="$(mktemp "$STUBS/ci-letquoted.XXXXXX")"
cp "$CI_YML" "$LETQUOTED_CI"
printf '          run: let "%s++"\n' "$WARMUP_KNOB" >>"$LETQUOTED_CI"
neg_ci_fixture "quoted let-increment override is detected" "$WARMUP_KNOB" "$LETQUOTED_CI"
# Execution proofs for the round-10 mechanisms: each shape really
# assigns a knob-named variable (the scan flags text; the shell proves
# the assignment). Subshells under `timeout`, strict exit status.
knob_assign_case() {
  local desc="$1" snippet="$2"
  if timeout 10 bash -c "$snippet"; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: knob mechanism must really assign ($desc)" >&2
  fi
}
# Executed silent-boundary pin: the snippet runs every accepted-silent
# residual shape with the knob preset to a sentinel and must exit 0
# with the sentinel untouched — proving the silence is a true negative
# (the tool fails, queries, or nests instead of assigning), not an
# unexecuted assumption. Each stanza ends `|| true` so a failing tool
# cannot mask a later stanza; the final assertion is the verdict.
knob_noassign_case() {
  local desc="$1" snippet="$2"
  if timeout 10 bash -c "$snippet"; then
    PASS=$((PASS + 1))
  else
    FAIL=$((FAIL + 1))
    echo "FAIL: silent residual must really not assign ($desc)" >&2
  fi
}
knob_assign_case "for loop assigns" \
  "for WARMUP_ATTEMPTS in 7; do :; done; [[ \$WARMUP_ATTEMPTS == 7 ]]"
knob_assign_case "select assigns" \
  "select WARMUP_ATTEMPTS in 7; do break; done <<<\"1\" >/dev/null 2>&1; [[ \$WARMUP_ATTEMPTS == 7 ]]"
knob_assign_case "c-style-for increment assigns" \
  "for (( WARMUP_ATTEMPTS=0; WARMUP_ATTEMPTS<1; WARMUP_ATTEMPTS++ )); do :; done; [[ \$WARMUP_ATTEMPTS == 1 ]]"
knob_assign_case "exec fd-alloc assigns" \
  "exec {WARMUP_ATTEMPTS}>/dev/null; [[ \$WARMUP_ATTEMPTS =~ ^[0-9]+\$ ]]"
knob_assign_case "coproc name assigns" \
  "coproc WARMUP_ATTEMPTS { :; }; [[ -n \${WARMUP_ATTEMPTS[0]} ]]"
knob_assign_case "getopts assigns" \
  "getopts ab WARMUP_ATTEMPTS -a; [[ \$WARMUP_ATTEMPTS == a ]]"
knob_assign_case "printf -v assigns" \
  "printf -v WARMUP_ATTEMPTS %s hi; [[ \$WARMUP_ATTEMPTS == hi ]]"
knob_assign_case "printf -v attached assigns" \
  "printf -vWARMUP_ATTEMPTS %s hi; [[ \$WARMUP_ATTEMPTS == hi ]]"
knob_assign_case "expansion subscript assigns" \
  "i=0; WARMUP_ATTEMPTS[\$i]=99; [[ \${WARMUP_ATTEMPTS[0]} == 99 ]]"
knob_assign_case "read assigns" "read WARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi ]]"
knob_assign_case "read with option assigns" \
  "read -r WARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi ]]"
knob_assign_case "read after -- assigns" \
  "read -- WARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi ]]"
knob_assign_case "quoted let-increment assigns" \
  "WARMUP_ATTEMPTS=0; let \"WARMUP_ATTEMPTS++\"; [[ \$WARMUP_ATTEMPTS == 1 ]]"
knob_assign_case "array read assigns the knob array" \
  "unset WARMUP_ATTEMPTS; read -a WARMUP_ATTEMPTS <<<\"x y\"; [[ \${WARMUP_ATTEMPTS[1]} == y ]]"
knob_assign_case "array read ignores later names" \
  "unset WARMUP_ATTEMPTS; read -a arr WARMUP_ATTEMPTS <<<\"x y\"; [[ -z \${WARMUP_ATTEMPTS+x} ]]"
knob_assign_case "later read target assigns the knob" \
  "read _first WARMUP_ATTEMPTS <<<\"x y\"; [[ \$WARMUP_ATTEMPTS == y ]]"
knob_assign_case "quoted indirection target assigns the knob" \
  "unset WARMUP_ATTEMPTS; b=WARMUP_ATTEMPTS; read \"\$b\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi ]]"
knob_assign_case "array indirection target assigns the knob array" \
  "unset WARMUP_ATTEMPTS; b=WARMUP_ATTEMPTS; read -a \"\$b\" <<<\"x y\"; [[ \${WARMUP_ATTEMPTS[1]} == y ]]"
  # shellcheck disable=SC2154 # $b below is program text for the child
  # shell, not a reference in this one.
knob_assign_case "single-quoted indirection target assigns nothing" \
  "b=WARMUP_ATTEMPTS; read '\$b' <<<\"hi\" 2>/dev/null; [[ -z \${WARMUP_ATTEMPTS+x} ]]"
# Round-11 keyword positions and mechanism gaps (hole-fixes: the pre-fix
# scan exits 0 on each fixture below and goes red; post-fix each exits
# 1 with the knob named). Keywords preserve the assignment (executed
# once for `then for`; the other keywords share the same shell
# statement-position semantics).
KWTHENFOR_CI="$(mktemp "$STUBS/ci-kwthenfor.XXXXXX")"
cp "$CI_YML" "$KWTHENFOR_CI"
printf '          run: then for %s in 1; do :; done\n' "$WARMUP_KNOB" >>"$KWTHENFOR_CI"
neg_ci_fixture "keyword-led for override is detected" "$WARMUP_KNOB" "$KWTHENFOR_CI"
KWBANGWHILE_CI="$(mktemp "$STUBS/ci-kwbangwhile.XXXXXX")"
cp "$CI_YML" "$KWBANGWHILE_CI"
printf '          run: ! while read %s; do break; done\n' "$WARMUP_KNOB" >>"$KWBANGWHILE_CI"
neg_ci_fixture "negated while-read override is detected" "$WARMUP_KNOB" "$KWBANGWHILE_CI"
KWTIMEPD_CI="$(mktemp "$STUBS/ci-kwtimepd.XXXXXX")"
cp "$CI_YML" "$KWTIMEPD_CI"
printf '          run: time -p -- for %s in 1; do break; done\n' "$WARMUP_KNOB" >>"$KWTIMEPD_CI"
neg_ci_fixture "timed for override is detected" "$WARMUP_KNOB" "$KWTIMEPD_CI"
KWTHENLET_CI="$(mktemp "$STUBS/ci-kwthenlet.XXXXXX")"
cp "$CI_YML" "$KWTHENLET_CI"
printf '          run: then let %s++\n' "$WARMUP_KNOB" >>"$KWTHENLET_CI"
neg_ci_fixture "keyword-led let override is detected" "$WARMUP_KNOB" "$KWTHENLET_CI"
KWIFREAD_CI="$(mktemp "$STUBS/ci-kwifread.XXXXXX")"
cp "$CI_YML" "$KWIFREAD_CI"
printf '          run: if read %s; then :; fi\n' "$WARMUP_KNOB" >>"$KWIFREAD_CI"
neg_ci_fixture "conditional read override is detected" "$WARMUP_KNOB" "$KWIFREAD_CI"
KWTHENPRINTFV_CI="$(mktemp "$STUBS/ci-kwthenprintfv.XXXXXX")"
cp "$CI_YML" "$KWTHENPRINTFV_CI"
printf '          run: then printf -v %s x\n' "$WARMUP_KNOB" >>"$KWTHENPRINTFV_CI"
neg_ci_fixture "keyword-led printf-v override is detected" "$WARMUP_KNOB" "$KWTHENPRINTFV_CI"
KWBAREFD_CI="$(mktemp "$STUBS/ci-kwbarefd.XXXXXX")"
cp "$CI_YML" "$KWBAREFD_CI"
printf '          run: {%s}>/tmp/knobfd_test :\n' "$WARMUP_KNOB" >>"$KWBAREFD_CI"
neg_ci_fixture "bare fd-alloc override is detected" "$WARMUP_KNOB" "$KWBAREFD_CI"
KWARITHOR_CI="$(mktemp "$STUBS/ci-kwarithor.XXXXXX")"
cp "$CI_YML" "$KWARITHOR_CI"
printf '          run: (( %s |= 2 ))\n' "$WARMUP_KNOB" >>"$KWARITHOR_CI"
neg_ci_fixture "arithmetic or-assign override is detected" "$WARMUP_KNOB" "$KWARITHOR_CI"
KWARITHPLAIN_CI="$(mktemp "$STUBS/ci-kwarithplain.XXXXXX")"
cp "$CI_YML" "$KWARITHPLAIN_CI"
printf '          run: (( %s = 5 ))\n' "$WARMUP_KNOB" >>"$KWARITHPLAIN_CI"
neg_ci_fixture "arithmetic plain-assign override is detected" "$WARMUP_KNOB" "$KWARITHPLAIN_CI"
KWARITHINTERIOR_CI="$(mktemp "$STUBS/ci-kwarithinterior.XXXXXX")"
cp "$CI_YML" "$KWARITHINTERIOR_CI"
printf '          run: (( x + %s++ ))\n' "$WARMUP_KNOB" >>"$KWARITHINTERIOR_CI"
neg_ci_fixture "arithmetic interior-increment override is detected" "$WARMUP_KNOB" "$KWARITHINTERIOR_CI"
KWLETX_CI="$(mktemp "$STUBS/ci-kwletx.XXXXXX")"
cp "$CI_YML" "$KWLETX_CI"
printf '          run: let x=%s++\n' "$WARMUP_KNOB" >>"$KWLETX_CI"
neg_ci_fixture "let copy-increment override is detected" "$WARMUP_KNOB" "$KWLETX_CI"
KWLETPLAIN_CI="$(mktemp "$STUBS/ci-kwletplain.XXXXXX")"
cp "$CI_YML" "$KWLETPLAIN_CI"
printf '          run: let %s=5\n' "$WARMUP_KNOB" >>"$KWLETPLAIN_CI"
neg_ci_fixture "let plain-assign override is detected" "$WARMUP_KNOB" "$KWLETPLAIN_CI"
KWMAPFILEN_CI="$(mktemp "$STUBS/ci-kwmapfilen.XXXXXX")"
cp "$CI_YML" "$KWMAPFILEN_CI"
printf '          run: mapfile -n 1 %s\n' "$WARMUP_KNOB" >>"$KWMAPFILEN_CI"
neg_ci_fixture "mapfile count-option override is detected" "$WARMUP_KNOB" "$KWMAPFILEN_CI"
KWREADARRAYN_CI="$(mktemp "$STUBS/ci-kwreadarrayn.XXXXXX")"
cp "$CI_YML" "$KWREADARRAYN_CI"
printf '          run: readarray -n 1 %s\n' "$WARMUP_KNOB" >>"$KWREADARRAYN_CI"
neg_ci_fixture "readarray count-option override is detected" "$WARMUP_KNOB" "$KWREADARRAYN_CI"
KWREADATT_CI="$(mktemp "$STUBS/ci-kwreadatt.XXXXXX")"
cp "$CI_YML" "$KWREADATT_CI"
printf '          run: read -a%s\n' "$WARMUP_KNOB" >>"$KWREADATT_CI"
neg_ci_fixture "attached array-read override is detected" "$WARMUP_KNOB" "$KWREADATT_CI"
KWIDXPOST_CI="$(mktemp "$STUBS/ci-kwidxpost.XXXXXX")"
cp "$CI_YML" "$KWIDXPOST_CI"
printf '          run: a[%s++]=1\n' "$WARMUP_KNOB" >>"$KWIDXPOST_CI"
neg_ci_fixture "index-postfix override is detected" "$WARMUP_KNOB" "$KWIDXPOST_CI"
KWCFORINIT_CI="$(mktemp "$STUBS/ci-kwcforinit.XXXXXX")"
cp "$CI_YML" "$KWCFORINIT_CI"
printf '          run: for ((%s=0; %s<3; )); do :; done\n' "$WARMUP_KNOB" "$WARMUP_KNOB" >>"$KWCFORINIT_CI"
neg_ci_fixture "c-style-for init-assign override is detected" "$WARMUP_KNOB" "$KWCFORINIT_CI"
KWCFOROR_CI="$(mktemp "$STUBS/ci-kwcforor.XXXXXX")"
cp "$CI_YML" "$KWCFOROR_CI"
printf '          run: for ((i=0; i<3; i++, %s|=i)); do :; done\n' "$WARMUP_KNOB" >>"$KWCFOROR_CI"
neg_ci_fixture "c-style-for or-assign override is detected" "$WARMUP_KNOB" "$KWCFOROR_CI"
knob_assign_case "keyword-led for assigns" \
  "if true; then for WARMUP_ATTEMPTS in 7; do :; done; fi; [[ \$WARMUP_ATTEMPTS == 7 ]]"
knob_assign_case "bare fd-alloc assigns" \
  "{WARMUP_ATTEMPTS}>/tmp/knobfd_proof :; [[ \$WARMUP_ATTEMPTS =~ ^[0-9]+\$ ]]"
knob_assign_case "arithmetic or-assign assigns" \
  "WARMUP_ATTEMPTS=1; (( WARMUP_ATTEMPTS |= 2 )); [[ \$WARMUP_ATTEMPTS == 3 ]]"
knob_assign_case "arithmetic interior increment assigns" \
  "WARMUP_ATTEMPTS=1; (( x + WARMUP_ATTEMPTS++ )); [[ \$WARMUP_ATTEMPTS == 2 ]]"
knob_assign_case "let copy-increment assigns" \
  "WARMUP_ATTEMPTS=1; x=0; let x=WARMUP_ATTEMPTS++; [[ \$WARMUP_ATTEMPTS == 2 ]]"
knob_assign_case "mapfile count-option assigns" \
  "mapfile -n 1 -t WARMUP_ATTEMPTS <<<\"a\"; [[ \${WARMUP_ATTEMPTS[0]} == a ]]"
knob_assign_case "attached array-read assigns" \
  "unset WARMUP_ATTEMPTS; read -aWARMUP_ATTEMPTS <<<\"x y\"; [[ \${WARMUP_ATTEMPTS[1]} == y ]]"
knob_assign_case "index-postfix assigns" \
  "a=(); a[WARMUP_ATTEMPTS++]=1 2>/dev/null; [[ \$WARMUP_ATTEMPTS == 1 ]]"
knob_assign_case "c-style-for or-assign assigns" \
  "WARMUP_ATTEMPTS=0; for ((i=0; i<3; i++, WARMUP_ATTEMPTS|=i)); do :; done; [[ \$WARMUP_ATTEMPTS == 3 ]]"
# Round-12 prefix×mechanism cells (all hole-fixes except R12-BLTN,
# which the pre-fix scan already flags through the unanchored
# assign-op: it stays as a regression lock-in. Each other shape below
# sails through the pre-fix line scan and exits 0 there; post-fix the
# shared core strips the prefix — or collapses the keyword run — and
# the same line pattern fires). Cell table (R = negative fixture
# below; the
# mechanism proof beside it executes the shape to prove the verdict
# judges a real assignment):
#
# prefix \ mechanism | read-attached | read | let-post++ | for-in | fd-bare
# env VAR=           | R12-ENV-ATT   | .    | .          | .      | .
# redirect >f/<f    | R12-REDIR-ATT | .    | .          | .      | R12-FDLT
# herestring-lead    | .             | R12-HERE | .      | .      | .
# command/builtin    | R12-CMD-ATT   | .    | R12-BLTN   | .      | .
# coproc-prefix      | R12-COPROC-ATT| .    | .          | .      | .
# keyword x3         | .             | R12-KW3 | R12-KWLET | R12-KWFIN | .
# (. = same strip path as the R cell in its row: the stripped remainder
# is identical in form, so the pattern verdict transfers. Keyword rows
# use only shell-valid stacks: stacked `then` never parses, `++K`
# matches the unanchored pre-increment, `K+=1` matches the unanchored
# assign-op, and c-style headers always re-enter the arith alternative
# through their parens — so none of those can be a keyword hole.)
R12ENVATT_CI="$(mktemp "$STUBS/ci-r12envatt.XXXXXX")"
cp "$CI_YML" "$R12ENVATT_CI"
printf '          run: FOO=1 read -a%s x\n' "$WARMUP_KNOB" >>"$R12ENVATT_CI"
neg_ci_fixture "env-prefixed attached read override is detected" "$WARMUP_KNOB" "$R12ENVATT_CI"
knob_assign_case "env-prefixed attached read assigns" \
  "unset WARMUP_ATTEMPTS; FOO=1 read -aWARMUP_ATTEMPTS <<<\"x y\"; [[ \${WARMUP_ATTEMPTS[1]} == y ]]"
R12REDIRATT_CI="$(mktemp "$STUBS/ci-r12rediratt.XXXXXX")"
cp "$CI_YML" "$R12REDIRATT_CI"
printf '          run: >/dev/null read -a%s x\n' "$WARMUP_KNOB" >>"$R12REDIRATT_CI"
neg_ci_fixture "redirect-prefixed attached read override is detected" "$WARMUP_KNOB" "$R12REDIRATT_CI"
knob_assign_case "redirect-prefixed attached read assigns" \
  "unset WARMUP_ATTEMPTS; >/dev/null read -aWARMUP_ATTEMPTS <<<\"x y\"; [[ \${WARMUP_ATTEMPTS[1]} == y ]]"
R12FDALT_CI="$(mktemp "$STUBS/ci-r12fdlt.XXXXXX")"
cp "$CI_YML" "$R12FDALT_CI"
printf '          run: {%s}< /dev/null :\n' "$WARMUP_KNOB" >>"$R12FDALT_CI"
neg_ci_fixture "lead-redirect bare fd-alloc override is detected" "$WARMUP_KNOB" "$R12FDALT_CI"
knob_assign_case "lead-redirect bare fd-alloc assigns" \
  "{WARMUP_ATTEMPTS}< /dev/null :; [[ \$WARMUP_ATTEMPTS =~ ^[0-9]+\$ ]]"
R12HERE_CI="$(mktemp "$STUBS/ci-r12here.XXXXXX")"
cp "$CI_YML" "$R12HERE_CI"
printf '          run: <<<"hi" read %s\n' "$WARMUP_KNOB" >>"$R12HERE_CI"
neg_ci_fixture "herestring-lead read override is detected" "$WARMUP_KNOB" "$R12HERE_CI"
knob_assign_case "herestring-lead read assigns" \
  "unset WARMUP_ATTEMPTS; <<<\"hi\" read WARMUP_ATTEMPTS; [[ \$WARMUP_ATTEMPTS == hi ]]"
R12CMDATT_CI="$(mktemp "$STUBS/ci-r12cmdatt.XXXXXX")"
cp "$CI_YML" "$R12CMDATT_CI"
printf '          run: command read -a%s x\n' "$WARMUP_KNOB" >>"$R12CMDATT_CI"
neg_ci_fixture "command-prefixed attached read override is detected" "$WARMUP_KNOB" "$R12CMDATT_CI"
knob_assign_case "command-prefixed attached read assigns" \
  "unset WARMUP_ATTEMPTS; command read -aWARMUP_ATTEMPTS <<<\"x y\"; [[ \${WARMUP_ATTEMPTS[1]} == y ]]"
R12BLTN_CI="$(mktemp "$STUBS/ci-r12bltn.XXXXXX")"
cp "$CI_YML" "$R12BLTN_CI"
printf '          run: builtin let %s+=1\n' "$WARMUP_KNOB" >>"$R12BLTN_CI"
# Lock-in: the pre-fix scan already flags the unanchored assign-op.
neg_ci_fixture "builtin-prefixed let override is detected" "$WARMUP_KNOB" "$R12BLTN_CI"
knob_assign_case "builtin-prefixed let assigns" \
  "WARMUP_ATTEMPTS=1; builtin let WARMUP_ATTEMPTS+=1; [[ \$WARMUP_ATTEMPTS == 2 ]]"
R12COPROCATT_CI="$(mktemp "$STUBS/ci-r12coprocatt.XXXXXX")"
cp "$CI_YML" "$R12COPROCATT_CI"
printf '          run: coproc read -a%s x\n' "$WARMUP_KNOB" >>"$R12COPROCATT_CI"
neg_ci_fixture "coproc-prefixed attached read override is detected" "$WARMUP_KNOB" "$R12COPROCATT_CI"
# No parent-visible assignment to prove: coproc runs the command in a
# subshell, so the array lands there. The scan still flags (the shape
# assigns a knob in the re-entered shell); the mechanism proof is the
# attached-read proof above, and the subshell semantics are pinned by
# the existing coproc-name proof.
R12KW3_CI="$(mktemp "$STUBS/ci-r12kw3.XXXXXX")"
cp "$CI_YML" "$R12KW3_CI"
printf '          run: ! ! ! read %s\n' "$WARMUP_KNOB" >>"$R12KW3_CI"
neg_ci_fixture "triple-bang read override is detected" "$WARMUP_KNOB" "$R12KW3_CI"
knob_assign_case "triple-bang read assigns" \
  "unset WARMUP_ATTEMPTS; ! ! ! read WARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi ]]"
R12KWLET_CI="$(mktemp "$STUBS/ci-r12kwlet.XXXXXX")"
cp "$CI_YML" "$R12KWLET_CI"
printf '          run: ! ! ! let %s++\n' "$WARMUP_KNOB" >>"$R12KWLET_CI"
neg_ci_fixture "triple-bang let-postfix override is detected" "$WARMUP_KNOB" "$R12KWLET_CI"
knob_assign_case "triple-bang let-postfix assigns" \
  "WARMUP_ATTEMPTS=1; ! ! ! let WARMUP_ATTEMPTS++; [[ \$WARMUP_ATTEMPTS == 2 ]]"
R12KWFIN_CI="$(mktemp "$STUBS/ci-r12kwfin.XXXXXX")"
cp "$CI_YML" "$R12KWFIN_CI"
printf '          run: if ! time -p for %s in 7; do :; done 2>/dev/null; then :; fi\n' "$WARMUP_KNOB" >>"$R12KWFIN_CI"
neg_ci_fixture "conditioned for-loop override is detected" "$WARMUP_KNOB" "$R12KWFIN_CI"
knob_assign_case "conditioned for-loop assigns" \
  "unset WARMUP_ATTEMPTS; if ! time -p for WARMUP_ATTEMPTS in 7; do :; done 2>/dev/null; then :; else [[ \$WARMUP_ATTEMPTS == 7 ]]; fi"
# Round-13 knob cells (all hole-fixes: the pre-fix line scan misses the
# bare mapfile target, the env-prefixed fd-alloc evidence, and the
# let-subscript increment, and exits 0; post-fix each flags).
# Wrapper-prefixed knob reads (`setsid -w read K`, `taskset 0x1 read K`)
# stay knob-clean by construction — the fork/exec child assigns, never
# the parent the budget pins track. Wrappers are pinned instead on the
# variable-call side (perf gate), where execution is the verdict.
# Each shape below was executed locally to prove the knob really
# assigns before pinning the scan verdict.
R13MAPBARE_CI="$(mktemp "$STUBS/ci-r13mapbare.XXXXXX")"
cp "$CI_YML" "$R13MAPBARE_CI"
printf '          run: mapfile %s\n' "$WARMUP_KNOB" >>"$R13MAPBARE_CI"
neg_ci_fixture "bare mapfile target override is detected" "$WARMUP_KNOB" "$R13MAPBARE_CI"
knob_assign_case "bare mapfile assigns" \
  "unset WARMUP_ATTEMPTS; mapfile WARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R13FDPFX_CI="$(mktemp "$STUBS/ci-r13fdpfx.XXXXXX")"
cp "$CI_YML" "$R13FDPFX_CI"
printf '          run: FOO=1 exec {%s}>/dev/null\n' "$WARMUP_KNOB" >>"$R13FDPFX_CI"
neg_ci_fixture "env-prefixed fd-alloc override is detected" "$WARMUP_KNOB" "$R13FDPFX_CI"
knob_assign_case "env-prefixed fd-alloc assigns" \
  "unset WARMUP_ATTEMPTS; FOO=1 exec {WARMUP_ATTEMPTS}>/dev/null; [[ \$WARMUP_ATTEMPTS =~ ^[0-9]+\$ ]]"
R13LETSUB_CI="$(mktemp "$STUBS/ci-r13letsub.XXXXXX")"
cp "$CI_YML" "$R13LETSUB_CI"
printf '          run: let a[%s++]=1\n' "$WARMUP_KNOB" >>"$R13LETSUB_CI"
neg_ci_fixture "let-subscript increment override is detected" "$WARMUP_KNOB" "$R13LETSUB_CI"
knob_assign_case "let-subscript increment assigns" \
  "WARMUP_ATTEMPTS=0; a=(); let a[WARMUP_ATTEMPTS++]=1; [[ \$WARMUP_ATTEMPTS == 1 ]]"
# Round-14 knob cells (hole-fixes: the pre-fix scans miss every shape
# below and exit 0; post-fix each flags). Quoted mapfile/readarray
# targets dequote to the knob literal the line pattern cannot see;
# the synth canonicalizer parses the target word exactly like the
# shell and re-emits its plain spelling (literally-spelled targets
# stay the raw scan's own, so no double report). Each shape below
# was executed locally to prove the knob really assigns.
R14MAPDQ_CI="$(mktemp "$STUBS/ci-r14mapdq.XXXXXX")"
cp "$CI_YML" "$R14MAPDQ_CI"
printf '          run: mapfile "%s"\n' "$WARMUP_KNOB" >>"$R14MAPDQ_CI"
neg_ci_fixture "double-quoted mapfile target override is detected" "$WARMUP_KNOB" "$R14MAPDQ_CI"
knob_assign_case "double-quoted mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14MAPSQ_CI="$(mktemp "$STUBS/ci-r14mapsq.XXXXXX")"
cp "$CI_YML" "$R14MAPSQ_CI"
printf "          run: mapfile '%s'\n" "$WARMUP_KNOB" >>"$R14MAPSQ_CI"
neg_ci_fixture "single-quoted mapfile target override is detected" "$WARMUP_KNOB" "$R14MAPSQ_CI"
knob_assign_case "single-quoted mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile 'WARMUP_ATTEMPTS' <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14MAPSPLIT_CI="$(mktemp "$STUBS/ci-r14mapsplit.XXXXXX")"
cp "$CI_YML" "$R14MAPSPLIT_CI"
printf '          run: mapfile %s\n' "WARMUP_''ATTEMPTS" >>"$R14MAPSPLIT_CI"
neg_ci_fixture "quote-split mapfile target override is detected" "$WARMUP_KNOB" "$R14MAPSPLIT_CI"
knob_assign_case "quote-split mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile WARMUP_''ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14MAPANSI_CI="$(mktemp "$STUBS/ci-r14mapansi.XXXXXX")"
cp "$CI_YML" "$R14MAPANSI_CI"
printf '          run: mapfile $\x27%s\x27\n' "$WARMUP_KNOB" >>"$R14MAPANSI_CI"
neg_ci_fixture "ansi-c mapfile target override is detected" "$WARMUP_KNOB" "$R14MAPANSI_CI"
knob_assign_case "ansi-c mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile \$'WARMUP_ATTEMPTS' <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14MAPESC_CI="$(mktemp "$STUBS/ci-r14mapesc.XXXXXX")"
cp "$CI_YML" "$R14MAPESC_CI"
printf '          run: mapfile %s\n' "W\\ARMUP_ATTEMPTS" >>"$R14MAPESC_CI"
neg_ci_fixture "backslash-escaped mapfile target override is detected" "$WARMUP_KNOB" "$R14MAPESC_CI"
knob_assign_case "backslash-escaped mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile W\\ARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
# Lock-in: the pre-fix line pattern already spells the bare readarray
# target, so it flags before and after; the pin guards the spelling
# against regressions.
R14READARR_CI="$(mktemp "$STUBS/ci-r14readarr.XXXXXX")"
cp "$CI_YML" "$R14READARR_CI"
printf '          run: readarray %s\n' "$WARMUP_KNOB" >>"$R14READARR_CI"
neg_ci_fixture "bare readarray target override is detected" "$WARMUP_KNOB" "$R14READARR_CI"
knob_assign_case "bare readarray target assigns" \
  "unset WARMUP_ATTEMPTS; readarray WARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14READARRQ_CI="$(mktemp "$STUBS/ci-r14readarrq.XXXXXX")"
cp "$CI_YML" "$R14READARRQ_CI"
printf '          run: readarray "%s"\n' "$WARMUP_KNOB" >>"$R14READARRQ_CI"
neg_ci_fixture "quoted readarray target override is detected" "$WARMUP_KNOB" "$R14READARRQ_CI"
knob_assign_case "quoted readarray target assigns" \
  "unset WARMUP_ATTEMPTS; readarray \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
# Round-14 let/array-literal/declaration knob cells (hole-fixes).
R14LETMULTI_CI="$(mktemp "$STUBS/ci-r14letmulti.XXXXXX")"
cp "$CI_YML" "$R14LETMULTI_CI"
printf '          run: let x=1 a[%s++]=1\n' "$WARMUP_KNOB" >>"$R14LETMULTI_CI"
neg_ci_fixture "multi-arg let-subscript override is detected" "$WARMUP_KNOB" "$R14LETMULTI_CI"
knob_assign_case "multi-arg let-subscript assigns" \
  "WARMUP_ATTEMPTS=0; a=(); let x=1 a[WARMUP_ATTEMPTS++]=1; [[ \$WARMUP_ATTEMPTS == 1 ]]"
R14LETDD_CI="$(mktemp "$STUBS/ci-r14letdd.XXXXXX")"
cp "$CI_YML" "$R14LETDD_CI"
printf '          run: let -- a[%s]=1\n' "$WARMUP_KNOB" >>"$R14LETDD_CI"
neg_ci_fixture "dashdash let-subscript override is detected" "$WARMUP_KNOB" "$R14LETDD_CI"
knob_assign_case "dashdash let-subscript assigns" \
  "WARMUP_ATTEMPTS=0; a=(); let -- a[WARMUP_ATTEMPTS]=1; [[ \${a[0]} == 1 ]]"
R14ARRLIT_CI="$(mktemp "$STUBS/ci-r14arrlit.XXXXXX")"
cp "$CI_YML" "$R14ARRLIT_CI"
printf '          run: a=([%s++]=1)\n' "$WARMUP_KNOB" >>"$R14ARRLIT_CI"
neg_ci_fixture "array-literal subscript override is detected" "$WARMUP_KNOB" "$R14ARRLIT_CI"
knob_assign_case "array-literal subscript assigns" \
  "WARMUP_ATTEMPTS=0; a=(); a=([WARMUP_ATTEMPTS++]=1); [[ \$WARMUP_ATTEMPTS == 1 ]]"
R14DECLSUB_CI="$(mktemp "$STUBS/ci-r14declsub.XXXXXX")"
cp "$CI_YML" "$R14DECLSUB_CI"
{
printf '          run: declare a[%s]=1\n' "$WARMUP_KNOB"
printf '          run: typeset a[%s]+=1\n' "$WARMUP_KNOB"
printf '          run: local a[%s]=1\n' "$WARMUP_KNOB"
} >>"$R14DECLSUB_CI"
neg_ci_fixture "declaration subscript override is detected" "$WARMUP_KNOB" "$R14DECLSUB_CI"
knob_assign_case "declaration subscript really assigns the element" \
  "unset a; declare a[WARMUP_ATTEMPTS]=1 2>/dev/null; [[ \${a[0]} == 1 ]]"
# Round-14 trap-action fd-alloc knob cell (hole-fix: the pre-fix synth
# never descends into same-shell trap actions, so the env-prefixed
# fd-allocation evidence is invisible and the scan exits 0; post-fix
# the synth recurses into trap actions and eval payloads, emitting
# only position-independent token evidence there — the consumed
# fd-unit — never statement-shaped doppelgangers, so the round-11/12
# nested split keeps holding). The action runs in the current shell
# on signal, so the fd-allocation really assigns the knob.
R14EVALMAP_CI="$(mktemp "$STUBS/ci-r14evalmap.XXXXXX")"
cp "$CI_YML" "$R14EVALMAP_CI"
printf "          run: FOO=1 eval 'mapfile \"%s\"'\n" "$WARMUP_KNOB" >>"$R14EVALMAP_CI"
# Knob hole-fix (the pre-fix knob synth never descends into eval
# payloads); the nested carrier already flags the dequoted target,
# so this is a lock-in on the carrier side.
neg_ci_fixture "eval-payload quoted mapfile override is detected" "$WARMUP_KNOB" "$R14EVALMAP_CI"
knob_assign_case "eval-payload quoted mapfile assigns" \
  "unset WARMUP_ATTEMPTS; eval 'mapfile \"WARMUP_ATTEMPTS\" <<<\"hi\"'; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14TRAPMAP_CI="$(mktemp "$STUBS/ci-r14trapmap.XXXXXX")"
cp "$CI_YML" "$R14TRAPMAP_CI"
printf "          run: trap 'mapfile \"%s\"' EXIT\n" "$WARMUP_KNOB" >>"$R14TRAPMAP_CI"
# Knob hole-fix (the pre-fix knob synth never descends into trap
# actions); the nested carrier already flags the dequoted target,
# so this is a lock-in on the carrier side — pinned here through the
# knob scan, which now judges the quoted target too.
neg_ci_fixture "trap-action quoted mapfile override is detected" "$WARMUP_KNOB" "$R14TRAPMAP_CI"
knob_assign_case "trap-action quoted mapfile assigns on signal" \
  "unset WARMUP_ATTEMPTS; trap 'mapfile \"WARMUP_ATTEMPTS\" <<<\"hi\"' USR1; kill -USR1 \$\$ 2>/dev/null; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14TRAPFD_CI="$(mktemp "$STUBS/ci-r14trapfd.XXXXXX")"
cp "$CI_YML" "$R14TRAPFD_CI"
printf "          run: trap 'FOO=1 exec {%s}>/dev/null' USR1\n" "$WARMUP_KNOB" >>"$R14TRAPFD_CI"
neg_ci_fixture "trap-action prefixed fd-alloc override is detected" "$WARMUP_KNOB" "$R14TRAPFD_CI"
knob_assign_case "trap-action prefixed fd-alloc assigns" \
  "unset WARMUP_ATTEMPTS; trap 'FOO=1 exec {WARMUP_ATTEMPTS}>/dev/null' USR1; kill -USR1 \$\$ 2>/dev/null; [[ \$WARMUP_ATTEMPTS =~ ^[0-9]+\$ ]]"
# Round-14 same-shell synthesis lock-ins: a literally-spelled knob
# target stays the raw line scan's own at any nesting depth (the
# mapfile alternative needs no left boundary), and the nested
# carrier re-parses the composition as code — so trap-into-eval and
# eval-into-trap mapfile compositions flag on both scans pre and
# post (verified by replay against the committed scans). The knob
# synth's nested token-only restriction changes nothing here: no
# doppelganger is needed where the raw pattern already matches.
R14TRAPEVALMAP_CI="$(mktemp "$STUBS/ci-r14trapevalmap.XXXXXX")"
cp "$CI_YML" "$R14TRAPEVALMAP_CI"
printf "          run: trap 'eval \"mapfile %s\"' EXIT\n" "$WARMUP_KNOB" >>"$R14TRAPEVALMAP_CI"
neg_ci_fixture "trap-into-eval mapfile composition is detected" "$WARMUP_KNOB" "$R14TRAPEVALMAP_CI"
knob_assign_case "trap-into-eval mapfile assigns on signal" \
  "unset WARMUP_ATTEMPTS; trap 'eval \"mapfile WARMUP_ATTEMPTS <<<\\\"hi\\\"\"' USR1; kill -USR1 \$\$ 2>/dev/null; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R14EVALTRAPMAP_CI="$(mktemp "$STUBS/ci-r14evaltrapmap.XXXXXX")"
cp "$CI_YML" "$R14EVALTRAPMAP_CI"
printf "          run: eval 'trap \"mapfile %s\" EXIT'\n" "$WARMUP_KNOB" >>"$R14EVALTRAPMAP_CI"
neg_ci_fixture "eval-into-trap mapfile composition is detected" "$WARMUP_KNOB" "$R14EVALTRAPMAP_CI"
knob_assign_case "eval-into-trap mapfile assigns on signal" \
  "unset WARMUP_ATTEMPTS; eval 'trap \"mapfile WARMUP_ATTEMPTS <<<\\\"hi\\\"\" USR1'; kill -USR1 \$\$ 2>/dev/null; [[ \$WARMUP_ATTEMPTS == hi* ]]"
# Round-15 mapfile/read/printf target cells (hole-fixes: the pre-fix
# target parser spells neither `--`, nor quoted options, nor leading
# redirects, and the line pattern spells quoted read/printf targets
# bare only — so every shape below exits 0; post-fix the shared
# parser skips the shell's own non-target words and the canonical
# target fires, and the read/printf alternatives spell quoted
# targets. Each shape below was executed locally to prove the knob
# really assigns).
R15MAPDD_CI="$(mktemp "$STUBS/ci-r15mapdd.XXXXXX")"
cp "$CI_YML" "$R15MAPDD_CI"
printf '          run: mapfile -- "%s"\n' "$WARMUP_KNOB" >>"$R15MAPDD_CI"
neg_ci_fixture "dashdash quoted mapfile target override is detected" "$WARMUP_KNOB" "$R15MAPDD_CI"
knob_assign_case "dashdash quoted mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile -- \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R15MAPRED_CI="$(mktemp "$STUBS/ci-r15mapred.XXXXXX")"
cp "$CI_YML" "$R15MAPRED_CI"
printf '          run: mapfile < /dev/null "%s"\n' "$WARMUP_KNOB" >>"$R15MAPRED_CI"
neg_ci_fixture "redirect-prefixed quoted mapfile target override is detected" "$WARMUP_KNOB" "$R15MAPRED_CI"
knob_assign_case "redirect-prefixed quoted mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile < <(printf 'hi\n') \"WARMUP_ATTEMPTS\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R15MAPREDLIT_CI="$(mktemp "$STUBS/ci-r15mapredlit.XXXXXX")"
cp "$CI_YML" "$R15MAPREDLIT_CI"
printf '          run: mapfile < /dev/null %s\n' "$WARMUP_KNOB" >>"$R15MAPREDLIT_CI"
neg_ci_fixture "redirect-prefixed literal mapfile target override is detected" "$WARMUP_KNOB" "$R15MAPREDLIT_CI"
knob_assign_case "redirect-prefixed literal mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile < <(printf 'hi\n') WARMUP_ATTEMPTS; [[ \$WARMUP_ATTEMPTS == hi* ]]"
# Lock-in: the pre-fix line pattern already spells a quoted option
# word as junk, so it flags before and after; the pin guards the
# spelling against regressions.
R15MAPQOPT_CI="$(mktemp "$STUBS/ci-r15mapqopt.XXXXXX")"
cp "$CI_YML" "$R15MAPQOPT_CI"
printf '          run: mapfile "-t" %s\n' "$WARMUP_KNOB" >>"$R15MAPQOPT_CI"
neg_ci_fixture "quoted-option mapfile target override is detected" "$WARMUP_KNOB" "$R15MAPQOPT_CI"
knob_assign_case "quoted-option mapfile target assigns" \
  "unset WARMUP_ATTEMPTS; mapfile \"-t\" WARMUP_ATTEMPTS <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R15READQ_CI="$(mktemp "$STUBS/ci-r15readq.XXXXXX")"
cp "$CI_YML" "$R15READQ_CI"
printf '          run: read "%s"\n' "$WARMUP_KNOB" >>"$R15READQ_CI"
neg_ci_fixture "quoted read target override is detected" "$WARMUP_KNOB" "$R15READQ_CI"
knob_assign_case "quoted read target assigns" \
  "unset WARMUP_ATTEMPTS; read \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi ]]"
R15READDQ_CI="$(mktemp "$STUBS/ci-r15readdd.XXXXXX")"
cp "$CI_YML" "$R15READDQ_CI"
printf '          run: read -- "%s"\n' "$WARMUP_KNOB" >>"$R15READDQ_CI"
neg_ci_fixture "dashdash quoted read target override is detected" "$WARMUP_KNOB" "$R15READDQ_CI"
knob_assign_case "dashdash quoted read target assigns" \
  "unset WARMUP_ATTEMPTS; read -- \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi ]]"
R15READAQ_CI="$(mktemp "$STUBS/ci-r15readaq.XXXXXX")"
cp "$CI_YML" "$R15READAQ_CI"
printf '          run: read -a"%s" x\n' "$WARMUP_KNOB" >>"$R15READAQ_CI"
neg_ci_fixture "attached quoted read-array target override is detected" "$WARMUP_KNOB" "$R15READAQ_CI"
knob_assign_case "attached quoted read-array target assigns" \
  "unset WARMUP_ATTEMPTS; read -a\"WARMUP_ATTEMPTS\" x <<<\"hi\"; [[ \${WARMUP_ATTEMPTS[0]} == hi ]]"
R15PRINTQ_CI="$(mktemp "$STUBS/ci-r15printq.XXXXXX")"
cp "$CI_YML" "$R15PRINTQ_CI"
printf '          run: printf -v "%s" %%s hi\n' "$WARMUP_KNOB" >>"$R15PRINTQ_CI"
neg_ci_fixture "quoted printf-v target override is detected" "$WARMUP_KNOB" "$R15PRINTQ_CI"
knob_assign_case "quoted printf-v target assigns" \
  "unset WARMUP_ATTEMPTS; printf -v \"WARMUP_ATTEMPTS\" %s hi; [[ \$WARMUP_ATTEMPTS == hi ]]"
R15PRINTAQ_CI="$(mktemp "$STUBS/ci-r15printaq.XXXXXX")"
cp "$CI_YML" "$R15PRINTAQ_CI"
printf '          run: printf -v"%s" %%s hi\n' "$WARMUP_KNOB" >>"$R15PRINTAQ_CI"
neg_ci_fixture "attached quoted printf-v target override is detected" "$WARMUP_KNOB" "$R15PRINTAQ_CI"
knob_assign_case "attached quoted printf-v target assigns" \
  "unset WARMUP_ATTEMPTS; printf -v\"WARMUP_ATTEMPTS\" %s hi; [[ \$WARMUP_ATTEMPTS == hi ]]"
# Known residual (out of scope for this round): an unknown mapfile
# option letter fails the command itself (verified: `mapfile: -Z:
# invalid option`, rc 2, nothing assigns), but the raw knob line
# pattern still flags the bare shape because it never validated
# option letters — a pre-existing over-match on a non-assigning
# shape, unchanged by this round. The shared target parser (which
# feeds the canonical and nested judges) does validate and stays
# silent there, so obfuscated invalid-option shapes cannot sneak a
# canonical `mapfile K` doppelganger through: `mapfile -Z "K"`
# stays silent on every judge. No pin: the raw over-match predates
# this round and fixing it means reworking the raw option junk,
# a separate cell.
# Round-13 wrapper knob residuals (exit 0 pre and post): a fork/exec
# wrapper child assigns, never the parent the budget pins track, so
# the knob scan stays silent on both shapes. The noassign proof runs
# each with a sentinel knob and requires it untouched.
R13WRAPSILENT_CI="$(mktemp "$STUBS/ci-r13wrapsilent.XXXXXX")"
cp "$CI_YML" "$R13WRAPSILENT_CI"
printf '          run: setsid -w read %s\n' "$WARMUP_KNOB" >>"$R13WRAPSILENT_CI"
printf '          run: taskset 0x1 read %s\n' "$WARMUP_KNOB" >>"$R13WRAPSILENT_CI"
knob_clean_case "fork-exec wrapper knob reads stay clean" "$R13WRAPSILENT_CI"
knob_noassign_case "fork-exec wrapper knob reads really do not assign" \
  "WARMUP_ATTEMPTS=sentinel; setsid -w read WARMUP_ATTEMPTS <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && taskset 0x1 read WARMUP_ATTEMPTS <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]]"
# Round-12 accepted knob residuals (exit 0 pre and post): a builtin
# under a wrapper provably fails (verified: the tool cannot exec it,
# so the parent knob is untouched); `-p` queries a pid and runs no
# command; an invalid option value fails the tool itself. A nested
# shell operand (`bash -c 'read K'`) stays knob-silent by construction
# (the carrier owns nested payloads — pinned loud on the carrier side
# below). The combined fixture pins the silence; the executed proof
# runs all eleven shapes with a sentinel knob and requires it untouched
# (the nested-shell shape echoes its child-side read back, proving the
# silence is nesting, not a dead tool).
R12SILENT_CI="$(mktemp "$STUBS/ci-r12silent.XXXXXX")"
cp "$CI_YML" "$R12SILENT_CI"
{
printf '          run: stdbuf -o0 read %s x\n' "$WARMUP_KNOB"
printf '          run: setsid read %s x\n' "$WARMUP_KNOB"
printf '          run: nohup read %s x\n' "$WARMUP_KNOB"
printf '          run: ionice -c2 read %s x\n' "$WARMUP_KNOB"
printf '          run: taskset -c 0 read %s x\n' "$WARMUP_KNOB"
printf '          run: flock /tmp/x read %s x\n' "$WARMUP_KNOB"
printf '          run: taskset -p 1 read %s x\n' "$WARMUP_KNOB"
printf '          run: ionice -p 1 read %s x\n' "$WARMUP_KNOB"
printf '          run: ionice -c 9 read %s x\n' "$WARMUP_KNOB"
printf '          run: taskset -c x read %s x\n' "$WARMUP_KNOB"
printf '          run: stdbuf -o0 bash -c "read %s x"\n' "$WARMUP_KNOB"
} >>"$R12SILENT_CI"
knob_clean_case "round-12 silent residuals stay knob-clean" "$R12SILENT_CI"
knob_noassign_case "round-12 silent residuals really do not assign" \
  "WARMUP_ATTEMPTS=sentinel; stdbuf -o0 read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && setsid read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && nohup read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && ionice -c2 read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && taskset -c 0 read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && flock /tmp/x read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && taskset -p 1 read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && ionice -p 1 read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && ionice -c 9 read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && taskset -c x read WARMUP_ATTEMPTS x <<<\"hi\" 2>/dev/null || true; [[ \$WARMUP_ATTEMPTS == sentinel ]] && [[ \$(stdbuf -o0 bash -c 'read W<<<\"hi\"; echo \"\$W\"' 2>/dev/null) == hi ]] && [[ \$WARMUP_ATTEMPTS == sentinel ]]"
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
# `then`/`do`/`else`/`if`/`elif`/`while`/`until`, `!`/`command`
# (with options)/`builtin`/`exec` (with options)/`env`-command/
# `time` (with `-p`/`--`)/`coproc` prefixes, `$(...)` substitution,
# backquote spans, `trap` actions (including `eval`-nested and
# `eval`-payload traps, by recursive re-parse), `bash -c` payloads),
# env prefixes (`FOO=1 source ...`, including stacked `FOO=1 BAR=2`
# and quoted values `FOO="a b"`, but NOT `FOO=1 echo source` where the
# carrier word is the command's argument),
# redirect prefixes (`2>/dev/null source ...`, `> f source`, `<<<x`,
# `{FD}>f`, stacked `2> f 3> g`, env-combined `FOO=1 2>f`),
# `read` with an assignment target (a quote-aware walk skips option
# clusters and their arguments, so a bare `read` or an option-only
# `read -r` / `read -p "prompt"` / `read -i text` / `read -ri text`
# sets only REPLY and stays clean; a prompt or option text followed by
# a real target still flags; a live-`$` target (`read "$b"`,
# `read -a $arr`) is indirection the shell assigns through, so it
# flags too, while a single-quoted or escaped `$` (`read '$b'`) is a
# literal name the shell rejects and stays clean),
# mid-command redirects (an unquoted redirect after the command word
# with a carrier word later on the segment — `echo a > f source`,
# attached `a>f`, `echo a 2>&1 source` — fails loud as an unbounded
# side effect; quoted or escaped operators and lone redirects stay
# clean, pinned silent),
# command-word obfuscation (a first word that dequotes to carrier or
# keyword vocabulary but is not spelled literally — `cop''roc`,
# `s''ource`, `expo''rt`, `t''rap` — fails loud, including obfuscated
# keywords, which bash would not even recognize, because the scan
# refuses to certify intent by spelling; a quote-split
# non-vocabulary word such as `'echo'` stays clean, pinned silent),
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
# (`echo '; source'`, `echo 'eval'`, `echo '} eval'`, `echo '${!x}'`) never sits in
# command position and stays clean; the tolerant raw grep reads masked
# input. Bare-word `eval` and `${!` live in the normalized python
# match (command-position `eval`, squote-aware `${!`), not in the raw
# grep, so quoted data never trips a word-boundary alternative. `trap`
# actions re-enter the same segment machinery on the
# ANSI-C/`$IFS`-resolved line: the action word is dequoted and parsed
# as code, so env/redirection prefixes, `command`/`exec`/`env`-command
# prefixes, quote-split words, mid-command redirects, nested `eval`/
# `$(...)`/`bash -c`, and traps nested inside `eval` payloads inside
# the action are judged by exactly the same rules as top-level
# segments (TRAPSRC/TRAPENV/TRAPREDIR/TRAPFDDUP/TRAPSPLIT/TRAPEVAL/
# TRAPSUB/TRAPBQ/SUBTRAPSRC pins); list modes (`-l`/`-p`) and
# carrier-free actions (`trap "echo hi"`) stay clean.
# Backslash-escaped shellcode payloads (`bash -c \"source ...\"`)
# stay silent (pinned ESCAPEDSHCODE): the shared dequote model never
# sees the carrier through the `\"` layer, and escape-aware unquoting
# is follow-up work. Quote-split carrier WORDS are the opposite case:
# `"source"`, `sou''rce`, `e''val` dequote into the loud vocabulary
# and flag (pinned QSRC/QEVAL/...), because the word really executes.
# Single-quote-nested payloads — the form ci.yml uses — flag.
# Backquote spans are collected quote-aware (single-quoted backquotes
# are data and stay clean). `command -v`/`-V` (describe-only, never executes)
# stays clean, as does a literal-name assignment (`export FOO='bar'`,
# `let FOO=1+2`, `FOO=source`): those carry the knob literal, so the
# KNOB scan owns them (pinned by the split pins below, which also prove
# the knob scan fires). Full-line `#`
# comments are dropped, so prose mentioning these words (e.g.
# `above). The`) never counts — only code positions do. Pure: prints
# `line:content` hits, nothing when clean. Exit convention matches
# every other scan here: 0 = the scan ran (hits, if any, go to
# stdout); nonzero = the scan itself crashed.
# Shared scan program (single source of truth): both
# ci_unscannable_forms (carrier scan) and ci_knob_overrides (knob
# synth emission) run this text via stdin, so the prefix-stripping
# core cannot drift between the two judgments.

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
  { grep -nE '<<:|:[[:space:]]*\*[-_A-Za-z0-9]+' "$masked" || (( $? == 1 )) || exit 2
SCAN_TARGET="$ci" python3 <<<"$SCAN_PROGRAM"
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
# Subshell re-entry (round-10 hole-fixes: the pre-fix scan has no
# shellcode walk, so every `bash -c` payload sails through).
SUBSHCODE_CI="$(mktemp "$STUBS/ci-subshcode.XXXXXX")"
cp "$CI_YML" "$SUBSHCODE_CI"
printf '          run: bash -c '\''source ./env.sh'\''\n' >>"$SUBSHCODE_CI"
neg_carrier_fixture "subshell re-entry carrier is rejected" "bash -c 'source" "$SUBSHCODE_CI"
SUBLCSHCODE_CI="$(mktemp "$STUBS/ci-sublcshcode.XXXXXX")"
cp "$CI_YML" "$SUBLCSHCODE_CI"
printf '          run: sh -lc '\''source ./env.sh'\''\n' >>"$SUBLCSHCODE_CI"
neg_carrier_fixture "subshell -lc re-entry carrier is rejected" "sh -lc 'source" "$SUBLCSHCODE_CI"
# Subshell trap action (round-10 hole-fix: the pre-fix scan keeps the
# `-c` operand quoted, so the trap inside never reads as a command).
SUBTRAPSRC_CI="$(mktemp "$STUBS/ci-subtrapsrc.XXXXXX")"
cp "$CI_YML" "$SUBTRAPSRC_CI"
printf '          run: bash -c '\''trap "source ./env.sh" EXIT'\''\n' >>"$SUBTRAPSRC_CI"
neg_carrier_fixture "subshell trap-action carrier is rejected" 'trap "source' "$SUBTRAPSRC_CI"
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
EXPSQDD_CI="$(mktemp "$STUBS/ci-expsqdd.XXXXXX")"
cp "$CI_YML" "$EXPSQDD_CI"
printf "          run: export -- 'WARMUP_ATTEMPTS=1'\n" >>"$EXPSQDD_CI"
neg_carrier_fixture "double-dash single-quoted export carrier is rejected" "export -- '" "$EXPSQDD_CI"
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
READARRAYCARRIER_CI="$(mktemp "$STUBS/ci-readarraycarrier.XXXXXX")"
cp "$CI_YML" "$READARRAYCARRIER_CI"
printf '          run: read -a arr %s\n' "$WARMUP_KNOB" >>"$READARRAYCARRIER_CI"
neg_carrier_fixture "array-read carrier is rejected" "read -a" "$READARRAYCARRIER_CI"
# Live-`$` read targets are indirection the shell assigns through
# (execution-proved above): the knob scan carries no knob literal
# here by design, so the carrier scan owns the reject. Pre-fix the
# carrier stays silent and the child exits 0.
READINDIR_CI="$(mktemp "$STUBS/ci-readindir.XXXXXX")"
cp "$CI_YML" "$READINDIR_CI"
printf "          run: b=%s; read \"\$b\"\\n" "$WARMUP_KNOB" >>"$READINDIR_CI"
neg_carrier_fixture "indirect read target is rejected" "read" "$READINDIR_CI"
READARRINDIR_CI="$(mktemp "$STUBS/ci-readarrindir.XXXXXX")"
cp "$CI_YML" "$READARRINDIR_CI"
printf "          run: b=%s; read -a \"\$b\"\\n" "$WARMUP_KNOB" >>"$READARRINDIR_CI"
neg_carrier_fixture "indirect array-read target is rejected" "read -a" "$READARRINDIR_CI"
# Split of responsibilities, pinned both sides: the knob scan stays
# silent on the literal-free indirection shape (nothing to match),
# while the carrier scan above fails loud on it.
READINDIRKNOB_CI="$(mktemp "$STUBS/ci-readindirknob.XXXXXX")"
cp "$CI_YML" "$READINDIRKNOB_CI"
printf "          run: b=%s; read \"\$b\"\\n" "$WARMUP_KNOB" >>"$READINDIRKNOB_CI"
knob_clean_case "indirect read stays knob-clean" "$READINDIRKNOB_CI"
READPTARG_CI="$(mktemp "$STUBS/ci-readptarg.XXXXXX")"
cp "$CI_YML" "$READPTARG_CI"
printf '          run: read -p "prompt" targetvar\n' >>"$READPTARG_CI"
neg_carrier_fixture "read prompt-plus-target carrier is rejected" "read -p" "$READPTARG_CI"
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
MIDREDIRATT_CI="$(mktemp "$STUBS/ci-midrediratt.XXXXXX")"
cp "$CI_YML" "$MIDREDIRATT_CI"
printf '          run: echo a>f source ./env.sh\n' >>"$MIDREDIRATT_CI"
neg_carrier_fixture "attached mid-command redirect carrier is rejected" "a>f source" "$MIDREDIRATT_CI"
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
TRAPENVEVAL_CI="$(mktemp "$STUBS/ci-trapenveval.XXXXXX")"
cp "$CI_YML" "$TRAPENVEVAL_CI"
printf "          run: trap 'FOO=1 eval \"export X=1\"' EXIT\n" >>"$TRAPENVEVAL_CI"
neg_carrier_fixture "trap-action env-prefixed eval carrier is rejected" "trap 'FOO=1 eval" "$TRAPENVEVAL_CI"
TRAPREDIREVAL_CI="$(mktemp "$STUBS/ci-trapredireval.XXXXXX")"
cp "$CI_YML" "$TRAPREDIREVAL_CI"
printf "          run: trap '2>&1 eval \"export X=1\"' EXIT\n" >>"$TRAPREDIREVAL_CI"
neg_carrier_fixture "trap-action redirect-prefixed eval carrier is rejected" "trap '2>&1 eval" "$TRAPREDIREVAL_CI"
# Round-11 nested knob mechanisms (hole-fixes: the knob text scan is
# blind inside quotes, so the carrier judges them here; the pre-fix
# carrier exits 0 on each and goes red).
TRAPFORKNOB_CI="$(mktemp "$STUBS/ci-trapforknob.XXXXXX")"
cp "$CI_YML" "$TRAPFORKNOB_CI"
printf "          run: trap 'for %s in 1; do :; done' EXIT\n" "$WARMUP_KNOB" >>"$TRAPFORKNOB_CI"
neg_carrier_fixture "trap-action for-loop knob carrier is rejected" "trap 'for $WARMUP_KNOB" "$TRAPFORKNOB_CI"
TRAPSELECTKNOB_CI="$(mktemp "$STUBS/ci-trapselectknob.XXXXXX")"
cp "$CI_YML" "$TRAPSELECTKNOB_CI"
printf "          run: trap 'select %s in 7; do break; done' EXIT\n" "$WARMUP_KNOB" >>"$TRAPSELECTKNOB_CI"
neg_carrier_fixture "trap-action select knob carrier is rejected" "trap 'select $WARMUP_KNOB" "$TRAPSELECTKNOB_CI"
TRAPEXECFDKNOB_CI="$(mktemp "$STUBS/ci-trapexecfdknob.XXXXXX")"
cp "$CI_YML" "$TRAPEXECFDKNOB_CI"
printf "          run: trap 'exec {%s}>f' EXIT\n" "$WARMUP_KNOB" >>"$TRAPEXECFDKNOB_CI"
neg_carrier_fixture "trap-action exec-fd knob carrier is rejected" "trap 'exec {$WARMUP_KNOB" "$TRAPEXECFDKNOB_CI"
TRAPCOPROCKNOB_CI="$(mktemp "$STUBS/ci-trapcoprocknob.XXXXXX")"
cp "$CI_YML" "$TRAPCOPROCKNOB_CI"
printf "          run: trap 'coproc %s { :; }' EXIT\n" "$WARMUP_KNOB" >>"$TRAPCOPROCKNOB_CI"
neg_carrier_fixture "trap-action coproc-name knob carrier is rejected" "trap 'coproc $WARMUP_KNOB" "$TRAPCOPROCKNOB_CI"
TRAPGETOPTSKNOB_CI="$(mktemp "$STUBS/ci-trapgetoptsknob.XXXXXX")"
cp "$CI_YML" "$TRAPGETOPTSKNOB_CI"
printf "          run: trap 'getopts ab %s' EXIT\n" "$WARMUP_KNOB" >>"$TRAPGETOPTSKNOB_CI"
neg_carrier_fixture "trap-action getopts knob carrier is rejected" "trap 'getopts ab $WARMUP_KNOB" "$TRAPGETOPTSKNOB_CI"
TRAPLETKNOB_CI="$(mktemp "$STUBS/ci-trapletknob.XXXXXX")"
cp "$CI_YML" "$TRAPLETKNOB_CI"
printf "          run: trap 'let %s++' EXIT\n" "$WARMUP_KNOB" >>"$TRAPLETKNOB_CI"
neg_carrier_fixture "trap-action let knob carrier is rejected" "trap 'let $WARMUP_KNOB" "$TRAPLETKNOB_CI"
TRAPMAPFILEKNOB_CI="$(mktemp "$STUBS/ci-trapmapfileknob.XXXXXX")"
cp "$CI_YML" "$TRAPMAPFILEKNOB_CI"
printf "          run: trap 'mapfile -t %s' EXIT\n" "$WARMUP_KNOB" >>"$TRAPMAPFILEKNOB_CI"
neg_carrier_fixture "trap-action mapfile knob carrier is rejected" "trap 'mapfile -t $WARMUP_KNOB" "$TRAPMAPFILEKNOB_CI"
# Round-14 same-shell synthesis lock-ins (carrier side): trap-into-eval
# and eval-into-trap mapfile compositions re-parse as code at depth 2,
# so the nested carrier flags the literal target pre and post (verified
# by replay against the committed scans); the knob scan flags the same
# lines through the raw pattern (pinned lock-in on the knob side just
# above). No new hole here — these pins guard the synthesis cells
# against regressions of the nested re-entry.
R14TRAPEVALMAPC_CI="$(mktemp "$STUBS/ci-r14trapevalmapc.XXXXXX")"
cp "$CI_YML" "$R14TRAPEVALMAPC_CI"
printf "          run: trap 'eval \"mapfile %s\"' EXIT\n" "$WARMUP_KNOB" >>"$R14TRAPEVALMAPC_CI"
neg_carrier_fixture "trap-into-eval mapfile carrier is rejected" "trap 'eval \"mapfile $WARMUP_KNOB" "$R14TRAPEVALMAPC_CI"
R14EVALTRAPMAPC_CI="$(mktemp "$STUBS/ci-r14evaltrapmapc.XXXXXX")"
cp "$CI_YML" "$R14EVALTRAPMAPC_CI"
printf "          run: eval 'trap \"mapfile %s\" EXIT'\n" "$WARMUP_KNOB" >>"$R14EVALTRAPMAPC_CI"
neg_carrier_fixture "eval-into-trap mapfile carrier is rejected" "eval 'trap \"mapfile $WARMUP_KNOB" "$R14EVALTRAPMAPC_CI"
# Round-11 wrapper and shell re-entry (hole-fixes: the pre-fix carrier
# exits 0 on each and goes red). Wrappers strip to the judgable core;
# builtins under wrappers stay silent (verified rc=127: exec-based
# wrappers cannot run them), pinned as residuals below.
# One shared eval payload for the wrapper fixtures below (Sonar S1192:
# spelling the payload once keeps the seven fixtures byte-identical
# while the literal appears a single time).
WRAP_PAYLOAD="eval \$PC_CALL \"a\""
TIMEOUTBASH_CI="$(mktemp "$STUBS/ci-timeoutbash.XXXXXX")"
cp "$CI_YML" "$TIMEOUTBASH_CI"
printf '          run: timeout 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$TIMEOUTBASH_CI"
neg_carrier_fixture "timeout-wrapped shell carrier is rejected" "timeout 10 bash" "$TIMEOUTBASH_CI"
NICEBASH_CI="$(mktemp "$STUBS/ci-nicebash.XXXXXX")"
cp "$CI_YML" "$NICEBASH_CI"
printf '          run: nice -n 5 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$NICEBASH_CI"
neg_carrier_fixture "nice-wrapped shell carrier is rejected" "nice -n 5 bash" "$NICEBASH_CI"
SUDOBASH_CI="$(mktemp "$STUBS/ci-sudobash.XXXXXX")"
cp "$CI_YML" "$SUDOBASH_CI"
printf '          run: sudo bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$SUDOBASH_CI"
neg_carrier_fixture "sudo-wrapped shell carrier is rejected" "sudo bash" "$SUDOBASH_CI"
FINDBASH_CI="$(mktemp "$STUBS/ci-findbash.XXXXXX")"
cp "$CI_YML" "$FINDBASH_CI"
printf '          run: find . -name x -exec bash -c '\''%s'\'' \\;\n' "$WRAP_PAYLOAD" >>"$FINDBASH_CI"
neg_carrier_fixture "find-exec shell carrier is rejected" "find . -name x -exec bash" "$FINDBASH_CI"
TIMEPDEVAL_CI="$(mktemp "$STUBS/ci-timepdeval.XXXXXX")"
cp "$CI_YML" "$TIMEPDEVAL_CI"
printf '          run: time -p -- %s\n' "$WRAP_PAYLOAD" >>"$TIMEPDEVAL_CI"
neg_carrier_fixture "time-combined eval carrier is rejected" "time -p -- eval" "$TIMEPDEVAL_CI"
SHELLPATH_CI="$(mktemp "$STUBS/ci-shellpath.XXXXXX")"
cp "$CI_YML" "$SHELLPATH_CI"
printf '          run: /bin/bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$SHELLPATH_CI"
neg_carrier_fixture "pathed-shell carrier is rejected" "/bin/bash -c" "$SHELLPATH_CI"
SHELLOPT_CI="$(mktemp "$STUBS/ci-shellopt.XXXXXX")"
cp "$CI_YML" "$SHELLOPT_CI"
printf '          run: bash -o posix -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$SHELLOPT_CI"
neg_carrier_fixture "option-shell carrier is rejected" "bash -o posix -c" "$SHELLOPT_CI"
# Round-15 wrapper attached-option cells (hole-fixes: the pre-fix
# prefix core spells attached option values for none of these
# wrappers, so each shape below sails through and exits 0; post-fix
# the shared short-cluster parser consumes attached values exactly
# like the tools do, and the shell payload re-enters the scan. Each
# shape was executed locally to prove the payload really runs
# behind the attached form).
R15TOUTK_CI="$(mktemp "$STUBS/ci-r15toutk.XXXXXX")"
cp "$CI_YML" "$R15TOUTK_CI"
printf '          run: timeout -k5 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R15TOUTK_CI"
neg_carrier_fixture "timeout attached kill-after carrier is rejected" "timeout -k5 10 bash" "$R15TOUTK_CI"
R15TOUTS_CI="$(mktemp "$STUBS/ci-r15touts.XXXXXX")"
cp "$CI_YML" "$R15TOUTS_CI"
printf '          run: timeout -sKILL 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R15TOUTS_CI"
neg_carrier_fixture "timeout attached signal carrier is rejected" "timeout -sKILL 10 bash" "$R15TOUTS_CI"
R15NICEN_CI="$(mktemp "$STUBS/ci-r15nicen.XXXXXX")"
cp "$CI_YML" "$R15NICEN_CI"
printf '          run: nice -n-5 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R15NICEN_CI"
neg_carrier_fixture "nice attached negative adjustment carrier is rejected" "nice -n-5 bash" "$R15NICEN_CI"
R15SUDOU_CI="$(mktemp "$STUBS/ci-r15sudou.XXXXXX")"
cp "$CI_YML" "$R15SUDOU_CI"
printf '          run: sudo -uroot bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R15SUDOU_CI"
neg_carrier_fixture "sudo attached user carrier is rejected" "sudo -uroot bash" "$R15SUDOU_CI"
R15XARGSN_CI="$(mktemp "$STUBS/ci-r15xargsn.XXXXXX")"
cp "$CI_YML" "$R15XARGSN_CI"
printf '          run: echo hi | xargs -n1 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R15XARGSN_CI"
neg_carrier_fixture "xargs attached max-args carrier is rejected" "xargs -n1 bash" "$R15XARGSN_CI"
# Lock-in for the round-15 coproc split: a payload that executes in a
# coproc subshell still fires the execution judge (it really runs —
# verified: the subshell writes its marker file), while the binding
# judge stays quiet (pinned clean on the perf side). The carrier
# flagged this shape before this round; the pin guards it.
COPEVAL_CI="$(mktemp "$STUBS/ci-copeval.XXXXXX")"
cp "$CI_YML" "$COPEVAL_CI"
printf '          run: coproc eval '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$COPEVAL_CI"
neg_carrier_fixture "coproc-subshell eval payload carrier is rejected" "coproc eval" "$COPEVAL_CI"
# Round-15 trap-position target cells (hole-fixes on the nested
# carrier side: the pre-fix target parser cannot see through `--`,
# quoted options, or leading redirects inside same-shell trap
# actions, so each sails through and exits 0; post-fix the shared
# parser skips them exactly like the shell. Literally-spelled
# targets stay carrier-silent by construction — the knob scan owns
# them (pinned loud on the knob side above) — so the split pin
# below asserts carrier silence plus the knob fire on one fixture).
R15TRAPMAPDD_CI="$(mktemp "$STUBS/ci-r15trapmapdd.XXXXXX")"
cp "$CI_YML" "$R15TRAPMAPDD_CI"
printf '          run: trap '\''mapfile -- "%s"'\'' EXIT\n' "$WARMUP_KNOB" >>"$R15TRAPMAPDD_CI"
neg_carrier_fixture "trap dashdash mapfile carrier is rejected" "mapfile --" "$R15TRAPMAPDD_CI"
R15TRAPMAPRED_CI="$(mktemp "$STUBS/ci-r15trapmapred.XXXXXX")"
cp "$CI_YML" "$R15TRAPMAPRED_CI"
printf '          run: trap '\''mapfile < /dev/null "%s"'\'' EXIT\n' "$WARMUP_KNOB" >>"$R15TRAPMAPRED_CI"
neg_carrier_fixture "trap redirect mapfile carrier is rejected" "mapfile < /dev/null" "$R15TRAPMAPRED_CI"
ENVSPLIT_CI="$(mktemp "$STUBS/ci-envsplit.XXXXXX")"
cp "$CI_YML" "$ENVSPLIT_CI"
printf '          run: env -S%sbash -c "source ./env.sh"%s\n' "'" "'" >>"$ENVSPLIT_CI"
neg_carrier_fixture "env split-string shell carrier is rejected" "env -S'bash" "$ENVSPLIT_CI"
HERESHELL_CI="$(mktemp "$STUBS/ci-hereshell.XXXXXX")"
cp "$CI_YML" "$HERESHELL_CI"
printf "          run: bash <<< 'source ./env.sh'\n" >>"$HERESHELL_CI"
neg_carrier_fixture "herestring-stdin shell carrier is rejected" "bash <<< 'source" "$HERESHELL_CI"
BAREBASH_CI="$(mktemp "$STUBS/ci-barebash.XXXXXX")"
cp "$CI_YML" "$BAREBASH_CI"
printf '          run: bash\n' >>"$BAREBASH_CI"
neg_carrier_fixture "bare-shell invisible stdin is rejected" "run: bash" "$BAREBASH_CI"
BASHDASHES_CI="$(mktemp "$STUBS/ci-bashdashes.XXXXXX")"
cp "$CI_YML" "$BASHDASHES_CI"
printf '          run: bash -s\n' >>"$BASHDASHES_CI"
neg_carrier_fixture "stdin-flag shell is rejected" "run: bash -s" "$BASHDASHES_CI"
SUDOS_CI="$(mktemp "$STUBS/ci-sudos.XXXXXX")"
cp "$CI_YML" "$SUDOS_CI"
printf '          run: sudo -s\n' >>"$SUDOS_CI"
neg_carrier_fixture "sudo shell-mode is rejected" "run: sudo -s" "$SUDOS_CI"
SUDOI_CI="$(mktemp "$STUBS/ci-sudoi.XXXXXX")"
cp "$CI_YML" "$SUDOI_CI"
printf '          run: sudo -i\n' >>"$SUDOI_CI"
neg_carrier_fixture "sudo login-shell mode is rejected" "run: sudo -i" "$SUDOI_CI"
ALIASSRC_CI="$(mktemp "$STUBS/ci-aliassrc.XXXXXX")"
cp "$CI_YML" "$ALIASSRC_CI"
printf '          run: alias s=source\n' >>"$ALIASSRC_CI"
neg_carrier_fixture "alias-bound carrier vocabulary is rejected" "alias s=source" "$ALIASSRC_CI"
BSEVAL_CI="$(mktemp "$STUBS/ci-bseval.XXXXXX")"
cp "$CI_YML" "$BSEVAL_CI"
printf '          run: \\eval "export X=1"\n' >>"$BSEVAL_CI"
neg_carrier_fixture "backslash-escaped eval carrier is rejected" "\\eval" "$BSEVAL_CI"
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
# Shell-replacing/env-executing prefixes (round 10 hole-fixes: the
# pre-fix scan exits 0 on both and goes red).
EXECSRC_CI="$(mktemp "$STUBS/ci-execsrc.XXXXXX")"
cp "$CI_YML" "$EXECSRC_CI"
printf '          run: exec source ./env.sh\n' >>"$EXECSRC_CI"
neg_carrier_fixture "exec source carrier is rejected" "exec source" "$EXECSRC_CI"
ENVSRC10_CI="$(mktemp "$STUBS/ci-envsrc10.XXXXXX")"
cp "$CI_YML" "$ENVSRC10_CI"
printf '          run: env FOO=1 source ./env.sh\n' >>"$ENVSRC10_CI"
neg_carrier_fixture "env-command source carrier is rejected" "env FOO=1 source" "$ENVSRC10_CI"
# Eval-to-trap synthesis and keyword-segmented trap actions (lock-ins:
# the pre-fix scan already flags both).
EVALTRAPSRC_CI="$(mktemp "$STUBS/ci-evaltrapsrc.XXXXXX")"
cp "$CI_YML" "$EVALTRAPSRC_CI"
printf '          run: eval '\''trap "source ./env.sh" EXIT'\''\n' >>"$EVALTRAPSRC_CI"
neg_carrier_fixture "eval-action trap carrier is rejected" 'trap "source' "$EVALTRAPSRC_CI"
TRAPKWSRC_CI="$(mktemp "$STUBS/ci-trapkwsr.XXXXXX")"
cp "$CI_YML" "$TRAPKWSRC_CI"
printf '          run: trap '\''while source ./env.sh; do :; done'\'' EXIT\n' >>"$TRAPKWSRC_CI"
neg_carrier_fixture "trap keyword-segment carrier is rejected" "trap 'while source" "$TRAPKWSRC_CI"
# Redirect-then-env and trap-action prefixes (TASK-25 round 8): the old
# env/redirect match only allowed env words BEFORE redirections and the
# old trap check knew no prefixes, so every shape below exits 0 there
# (hole-fixes) while the merged loop and the quote-aware trap walk flag
# them here.
REDIRENV_CI="$(mktemp "$STUBS/ci-redirenv.XXXXXX")"
cp "$CI_YML" "$REDIRENV_CI"
printf '          run: >f FOO=1 source ./env.sh\n' >>"$REDIRENV_CI"
neg_carrier_fixture "redirect-then-env source carrier is rejected" ">f FOO=1 source" "$REDIRENV_CI"
# Option-taking command/time prefixes (round-10 hole-fixes: the
# pre-fix scan strips only the bare words, so the option survives as
# the command and the carrier sails through as an argument).
CMDPREDIR_CI="$(mktemp "$STUBS/ci-cmdpredir.XXXXXX")"
cp "$CI_YML" "$CMDPREDIR_CI"
printf '          run: command -p source ./env.sh\n' >>"$CMDPREDIR_CI"
neg_carrier_fixture "command -p source carrier is rejected" "command -p source" "$CMDPREDIR_CI"
CMDDDREDIR_CI="$(mktemp "$STUBS/ci-cmdddredir.XXXXXX")"
cp "$CI_YML" "$CMDDDREDIR_CI"
printf '          run: command -- source ./env.sh\n' >>"$CMDDDREDIR_CI"
neg_carrier_fixture "command -- source carrier is rejected" "command -- source" "$CMDDDREDIR_CI"
TIMEDD_CI="$(mktemp "$STUBS/ci-timedd.XXXXXX")"
cp "$CI_YML" "$TIMEDD_CI"
printf '          run: time -- source ./env.sh\n' >>"$TIMEDD_CI"
neg_carrier_fixture "time -- source carrier is rejected" "time -- source" "$TIMEDD_CI"
# Herestring and fd-allocation redirects (lock-ins: the pre-fix scan
# already flags both — the former by separator splitting, the latter
# by the brace split — verified by replay).
HERESRC_CI="$(mktemp "$STUBS/ci-heresrc.XXXXXX")"
cp "$CI_YML" "$HERESRC_CI"
printf '          run: <<<x source ./env.sh\n' >>"$HERESRC_CI"
neg_carrier_fixture "herestring source carrier is rejected" "<<<x source" "$HERESRC_CI"
FDFDSRC_CI="$(mktemp "$STUBS/ci-fdfdsrc.XXXXXX")"
cp "$CI_YML" "$FDFDSRC_CI"
printf '          run: {FD}>f source ./env.sh\n' >>"$FDFDSRC_CI"
neg_carrier_fixture "fd-allocation source carrier is rejected" "{FD}>f source" "$FDFDSRC_CI"
TRAPENV_CI="$(mktemp "$STUBS/ci-trapenv.XXXXXX")"
cp "$CI_YML" "$TRAPENV_CI"
printf "          run: trap 'FOO=1 source ./env.sh' EXIT\n" >>"$TRAPENV_CI"
neg_carrier_fixture "trap-action env-prefixed source carrier is rejected" "trap 'FOO=1 source" "$TRAPENV_CI"
TRAPREDIR_CI="$(mktemp "$STUBS/ci-trapredir.XXXXXX")"
cp "$CI_YML" "$TRAPREDIR_CI"
printf "          run: trap '>f source ./env.sh' EXIT\n" >>"$TRAPREDIR_CI"
neg_carrier_fixture "trap-action redirect-prefixed source carrier is rejected" "trap '>f source" "$TRAPREDIR_CI"
TRAPFDDUP_CI="$(mktemp "$STUBS/ci-trapfddup.XXXXXX")"
cp "$CI_YML" "$TRAPFDDUP_CI"
printf "          run: trap '2>&1 source ./env.sh' EXIT\n" >>"$TRAPFDDUP_CI"
neg_carrier_fixture "trap-action fd-dup redirect source carrier is rejected" "trap '2>&1 source" "$TRAPFDDUP_CI"
TRAPBRACE_CI="$(mktemp "$STUBS/ci-trapbrace.XXXXXX")"
cp "$CI_YML" "$TRAPBRACE_CI"
printf "          run: trap '{ source ./env.sh; }' EXIT\n" >>"$TRAPBRACE_CI"
neg_carrier_fixture "trap-action brace-group carrier is rejected" "trap '{ source" "$TRAPBRACE_CI"
# Wrapper short-option clusters, cpu-list stride, post-`--` masks
# (round-14 hole-fixes: the pre-fix prefix core consumes neither the
# combined shorts nor the stride/mask forms, so each shape below
# exits 0 there and goes red here). Each shape was executed locally
# to prove the wrapped shell really runs.
R14SETWF_CI="$(mktemp "$STUBS/ci-r14setwf.XXXXXX")"
cp "$CI_YML" "$R14SETWF_CI"
printf "          run: setsid -wf bash -c 'source ./env.sh'\n" >>"$R14SETWF_CI"
neg_carrier_fixture "setsid combined-flag shell carrier is rejected" "setsid -wf bash" "$R14SETWF_CI"
R14SETFW_CI="$(mktemp "$STUBS/ci-r14setfw.XXXXXX")"
cp "$CI_YML" "$R14SETFW_CI"
printf "          run: setsid -fw bash -c 'source ./env.sh'\n" >>"$R14SETFW_CI"
neg_carrier_fixture "setsid reversed-cluster shell carrier is rejected" "setsid -fw bash" "$R14SETFW_CI"
R14TASKAC_CI="$(mktemp "$STUBS/ci-r14taskac.XXXXXX")"
cp "$CI_YML" "$R14TASKAC_CI"
printf "          run: taskset -ac 0 bash -c 'source ./env.sh'\n" >>"$R14TASKAC_CI"
neg_carrier_fixture "taskset combined-flag shell carrier is rejected" "taskset -ac 0 bash" "$R14TASKAC_CI"
R14TASKST_CI="$(mktemp "$STUBS/ci-r14taskst.XXXXXX")"
cp "$CI_YML" "$R14TASKST_CI"
printf "          run: taskset -c 0-1:1 bash -c 'source ./env.sh'\n" >>"$R14TASKST_CI"
neg_carrier_fixture "taskset stride-list shell carrier is rejected" "taskset -c 0-1:1 bash" "$R14TASKST_CI"
R14TASKDD_CI="$(mktemp "$STUBS/ci-r14taskdd.XXXXXX")"
cp "$CI_YML" "$R14TASKDD_CI"
printf "          run: taskset -- 0x1 bash -c 'source ./env.sh'\n" >>"$R14TASKDD_CI"
neg_carrier_fixture "taskset post-dashdash mask shell carrier is rejected" "taskset -- 0x1 bash" "$R14TASKDD_CI"
R14FLOCKXN_CI="$(mktemp "$STUBS/ci-r14flockxn.XXXXXX")"
cp "$CI_YML" "$R14FLOCKXN_CI"
printf "          run: flock -xn /tmp/x bash -c 'source ./env.sh'\n" >>"$R14FLOCKXN_CI"
neg_carrier_fixture "flock combined-flag shell carrier is rejected" "flock -xn" "$R14FLOCKXN_CI"
R14FLOCKXW_CI="$(mktemp "$STUBS/ci-r14flockxw.XXXXXX")"
cp "$CI_YML" "$R14FLOCKXW_CI"
printf "          run: flock -xw 5 /tmp/x bash -c 'source ./env.sh'\n" >>"$R14FLOCKXW_CI"
neg_carrier_fixture "flock combined timeout-flag shell carrier is rejected" "flock -xw 5" "$R14FLOCKXW_CI"
# Env-prefixed eval position (lock-in: the strip core already consumes
# the env prefix before reaching the eval word, so this flags before
# and after; pinned against regressions of the prefix order).
R14EVALENV_CI="$(mktemp "$STUBS/ci-r14evalenv.XXXXXX")"
cp "$CI_YML" "$R14EVALENV_CI"
printf "          run: FOO=1 eval 'source ./env.sh'\n" >>"$R14EVALENV_CI"
neg_carrier_fixture "env-prefixed eval source carrier is rejected" "FOO=1 eval 'source" "$R14EVALENV_CI"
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
scan_crash_case() {
  local desc="$1" scan="$2"
  local out st script fci
  fci="$(mktemp -d "$STUBS/crash.XXXXXX")"
  script="$(mktemp "$STUBS/crashcase.XXXXXX")"
  cat >"$script" <<'EOF'
"$1" "$2"; st=$?
if ((st == 0)); then exit 0; fi
exit "$st"
EOF
  out="$(timeout 30 bash "$script" "$scan" "$fci" 2>&1)"
  st=$?
  rm -rf "$fci" "$script"
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: the crash must fail fast, never hang"
  elif ((st != 2)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc must propagate the scan crash with exactly status 2, got $st (out: $out)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
# Scan-crash propagation pins (round-16 hole-fix: every clean-case
# child already fails loud when its scan crashes, but no pin proved
# a crash reaches status 2 instead of a silent pass. A directory is
# not a readable file, so each real scan errors on it; the child
# must exit exactly 2. Pre-fix replay (a child masking the crash to
# 0/1) goes red here).
scan_crash_case "knob scan crash on an unscannable target propagates status 2" ci_knob_overrides
scan_crash_case "flow scan crash on an unscannable target propagates status 2" ci_flow_env_forms
scan_crash_case "carrier scan crash on an unscannable target propagates status 2" ci_unscannable_forms
R15TRAPMAPLIT_CI="$(mktemp "$STUBS/ci-r15trapmaplit.XXXXXX")"
cp "$CI_YML" "$R15TRAPMAPLIT_CI"
printf '          run: trap '\''mapfile "-t" %s'\'' EXIT\n' "$WARMUP_KNOB" >>"$R15TRAPMAPLIT_CI"
neg_carrier_fixture "trap quoted-option mapfile carrier is rejected" "mapfile \"-t\"" "$R15TRAPMAPLIT_CI"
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
# Round-10 literal mechanisms (hole-fixes): the old scan misses loop
# variables, C-style-for increments, fd-allocation, coproc names,
# `getopts`, attached `printf -v`, and expansion subscripts. The
# carrier scan stays silent on all eight (no carrier word) while the
# extended knob scan fires — pinned by the split pins.
FORLOOPSP_CI="$(mktemp "$STUBS/ci-forloopsp.XXXXXX")"
cp "$CI_YML" "$FORLOOPSP_CI"
printf '          run: for %s in 1 2; do :; done\n' "$WARMUP_KNOB" >>"$FORLOOPSP_CI"
carrier_clean_case "literal for-loop stays carrier-clean (knob scan owns it)" "$FORLOOPSP_CI" "$WARMUP_KNOB"
SELECTSP_CI="$(mktemp "$STUBS/ci-selectsp.XXXXXX")"
cp "$CI_YML" "$SELECTSP_CI"
printf '          run: select %s in a; do break; done\n' "$WARMUP_KNOB" >>"$SELECTSP_CI"
carrier_clean_case "literal select stays carrier-clean (knob scan owns it)" "$SELECTSP_CI" "$WARMUP_KNOB"
CFORSP_CI="$(mktemp "$STUBS/ci-cforsp.XXXXXX")"
cp "$CI_YML" "$CFORSP_CI"
printf '          run: for (( ; ; %s++ )); do break; done\n' "$WARMUP_KNOB" >>"$CFORSP_CI"
carrier_clean_case "literal c-style-for increment stays carrier-clean (knob scan owns it)" "$CFORSP_CI" "$WARMUP_KNOB"
EXECFDSP_CI="$(mktemp "$STUBS/ci-execfdsp.XXXXXX")"
cp "$CI_YML" "$EXECFDSP_CI"
printf '          run: exec {%s}>f\n' "$WARMUP_KNOB" >>"$EXECFDSP_CI"
carrier_clean_case "literal exec-fd stays carrier-clean (knob scan owns it)" "$EXECFDSP_CI" "$WARMUP_KNOB"
COPROCSP_CI="$(mktemp "$STUBS/ci-coprocsp.XXXXXX")"
cp "$CI_YML" "$COPROCSP_CI"
printf '          run: coproc %s { :; }\n' "$WARMUP_KNOB" >>"$COPROCSP_CI"
carrier_clean_case "literal coproc-name stays carrier-clean (knob scan owns it)" "$COPROCSP_CI" "$WARMUP_KNOB"
GETOPTSSP_CI="$(mktemp "$STUBS/ci-getoptssp.XXXXXX")"
cp "$CI_YML" "$GETOPTSSP_CI"
printf '          run: getopts ab %s\n' "$WARMUP_KNOB" >>"$GETOPTSSP_CI"
carrier_clean_case "literal getopts stays carrier-clean (knob scan owns it)" "$GETOPTSSP_CI" "$WARMUP_KNOB"
PRINTFATTSP_CI="$(mktemp "$STUBS/ci-printfattsp.XXXXXX")"
cp "$CI_YML" "$PRINTFATTSP_CI"
printf '          run: printf -v%s x\n' "$WARMUP_KNOB" >>"$PRINTFATTSP_CI"
carrier_clean_case "literal attached printf-v stays carrier-clean (knob scan owns it)" "$PRINTFATTSP_CI" "$WARMUP_KNOB"
SUBDOLLARSP_CI="$(mktemp "$STUBS/ci-subdollarsp.XXXXXX")"
cp "$CI_YML" "$SUBDOLLARSP_CI"
printf "          run: %s[\$i]=99\\n" "$WARMUP_KNOB" >>"$SUBDOLLARSP_CI"
carrier_clean_case "literal expansion-subscript stays carrier-clean (knob scan owns it)" "$SUBDOLLARSP_CI" "$WARMUP_KNOB"
# Silent-shape pins (no knob literal, so the knob scan cannot own
# them): the carrier scan must stay silent on provably inert shapes.
# `read -i/-ri` with no variable target reads into REPLY (the option
# text is data, not a target) — the previous scan flagged both; a real
# target after the option text (`read -i foo bar`, pinned loud below)
# still flags. Quoted or escaped mid-command redirect operators are
# data (no side effect), as is a lone redirect with no carrier word
# after it. A quoted export VALUE (`export FOO='K'`) never assigns K,
# and a quote-split non-carrier word (`'echo'`) dequotes outside the
# loud vocabulary. Each pin runs the scan under `timeout` and fails on
# a crash (exit 2) or any hit.
carrier_silent_case() {
  local desc="$1" fci="$2"
  local out st script
  script="$(mktemp "$STUBS/carriersilent.XXXXXX")"
  cat >"$script" <<'EOF'
hits="$(ci_unscannable_forms "$1")"; st=$?
if ((st != 0)); then echo "FAIL: carrier scan crashed (status $st): [$hits]" >&2; exit 2; fi
if [[ -z $hits ]]; then exit 0; fi
echo "FAIL: ci.yml uses unscannable override carriers: [$hits]" >&2
exit 1
EOF
  out="$(timeout 30 bash "$script" "$fci" 2>&1)"
  st=$?
  rm -f "$script"
  if ((st == 124)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: $desc timed out: the scan must fail fast, never hang"
  elif ((st != 0)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: accepted silent shape went loud ($desc), got $st (out: $out)"
  else
    PASS=$((PASS + 1))
  fi
  return 0
}
# Accepted carrier residuals (each expects exit 0, pre and post): a
# coproc NAME before a simple command is the command itself (the R9
# `coproc source` pin stays loud — only the named shape is accepted,
# and a real `FOO: command not found` proves nothing executes there);
# external wrappers (`sudo`, `timeout`) are outside the carrier
# contract with the same acceptance basis as the variable side;
# `bash --help` describes without executing.
COPFOOSRC_CI="$(mktemp "$STUBS/ci-copfoosrc.XXXXXX")"
cp "$CI_YML" "$COPFOOSRC_CI"
printf '          run: coproc FOO source ./env.sh\n' >>"$COPFOOSRC_CI"
carrier_silent_case "coproc-name source stays silent" "$COPFOOSRC_CI"
SUDOSRC_CI="$(mktemp "$STUBS/ci-sudosrc.XXXXXX")"
cp "$CI_YML" "$SUDOSRC_CI"
printf '          run: sudo source ./env.sh\n' >>"$SUDOSRC_CI"
carrier_silent_case "sudo-wrapped source stays silent" "$SUDOSRC_CI"
TIMEOUTSRC_CI="$(mktemp "$STUBS/ci-timeoutsrc.XXXXXX")"
cp "$CI_YML" "$TIMEOUTSRC_CI"
printf '          run: timeout 5 source ./env.sh\n' >>"$TIMEOUTSRC_CI"
carrier_silent_case "timeout-wrapped source stays silent" "$TIMEOUTSRC_CI"
BASHHELP_CI="$(mktemp "$STUBS/ci-bashhelp.XXXXXX")"
cp "$CI_YML" "$BASHHELP_CI"
printf '          run: bash --help\n' >>"$BASHHELP_CI"
carrier_silent_case "bash help stays silent" "$BASHHELP_CI"
# Round-11 accepted residuals (each stays silent pre and post, with an
# execution proof where the silence rests on runtime behavior rather
# than scan blindness): builtins under exec-based wrappers provably
# fail (verified: `timeout 5 read X` and `nice read X` exit 127, so no
# assignment happens); script-file operands name reviewable repo files;
# benign aliases bind no carrier vocabulary; `echo {K}>f` is a plain
# redirect, not an fd-allocation (no command position).
NICEBUILTIN_CI="$(mktemp "$STUBS/ci-nicebuiltin.XXXXXX")"
cp "$CI_YML" "$NICEBUILTIN_CI"
printf '          run: nice -n 5 source ./env.sh\n' >>"$NICEBUILTIN_CI"
carrier_silent_case "nice-wrapped builtin stays silent" "$NICEBUILTIN_CI"
FINDBUILTIN_CI="$(mktemp "$STUBS/ci-findbuiltin.XXXXXX")"
cp "$CI_YML" "$FINDBUILTIN_CI"
printf '          run: find . -exec source ./env.sh \;\n' >>"$FINDBUILTIN_CI"
carrier_silent_case "find-exec builtin stays silent" "$FINDBUILTIN_CI"
# Round-15 invalid-wrapper residuals (accepted clean with a pin:
# `taskset -ac0` and `taskset -c0` are invalid options — verified
# locally: `taskset: invalid option -- '0'`, rc 1, the payload never
# runs — so the carrier scan has nothing to strip to and rightfully
# stays silent; the scan flags the same payload behind every valid
# wrapper form, pinned loud with the round-15 attached cells above).
R15TSKAC0_CI="$(mktemp "$STUBS/ci-r15tskac0.XXXXXX")"
cp "$CI_YML" "$R15TSKAC0_CI"
printf '          run: taskset -ac0 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R15TSKAC0_CI"
carrier_silent_case "invalid taskset cluster stays silent" "$R15TSKAC0_CI"
R15TSKC0_CI="$(mktemp "$STUBS/ci-r15tskc0.XXXXXX")"
cp "$CI_YML" "$R15TSKC0_CI"
printf '          run: taskset -c0 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R15TSKC0_CI"
carrier_silent_case "invalid taskset attached list stays silent" "$R15TSKC0_CI"
SCRIPTFILE_CI="$(mktemp "$STUBS/ci-scriptfile.XXXXXX")"
cp "$CI_YML" "$SCRIPTFILE_CI"
printf '          run: bash setup.sh\n' >>"$SCRIPTFILE_CI"
carrier_silent_case "script-file operand stays silent" "$SCRIPTFILE_CI"
SCRIPTREDIR_CI="$(mktemp "$STUBS/ci-scriptredir.XXXXXX")"
cp "$CI_YML" "$SCRIPTREDIR_CI"
printf '          run: bash < setup.sh\n' >>"$SCRIPTREDIR_CI"
carrier_silent_case "redirected script-file operand stays silent" "$SCRIPTREDIR_CI"
ALIASBENIGN_CI="$(mktemp "$STUBS/ci-aliasbenign.XXXXXX")"
cp "$CI_YML" "$ALIASBENIGN_CI"
printf '          run: alias l='"'"'ls --color'"'"'\n' >>"$ALIASBENIGN_CI"
carrier_silent_case "benign alias stays silent" "$ALIASBENIGN_CI"
SUDONORMAL_CI="$(mktemp "$STUBS/ci-sudonormal.XXXXXX")"
cp "$CI_YML" "$SUDONORMAL_CI"
printf '          run: sudo systemctl restart x\n' >>"$SUDONORMAL_CI"
carrier_silent_case "sudo external command stays silent" "$SUDONORMAL_CI"
ECHOFD_CI="$(mktemp "$STUBS/ci-echofd.XXXXXX")"
cp "$CI_YML" "$ECHOFD_CI"
printf '          run: echo {%s}>f\n' "$WARMUP_KNOB" >>"$ECHOFD_CI"
carrier_silent_case "mid-command brace redirect stays silent" "$ECHOFD_CI"
# Backslash-escaped shellcode payload (accepted residual with the
# variable-side escape pins: the shared dequote model never sees the
# carrier through the `\"` layer, pre and post).
ESCAPEDSHCODE_CI="$(mktemp "$STUBS/ci-escapedshcode.XXXXXX")"
cp "$CI_YML" "$ESCAPEDSHCODE_CI"
printf '          run: bash -c \\"source ./env.sh\\"\n' >>"$ESCAPEDSHCODE_CI"
carrier_silent_case "escaped shellcode payload stays silent" "$ESCAPEDSHCODE_CI"
READI_CI="$(mktemp "$STUBS/ci-readi.XXXXXX")"
cp "$CI_YML" "$READI_CI"
printf '          run: read -i foo\n' >>"$READI_CI"
carrier_silent_case "targetless read -i stays silent" "$READI_CI"
READRI_CI="$(mktemp "$STUBS/ci-readri.XXXXXX")"
cp "$CI_YML" "$READRI_CI"
printf '          run: read -ri foo\n' >>"$READRI_CI"
carrier_silent_case "targetless read -ri stays silent" "$READRI_CI"
# A single-quoted `$` target is a literal name the shell rejects
# (execution-proved: assigns nothing), so the carrier stays silent —
# the mirror of the live-`$` indirection reject above.
READSQINDIR_CI="$(mktemp "$STUBS/ci-readsqindir.XXXXXX")"
cp "$CI_YML" "$READSQINDIR_CI"
  # shellcheck disable=SC2059 # the fixture must emit a literal $b;
  # a %s argument would need the same literal and trade one
  # informational for another.
printf "          run: read '\$b'\n" >>"$READSQINDIR_CI"
carrier_silent_case "single-quoted read target stays silent" "$READSQINDIR_CI"
READITARG_CI="$(mktemp "$STUBS/ci-readitarg.XXXXXX")"
cp "$CI_YML" "$READITARG_CI"
printf '          run: read -i foo bar\n' >>"$READITARG_CI"
neg_carrier_fixture "read -i with a real target is rejected" "read -i foo bar" "$READITARG_CI"
# Round-12 wrapper cells (hole-fixes, except the eval-env and
# trap-iodup position cells below, which the pre-fix scan already
# flags: those two stay as regression lock-ins. For the rest the
# pre-fix scan has no branch and exits 0; post-fix each strips to the
# shell and the nested carrier word fires). Each shape was executed
# locally to prove the operand really runs.
# Sonar S1192: the "source" needle below repeats across every wrapper
# cell, so it lives in exactly one definition; the shell expands each
# use to the same literal, keeping generated fixture bytes identical.
CARRIER_SOURCE_NEEDLE="source"
R12CSTDOUT_CI="$(mktemp "$STUBS/ci-r12cstdout.XXXXXX")"
cp "$CI_YML" "$R12CSTDOUT_CI"
printf '          run: stdbuf -o0 bash -c "source ./env.sh"\n' >>"$R12CSTDOUT_CI"
neg_carrier_fixture "stdbuf-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CSTDOUT_CI"
R12CSETSID_CI="$(mktemp "$STUBS/ci-r12csetsid.XXXXXX")"
cp "$CI_YML" "$R12CSETSID_CI"
printf '          run: setsid --wait bash -c "source ./env.sh"\n' >>"$R12CSETSID_CI"
neg_carrier_fixture "setsid-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CSETSID_CI"
R12CNOHUP_CI="$(mktemp "$STUBS/ci-r12cnohup.XXXXXX")"
cp "$CI_YML" "$R12CNOHUP_CI"
printf '          run: nohup -- bash -c "source ./env.sh"\n' >>"$R12CNOHUP_CI"
neg_carrier_fixture "nohup-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CNOHUP_CI"
R12CIONICE_CI="$(mktemp "$STUBS/ci-r12cionice.XXXXXX")"
cp "$CI_YML" "$R12CIONICE_CI"
printf '          run: ionice -c2 -n7 bash -c "source ./env.sh"\n' >>"$R12CIONICE_CI"
neg_carrier_fixture "ionice-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CIONICE_CI"
R12CTASKSET_CI="$(mktemp "$STUBS/ci-r12ctaskset.XXXXXX")"
cp "$CI_YML" "$R12CTASKSET_CI"
printf '          run: taskset -c 0 bash -c "source ./env.sh"\n' >>"$R12CTASKSET_CI"
neg_carrier_fixture "taskset-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CTASKSET_CI"
R12CFLOCKSH_CI="$(mktemp "$STUBS/ci-r12cflocksh.XXXXXX")"
cp "$CI_YML" "$R12CFLOCKSH_CI"
printf '          run: flock /tmp/x bash -c "source ./env.sh"\n' >>"$R12CFLOCKSH_CI"
neg_carrier_fixture "flock file-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CFLOCKSH_CI"
R12CFLOCKC_CI="$(mktemp "$STUBS/ci-r12cflockc.XXXXXX")"
cp "$CI_YML" "$R12CFLOCKC_CI"
printf '          run: flock /tmp/x -c "source ./env.sh"\n' >>"$R12CFLOCKC_CI"
neg_carrier_fixture "flock -c code source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CFLOCKC_CI"
R12CXARGS_CI="$(mktemp "$STUBS/ci-r12cxargs.XXXXXX")"
cp "$CI_YML" "$R12CXARGS_CI"
printf '          run: printf "a\\n" | xargs -r bash -c "source ./env.sh"\n' >>"$R12CXARGS_CI"
neg_carrier_fixture "xargs-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CXARGS_CI"
R12CSUDOVAR_CI="$(mktemp "$STUBS/ci-r12csudovar.XXXXXX")"
cp "$CI_YML" "$R12CSUDOVAR_CI"
printf '          run: sudo FOO=1 bash -c "source ./env.sh"\n' >>"$R12CSUDOVAR_CI"
neg_carrier_fixture "sudo assignment-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CSUDOVAR_CI"
R12CNICE2_CI="$(mktemp "$STUBS/ci-r12cnice2.XXXXXX")"
cp "$CI_YML" "$R12CNICE2_CI"
printf '          run: nice -- bash -c "source ./env.sh"\n' >>"$R12CNICE2_CI"
neg_carrier_fixture "nice dashdash-wrapped source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CNICE2_CI"
# Round-12 shell-option cells: -O/+O/+o consume one word, lone + is
# transparent, +clusters run like -ones (all verified against bash).
R12CSHOPT_CI="$(mktemp "$STUBS/ci-r12cshopt.XXXXXX")"
cp "$CI_YML" "$R12CSHOPT_CI"
printf '          run: bash -O extglob -c "source ./env.sh"\n' >>"$R12CSHOPT_CI"
neg_carrier_fixture "shell -O option source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CSHOPT_CI"
R12CSHOPTP_CI="$(mktemp "$STUBS/ci-r12cshoptp.XXXXXX")"
cp "$CI_YML" "$R12CSHOPTP_CI"
printf '          run: bash +o posix -c "source ./env.sh"\n' >>"$R12CSHOPTP_CI"
neg_carrier_fixture "shell +o option source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CSHOPTP_CI"
R12CSHPLUS_CI="$(mktemp "$STUBS/ci-r12cshplus.XXXXXX")"
cp "$CI_YML" "$R12CSHPLUS_CI"
printf '          run: bash +lc "source ./env.sh"\n' >>"$R12CSHPLUS_CI"
neg_carrier_fixture "shell plus-cluster source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CSHPLUS_CI"
R12CSHLONE_CI="$(mktemp "$STUBS/ci-r12cshlone.XXXXXX")"
cp "$CI_YML" "$R12CSHLONE_CI"
printf '          run: bash + -c "source ./env.sh"\n' >>"$R12CSHLONE_CI"
neg_carrier_fixture "shell lone-plus source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CSHLONE_CI"
# Round-12 position cells: eval-payload prefixes, trap fd-duplication,
# and flock -c with a redirect-prefixed payload.
R12CEVALENV_CI="$(mktemp "$STUBS/ci-r12cevalenv.XXXXXX")"
cp "$CI_YML" "$R12CEVALENV_CI"
printf '          run: eval "FOO=1 source ./env.sh"\n' >>"$R12CEVALENV_CI"
# Lock-in: the pre-fix scan already strips the env prefix here.
neg_carrier_fixture "eval env-prefixed source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CEVALENV_CI"
R12CTRAPIODUP_CI="$(mktemp "$STUBS/ci-r12ctrapiodup.XXXXXX")"
cp "$CI_YML" "$R12CTRAPIODUP_CI"
printf '          run: trap "2>&1 source ./env.sh" EXIT\n' >>"$R12CTRAPIODUP_CI"
# Lock-in: the pre-fix scan already strips the fd-dup prefix here.
neg_carrier_fixture "trap fd-dup-prefixed source is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CTRAPIODUP_CI"
R12CFLOCKRED_CI="$(mktemp "$STUBS/ci-r12cflockred.XXXXXX")"
cp "$CI_YML" "$R12CFLOCKRED_CI"
printf '          run: flock /tmp/x -c ">f source ./env.sh"\n' >>"$R12CFLOCKRED_CI"
neg_carrier_fixture "flock redirect-prefixed code is rejected" "$CARRIER_SOURCE_NEEDLE" "$R12CFLOCKRED_CI"
# Round-12 nested attached cells: the attached `-vNAME` (and the
# attached `-aNAME`, lock-in) in a re-entered payload assigns a knob
# the line scan cannot see, so the nested carrier branch fires.
R12CTRAPREAD_CI="$(mktemp "$STUBS/ci-r12ctrapread.XXXXXX")"
cp "$CI_YML" "$R12CTRAPREAD_CI"
printf '          run: trap "read -a%s x" EXIT\n' "$WARMUP_KNOB" >>"$R12CTRAPREAD_CI"
neg_carrier_fixture "trap attached-read is rejected" "read -a" "$R12CTRAPREAD_CI"
knob_clean_case "trap attached-read stays knob-clean" "$R12CTRAPREAD_CI"
R12CTRAPPRINT_CI="$(mktemp "$STUBS/ci-r12ctrapprint.XXXXXX")"
cp "$CI_YML" "$R12CTRAPPRINT_CI"
printf '          run: trap "printf -v%s %%s hi" EXIT\n' "$WARMUP_KNOB" >>"$R12CTRAPPRINT_CI"
neg_carrier_fixture "trap attached printf-v is rejected" "printf -v" "$R12CTRAPPRINT_CI"
knob_clean_case "trap attached printf-v stays knob-clean" "$R12CTRAPPRINT_CI"
R12CSHREAD_CI="$(mktemp "$STUBS/ci-r12cshread.XXXXXX")"
cp "$CI_YML" "$R12CSHREAD_CI"
printf '          run: bash -c "read -a%s x"\n' "$WARMUP_KNOB" >>"$R12CSHREAD_CI"
neg_carrier_fixture "shell-nested attached read is rejected" "read -a" "$R12CSHREAD_CI"
R12CSHPRINT_CI="$(mktemp "$STUBS/ci-r12cshprint.XXXXXX")"
cp "$CI_YML" "$R12CSHPRINT_CI"
printf '          run: bash -c "printf -v%s %%s hi"\n' "$WARMUP_KNOB" >>"$R12CSHPRINT_CI"
neg_carrier_fixture "shell-nested attached printf-v is rejected" "printf -v" "$R12CSHPRINT_CI"
# Round-12 carrier residuals (exit 0 pre and post): an attached
# `-vNAME` for a non-knob name assigns nothing the budgets pin;
# query-mode wrappers (`-p`) and invalid option values never reach a
# command; a sudo assignment before an external stays clean.
R12CPRINTDATA_CI="$(mktemp "$STUBS/ci-r12cprintdata.XXXXXX")"
cp "$CI_YML" "$R12CPRINTDATA_CI"
printf '          run: trap "printf -vFOO %%s hi" EXIT\n' >>"$R12CPRINTDATA_CI"
carrier_silent_case "trap attached non-knob printf-v stays silent" "$R12CPRINTDATA_CI"
R12CTASKQ_CI="$(mktemp "$STUBS/ci-r12ctaskq.XXXXXX")"
cp "$CI_YML" "$R12CTASKQ_CI"
printf '          run: taskset -p 1 bash -c "source ./env.sh"\n' >>"$R12CTASKQ_CI"
carrier_silent_case "taskset -p query stays silent" "$R12CTASKQ_CI"
R12CIONINV_CI="$(mktemp "$STUBS/ci-r12cioninv.XXXXXX")"
cp "$CI_YML" "$R12CIONINV_CI"
printf '          run: ionice -c 9 bash -c "source ./env.sh"\n' >>"$R12CIONINV_CI"
carrier_silent_case "ionice invalid class stays silent" "$R12CIONINV_CI"
R12CSUDOEXT_CI="$(mktemp "$STUBS/ci-r12csudoext.XXXXXX")"
cp "$CI_YML" "$R12CSUDOEXT_CI"
printf '          run: sudo FOO=1 systemctl restart x\n' >>"$R12CSUDOEXT_CI"
carrier_silent_case "sudo assignment external stays silent" "$R12CSUDOEXT_CI"
REDIRSQ_CI="$(mktemp "$STUBS/ci-redirsq.XXXXXX")"
cp "$CI_YML" "$REDIRSQ_CI"
printf "          run: echo a '>f' source ./env.sh\n" >>"$REDIRSQ_CI"
carrier_silent_case "single-quoted mid-command redirect stays silent" "$REDIRSQ_CI"
REDIRDQ_CI="$(mktemp "$STUBS/ci-redirdq.XXXXXX")"
cp "$CI_YML" "$REDIRDQ_CI"
printf '          run: echo a ">f" source ./env.sh\n' >>"$REDIRDQ_CI"
carrier_silent_case "double-quoted mid-command redirect stays silent" "$REDIRDQ_CI"
REDIRESC_CI="$(mktemp "$STUBS/ci-rediresc.XXXXXX")"
cp "$CI_YML" "$REDIRESC_CI"
printf '          run: echo a \\>f source ./env.sh\n' >>"$REDIRESC_CI"
carrier_silent_case "escaped mid-command redirect stays silent" "$REDIRESC_CI"
REDIRLONE_CI="$(mktemp "$STUBS/ci-redirlone.XXXXXX")"
cp "$CI_YML" "$REDIRLONE_CI"
printf '          run: echo a > f\n' >>"$REDIRLONE_CI"
carrier_silent_case "lone mid-command redirect stays silent" "$REDIRLONE_CI"
EXPVALQ_CI="$(mktemp "$STUBS/ci-expvalq.XXXXXX")"
cp "$CI_YML" "$EXPVALQ_CI"
printf "          run: export FOO='WARMUP_ATTEMPTS'\n" >>"$EXPVALQ_CI"
carrier_silent_case "quoted export value stays silent" "$EXPVALQ_CI"
QECHOSAFE_CI="$(mktemp "$STUBS/ci-qechosafe.XXXXXX")"
cp "$CI_YML" "$QECHOSAFE_CI"
printf "          run: 'echo' hi\n" >>"$QECHOSAFE_CI"
carrier_silent_case "quote-split non-carrier word stays silent" "$QECHOSAFE_CI"
BRACEEVAL_CI="$(mktemp "$STUBS/ci-braceeval.XXXXXX")"
cp "$CI_YML" "$BRACEEVAL_CI"
printf "          run: echo '} eval'\n" >>"$BRACEEVAL_CI"
carrier_silent_case "quoted brace-eval data stays silent" "$BRACEEVAL_CI"
FOOECHO_CI="$(mktemp "$STUBS/ci-foo-echo.XXXXXX")"
cp "$CI_YML" "$FOOECHO_CI"
printf '          run: FOO=1 echo source\n' >>"$FOOECHO_CI"
carrier_silent_case "env-prefixed non-carrier stays silent" "$FOOECHO_CI"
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
#   option-only forms (`read -r`, `read -t 5`, `read -p "prompt"`,
#   `read -i text`, `read -ri text` — the `-i` text is initial input,
#   not a target, verified: `read -i foo` still reads into REPLY); a
#   prompt followed by a real target (`read -p "prompt" var`) still
#   flags, because the target assigns — pinned loud just below;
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
# the scan contract covers every form that carries a knob literal —
# flagged, or pinned silent as an enumerated residual (fork/exec
# wrapper knob reads, targetless and option-only reads, dynamic
# no-literal assignments, mid-command redirects, quote-split
# non-vocabulary words, describe-only and never-executing wrapper
# forms such as setsid -c/--ctty and the invalid taskset option forms,
# coproc-subshell carrier residuals) — plus the
# carrier syntaxes above. The round-15 target review re-closed the
# contract on quoted and prefixed knob targets (dashdash, quoted
# options, leading redirects, quoted read/printf spellings) and on
# attached wrapper option values: each was a silent hole, each now
# flags with a pin in the index above. The round-16 review re-closed
# the contract on fd-alloc/compound-source/printf-option targets,
# readarray spellings, invalid-mapfile options (pinned over-match),
# and quoted/redirect/xargs/sudo/abbreviated wrapper spellings:
# each was a silent hole, each now flags with a pin in the index
# above; the invalid-option over-match stays loud in the safe
# direction with an execution proof of non-assignment.
# Round-16 target cells (hole-fixes with execution proofs: the pre-fix
# target parser spells no fd-alloc prefix, no quoted printf option, and
# no redirect before the printf option — each shape below sails through
# and exits 0; post-fix the shared skipper and the printf parser see
# through every spelling, and the canonical target fires. Each shape
# was executed locally to prove the knob really assigns).
R16MAPFD_CI="$(mktemp "$STUBS/ci-r16mapfd.XXXXXX")"
cp "$CI_YML" "$R16MAPFD_CI"
printf '          run: mapfile {fd}</dev/null "%s" <<<"hi"\n' "$WARMUP_KNOB" >>"$R16MAPFD_CI"
neg_ci_fixture "fd-alloc redirect mapfile target is detected" "$WARMUP_KNOB" "$R16MAPFD_CI"
knob_assign_case "fd-alloc redirect mapfile assigns" \
  "unset WARMUP_ATTEMPTS; mapfile {fd}</dev/null \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R16READFD_CI="$(mktemp "$STUBS/ci-r16readfd.XXXXXX")"
cp "$CI_YML" "$R16READFD_CI"
printf '          run: readarray {fd}</dev/null "%s" <<<"hi"\n' "$WARMUP_KNOB" >>"$R16READFD_CI"
neg_ci_fixture "fd-alloc redirect readarray target is detected" "$WARMUP_KNOB" "$R16READFD_CI"
knob_assign_case "fd-alloc redirect readarray assigns" \
  "unset WARMUP_ATTEMPTS; readarray {fd}</dev/null \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ \$WARMUP_ATTEMPTS == hi* ]]"
R16PRINTQOPT_CI="$(mktemp "$STUBS/ci-r16printqopt.XXXXXX")"
cp "$CI_YML" "$R16PRINTQOPT_CI"
printf '          run: printf "-v" "%s" %%s hi\n' "$WARMUP_KNOB" >>"$R16PRINTQOPT_CI"
neg_ci_fixture "quoted printf -v option target is detected" "$WARMUP_KNOB" "$R16PRINTQOPT_CI"
knob_assign_case "quoted printf -v option assigns" \
  "unset WARMUP_ATTEMPTS; printf \"-v\" \"WARMUP_ATTEMPTS\" %s hi; [[ \$WARMUP_ATTEMPTS == hi ]]"
R16PRINTRED_CI="$(mktemp "$STUBS/ci-r16printred.XXXXXX")"
cp "$CI_YML" "$R16PRINTRED_CI"
printf '          run: printf >f -v "%s" %%s hi\n' "$WARMUP_KNOB" >>"$R16PRINTRED_CI"
neg_ci_fixture "redirect-prefixed printf -v target is detected" "$WARMUP_KNOB" "$R16PRINTRED_CI"
knob_assign_case "redirect-prefixed printf -v assigns" \
  "unset WARMUP_ATTEMPTS; printf >f -v \"WARMUP_ATTEMPTS\" %s hi; [[ \$WARMUP_ATTEMPTS == hi ]]; rm -f f"
# Round-16 compound-source lock-ins: a compound redirect source word
# (`>"/tmp/x"y`) already parses as one word pre-fix, so the knob scan
# owns the literal target pre and post; the carrier stays silent by
# split (verified by replay against the committed scans).
R16MAPCOMP_CI="$(mktemp "$STUBS/ci-r16mapcomp.XXXXXX")"
cp "$CI_YML" "$R16MAPCOMP_CI"
printf '          run: mapfile > "/tmp/x"y %s\n' "$WARMUP_KNOB" >>"$R16MAPCOMP_CI"
neg_ci_fixture "compound-word redirect source mapfile target is detected" "$WARMUP_KNOB" "$R16MAPCOMP_CI"
carrier_clean_case "compound-word redirect source stays carrier-clean (knob scan owns it)" "$R16MAPCOMP_CI" "$WARMUP_KNOB"
# Round-16 readarray lock-ins (verified by replay: pre-fix loud on the
# knob side, pre and post): dashdash, leading redirect with a literal
# target, and quoted options are already seen; readarray stays
# carrier-silent for the literal by split ownership.
R16READDD_CI="$(mktemp "$STUBS/ci-r16readdd.XXXXXX")"
cp "$CI_YML" "$R16READDD_CI"
printf '          run: readarray -- "%s"\n' "$WARMUP_KNOB" >>"$R16READDD_CI"
neg_ci_fixture "readarray dashdash target is detected" "$WARMUP_KNOB" "$R16READDD_CI"
neg_carrier_fixture "readarray dashdash quoted target carrier is rejected" 'readarray -- "' "$R16READDD_CI"
R16READRED_CI="$(mktemp "$STUBS/ci-r16readred.XXXXXX")"
cp "$CI_YML" "$R16READRED_CI"
printf '          run: readarray </dev/null %s\n' "$WARMUP_KNOB" >>"$R16READRED_CI"
neg_ci_fixture "readarray redirect literal target is detected" "$WARMUP_KNOB" "$R16READRED_CI"
carrier_clean_case "readarray redirect literal stays carrier-clean (knob scan owns it)" "$R16READRED_CI" "$WARMUP_KNOB"
R16READQOPT_CI="$(mktemp "$STUBS/ci-r16readqopt.XXXXXX")"
cp "$CI_YML" "$R16READQOPT_CI"
printf '          run: readarray "-t" %s\n' "$WARMUP_KNOB" >>"$R16READQOPT_CI"
neg_ci_fixture "readarray quoted-option target is detected" "$WARMUP_KNOB" "$R16READQOPT_CI"
carrier_clean_case "readarray quoted-option stays carrier-clean (knob scan owns it)" "$R16READQOPT_CI" "$WARMUP_KNOB"
R16READQOPTQ_CI="$(mktemp "$STUBS/ci-r16readqoptq.XXXXXX")"
cp "$CI_YML" "$R16READQOPTQ_CI"
printf '          run: readarray "-t" "%s"\n' "$WARMUP_KNOB" >>"$R16READQOPTQ_CI"
neg_ci_fixture "readarray quoted-option quoted target is detected" "$WARMUP_KNOB" "$R16READQOPTQ_CI"
neg_carrier_fixture "readarray quoted-option quoted target carrier is rejected" 'readarray "-t" "' "$R16READQOPTQ_CI"
# Round-16 invalid-mapfile-option lock-in (item 11: the documented
# over-match is now pinned): the raw knob pattern flags an invalid
# option letter (`-Z`) on a command that assigns nothing — safe
# direction, pre and post. The execution proof runs the shape and
# shows mapfile failing with the knob unset.
R16MAPINVAL_CI="$(mktemp "$STUBS/ci-r16mapinval.XXXXXX")"
cp "$CI_YML" "$R16MAPINVAL_CI"
printf '          run: mapfile -Z %s <<<"hi"\n' "$WARMUP_KNOB" >>"$R16MAPINVAL_CI"
neg_ci_fixture "invalid mapfile option over-matches loud (safe direction)" "$WARMUP_KNOB" "$R16MAPINVAL_CI"
knob_assign_case "invalid mapfile option assigns nothing" \
  "unset WARMUP_ATTEMPTS; ! mapfile -Z \"WARMUP_ATTEMPTS\" <<<\"hi\"; [[ -z \${WARMUP_ATTEMPTS+x} ]]"
# Round-16 wrapper cells (carrier neg, hole-fixes: the pre-fix prefix
# core spells no quoted wrapper/option words, no wrapper-option
# redirects, no xargs -e/-i/--eof, no sudo long/classic forms, and no
# long abbreviations — each shape below sails through and exits 0;
# post-fix the normalized dispatch, the redirect skipper, the
# dequoted option loop, and the prefix resolver strip every spelling
# to the same shell. Each shape was executed locally to prove the
# payload really runs behind the spelling).
R16WQWORD_CI="$(mktemp "$STUBS/ci-r16wqword.XXXXXX")"
cp "$CI_YML" "$R16WQWORD_CI"
printf '          run: "timeout" -k5 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16WQWORD_CI"
neg_carrier_fixture "quoted wrapper word carrier is rejected" '"timeout" -k5 10 bash' "$R16WQWORD_CI"
R16WQOPT_CI="$(mktemp "$STUBS/ci-r16wqopt.XXXXXX")"
cp "$CI_YML" "$R16WQOPT_CI"
printf '          run: timeout "-k5" 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16WQOPT_CI"
neg_carrier_fixture "quoted wrapper option carrier is rejected" 'timeout "-k5" 10 bash' "$R16WQOPT_CI"
R16WQSPLIT_CI="$(mktemp "$STUBS/ci-r16wqsplit.XXXXXX")"
cp "$CI_YML" "$R16WQSPLIT_CI"
printf '          run: time"out" -k5 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16WQSPLIT_CI"
neg_carrier_fixture "quote-split wrapper word carrier is rejected" 'time"out" -k5 10 bash' "$R16WQSPLIT_CI"
R16WREDIR_CI="$(mktemp "$STUBS/ci-r16wredir.XXXXXX")"
cp "$CI_YML" "$R16WREDIR_CI"
printf '          run: timeout >f -k5 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16WREDIR_CI"
neg_carrier_fixture "wrapper-option redirect carrier is rejected" 'timeout >f -k5 10 bash' "$R16WREDIR_CI"
R16XXE_CI="$(mktemp "$STUBS/ci-r16xxe.XXXXXX")"
cp "$CI_YML" "$R16XXE_CI"
printf '          run: printf hi | xargs -e bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16XXE_CI"
neg_carrier_fixture "xargs -e carrier is rejected" 'xargs -e bash' "$R16XXE_CI"
R16XXI_CI="$(mktemp "$STUBS/ci-r16xxi.XXXXXX")"
cp "$CI_YML" "$R16XXI_CI"
printf '          run: printf hi | xargs -i bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16XXI_CI"
neg_carrier_fixture "xargs -i carrier is rejected" 'xargs -i bash' "$R16XXI_CI"
R16XXEOF_CI="$(mktemp "$STUBS/ci-r16xxeof.XXXXXX")"
cp "$CI_YML" "$R16XXEOF_CI"
printf '          run: printf hi | xargs --eof=X bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16XXEOF_CI"
neg_carrier_fixture "xargs --eof carrier is rejected" 'xargs --eof=X bash' "$R16XXEOF_CI"
R16X0C_CI="$(mktemp "$STUBS/ci-r16x0c.XXXXXX")"
cp "$CI_YML" "$R16X0C_CI"
printf '          run: printf hi | xargs -0n1 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16X0C_CI"
neg_carrier_fixture "xargs -0n1 cluster carrier is rejected" 'xargs -0n1 bash' "$R16X0C_CI"
R16SUDOLONG_CI="$(mktemp "$STUBS/ci-r16sudolong.XXXXXX")"
cp "$CI_YML" "$R16SUDOLONG_CI"
printf '          run: sudo --user root bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16SUDOLONG_CI"
neg_carrier_fixture "sudo long user carrier is rejected" 'sudo --user root bash' "$R16SUDOLONG_CI"
R16SUDOD_CI="$(mktemp "$STUBS/ci-r16sudod.XXXXXX")"
cp "$CI_YML" "$R16SUDOD_CI"
printf '          run: sudo -D/tmp bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16SUDOD_CI"
neg_carrier_fixture "sudo classic chdir carrier is rejected" 'sudo -D/tmp bash' "$R16SUDOD_CI"
R16TOUTABBR_CI="$(mktemp "$STUBS/ci-r16toutabbr.XXXXXX")"
cp "$CI_YML" "$R16TOUTABBR_CI"
printf '          run: timeout --sig=KILL 10 bash -c '\''%s'\''\n' "$WRAP_PAYLOAD" >>"$R16TOUTABBR_CI"
neg_carrier_fixture "timeout abbreviated long carrier is rejected" 'timeout --sig=KILL 10 bash' "$R16TOUTABBR_CI"
R16FINDEXECQ_CI="$(mktemp "$STUBS/ci-r16findexecq.XXXXXX")"
cp "$CI_YML" "$R16FINDEXECQ_CI"
printf '          run: find . '\''-exec'\'' bash -c '\''%s'\'' {} +\n' "$WRAP_PAYLOAD" >>"$R16FINDEXECQ_CI"
neg_carrier_fixture "quoted find -exec carrier is rejected" "'-exec' bash" "$R16FINDEXECQ_CI"
# Round-16 trap-action redirect prefix (carrier neg, hole-fix: the
# pre-fix trap-action reader stops at the redirect and never sees the
# action; post-fix the shared skipper strips prefixes before reading
# the action word. Executed locally: the trap really fires).
R16TRAPPRED_CI="$(mktemp "$STUBS/ci-r16trappred.XXXXXX")"
cp "$CI_YML" "$R16TRAPPRED_CI"
printf '          run: trap >f '\''source ./env.sh'\'' EXIT\n' >>"$R16TRAPPRED_CI"
neg_carrier_fixture "trap-action redirect prefix carrier is rejected" "trap >f 'source" "$R16TRAPPRED_CI"
# Round-16 sudo shell modes (carrier neg, hole-fixes with execution
# proofs: `sudo -s`/`--shell` start a shell the scan cannot see, so
# each must fail closed; an attached `-D` value must not hide a later
# `-s`).
R16SUDOSH_CI="$(mktemp "$STUBS/ci-r16sudosh.XXXXXX")"
cp "$CI_YML" "$R16SUDOSH_CI"
printf '          run: sudo --shell echo hi\n' >>"$R16SUDOSH_CI"
neg_carrier_fixture "sudo --shell carrier is rejected" "sudo --shell" "$R16SUDOSH_CI"
R16SUDOSHD_CI="$(mktemp "$STUBS/ci-r16sudosd.XXXXXX")"
cp "$CI_YML" "$R16SUDOSHD_CI"
printf '          run: sudo -D/tmp -s\n' >>"$R16SUDOSHD_CI"
neg_carrier_fixture "sudo shell mode behind attached value carrier is rejected" "sudo -D/tmp -s" "$R16SUDOSHD_CI"
# Round-16 invalid sudo options (silent with rejection proofs: these
# options exist on no sudo, so the command never runs anywhere; each
# proof runs the shape against this image's sudo and shows refusal).
R16SUDOC_CI="$(mktemp "$STUBS/ci-r16sudoc.XXXXXX")"
cp "$CI_YML" "$R16SUDOC_CI"
printf '          run: sudo -c bash -c "echo hi"\n' >>"$R16SUDOC_CI"
carrier_silent_case "invalid sudo -c stays silent" "$R16SUDOC_CI"
R16SUDOA_CI="$(mktemp "$STUBS/ci-r16sudoa.XXXXXX")"
cp "$CI_YML" "$R16SUDOA_CI"
printf '          run: sudo -a bash -c "echo hi"\n' >>"$R16SUDOA_CI"
carrier_silent_case "invalid sudo -a stays silent" "$R16SUDOA_CI"
# Rejection proofs: the invalid sudo options refuse on a real sudo
# (this image's sudo-rs rejects each with rc 1 and runs nothing), so
# the silent verdicts above rest on refused execution, not on an
# untested scan path. Each proof runs the shape and must see refusal.
for _sflag in -c -a -P; do
  if timeout 10 sudo "$_sflag" true </dev/null >/dev/null 2>&1; then
    FAIL=$((FAIL + 1))
    echo "FAIL: invalid sudo $_sflag unexpectedly ran (must refuse)"
  else
    PASS=$((PASS + 1))
  fi
done
unset _sflag
# One known over-match remains outside the contract (documented and now
# pinned by R16MAPINVAL above): the raw knob pattern flags an invalid
# mapfile option letter on a command that assigns nothing —
# pre-existing, safe-direction, separate cell.
# This probe pins the boundary: the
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
printf '          run: read -i foo\n'
printf '          run: read -ri foo\n'
printf "          run: read -p \"prompt\"\n"
printf '          run: date | read -r\n'
printf '          run: setsid -c bash -c "source ./env.sh"\n'
printf '          run: setsid --ctty bash -c "source ./env.sh"\n'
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
printf 'hi\n' | { read -i foo; [[ $REPLY == hi ]]; } || exit 21
printf 'hi\n' | { read -ri foo; [[ $REPLY == hi ]]; } || exit 22
read -p "prompt" <<< "hi" || exit 19
[[ $REPLY == hi ]] || exit 20
command -V echo >/dev/null || exit 15
command -v echo >/dev/null || exit 16
# setsid -c/--ctty fail without a controlling terminal (verified rc 1
# with no tty here and in CI), so the payload never runs: the boundary
# is a real execution failure, not an untested assumption. Under a tty
# setsid -c would succeed and run the payload, so this pin going red
# there is the honest signal that the residual boundary does not hold.
m14="$(mktemp)"
rm -f "$m14"
setsid -c bash -c "touch $m14" 2>/dev/null
[[ $? == 1 ]] || exit 31
[[ -e $m14 ]] && exit 32
setsid --ctty bash -c "touch $m14" 2>/dev/null
[[ $? == 1 ]] || exit 33
[[ -e $m14 ]] && exit 34
rm -f "$m14"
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

# Meta-pin: every pin helper called in this file must be defined at or
# before its call site. Without `set -e`, a call placed before its
# definition fails with "command not found" yet the suite keeps going,
# silently skipping the pin (one R15 pin escaped this way before this
# pin existed). Calls are collected at every command position the
# shell allows here: line start, after a separator (`;`, `&`, `|`,
# `(`, `{`), after a leading keyword or `!`/`time`, and inside
# `$(...)`. Assignment-prefixed calls (`FOO=bar helper`) and
# backquote calls have no instances in this file and stay outside
# the pin contract (documented residual: adding one without
# extending this pin would silently skip again). Comment lines are
# skipped: a parenthesized helper mention in prose is not a call.
# Only names that have a definition in this file are checked, so
# builtins and external commands are ignored.
SELF_SCRIPT="${BASH_SOURCE[0]:-$0}"
helper_order_bad=0
while IFS=: read -r callln callname; do
  defln="$(grep -nE "^[[:space:]]*${callname}\(\)" "$SELF_SCRIPT" | head -1 | cut -d: -f1)"
  if (( defln > callln )); then
    helper_order_bad=1
    echo "FAIL: helper $callname called at line $callln but defined at line $defln (pin would silently skip)"
  fi
done < <({ grep -nEo "^[[:space:]]*[a-z][a-z0-9_]+ " "$SELF_SCRIPT"; grep -nEo "[;&|(){][[:space:]]*[a-z][a-z0-9_]+ " "$SELF_SCRIPT"; grep -nEo "[[:space:]](!|time|if|then|elif|else|while|until|do)[[:space:]]+[a-z][a-z0-9_]+ " "$SELF_SCRIPT"; grep -nEo '\$\([[:space:]]*[a-z][a-z0-9_]+' "$SELF_SCRIPT"; } | sed -E 's/^([0-9]+):.*[^a-z0-9_]([a-z][a-z0-9_]+)[^a-z0-9_]*$/\1:\2/' | while IFS=: read -r ln nm; do srcline="$(sed -n "${ln}p" "$SELF_SCRIPT")"; [[ "$srcline" =~ ^[[:space:]]*# ]] && continue; grep -qE "^[[:space:]]*${nm}\(\)" "$SELF_SCRIPT" && echo "$ln:$nm"; done | sort -t: -k1,1n -u)
if (( helper_order_bad )); then FAIL=$((FAIL + 1)); else PASS=$((PASS + 1)); fi
echo "readiness-guard tests: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
