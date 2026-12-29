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
# Aggregation pins (TASK-12: the sweep medians must fail loudly on
# partial data instead of rendering over the wrong sample set). The
# helper reads the execution-order TSV on stdin; every probe runs
# under `timeout` so a stuck aggregation fails, never hangs the job.
AGGREGATOR="$(dirname "$0")/perf-sweep-aggregate.py"
SWEEP_TSV="$(mktemp)"
make_sweep_tsv() {
  # make_sweep_tsv <rounds> [drop_point] [drop_round]: synthetic
  # execution-order TSV; the dropped cell mimics a crashed run whose
  # log tail never produced its PERFRESULT line.
  local rounds="$1" drop_point="${2:-}" drop_round="${3:-}"
  local seq=0
  : >"$SWEEP_TSV"
  for r in $(seq 1 "$rounds"); do
    for point in 2x16 4x16 8x16 4x32; do
      if [[ $point == "$drop_point" && ( -z $drop_round || $r == "$drop_round" ) ]]; then
        continue
      fi
      seq=$((seq + 1))
      printf '%s\t%s\t%s\t2026-01-01T00:00:00Z\tPERFRESULT phase=TxnWide ops=200 rate=100.0 p50=1ms p95=2ms p99=3ms\n' \
        "$seq" "$point" "$r" >>"$SWEEP_TSV"
    done
  done
}
# agg_case <desc> <want_rc> <needle> [VAR=val ...]: the sweep
# aggregator must exit <want_rc> with <needle> on stderr/stdout.
sweep_agg_case() {
  local desc="$1" want_rc="$2" needle="$3"
  shift 3
  local out status
  out="$(timeout 10 env "$@" python3 "$AGGREGATOR" <"$SWEEP_TSV" 2>&1)"
  status=$?
  if [[ $status -ne "$want_rc" ]]; then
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
SWEEP_ENV=(RUNS=2 SWEEP_POINTS="2x16 4x16 8x16 4x32")
# Positive: a complete TSV aggregates with run-count headers.
make_sweep_tsv 2
sweep_agg_case "complete sweep aggregates" 0 "### sweep median TxnWide ops/s" "${SWEEP_ENV[@]}"
sweep_agg_case "complete headers its count" 0 "(2 runs each, head release" "${SWEEP_ENV[@]}"
# Negative: one dropped round fails loudly, naming point and counts.
make_sweep_tsv 2 4x16 2
sweep_agg_case "short point fails" 1 "missing results for point=4x16" "${SWEEP_ENV[@]}"
sweep_agg_case "short point names counts" 1 "expected 2 runs, got 1" "${SWEEP_ENV[@]}"
# A wholly missing point fails loudly too (not just a short one).
make_sweep_tsv 2 4x32
sweep_agg_case "missing point fails" 1 "missing point 4x32" "${SWEEP_ENV[@]}"
# A point outside SWEEP_POINTS fails loudly (a stray label must not
# widen the medians silently).
make_sweep_tsv 2
printf '99\t8x32\t1\t2026-01-01T00:00:00Z\tPERFRESULT phase=TxnWide ops=200 rate=1.0 p50=1ms p95=1ms p99=1ms\n' >>"$SWEEP_TSV"
sweep_agg_case "unexpected point fails" 1 "unexpected point 8x32" "${SWEEP_ENV[@]}"
# A duplicate round masking a missing one passes the count but fails
# the round check.
make_sweep_tsv 2 2x16 2
printf '99\t2x16\t1\t2026-01-01T00:00:00Z\tPERFRESULT phase=TxnWide ops=200 rate=1.0 p50=1ms p95=1ms p99=1ms\n' >>"$SWEEP_TSV"
sweep_agg_case "duplicate round fails" 1 "duplicate: 1" "${SWEEP_ENV[@]}"
sweep_agg_case "duplicate names the missing round" 1 "missing: 2" "${SWEEP_ENV[@]}"
# Empty input fails loudly, never as empty tables.
: >"$SWEEP_TSV"
sweep_agg_case "empty sweep input fails" 1 "no TxnWide PERFRESULT" "${SWEEP_ENV[@]}"
rm -f "$SWEEP_TSV"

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
# Failure-evidence pin (TASK-12): a crashing client run must leave
# its cause in the job log even though the EXIT trap removes WORKDIR.
# Stubs keep this Oracle-free: a fake `go` that fails after printing a
# marker, a fake `python3` that only answers xe-reset.py (delegating
# everything else to the real interpreter), a one-shot TCP listener so
# wait_port succeeds instantly, and HEAD_RINE=/bin/true. The whole
# probe runs under `timeout`: a stuck sweep must fail, never hang the
# job. Pre-fix this probe fails: the script aborted with no tail, so
# the marker never reached the output.
if command -v python3 >/dev/null 2>&1; then
  STUBS="$(mktemp -d)"
  PY3_REAL="$(command -v python3)"
  printf '#!/usr/bin/env bash\necho "fake-go: simulated client crash marker" >&2\nexit 1\n' >"$STUBS/go"
  chmod +x "$STUBS/go"
  # shellcheck disable=SC2016
  printf '#!/usr/bin/env bash\nfor a in "$@"; do [[ $a == *xe-reset.py ]] && exit 0; done\nexec "%s" "$@"\n' \
    "$PY3_REAL" >"$STUBS/python3"
  chmod +x "$STUBS/python3"
  # Persistent stub listener on an OS-picked port (written to PORTFILE,
  # so there is no bind race): wait_port's probes connect here, so the
  # sweep reaches the crashing client run without Oracle or a binary.
  # Fixture/probe budgets (TASK-21.2): the listener is a fixture and
  # must outlive the probe timeout it serves — the probe owns the
  # deadline, so a fixture that expires first turns slow runners into
  # timeout FAILs that look like hangs. Fixed by extending the fixture
  # (not by shortening the probe: an extremely slow runner needs the
  # full probe budget, and a shorter deadline would trade the flake for
  # false timeout failures).
  SWEEP_PROBE_TIMEOUT=60
  SWEEP_LISTENER_SECS=120
  if ((SWEEP_LISTENER_SECS <= SWEEP_PROBE_TIMEOUT)); then
    FAIL=$((FAIL + 1))
    echo "FAIL: stub listener lifetime (${SWEEP_LISTENER_SECS}s) must exceed the probe timeout (${SWEEP_PROBE_TIMEOUT}s)"
  else
    PASS=$((PASS + 1))
  fi
  PORTFILE="$(mktemp)"
  "$PY3_REAL" -c 'import socket,sys,time
s=socket.socket();s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
s.bind(("127.0.0.1",0));s.listen(5);s.settimeout(5)
open(sys.argv[1],"w").write(str(s.getsockname()[1]))
end=time.time()+int(sys.argv[2])
while time.time()<end:
    try:
        c,_=s.accept();c.close()
    except Exception:
        pass' "$PORTFILE" "$SWEEP_LISTENER_SECS" &
  LISTENER_PID=$!
  for _ in $(seq 1 50); do
    if [[ -s $PORTFILE ]]; then break; fi
    sleep 0.2
  done
  RINE_PORT_PROBE="$(cat "$PORTFILE")"
  rm -f "$PORTFILE"
  out="$(timeout "$SWEEP_PROBE_TIMEOUT" env PATH="$STUBS:$PATH" HEAD_RINE=/bin/true SWEEP_POINTS="4x16" RUNS=1 \
    TXNWIDE_KEYS=10 TXNWIDE_WARMUP=0 SWEEP_SEED=1 RINE_PORT="$RINE_PORT_PROBE" bash "$SWEEP" 2>&1)"
  status=$?
  kill "$LISTENER_PID" 2>/dev/null || true
  wait "$LISTENER_PID" 2>/dev/null || true
  if [[ $status -eq 0 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: crashing client run should exit nonzero, exited 0 (out: $out)"
  elif [[ $status -eq 124 ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: crashing client probe timed out: failure must be fast, never hang"
  elif [[ $out != *"simulated client crash marker"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: crashing client run must dump the run log tail (marker missing), got [$out] (status $status)"
  elif [[ $out != *"sweep run failed"* ]]; then
    FAIL=$((FAIL + 1))
    echo "FAIL: crashing client run must name the failed run, got [$out] (status $status)"
  else
    PASS=$((PASS + 1))
  fi
  rm -rf "$STUBS"
else
  FAIL=$((FAIL + 1))
  echo "FAIL: python3 missing, cannot run the failure-evidence probe"
fi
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
