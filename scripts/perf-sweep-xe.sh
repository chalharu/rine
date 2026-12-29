#!/usr/bin/env bash
# TxnWide tail sweep over prefetch width / pool size on Oracle XE.
#
# usage:
#   HEAD_RINE=./target/release/rine bash scripts/perf-sweep-xe.sh
#   HEAD_RINE=/bin/true SWEEP_POINTS="bogus" bash scripts/perf-sweep-xe.sh  # fails fast
#   bash scripts/perf-sweep-xe.sh --validate-only  # validate env, run nothing
#
# Sweep points (width x pool): 2x16, 4x16 (defaults), 8x16, 4x32 — the
# required half/default/double widths at the default pool plus the doubled
# pool at the default width. Override with e.g.
#   SWEEP_POINTS="2x16 4x16 8x16 4x32"
# Each entry must be WIDTHxPOOL with each side 1..64 (the server ceilings;
# over-long digits are rejected before arithmetic), normalized for
# duplicates ("04x16" is "4x16"). Each point runs RUNS times (default 4,
# capped at 64). The point order is shuffled per
# round (Fisher-Yates over $RANDOM, seeded by SWEEP_SEED and logged with
# the resulting order), and the Oracle tables are truncated before every
# run, so a slow drift or a time-periodic stall in the shared XE container
# cannot systematically favor one point: with a random order a stall that
# tracks wall-clock parity (the alternating signature of the earlier
# round-robin sweep) lands on random points instead of the same ones. The
# client is fixed (HEAD e2e, ETCD_PERF_PHASES=TxnWide) and the server
# binary is fixed (HEAD release): only RINE_PREFETCH_WIDTH and
# RINE_POOL_MAX_SESSIONS vary, so the comparison isolates the knobs.
#
# Measurement shape: ETCD_PERF_TXNWIDE_KEYS measured txns per run (default
# 500, capped at 100000; p99 over 500 is the 6th-slowest op rather than a
# single outlier) after ETCD_PERF_TXNWIDE_WARMUP discarded warmup txns
# (default 50, capped at 100000). The warmup runs sequentially: it absorbs
# XE first-touch costs but does NOT warm concurrent pool establishment
# (the measured phase still grows the pool from 8 warm sessions), so a
# warmup-shaped comparison stays honest about startup costs.
# Every run restarts the server, so every run starts cold without it.
#
# Output: the per-round point order (seed + sequence, auditable), raw
# PERFRESULT lines tagged with sequence/point/round/wall-clock start
# (execution order, for stall-position analysis), plus median ops/s and
# p50/p95/p99 tables per point (paste into the PR). Oracle XE numbers are
# CI-environment only, never production claims; a single XE run's delta up
# to ±50% is noise, only a sustained multi-run sign agreement counts (same
# reading rule as perf-compare.sh).
set -euo pipefail

if [[ "${1:-}" == "--validate-only" ]]; then
  VALIDATE_ONLY=1
  shift
fi
# Any remaining argument is malformed: extra words are typos, not ignored
# comments. Options other than --validate-only name themselves.
if [[ $# -gt 0 ]]; then
  if [[ $1 == -* ]]; then
    echo "ERROR: unknown option $1 (only --validate-only is supported)" >&2
  else
    echo "ERROR: unexpected argument $1 (usage: [ENV=val ...] $(basename "$0") [--validate-only])" >&2
  fi
  exit 2
fi

# Set-but-empty is malformed, never the default: the no-colon ${VAR-default}
# form keeps an explicit empty for the validator to reject loudly, instead
# of silently substituting the default for a typo'd empty export.
SWEEP_POINTS="${SWEEP_POINTS-2x16 4x16 8x16 4x32}"
RUNS="${RUNS-4}"
TXNWIDE_KEYS="${TXNWIDE_KEYS-500}"
TXNWIDE_WARMUP="${TXNWIDE_WARMUP-50}"
SWEEP_SEED="${SWEEP_SEED-$RANDOM}"
RINE_PORT="${RINE_PORT-2379}"

fail() {
  echo "ERROR: $1" >&2
  exit 1
}

# canonical_num <raw>: strip leading zeros so "04" and "4" are the same
# point and "" / "00" become "0". Prints the canonical digits.
canonical_num() {
  local d="$1"
  while [[ $d == 0* && ${#d} -gt 1 ]]; do
    d="${d#0}"
  done
  printf '%s' "$d"
}

# validate_env: every knob that shapes the sweep must be loud on typos. A
# bad point (zero, over-ceiling, malformed) would otherwise sweep the wrong
# setting under the right label — or panic mid-run — so it fails here,
# before any XE time is spent.
validate_env() {
  # Width and pool must each be 1..64: 0 would silently measure the
  # default under a "0x.." label, and anything above 64 exceeds the
  # RINE_PREFETCH_WIDTH / RINE_POOL_MAX_SESSIONS ceilings the server
  # refuses at startup (mirrors MAX_PREFETCH_WIDTH / MAX_POOL_SESSIONS).
  # Length is checked before arithmetic: a 20-digit value would otherwise
  # wrap bash's 64-bit arithmetic (e.g. 2^64+4 reads back as 4) and pass.
  local point width pool seen=""
  # shellcheck disable=SC2086
  for point in $SWEEP_POINTS; do
    if [[ ! $point =~ ^[0-9]+x[0-9]+$ ]]; then
      fail "bad SWEEP_POINTS entry: $point (want WIDTHxPOOL, e.g. 4x16)"
    fi
    width="$(canonical_num "${point%x*}")"
    pool="$(canonical_num "${point#*x}")"
    if [[ ${#width} -gt 2 || ${#pool} -gt 2 ]]; then
      fail "bad SWEEP_POINTS entry: $point (width and pool must be 1..64: over-long digits wrap shell arithmetic, never trust them)"
    fi
    if ((10#$width < 1 || 10#$width > 64)); then
      fail "bad SWEEP_POINTS entry: $point (width must be 1..64, the RINE_PREFETCH_WIDTH ceiling)"
    fi
    if ((10#$pool < 1 || 10#$pool > 64)); then
      fail "bad SWEEP_POINTS entry: $point (pool must be 1..64, the RINE_POOL_MAX_SESSIONS ceiling)"
    fi
    norm="$width"x"$pool"
    if [[ " $seen " == *" $norm "* ]]; then
      fail "duplicate SWEEP_POINTS entry: $point (same as an earlier point after leading-zero normalization; each point must appear once, use RUNS for repeats)"
    fi
    seen="$seen $norm "
  done
  if [[ -z ${SWEEP_POINTS//[[:space:]]/} ]]; then
    fail "SWEEP_POINTS is empty (want e.g. \"2x16 4x16 8x16 4x32\")"
  fi
  if [[ ! $RUNS =~ ^[0-9]+$ ]] || [[ ${#RUNS} -gt 3 ]] || ((10#$RUNS < 1 || 10#$RUNS > 64)); then
    fail "RUNS must be 1..64, got $RUNS"
  fi
  if [[ ! $TXNWIDE_KEYS =~ ^[0-9]+$ ]] || [[ ${#TXNWIDE_KEYS} -gt 6 ]] || ((10#$TXNWIDE_KEYS < 1 || 10#$TXNWIDE_KEYS > 100000)); then
    fail "TXNWIDE_KEYS must be 1..100000, got $TXNWIDE_KEYS"
  fi
  if [[ ! $TXNWIDE_WARMUP =~ ^[0-9]+$ ]] || [[ ${#TXNWIDE_WARMUP} -gt 6 ]] || ((10#$TXNWIDE_WARMUP > 100000)); then
    fail "TXNWIDE_WARMUP must be 0..100000, got $TXNWIDE_WARMUP"
  fi
  if [[ ! $SWEEP_SEED =~ ^[0-9]+$ ]] || [[ ${#SWEEP_SEED} -gt 5 ]]; then
    fail "SWEEP_SEED must be a non-negative integer of at most 5 digits, got $SWEEP_SEED"
  fi
  if [[ ! $RINE_PORT =~ ^[0-9]+$ ]] || [[ ${#RINE_PORT} -gt 5 ]] || ((10#$RINE_PORT < 1 || 10#$RINE_PORT > 65535)); then
    fail "RINE_PORT must be 1..65535, got $RINE_PORT"
  fi
}

validate_env
if [[ "${VALIDATE_ONLY:-0}" == "1" ]]; then
  echo "sweep env OK: points: $SWEEP_POINTS (${RUNS}x each, keys=$TXNWIDE_KEYS warmup=$TXNWIDE_WARMUP)"
  exit 0
fi
HEAD_RINE="${HEAD_RINE:?set HEAD_RINE to the release rine binary (head)}"

WORKDIR="$(mktemp -d)"
trap 'kill "$RINEPID" 2>/dev/null || true; rm -rf "$WORKDIR"' EXIT
RINEPID=""
SEQ=0

wait_port() {
  local port="$1"
  for _ in $(seq 1 60); do
    if (echo >"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then return 0; fi
    sleep 2
  done
  echo "port $port never opened" >&2
  return 1
}

start_rine() {
  local width="$1" pool="$2"
  export RINE_BACKEND=oracle
  export RINE_PREFETCH_WIDTH="$width"
  export RINE_POOL_MAX_SESSIONS="$pool"
  # Fresh tables every run: history from earlier runs must not bias later
  # ones. A failed reset fails the job loudly — never sweep on stale data.
  python3 "$(dirname "$0")/xe-reset.py"
  export RINE_LISTEN="127.0.0.1:$RINE_PORT"
  "$HEAD_RINE" >"$WORKDIR/rine.log" 2>&1 &
  RINEPID=$!
  wait_port "$RINE_PORT"
}

stop_rine() {
  kill "$RINEPID" 2>/dev/null || true
  wait "$RINEPID" 2>/dev/null || true
  RINEPID=""
  for _ in $(seq 1 30); do
    if ! (echo >"/dev/tcp/127.0.0.1/$RINE_PORT") 2>/dev/null; then return 0; fi
    sleep 1
  done
  echo "rine port did not close" >&2
  return 1
}

run_txnwide() {
  local point="$1" round="$2"
  SEQ=$((SEQ + 1))
  local t0 log
  t0="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  log="$WORKDIR/sweep-${point}-r${round}.log"
  echo "--- sweep: seq=$SEQ t0=$t0 width/pool $point round $round ---"
  (
    cd e2e
    ETCD_ENDPOINT="127.0.0.1:$RINE_PORT" ETCD_PERF=1 ETCD_PERF_PHASES=TxnWide \
      ETCD_PERF_TXNWIDE_KEYS="$TXNWIDE_KEYS" ETCD_PERF_TXNWIDE_WARMUP="$TXNWIDE_WARMUP" \
      go test -mod=readonly -count=1 -timeout=8m -run '^TestPerformance$' -v . >"$log" 2>&1
  )
  grep -h 'PERFRESULT ' "$log" | sed "s/^/$SEQ\t$point\t$round\t$t0\t/" >>"$WORKDIR/results.tsv"
  echo "logged seq=$SEQ $point round $round"
}

# shuffle <elements...>: Fisher-Yates over $RANDOM, one element per
# line. The seed is best-effort (the $RANDOM sequence is bash-version
# dependent); the authoritative record is the per-round order printed
# below, which is also what the execution-order table is built from.
shuffle() {
  local -a a=("$@")
  local i j tmp
  for ((i = ${#a[@]} - 1; i > 0; i--)); do
    j=$((RANDOM % (i + 1)))
    tmp="${a[i]}"
    a[i]="${a[j]}"
    a[j]="$tmp"
  done
  printf '%s\n' "${a[@]}"
}

echo "=== perf-sweep-xe: points: $SWEEP_POINTS (${RUNS}x each, keys=$TXNWIDE_KEYS warmup=$TXNWIDE_WARMUP) ==="
: >"$WORKDIR/results.tsv"
RANDOM="$SWEEP_SEED"
echo "order seed: SWEEP_SEED=$SWEEP_SEED"
round=0
prev_order=""
for _ in $(seq 1 "$RUNS"); do
  round=$((round + 1))
  # Random order per round: a time-periodic stall (the alternating
  # signature of the round-robin sweep) lands on random points instead of
  # tracking one parity, so order effects and knob effects separate. A
  # redraw that repeats the previous round's order is drawn again
  # (bounded): consecutive identical orders halve the order variation the
  # design exists for.
  # shellcheck disable=SC2086,SC2207
  order=($(shuffle $SWEEP_POINTS))
  tries=1
  while [[ "${order[*]}" == "$prev_order" && $tries -lt 10 ]]; do
    # shellcheck disable=SC2086,SC2207
    order=($(shuffle $SWEEP_POINTS))
    tries=$((tries + 1))
  done
  prev_order="${order[*]}"
  if ((tries > 1)); then
    echo "round $round order re-drawn $((tries - 1))x (avoid consecutive repeat)"
  fi
  echo "round $round order: ${order[*]}"
  for point in "${order[@]}"; do
    width="$(canonical_num "${point%x*}")"
    pool="$(canonical_num "${point#*x}")"
    start_rine "$width" "$pool"
    run_txnwide "$width"x"$pool" "$round"
    stop_rine
  done
done

echo "=== raw PERFRESULT lines (execution order) ==="
cat "$WORKDIR/results.tsv"

RUNS="$RUNS" python3 - "$WORKDIR/results.tsv" <<'EOF'
import os, statistics, sys
from collections import defaultdict
runs = int(os.environ.get("RUNS", "4"))
rows = []  # (seq, t0, point, round, kv) in execution order
by_point = defaultdict(list)
with open(sys.argv[1]) as f:
    for line in f:
        parts = line.split()
        seq, point, rnd, t0 = parts[0], parts[1], parts[2], parts[3]
        kv = dict(p.split('=', 1) for p in parts[4:] if '=' in p)
        if kv.get('phase') == 'TxnWide':
            rows.append((int(seq), t0, point, rnd, kv))
            by_point[point].append(kv)

def num(s):
    if s.endswith('ms'): return float(s[:-2])
    if s.endswith('us') or s.endswith('µs'): return float(s[:-2]) / 1000
    if s.endswith('s'): return float(s[:-1]) * 1000
    return float(s)

def pts():
    return sorted(by_point, key=lambda p: (int(p.split('x')[1]), int(p.split('x')[0])))

print(f'\n### sweep median TxnWide ops/s ({runs} runs each, head release, same runner)')
print('| point (widthxpool) | ops/s |')
print('|---|---|')
for point in pts():
    rs = [float(k['rate']) for k in by_point[point]]
    print(f'| {point} | {statistics.median(rs):.1f} |')

print(f'\n### sweep median TxnWide latency ms ({runs} runs each)')
print('| point (widthxpool) | p50 | p95 | p99 |')
print('|---|---|---|---|')
for point in pts():
    p50 = statistics.median([num(k['p50']) for k in by_point[point]])
    p95 = statistics.median([num(k['p95']) for k in by_point[point]])
    p99 = statistics.median([num(k['p99']) for k in by_point[point]])
    print(f'| {point} | {p50:.1f} | {p95:.1f} | {p99:.1f} |')

print(f'\n### sweep per-round TxnWide p99 ms (weather check: within-point spread)')
print('| point (widthxpool) | ' + ' | '.join(f'round {i+1}' for i in range(runs)) + ' |')
print('|' + '|'.join(['---'] * (runs + 1)) + '|')
for point in pts():
    rs = [f"{num(k['p99']):.0f}" for k in by_point[point]]
    print(f'| {point} | ' + ' | '.join(rs) + ' |')

print(f'\n### sweep execution order (stall-position analysis: seq, wall-clock start, point, rate, p50, p99)')
print('| seq | t0 (UTC) | point | round | ops/s | p50 | p99 |')
print('|---|---|---|---|---|---|---|')
for seq, t0, point, rnd, kv in sorted(rows):
    print(f"| {seq} | {t0} | {point} | {rnd} | {float(kv['rate']):.1f} | {kv['p50']} | {kv['p99']} |")
EOF
echo "=== perf-sweep-xe done ==="
