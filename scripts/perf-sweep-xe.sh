#!/usr/bin/env bash
# TxnWide tail sweep over prefetch width / pool size on Oracle XE.
#
# usage:
#   HEAD_RINE=./target/release/rine bash scripts/perf-sweep-xe.sh
#
# Sweep points (width x pool): 2x16, 4x16 (defaults), 8x16, 4x32 — the
# required half/default/double widths at the default pool plus the doubled
# pool at the default width. Override with e.g.
#   SWEEP_POINTS="2x16 4x16 8x16 4x32"
# Each point runs ROUNDS times (default 3). Points interleave round-robin
# (alternating point order per round, like perf-compare alternates
# head/base), and the Oracle tables are truncated before every run, so a
# slow drift in the shared XE container cannot systematically favor one
# point. The client is fixed (HEAD e2e, ETCD_PERF_PHASES=TxnWide) and the
# server binary is fixed (HEAD release): only RINE_PREFETCH_WIDTH and
# RINE_POOL_MAX_SESSIONS vary, so the comparison isolates the knobs.
#
# Output: raw PERFRESULT lines tagged with the point (auditable in the log)
# plus median ops/s and p50/p95/p99 tables per point (paste into the PR).
# Oracle XE numbers are CI-environment only, never production claims; a
# single XE run's delta up to ±50% is noise, only a sustained multi-run
# sign agreement counts (same reading rule as perf-compare.sh).
set -euo pipefail

HEAD_RINE="${HEAD_RINE:?set HEAD_RINE to the release rine binary (head)}"
RINE_PORT="${RINE_PORT:-2379}"
RUNS="${RUNS:-3}"
SWEEP_POINTS="${SWEEP_POINTS:-2x16 4x16 8x16 4x32}"

WORKDIR="$(mktemp -d)"
trap 'kill "$RINEPID" 2>/dev/null || true; rm -rf "$WORKDIR"' EXIT
RINEPID=""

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
  local log="$WORKDIR/sweep-${point}-r${round}.log"
  echo "--- sweep: width/pool $point round $round ---"
  (
    cd e2e
    ETCD_ENDPOINT="127.0.0.1:$RINE_PORT" ETCD_PERF=1 ETCD_PERF_PHASES=TxnWide \
      go test -mod=readonly -count=1 -timeout=8m -run '^TestPerformance$' -v . >"$log" 2>&1
  )
  grep -h 'PERFRESULT ' "$log" | sed "s/^/$point\t$round\t/" >>"$WORKDIR/results.tsv"
  echo "logged $point round $round"
}

echo "=== perf-sweep-xe: points: $SWEEP_POINTS (${RUNS}x each) ==="
: >"$WORKDIR/results.tsv"
# Validate the point list before spending XE time: a typo must fail here,
# not halfway through the sweep.
# shellcheck disable=SC2086
for point in $SWEEP_POINTS; do
  if [[ ! $point =~ ^[0-9]+x[0-9]+$ ]]; then
    echo "bad SWEEP_POINTS entry: $point (want WIDTHxPOOL, e.g. 4x16)" >&2
    exit 1
  fi
done
round=0
for _ in $(seq 1 "$RUNS"); do
  round=$((round + 1))
  # Alternate the point order per round so a residual drift (warm caches,
  # container state) cannot systematically favor one point.
  order="$SWEEP_POINTS"
  if ((round % 2 == 0)); then
    # shellcheck disable=SC2086
    order="$(echo $SWEEP_POINTS | tr ' ' '\n' | tac | tr '\n' ' ')"
  fi
  # shellcheck disable=SC2086
  for point in $order; do
    width="${point%x*}"
    pool="${point#*x}"
    start_rine "$width" "$pool"
    run_txnwide "$point" "$round"
    stop_rine
  done
done

echo "=== raw PERFRESULT lines ==="
cat "$WORKDIR/results.tsv"

RUNS="$RUNS" python3 - "$WORKDIR/results.tsv" <<'EOF'
import os, statistics, sys
from collections import defaultdict
runs = int(os.environ.get("RUNS", "3"))
vals = defaultdict(list)  # point -> list of dicts
with open(sys.argv[1]) as f:
    for line in f:
        parts = line.split()
        point, rnd = parts[0], parts[1]
        kv = dict(p.split('=', 1) for p in parts[2:] if '=' in p)
        if kv.get('phase') == 'TxnWide':
            vals[point].append(kv)

def num(s):
    if s.endswith('ms'): return float(s[:-2])
    if s.endswith('us') or s.endswith('µs'): return float(s[:-2]) / 1000
    if s.endswith('s'): return float(s[:-1]) * 1000
    return float(s)

print(f'\n### sweep median TxnWide ops/s ({runs} runs each, head release, same runner)')
print('| point (widthxpool) | ops/s |')
print('|---|---|')
for point in sorted(vals, key=lambda p: (int(p.split('x')[1]), int(p.split('x')[0]))):
    rs = [float(k['rate']) for k in vals[point]]
    print(f'| {point} | {statistics.median(rs):.1f} |')

print(f'\n### sweep median TxnWide latency ms ({runs} runs each)')
print('| point (widthxpool) | p50 | p95 | p99 |')
print('|---|---|---|---|')
for point in sorted(vals, key=lambda p: (int(p.split('x')[1]), int(p.split('x')[0]))):
    p50 = statistics.median([num(k['p50']) for k in vals[point]])
    p95 = statistics.median([num(k['p95']) for k in vals[point]])
    p99 = statistics.median([num(k['p99']) for k in vals[point]])
    print(f'| {point} | {p50:.1f} | {p95:.1f} | {p99:.1f} |')

print(f'\n### sweep per-round TxnWide p99 ms (weather check: within-point spread)')
print('| point (widthxpool) | ' + ' | '.join(f'round {i+1}' for i in range(runs)) + ' |')
print('|' + '|'.join(['---'] * (runs + 1)) + '|')
for point in sorted(vals, key=lambda p: (int(p.split('x')[1]), int(p.split('x')[0]))):
    rs = [f"{num(k['p99']):.0f}" for k in vals[point]]
    print(f'| {point} | ' + ' | '.join(rs) + ' |')
EOF
echo "=== perf-sweep-xe done ==="
