#!/usr/bin/env bash
# Base-vs-head release benchmark comparison for one backend.
#
# usage:
#   BACKEND=sqlite|oracle HEAD_RINE=./target/release/rine \
#     BASE_RINE=./base/target/release/rine REF_ETCD=/tmp/etcd \
#     [WITH_REF=1] bash scripts/perf-compare.sh
#
# The CI job builds both rine binaries (release) beforehand. This script
# starts each server in turn and runs the HEAD TestPerformance client
# against it 3x, alternating the head/base order per round (odd rounds
# head-first, even rounds base-first), plus upstream etcd 3x when
# WITH_REF=1. The client is identical for every run, so the comparison
# isolates server differences on the same runner.
#
# Bias control: the database is reset before every run (fresh SQLite file
# per run; TRUNCATE of the Oracle tables via scripts/xe-reset.py), so
# history accumulated by earlier runs cannot slow down later ones.
# LeaseExpiry stays in the raw log but out of the median tables: its value
# is poll-quantization noise, not a measurable difference.
#
# Noise bands (same runner, 3-run medians): Oracle XE single-run deltas up
# to ±50% are noise (shared, throttled XE in CI — one slow round moves the
# median a lot); SQLite deltas up to ±5% are noise. A single run's sign
# means nothing on either backend; only a sustained multi-run sign
# agreement (the same direction across 3+ runs) counts as a real effect,
# and Oracle XE numbers are CI-environment only, never production claims.
#
# Output: raw per-run PERFRESULT lines (auditable in the log) plus median
# markdown tables (paste into the PR body; the job also appends them to
# the step summary).
set -euo pipefail

BACKEND="${BACKEND:?set BACKEND=sqlite|oracle}"
HEAD_RINE="${HEAD_RINE:?set HEAD_RINE to the release rine binary (head)}"
BASE_RINE="${BASE_RINE:?set BASE_RINE to the release rine binary (base)}"
REF_ETCD="${REF_ETCD:?set REF_ETCD to the release etcd binary}"
WITH_REF="${WITH_REF:-0}"

RINE_PORT="${RINE_PORT-2379}"
REF_PORT=12379
RUNS="${RUNS:-3}"

fail() {
  echo "ERROR: $1" >&2
  exit 1
}

# RINE_PORT shapes RINE_LISTEN for every run: an invalid value would
# otherwise burn the 120s wait_port budget per start before failing.
# Validate up front like perf-sweep-xe.sh does (set-but-empty is
# malformed, never the default).
if [[ ! $RINE_PORT =~ ^[0-9]+$ ]] || [[ ${#RINE_PORT} -gt 5 ]] || ((10#$RINE_PORT < 1 || 10#$RINE_PORT > 65535)); then
  fail "RINE_PORT must be 1..65535, got $RINE_PORT"
fi

WORKDIR="$(mktemp -d)"
trap 'kill "$RINEPID" 2>/dev/null || true; kill "$REFPID" 2>/dev/null || true; rm -rf "$WORKDIR"' EXIT
RINEPID=""
REFPID=""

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
  local bin="$1"
  if [[ $BACKEND == sqlite ]]; then
    export RINE_BACKEND=sqlite
    export RINE_SQLITE_PATH="$WORKDIR/rine.db"
    rm -f "$RINE_SQLITE_PATH" "$RINE_SQLITE_PATH-wal" "$RINE_SQLITE_PATH-shm"
  else
    export RINE_BACKEND=oracle
    # Fresh tables every run: history from earlier runs must not bias
    # later ones (head ran first in every round before this reset).
    # A failed reset fails the job loudly — never benchmark on stale data.
    python3 "$(dirname "$0")/xe-reset.py"
  fi
  export RINE_LISTEN="127.0.0.1:$RINE_PORT"
  "$bin" >"$WORKDIR/rine.log" 2>&1 &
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

start_ref() {
  local data="$WORKDIR/refdata"
  rm -rf "$data"
  "$REF_ETCD" --data-dir "$data/data" \
    --listen-client-urls "http://127.0.0.1:$REF_PORT" \
    --advertise-client-urls "http://127.0.0.1:$REF_PORT" \
    --listen-peer-urls "http://127.0.0.1:12380" \
    --initial-advertise-peer-urls "http://127.0.0.1:12380" \
    --initial-cluster "default=http://127.0.0.1:12380" \
    >"$WORKDIR/ref.log" 2>&1 &
  REFPID=$!
  wait_port "$REF_PORT"
}

stop_ref() {
  kill "$REFPID" 2>/dev/null || true
  wait "$REFPID" 2>/dev/null || true
  REFPID=""
}

# Run the HEAD client once against $endpoint, appending raw PERFRESULT
# lines tagged with the variant to $WORKDIR/results.tsv.
run_perf() {
  local variant="$1" endpoint="$2" round="$3"
  local log="$WORKDIR/${variant}-r${round}.log"
  local lines
  echo "--- run: $variant round $round ($endpoint) ---"
  # A failed client run must leave its evidence in the job log: the
  # per-run log lives in WORKDIR, which the EXIT trap removes, so dump
  # the tail loudly here before failing instead of deleting it
  # silently.
  if ! (
    cd e2e
    ETCD_ENDPOINT="$endpoint" ETCD_PERF=1 \
      go test -mod=readonly -count=1 -timeout=8m -run '^TestPerformance$' -v . >"$log" 2>&1
  ); then
    echo "ERROR: perf-compare run failed: $variant round $round; last 60 lines of $log:" >&2
    tail -n 60 "$log" >&2
    return 1
  fi
  lines="$(grep -c 'PERFRESULT ' "$log" || true)"
  echo "run $variant round $round produced $lines PERFRESULT line(s)"
  # Zero PERFRESULT lines means the client ran the wrong shape (or
  # printed nothing to aggregate): fail on the run itself — naming
  # variant and round and dumping the tail — instead of letting the
  # aggregation fail later with no per-run evidence.
  if [[ $lines -eq 0 ]]; then
    echo "ERROR: perf-compare run produced 0 PERFRESULT lines, want >0" >&2
    echo "($variant round $round; see $log, tail follows):" >&2
    tail -n 60 "$log" >&2
    return 1
  fi
  grep -h 'PERFRESULT ' "$log" | sed "s/^/$variant\t$round\t/" >>"$WORKDIR/results.tsv"
  grep -h 'PERFRESULT_DRAIN ' "$log" | sed "s/^/$variant\t$round\t/" >>"$WORKDIR/drains.tsv" || true
  echo "logged ${variant} round ${round}"
}

echo "=== perf-compare: backend=$BACKEND ==="
: >"$WORKDIR/results.tsv"
: >"$WORKDIR/drains.tsv"
for round in $(seq 1 "$RUNS"); do
  # Alternate the order per round so a residual drift (warm caches,
  # container state) cannot systematically favor one variant.
  if ((round % 2 == 1)); then
    first="head"
    second="base"
  else
    first="base"
    second="head"
  fi
  for variant in "$first" "$second"; do
    if [[ $variant == head ]]; then
      start_rine "$HEAD_RINE"
    else
      start_rine "$BASE_RINE"
    fi
    run_perf "$variant" "127.0.0.1:$RINE_PORT" "$round"
    stop_rine
  done
  if [[ $WITH_REF == 1 ]]; then
    start_ref
    run_perf ref "127.0.0.1:$REF_PORT" "$round"
    stop_ref
  fi
done

echo "=== raw PERFRESULT lines ==="
cat "$WORKDIR/results.tsv"
cat "$WORKDIR/drains.tsv"

# Aggregate medians via the shared helper: missing phases fail loudly
# (exit 1) instead of rendering `n/a` — see the helper's docstring for
# the intentional-skip allowlist contract. The TSV travels on stdin (the
# helper never opens an input path at all). A failed aggregation fails
# the script (and, via `set -o pipefail` at the CI call sites, the job):
# without the explicit exit, the `tee` pipeline would mask the failure
# and the job would stay green on partial medians.
if ! RUNS="$RUNS" python3 "$(dirname "$0")/perf-compare-aggregate.py" <"$WORKDIR/results.tsv"; then
  echo "ERROR: perf-compare aggregation failed; refusing to present partial medians" >&2
  exit 1
fi
echo "=== perf-compare done: backend=$BACKEND ==="
