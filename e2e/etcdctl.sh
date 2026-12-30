#!/usr/bin/env bash
# Official-client conformance for rine: exercises the etcd API via etcdctl.
#
# The server under test must already listen on $ENDPOINT (either backend):
#   cargo run -p rine &                                # memory backend
#   RINE_BACKEND=oracle RINE_ORACLE_CONNECT=... cargo run -p rine &
# Then:
#   ENDPOINT=127.0.0.1:2379 ETCDCTL=/path/to/etcdctl bash e2e/etcdctl.sh
#
# Only RPCs the server implements are covered (KV/Watch/Lease/Status/
# MemberList). Alarm/Defrag/Snapshot/Auth/Lock/Election are out of scope.
set -euo pipefail
trap 'echo "FAILED at: $BASH_COMMAND" >&2' ERR

EP="${ENDPOINT:-127.0.0.1:2379}"
CTL="${ETCDCTL:?set ETCDCTL to the etcdctl binary}"
export ETCDCTL_API=3

# TLS: set TLS_CA (and TLS_CERT/TLS_KEY for mTLS) to talk to a
# TLS-enabled server. ENDPOINT must use the https:// scheme then.
if [[ -n "${TLS_CA:-}" ]]; then
    TLS_FLAGS=(--cacert="$TLS_CA")
    if [[ -n "${TLS_CERT:-}" ]]; then
        TLS_FLAGS+=(--cert="$TLS_CERT" --key="$TLS_KEY")
    fi
else
    TLS_FLAGS=()
fi

PASS=0
fail() {
    local label=$1 expected=$2 actual=$3
    echo "FAIL: $label (expected: [$expected], got: [$actual])" >&2
    exit 1
}
check() { # check <label> <expected> <actual>
    local label=$1 expected=$2 actual=$3
    if [[ "$expected" != "$actual" ]]; then
        fail "$label" "$expected" "$actual"
    fi
    PASS=$((PASS + 1))
    echo "ok: $label"
}

ectl() {
    "$CTL" --endpoints="$EP" "${TLS_FLAGS[@]}" "$@"
}

revision() {
    ectl endpoint status -w json | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["Status"]["header"]["revision"])'
}

echo "== readiness: member list + DB warmup =="
# DB-touching readiness with bounded retries (e2e/readiness.sh): the
# member list alone never touches the database, so without this warmup
# the first conformance put pays for first connection, schema init,
# and pool warmup — past etcdctl's 5s deadline on a slow runner or XE.
# TLS_* may be plain shell variables here; export them explicitly so the
# child probe honors the same TLS identity as the ectl calls below.
ENDPOINT="$EP" ETCDCTL="$CTL" \
  TLS_CA="${TLS_CA:-}" TLS_CERT="${TLS_CERT:-}" TLS_KEY="${TLS_KEY:-}" \
  bash "$(dirname "$0")/readiness.sh"
PASS=$((PASS + 1)); echo "ok: readiness (member list + DB warmup)"

echo "== put/get =="
ectl put foo bar >/dev/null
check "get foo" "bar" "$(ectl get foo --print-value-only)"

echo "== prefix range / sort / limit / count =="
ectl put s/b 2 >/dev/null
ectl put s/a 1 >/dev/null
ectl put s/c 3 >/dev/null
check "prefix keys sorted" "s/a
s/b
s/c" "$(ectl get s --prefix --keys-only --order ASCEND --sort-by KEY | grep .)"
check "prefix limit 2" "s/a
s/b" "$(ectl get s --prefix --keys-only --order ASCEND --sort-by KEY --limit 2 | grep .)"
check "prefix count-only" "3" "$(ectl get s --prefix --count-only -w fields | grep '"Count"' | grep -oE '[0-9]+')"
check "prefix values-only" "1
2
3" "$(ectl get s --prefix --print-value-only --order ASCEND --sort-by KEY)"

echo "== txn =="
OUT="$(ectl txn <<EOF
mod("txkey") = "0"

put txkey v1

get txkey

EOF
)"
grep -q "SUCCESS" <<<"$OUT" || fail "txn success" "SUCCESS" "$OUT"
PASS=$((PASS + 1)); echo "ok: txn success"
OUT="$(ectl txn <<EOF
mod("txkey") = "0"

put txkey v1

get txkey

EOF
)"
grep -q "FAILURE" <<<"$OUT" || fail "txn failure" "FAILURE" "$OUT"
PASS=$((PASS + 1)); echo "ok: txn failure"
check "txn value" "v1" "$(ectl get txkey --print-value-only)"

echo "== put --prev-kv =="
ectl put pk v1 --prev-kv >/dev/null
PREV_OUT="$(ectl put pk v2 --prev-kv)"
grep -q "^v1$" <<<"$PREV_OUT" || fail "prev-kv" "v1" "$PREV_OUT"
PASS=$((PASS + 1)); echo "ok: prev-kv"
check "prev-kv current" "v2" "$(ectl get pk --print-value-only)"

echo "== delete =="
check "del foo count" "1" "$(ectl del foo --prev-kv | grep -c '^foo$' || true)"
check "foo gone" "" "$(ectl get foo --print-value-only)"
check "del prefix count" "3" "$(ectl del s --prefix | grep -oE '[0-9]+' | head -1)"

echo "== lease =="
LEASE="$(ectl lease grant 100 | awk '{print $2}')"
ectl put lk lv --lease="$LEASE" >/dev/null
check "leased get" "lv" "$(ectl get lk --print-value-only)"
TIME_TO_LIVE="$(ectl lease timetolive "$LEASE" --keys)"
grep -q "lk" <<<"$TIME_TO_LIVE" || fail "timetolive keys" "lk" "$TIME_TO_LIVE"
PASS=$((PASS + 1)); echo "ok: timetolive keys"
LEASE_LIST="$(ectl lease list)"
grep -q "$LEASE" <<<"$LEASE_LIST" || fail "lease list" "$LEASE" "$LEASE_LIST"
PASS=$((PASS + 1)); echo "ok: lease list"
ectl lease revoke "$LEASE" >/dev/null
check "revoked key gone" "" "$(ectl get lk --print-value-only)"

echo "== watch replay =="
ectl put w/1 a >/dev/null
ectl put w/2 b >/dev/null
timeout 10 env ETCDCTL_API=3 "$CTL" --endpoints="$EP" "${TLS_FLAGS[@]}" watch w --prefix --rev=1 > /tmp/rine-watch.log 2>&1 || true
grep -q "PUT" /tmp/rine-watch.log || fail "watch PUT event" "PUT" "$(cat /tmp/rine-watch.log)"
grep -q "w/1" /tmp/rine-watch.log || fail "watch w/1" "w/1" "$(cat /tmp/rine-watch.log)"
grep -q "w/2" /tmp/rine-watch.log || fail "watch w/2" "w/2" "$(cat /tmp/rine-watch.log)"
PASS=$((PASS + 1)); echo "ok: watch replay"

echo "== compact =="
REV_NOW="$(revision)"
ectl put c1 v1 >/dev/null
ectl compact "$REV_NOW" >/dev/null
check "latest after compact" "v1" "$(ectl get c1 --print-value-only)"
# A revision below the compaction point must be rejected.
if ectl get c1 --rev=1 >/dev/null 2>&1; then
    fail "compacted rev errors" "error" "success"
fi
PASS=$((PASS + 1)); echo "ok: compacted rev errors"

echo "== status =="
ENDPOINT_STATUS="$(ectl endpoint status)"
grep -q "127.0.0.1:2379" <<<"$ENDPOINT_STATUS" || fail "endpoint status" "endpoint" "$ENDPOINT_STATUS"
PASS=$((PASS + 1)); echo "ok: endpoint status"

echo "ALL $PASS CHECKS PASSED"
