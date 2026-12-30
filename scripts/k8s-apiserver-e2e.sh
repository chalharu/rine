#!/usr/bin/env bash
# End-to-end: real kube-apiserver backed by rine (etcd API).
#
# Pinned binaries (no floating `latest`):
#   K8S_VERSION=v1.34.1
#   kube-apiserver: https://dl.k8s.io/release/v1.34.1/bin/linux/amd64/kube-apiserver
#     sha256 a170577ea20f8c37a522114a259c36ec4ed397482d8f282c265248dedf2216c3
#   kubectl: https://dl.k8s.io/release/v1.34.1/bin/linux/amd64/kubectl
#     sha256 7721f265e18709862655affba5343e85e1980639395d5754473dafaadcaa69e3
#
# Backends: BACKEND=sqlite (RINE_SQLITE_PATH, fresh file) or
# BACKEND=oracle (RINE_ORACLE_CONNECT/USER/PASSWORD, CI XE service).
# The script starts rine, apiserver, runs CRUD/Watch/CRD/restart checks,
# and cleans up. Every check echoes a marker so CI logs prove real API
# traffic (not just "apiserver started").
#
# Platform: linux/amd64 binaries are pinned above (CI runs on amd64);
# arm64 runners would need different binaries and checksums.
# Transport: rine serves TLS (self-signed CA below, like production);
# apiserver dials it via --etcd-servers=https with --etcd-cafile.
set -euo pipefail

K8S_VERSION="${K8S_VERSION:-v1.34.1}"
APISERVER_SHA="${APISERVER_SHA:-a170577ea20f8c37a522114a259c36ec4ed397482d8f282c265248dedf2216c3}"
KUBECTL_SHA="${KUBECTL_SHA:-7721f265e18709862655affba5343e85e1980639395d5754473dafaadcaa69e3}"
BACKEND="${BACKEND:-sqlite}"
RINE_BIN="${RINE_BIN:-./target/debug/rine}"
RINE_ENDPOINT="${RINE_ENDPOINT:-127.0.0.1:2379}"
APISERVER_PORT="${APISERVER_PORT:-16443}"

# Warmup knobs are validated before anything else (no downloads, no
# servers): a typo must fail here in seconds, never after minutes of
# setup. Set-but-empty is malformed, never the default.
WARMUP_ATTEMPTS="${WARMUP_ATTEMPTS-5}"
WARMUP_INTERVAL="${WARMUP_INTERVAL-5}"
WARMUP_CALL_TIMEOUT="${WARMUP_CALL_TIMEOUT-30}"
if [[ ! $WARMUP_ATTEMPTS =~ ^[0-9]+$ ]] || ((10#$WARMUP_ATTEMPTS < 1 || 10#$WARMUP_ATTEMPTS > 60)); then
  echo "ERROR: WARMUP_ATTEMPTS must be 1..60, got $WARMUP_ATTEMPTS" >&2
  exit 1
fi
if [[ ! $WARMUP_INTERVAL =~ ^[0-9]+$ ]] || ((10#$WARMUP_INTERVAL < 0 || 10#$WARMUP_INTERVAL > 60)); then
  echo "ERROR: WARMUP_INTERVAL must be 0..60, got $WARMUP_INTERVAL" >&2
  exit 1
fi
if [[ ! $WARMUP_CALL_TIMEOUT =~ ^[0-9]+$ ]] || ((10#$WARMUP_CALL_TIMEOUT < 5 || 10#$WARMUP_CALL_TIMEOUT > 120)); then
  echo "ERROR: WARMUP_CALL_TIMEOUT must be 5..120, got $WARMUP_CALL_TIMEOUT" >&2
  exit 1
fi
# Worst-case budget: ATTEMPTS x (4 kubectl calls x CALL_TIMEOUT +
# INTERVAL) — 5 x (120 + 5) = 625s, under half of the 30-minute k8s job
# timeout (the budget pin in e2e/readiness-guard-test.sh enforces this
# mechanically).

WORKDIR="$(mktemp -d)"
# Initialized before the trap: an early failure must not trip `set -u`
# in the trap itself.
APIPID=""
RINEPID=""
# On failure, leave the evidence in the log before cleaning up.
finish() {
  local code=$?
  if [[ $code -ne 0 ]]; then
    echo "=== e2e FAILED (exit $code): dumping server logs ==="
    for log in "$WORKDIR/rine.log" "$WORKDIR/rine2.log" "$WORKDIR/apiserver.log" "$WORKDIR/watch.err"; do
      if [[ -f $log ]]; then
        echo "--- $log (tail) ---"
        tail -50 "$log"
      fi
    done
  fi
  kill "$APIPID" 2>/dev/null || true
  kill "$RINEPID" 2>/dev/null || true
  rm -rf "$WORKDIR"
  exit "$code"
}
trap finish EXIT
mkdir -p "$WORKDIR/bin" "$WORKDIR/certs"

echo "=== k8s-apiserver e2e: backend=$BACKEND k8s=$K8S_VERSION ==="

# --- binaries (pinned + checksummed) ---
dl() {
  local name="$1" sha="$2"
  local out="$WORKDIR/bin/$name"
  if [[ -x $out ]]; then return 0; fi
  curl -sL --proto '=https' --tlsv1.2 --max-time 300 \
    -o "$out" "https://dl.k8s.io/release/$K8S_VERSION/bin/linux/amd64/$name"
  echo "$sha  $out" | sha256sum -c -
  chmod +x "$out"
}
dl kube-apiserver "$APISERVER_SHA"
dl kubectl "$KUBECTL_SHA"

# --- certs (self-signed, CI-local) ---
cd "$WORKDIR/certs"
openssl req -x509 -newkey rsa:2048 -keyout ca.key -out ca.crt -days 2 -nodes -subj "/CN=k8s-e2e-ca" >/dev/null 2>&1
openssl genrsa -out sa.key 2048 >/dev/null 2>&1
cat > apiserver-openssl.cnf <<'EOF'
[req]
distinguished_name = dn
req_extensions = ext
[dn]
[ext]
subjectAltName = IP:127.0.0.1,DNS:kubernetes,DNS:kubernetes.default,DNS:kubernetes.default.svc,DNS:kubernetes.default.svc.cluster.local
EOF
openssl req -newkey rsa:2048 -nodes -keyout apiserver.key -out apiserver.csr -subj "/CN=kube-apiserver" -config apiserver-openssl.cnf >/dev/null 2>&1
openssl x509 -req -in apiserver.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out apiserver.crt -days 2 -extensions ext -extfile apiserver-openssl.cnf >/dev/null 2>&1
cat > rine-openssl.cnf <<'EOF'
[req]
distinguished_name = dn
req_extensions = ext
[dn]
[ext]
subjectAltName = IP:127.0.0.1
EOF
openssl req -newkey rsa:2048 -nodes -keyout rine.key -out rine.csr -subj "/CN=rine" -config rine-openssl.cnf >/dev/null 2>&1
openssl x509 -req -in rine.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out rine.crt -days 2 -extensions ext -extfile rine-openssl.cnf >/dev/null 2>&1
echo "admin,admin,1" > tokens.csv
cd - >/dev/null

# --- rine (TLS, like production) ---
if [[ $BACKEND == sqlite ]]; then
  export RINE_BACKEND=sqlite
  export RINE_SQLITE_PATH="${RINE_SQLITE_PATH:-/tmp/k8s-e2e-rine.db}"
  rm -f "$RINE_SQLITE_PATH" "$RINE_SQLITE_PATH-wal" "$RINE_SQLITE_PATH-shm"
  RINE_CMD=("$RINE_BIN")
else
  export RINE_BACKEND=oracle
  : "${RINE_ORACLE_CONNECT:?oracle backend needs RINE_ORACLE_CONNECT}"
  RINE_CMD=("$RINE_BIN")
fi
export RINE_LISTEN_CLIENT_URLS="https://$RINE_ENDPOINT"
export RINE_CERT_FILE="$WORKDIR/certs/rine.crt"
export RINE_KEY_FILE="$WORKDIR/certs/rine.key"
"${RINE_CMD[@]}" >"$WORKDIR/rine.log" 2>&1 &
RINEPID=$!
for _ in $(seq 1 60); do
  if (echo >"/dev/tcp/${RINE_ENDPOINT%:*}/${RINE_ENDPOINT#*:}") 2>/dev/null; then break; fi
  sleep 2
done
curl -sf --cacert "$WORKDIR/certs/ca.crt" "https://$RINE_ENDPOINT/health" >/dev/null
echo "--- rine is up at https://$RINE_ENDPOINT (backend=$BACKEND, TLS) ---"

# --- apiserver ---
"$WORKDIR/bin/kube-apiserver" \
  --bind-address=127.0.0.1 --secure-port="$APISERVER_PORT" --advertise-address=127.0.0.1 \
  --etcd-servers="https://$RINE_ENDPOINT" --etcd-cafile="$WORKDIR/certs/ca.crt" --etcd-prefix=/registry \
  --service-cluster-ip-range=10.0.0.0/24 \
  --tls-cert-file="$WORKDIR/certs/apiserver.crt" --tls-private-key-file="$WORKDIR/certs/apiserver.key" \
  --client-ca-file="$WORKDIR/certs/ca.crt" \
  --service-account-signing-key-file="$WORKDIR/certs/sa.key" --service-account-key-file="$WORKDIR/certs/sa.key" \
  --service-account-issuer=https://kubernetes.default.svc \
  --authorization-mode=AlwaysAllow --token-auth-file="$WORKDIR/certs/tokens.csv" \
  --disable-admission-plugins=ServiceAccount --v=2 >"$WORKDIR/apiserver.log" 2>&1 &
APIPID=$!
for _ in $(seq 1 60); do
  ready=$(curl -sS --cacert "$WORKDIR/certs/ca.crt" -H "Authorization: Bearer admin" "https://127.0.0.1:$APISERVER_PORT/readyz" 2>/dev/null || true)
  if grep -q ok <<<"$ready"; then break; fi
  sleep 2
done
ready=$(curl -sS --cacert "$WORKDIR/certs/ca.crt" -H "Authorization: Bearer admin" "https://127.0.0.1:$APISERVER_PORT/readyz")
grep -q ok <<<"$ready"
echo "--- apiserver /readyz is ok ---"

export KUBECONFIG="$WORKDIR/kubeconfig"
cat >"$KUBECONFIG" <<EOF
apiVersion: v1
kind: Config
clusters:
- name: e2e
  cluster:
    server: https://127.0.0.1:$APISERVER_PORT
    certificate-authority: $WORKDIR/certs/ca.crt
users:
- name: admin
  user:
    token: admin
contexts:
- name: e2e
  context:
    cluster: e2e
    user: admin
current-context: e2e
EOF
K="$WORKDIR/bin/kubectl"

# --- 0. DB warmup through apiserver (bounded retry, loud on exhaustion) ---
# /readyz and the rine TCP+/health gates never touch the database, so the
# first real write pays for first connection, schema init, and pool
# warmup — the same cold-start shape that flaked official-client e2e on
# Oracle (TASK-23). Prove the apiserver->rine->DB path with a throwaway
# ConfigMap round (create/read-back/delete in `default`, synchronous
# apiserver+etcd deletes, cleaned every round so retries are idempotent)
# before the suite proper. Namespaces are never used here: with no
# kube-controller-manager running, namespace termination hangs.
# (Knobs validated once at the top of this script, before downloads.)
warm_round() {
  timeout "$WARMUP_CALL_TIMEOUT" "$K" delete configmap rine-warmup-probe -n default --ignore-not-found >/dev/null 2>&1 || return 1
  timeout "$WARMUP_CALL_TIMEOUT" "$K" create configmap rine-warmup-probe -n default --from-literal=k=v >/dev/null 2>&1 || return 1
  [[ $(timeout "$WARMUP_CALL_TIMEOUT" "$K" get configmap rine-warmup-probe -n default -o jsonpath='{.data.k}' 2>/dev/null) == v ]] || return 1
  timeout "$WARMUP_CALL_TIMEOUT" "$K" delete configmap rine-warmup-probe -n default >/dev/null 2>&1 || return 1
  return 0
}
warm_ok=""
for ((i = 1; i <= 10#$WARMUP_ATTEMPTS; i++)); do
  if warm_round; then
    warm_ok=1
    echo "warmup ok: apiserver->rine->DB round $i/$WARMUP_ATTEMPTS"
    break
  fi
  echo "warmup attempt $i/$WARMUP_ATTEMPTS failed, retrying in ${WARMUP_INTERVAL}s"
  sleep "$WARMUP_INTERVAL"
done
if [[ -z $warm_ok ]]; then
  echo "ERROR: DB warmup through apiserver failed after $WARMUP_ATTEMPTS attempt(s)" >&2
  exit 1
fi

echo "--- 1. Namespace/ConfigMap/Secret CRUD ---"
"$K" create namespace rinee2e
"$K" create configmap hello -n rinee2e --from-literal=key=value
RV1=$("$K" get configmap hello -n rinee2e -o jsonpath='{.metadata.resourceVersion}')
echo "hello created at resourceVersion=$RV1"
"$K" create secret generic mysecret -n rinee2e --from-literal=pw=s3cret
secret_pw=$("$K" get secret mysecret -n rinee2e -o jsonpath='{.data.pw}')
[[ $secret_pw == czNjcmV0 ]]
echo "secret round-trips"

echo "--- 2. Update + resourceVersion monotonic ---"
"$K" patch configmap hello -n rinee2e -p '{"data":{"key":"value2"}}'
RV2=$("$K" get configmap hello -n rinee2e -o jsonpath='{.metadata.resourceVersion}')
echo "hello patched $RV1 -> $RV2"
[[ $RV2 -gt $RV1 ]]

echo "--- 3. CAS conflict (stale resourceVersion must 409) ---"
STALE_RESP=$(curl -sS --cacert "$WORKDIR/certs/ca.crt" -H "Authorization: Bearer admin" -H "Content-Type: application/json" \
  -X PUT "https://127.0.0.1:$APISERVER_PORT/api/v1/namespaces/rinee2e/configmaps/hello" \
  -d "{\"metadata\":{\"name\":\"hello\",\"namespace\":\"rinee2e\",\"resourceVersion\":\"$RV1\"},\"data\":{\"key\":\"stale\"}}")
grep -q '"reason": "Conflict"' <<<"$STALE_RESP"
echo "stale write correctly rejected with Conflict"

echo "--- 4. Watch delivers every created event ---"
timeout 30 "$K" get configmaps -n rinee2e --watch -o json --request-timeout=25s >"$WORKDIR/watch.json" 2>"$WORKDIR/watch.err" &
WPID=$!
sleep 3
for i in 1 2 3 4 5; do
  "$K" create configmap "watched-$i" -n rinee2e --from-literal=k=v
  sleep 1
done
wait "$WPID" || true
seen=$(grep -c '"name": "watched-' "$WORKDIR/watch.json" || true)
echo "watch saw $seen/5 created configmaps"
[[ $seen -eq 5 ]]
echo "watch delivered all 5 events without loss"

echo "--- 5. List resourceVersion monotonic ---"
# NOTE: `kubectl get -o json` normalizes lists to kind=List with an empty
# resourceVersion client-side (kubectl 1.34 display behavior, identical on
# any backend); `--raw` shows the server-verbatim ConfigMapList instead.
list_rv() {
  "$K" get --raw /api/v1/namespaces/rinee2e/configmaps | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["resourceVersion"])'
}
L1=$(list_rv)
echo "list RV before=$L1"
"$K" create configmap another -n rinee2e --from-literal=k=v >/dev/null
L2=$(list_rv)
echo "list RV $L1 -> $L2"
[[ $L2 -gt $L1 ]]

echo "--- 6. CRD registration + custom object CRUD ---"
cat >"$WORKDIR/crd.yaml" <<'EOF'
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  versions:
  - name: v1
    served: true
    storage: true
    schema:
      openAPIV3Schema:
        type: object
        properties:
          spec:
            type: object
            properties:
              size:
                type: string
  scope: Namespaced
  names:
    plural: widgets
    singular: widget
    kind: Widget
EOF
"$K" apply -f "$WORKDIR/crd.yaml"
sleep 3
cat >"$WORKDIR/widget.yaml" <<'EOF'
apiVersion: example.com/v1
kind: Widget
metadata:
  name: w1
  namespace: rinee2e
spec:
  size: large
EOF
"$K" apply -f "$WORKDIR/widget.yaml"
widgets=$("$K" get widgets -n rinee2e)
grep -q w1 <<<"$widgets"
echo "custom object w1 is served"

echo "--- 7. rine restart: data survives, apiserver reconnects ---"
kill "$RINEPID"
sleep 3
"${RINE_CMD[@]}" >"$WORKDIR/rine2.log" 2>&1 &
RINEPID=$!
for _ in $(seq 1 60); do
  if curl -sf --cacert "$WORKDIR/certs/ca.crt" "https://$RINE_ENDPOINT/health" >/dev/null 2>&1; then break; fi
  sleep 2
done
hello_val=$("$K" get configmap hello -n rinee2e -o jsonpath='{.data.key}')
[[ $hello_val == value2 ]]
"$K" create configmap after-restart -n rinee2e --from-literal=k=v
echo "data survived restart and apiserver reconnected without a restart"

echo "--- 8. cleanup ---"
# No kube-controller-manager runs here, so namespace termination (which
# needs the namespace controller) would hang in Terminating: delete the
# namespaced objects directly (synchronous apiserver+etcd deletes) and
# drop the CRD, then release the namespace without waiting for it.
"$K" delete configmap --all -n rinee2e --wait=true --timeout=60s >/dev/null
"$K" delete secret --all -n rinee2e --wait=true --timeout=60s >/dev/null
"$K" delete widgets --all -n rinee2e --wait=true --timeout=60s >/dev/null
"$K" delete crd widgets.example.com --wait=true --timeout=60s >/dev/null
"$K" delete namespace rinee2e --wait=false >/dev/null || true
echo "=== k8s-apiserver e2e PASSED on $BACKEND ==="
