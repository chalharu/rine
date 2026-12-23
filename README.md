# rine

An etcd-API-compatible key-value store backed by Oracle Database.

- `crates/rine-etcd`: etcd API (KV, Watch, Lease, Maintenance, Cluster) over a
  pluggable `Backend` trait object (`Arc<dyn Backend>`); includes an in-memory
  `MemoryBackend`.
- `crates/rine-store-executor`: shared `SqlBackend` over a SQL executor
  and dialect abstraction.
- `crates/rine-store-oracle`: `OracleDialect`, the live `OracleDb` executor
  (official `oracledb` driver), and a live XE integration test.
- `crates/rine-store-sqlite`: same backend on SQLite (`SqliteDialect` +
  `SqliteDb` over rusqlite) — runs locally without any database server.
- `crates/rine`: server binary (`memory`, `sqlite` or `oracle` backend,
  selected with `--backend`).
- Storage drivers: the official [`oracledb`](https://crates.io/crates/oracledb)
  crate (thin mode, no Oracle Client libraries needed) and
  [`rusqlite`](https://crates.io/crates/rusqlite) (bundled SQLite).

## Run

```sh
# in-memory backend
cargo run -p rine

# SQLite backend (file is created on demand, schema auto-created)
RINE_BACKEND=sqlite RINE_SQLITE_PATH=/tmp/rine.db cargo run -p rine

# Oracle backend (Easy Connect, full descriptor, or TNS alias)
RINE_BACKEND=oracle \
RINE_ORACLE_CONNECT=127.0.0.1:1521/XEPDB1 \
RINE_ORACLE_USER=rine \
RINE_ORACLE_PASSWORD=secret \
cargo run -p rine
```

File-backed SQLite uses WAL with `synchronous=FULL`: acknowledged writes
remain durable, and the database directory must support SQLite's `-wal`
and `-shm` sidecar files. Use SQLite's backup API (or stop the server
before copying the database) rather than copying the main file alone
while the server is running.

On Linux/musl, the `rine` binary uses mimalloc to reduce allocation overhead
under concurrent gRPC traffic. Other targets keep their system allocator.

Oracle serves latest range reads as rows plus count from one pooled
session, back-to-back, while holding the commit exclusion: on a single
node no commit or compaction watermark can land between header, rows, and
count (rows in index order with LIMIT, count from a covering index).
Historical reads always use the revision-pinned snapshot query, so a
concurrent commit can never make rows newer than the returned header.
Single-key writes of 1–2,000 byte values can validate the predecessor and
commit in one Oracle call. Writes still serialize across nodes and wait for
durable commit; deploy Rine close to Oracle to reduce the remaining
latency. Deliberately no `SET TRANSACTION READ ONLY` snapshots: on XE
they deterministically raise ORA-01466 for seconds after neighbouring DDL,
while statement-level reads ride through it. A shared database with rival
nodes would need a real snapshot mechanism; that HA setup is
explicitly unverified (see below).

With an Oracle wallet (`tnsnames.ora` + `ewallet.pem`) and a TNS alias:

```sh
RINE_BACKEND=oracle \
RINE_ORACLE_CONNECT=adb_high \
RINE_WALLET_DIR=/path/to/wallet \
RINE_ORACLE_USER=admin \
RINE_ORACLE_PASSWORD=secret \
cargo run -p rine
```

When the private key in `ewallet.pem` is encrypted (the usual wallet
download), also pass the wallet password it was encrypted with:

```sh
RINE_WALLET_PASSWORD=wallet-pass \
RINE_BACKEND=oracle \
...
```

## TLS / mTLS

Give `--cert-file` and `--key-file` (PEM) to serve gRPC over TLS.
Add `--client-cert-auth` with `--trusted-ca-file` (PEM) to require
clients to present a certificate signed by that CA (mTLS, etcd's
`--client-cert-auth` + `--trusted-ca-file` equivalent):

```sh
cargo run -p rine -- \
  --cert-file server.pem --key-file server-key.pem \
  --client-cert-auth --trusted-ca-file ca.pem
```

The official client then needs the CA and (for mTLS) a client
certificate, e.g. `etcdctl --cacert=ca.pem --cert=client.pem
--key=client-key.pem --endpoints=https://127.0.0.1:2379 ...`, or set
`TLS_CA`/`TLS_CERT`/`TLS_KEY` when running `e2e/etcdctl.sh` with an
`https://` `ENDPOINT`.

Mixed plaintext + TLS on one server via `--listen-client-urls`
(etcd `--listen-client-urls` style, `RINE_LISTEN_CLIENT_URLS`).
`https://` entries serve TLS, `http://` entries stay plaintext, all
sharing one backend:

```sh
cargo run -p rine -- \
  --listen-client-urls "http://127.0.0.1:2379,https://127.0.0.1:2380" \
  --cert-file server.pem --key-file server-key.pem
```

When `--listen-client-urls` is absent, `--listen` is used as a single
plaintext listener as before.

## Test

```sh
cargo test --workspace          # no database needed
```

Live integration tests (gated by `RINE_LIVE_ORACLE=1`) run in CI against
Oracle XE, see `.github/workflows/ci.yml`:

```sh
RINE_LIVE_ORACLE=1 \
ORACLE_HOST=127.0.0.1 ORACLE_PORT=1521 ORACLE_SERVICE=XEPDB1 \
ORACLE_USER=rine ORACLE_PASSWORD=secret \
cargo test -p rine-store-oracle --test live_oracle
```

### Official-client E2E tests

Start `rine` on a fresh backend (memory, SQLite, or an isolated Oracle
schema). These tests use real gRPC/TCP via the official etcd v3.5.35
Go client and require Go 1.26 or newer. **Use only dedicated test
instances:** compaction affects the entire instance even though test
keys use unique prefixes. Do not run these suites concurrently against
the same instance.

```sh
cd e2e
ETCD_ENDPOINT=127.0.0.1:2379 \
  go test -v -count=1 -timeout=3m -run '^TestConformance$' .
```

Set `ETCD_REFERENCE_ENDPOINT` to a separate, disposable upstream etcd
instance (e.g. `127.0.0.1:12379`) to run the same assertions against both
servers. Revision checks use revisions returned by each server rather
than comparing absolute revision numbers, and Watch assertions are
independent of how the server batches events. Coverage includes KV metadata
and range operations, all four Txn comparison targets and both branches,
live and historical Watch delivery, streaming lease renewal, revocation
and expiry, and compaction errors. The `etcdctl` smoke test is still
available as `ENDPOINT=127.0.0.1:2379 ETCDCTL=/path/to/etcdctl bash e2e/etcdctl.sh`
from the repository root.

Run the stricter probes with `ETCD_EXTENDED=1` and
`-run '^TestExtendedConformance$'` (use the same endpoint configuration).
They check key recreation, historical Range and Watch replay after an
overwrite, the single-revision guarantee of a multi-write Txn, compaction
without a revision increment, rejection of future Range revisions, and
rollback on a rejected Txn.
CI runs the extended suite against SQLite, Oracle, and upstream etcd.
The suite covers the API subset listed above, not full etcd compatibility:
Auth, cluster membership changes, and other Maintenance RPCs are not
implemented. Kubernetes integration is covered separately below; TLS
remains out of scope for the conformance claim.

### Kubernetes apiserver verification

CI connects a real, pinned kube-apiserver (v1.34.1, see
`scripts/k8s-apiserver-e2e.sh` for URLs and SHA-256 checksums) to rine on
both SQLite and Oracle XE and checks: `/readyz`, Namespace/ConfigMap/Secret
CRUD with a CAS-conflict rejection, lossless Watch delivery, monotonic List
resourceVersions, CRD registration with custom-object CRUD, and data
survival plus apiserver reconnect across a rine restart. Run it locally with
`BACKEND=sqlite bash scripts/k8s-apiserver-e2e.sh` (Oracle needs
`RINE_ORACLE_*` pointing at an XE instance).

### Key constraints

SQL backends store keys in `VARCHAR2(630)`: keys must be valid UTF-8 and at
most 630 bytes, otherwise the backend rejects them with an explicit
`InvalidArgument` instead of silently mangling or colliding them. The
in-memory backend keeps raw byte keys with no such limit. Apiserver keys
(`registry/...`, DNS-style names, `-`/`_`/`/`/`.` characters) always satisfy
both, and Oracle `ORDER BY name` on XE matches byte order for them (covered
by a live ordering test). Non-UTF-8 or overlong keys are outside the
apiserver datastore contract.

### Capacity monitoring

There is no quota enforcement and no alarm firing: plan capacity from
`/metrics` instead. Watch `rine_mvcc_history_rows` (total event-log rows)
and `rine_mvcc_live_keys` (single-node exact counters, backfilled once at
startup and updated per commit/compact; they may drift when several nodes
share one database — use Oracle tablespace accounting as the source of
truth there), `rine_mvcc_compacted_revision` vs
`rine_mvcc_current_revision` (compaction progress),
`rine_mvcc_oldest_revision` (retention floor, indexed `MIN(created)`), and
the existing `etcd_mvcc_db_total_size_in_bytes`. If history rows grow
faster than compaction advances, raise the compaction cadence before the
tablespace fills. All five series are O(1) or index-only per scrape, never
full scans.

### Known limitations

- Lease attach is not atomic with the guarded write (read-modify-write
  under the commit unit, then attach). The apiserver storage layer barely
  uses etcd leases, so this stays a documented limitation.
- Read consistency is guaranteed for a single rine node per database
  (commit exclusion serializes batches). Several nodes sharing one Oracle
  database would need a real cross-process snapshot; that HA setup is
  unverified and out of scope.
- Auth/RBAC, Snapshot, cluster membership changes, quota, and alarms are
  not implemented (out of scope for the apiserver datastore).

### Performance tests

On an isolated test instance, preferably running a release build, run
from `e2e/`:

```sh
ETCD_ENDPOINT=127.0.0.1:2379 ETCD_PERF=1 \
  go test -v -count=1 -timeout=5m -run '^TestPerformance$' .
```

The test uses eight concurrent workers for 1,000 Put requests with
1 KiB values, followed by 1,000 Get requests that verify the returned
keys and values. It reports throughput and p50/p95/p99 end-to-end
latency per phase and fails on request errors or unexpected results.
Set `ETCD_PERF_MAX_P99` (a Go duration, e.g. `50ms`) and/or
`ETCD_PERF_MIN_OPS_PER_SEC` (e.g. `200`) to enforce budgets for each
phase. Slow backends (e.g. cloud Oracle over WAN) can raise
`ETCD_PERF_PHASE_TIMEOUT` (default `1m`, whole-phase budget) and/or
`ETCD_PERF_OP_TIMEOUT` (default `5s`, per-request deadline) instead
of failing on the defaults. Set budgets from a baseline on comparable
hardware and backend configuration; CI runs a load smoke test without
machine-dependent thresholds. With `ETCD_REFERENCE_ENDPOINT` the same
workload and budgets apply to both servers.
