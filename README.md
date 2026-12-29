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

Every read batch rides one Oracle read-only snapshot (`SET TRANSACTION
READ ONLY` on a pooled session): header, rows, count, watermarks, and
watch-replay predecessors all observe the same SCN, so a rival node's
commit landing mid-batch can never skew them — no process-side exclusion
is needed and reads run fully concurrent on any number of nodes sharing
one database. ORA-01466 (DDL committed inside the snapshot window) retries
on a fresh snapshot with second-plus backoff (up to 4 attempts, then a
loud backend error, never a silently inconsistent read). The same
single-snapshot contract holds on SQLite (one read transaction per batch)
and inside commit units (pinned session under the table lock). A SQLite
read issued while another task's commit unit is open waits for that unit
to close instead of joining it, so it still never observes staged rows. Rows come
back in index order with LIMIT, counts from a covering index. Single-key
writes of 1–2,000 byte values can validate the predecessor and commit in
one Oracle call. Writes still serialize across nodes and wait for durable
commit; deploy Rine close to Oracle to reduce the remaining latency.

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
CRUD with a CAS-conflict rejection, Watch delivery of every created event
(5 creates, 5 arrivals), monotonic List resourceVersions, CRD registration
with custom-object CRUD, and data survival plus apiserver reconnect across
a rine restart. The rine side serves TLS (self-signed CI CA, like
production) and every client verifies the chain. Run it locally with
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
apiserver datastore contract. The same validation applies to watch
create keys (key and range end) and lease attach keys: a watch that could
never deliver, or a lease key that would poison the expiry commit, is
refused with `InvalidArgument` up front.

Oracle sessions pin `NLS_SORT=BINARY NLS_COMP=BINARY` at establishment,
so `ORDER BY name` is byte order regardless of database NLS defaults
(index-ordered scans keep working; nothing in the backend changes NLS
later). Collation is covered by a live ordering test over the apiserver
key alphabet plus a session-parameter assertion.

### Capacity monitoring

There is no quota enforcement and no alarm firing: plan capacity from
`/metrics` instead. Watch `rine_mvcc_history_rows` (total event-log rows)
and `rine_mvcc_live_keys` (single-node exact counters, backfilled once at
startup — a failed backfill fails startup loudly instead of reporting
zeros — and updated only after commits durably close; they may drift when
several nodes share one database — use Oracle tablespace accounting as
the source of truth there), `rine_mvcc_compacted_revision` vs
`rine_mvcc_current_revision` (compaction progress),
`rine_mvcc_oldest_revision` (retention floor, indexed `MIN(created)`),
`rine_mvcc_storage_stats_ok` (0 when the last stats read failed; the
other series then freeze at their last good values instead of showing
defaults that look like a small healthy store), and the existing
`etcd_mvcc_db_total_size_in_bytes`. If history rows grow faster than
compaction advances, raise the compaction cadence before the tablespace
fills. All series are O(1) or index-only per scrape, never full scans.

### Known limitations

- Lease attach is a separate lease-table write, not atomic with the
  guarded key commit (two commit units: the key lands first, then the
  attach). The apiserver storage layer barely uses etcd leases, so this
  stays a documented limitation. Attached keys are validated up front,
  so expiry can never strand an unrepresentable key.
- Read consistency holds for any number of rine nodes sharing one
  database (DB-side read snapshots, not process exclusion). A
  multi-process plus shared-Oracle deployment has no dedicated CI job
  yet — only the snapshot mechanism plus unit/live interrupt tests
  cover it — and stays unverified as a full deployment.
- Auth/RBAC, Snapshot, cluster membership changes, quota, and alarms are
  not implemented (out of scope for the apiserver datastore).

### Performance tests

On an isolated test instance, preferably running a release build, run
from `e2e/`:

```sh
ETCD_ENDPOINT=127.0.0.1:2379 ETCD_PERF=1 \
  go test -v -count=1 -timeout=5m -run '^TestPerformance$' .
```

Phases (1 KiB values, except the CAS phases which use 2-byte values
like apiserver's steady-state writes) and their conditions:

| Phase | Workers | RPCs/op | Contention | What it measures |
| --- | --- | --- | --- | --- |
| Put | 8 | 1 Put | none (partitioned keys) | bulk write throughput |
| Txn | 8 | 1 Txn (compare+put/get) | none | guarded-write path |
| TxnWide | 8 | 1 Txn (compare+10 puts) | none | wide prefetch, commit tail |
| Overwrite1 | 1 | 1 Put (existing) | none | solo-overwrite latency |
| Overwrite8 | 8 | 1 Put (existing) | none | parallel solo overwrites |
| OverwriteRW | 4 write | 1 Put (existing) | w/ GetRW | writes under reads |
| GetRW | 8 read | 1 Get | shared w/ OverwriteRW | point reads under writes |
| DeleteSeq | 1 | 1 DeleteRange | none | sequential delete latency |
| DeleteCAS | 1 | Get + cond. Txn delete | none | guarded delete path |
| GrownOverwrite | 1 | 1 Put, history 2000 | none | history-independent put |
| GrownDelete | 1 | delete cycles, history 2000 | none | history-free delete |
| MirrorSweep | 1 | 1 Put x 2000 keys | none | mirror re-run sweep |
| CAS | 1 | Get + conditional Put | none | apiserver steady-state CAS latency |
| CASParallel | 8 | Get + conditional Put | none | CAS under read parallelism |
| Get | 8 | 1 Get | none | point-read throughput |
| Range | 1 | 1 prefix List (limit 100) | n/a | list pushdown latency |
| GetMixed/ListMixed | 8 Get, 4 List | 1 each | shared server | mixed reads |
| MixedChurn | 8 | 4 ops/seq (put/put/get/del x 1000 keys) | shared (heterogeneous) | churn sequences under mixed load |
| Watch | 1 watcher | 200 sequential Puts | n/a | end-to-end event delivery |
| WatchFanout | 5 watchers | 100 puts | n/a | fan-out + post-put drain delay |
| LeaseExpiry | n/a | periodic count checks | n/a | 300-key expiry drain time |

Range scans run over 500 seeded keys. It reports throughput and
p50/p95/p99 end-to-end latency per phase (`PERFRESULT` lines for machine
parsing) and fails on request errors or unexpected results.
`scripts/perf-compare.sh` runs the same client 3x against base and head
release builds on the same runner, resetting the database before every
run and alternating the head/base order per round, and prints median
tables (see the `perf-compare` CI job); numbers are CI-environment only,
never production claims. The base is `origin/main` (the exact commit is
recorded in the job summary); LeaseExpiry is polled-quantization noise,
so it stays in the raw log but out of the median tables. Noise bands for
the 3-run medians: Oracle XE single deltas up to ±50% are noise, SQLite
up to ±5%; only a sustained sign agreement across runs counts as a real
effect.
`ETCD_PERF_PHASES` (e.g. `TxnWide`) runs only those phases for tail
sweeps; unset runs all, as CI comparisons do. A blank value or an empty
entry fails loudly instead of silently running nothing. OverwriteRW/
GetRW share one window: both sides start at a barrier and reads loop
until the writes finish, so neither side ever runs alone.
`RINE_PREFETCH_WIDTH` (default 4) and `RINE_POOL_MAX_SESSIONS` (default
16) are sweep knobs, not tuning: values above 64 refuse the server
startup. `ETCD_PERF_TXNWIDE_KEYS` (default 200) and
`ETCD_PERF_TXNWIDE_WARMUP` (default 0, discarded; sequential, so it
does not warm concurrent pool establishment) shape the TxnWide
run; the CI tail sweep overrides both and runs only on the `sweep`
label, in shuffled order per round (a sweep-only change still runs the
job, so the perf-compare proof stays on the run too).
Set `ETCD_PERF_MAX_P99` (a Go duration, e.g. `50ms`) and/or
`ETCD_PERF_MIN_OPS_PER_SEC` (e.g. `200`) to enforce budgets for each
phase. Slow backends (e.g. cloud Oracle over WAN) can raise
`ETCD_PERF_PHASE_TIMEOUT` (default `1m`, whole-phase budget) and/or
`ETCD_PERF_OP_TIMEOUT` (default `5s`, per-request deadline) instead
of failing on the defaults. Set budgets from a baseline on comparable
hardware and backend configuration; CI runs a load smoke test without
machine-dependent thresholds. With `ETCD_REFERENCE_ENDPOINT` the same
workload and budgets apply to both servers.
