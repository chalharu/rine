//! Live Oracle XE integration test for `OracleBackend` over the official driver.
//!
//! Runs only when `RINE_LIVE_ORACLE=1` (the CI `oracle-xe` job starts a
//! `gvenzl/oracle-xe` container and sets this). Without it the test skips,
//! so plain `cargo test` never needs a database.
//!
//! Connection parameters come from the environment (defaults match CI):
//! `ORACLE_HOST`, `ORACLE_PORT`, `ORACLE_SERVICE`, `ORACLE_USER`,
//! `ORACLE_PASSWORD`.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rine_etcd::{
    backend::{Backend, Event, ListOptions, ReadSet},
    error::Error,
};
use rine_store_conformance::{
    crud, history_compact_events, kv_create, kv_get, kv_update, point_count_only_reports_row,
    solo_delete_parity, unary_one_parity, unary_one_watcher_parity,
};
use rine_store_executor::{SqlExecutor as _, SqlValue};
use rine_store_oracle::{OracleBackend, OracleDb};

fn live_enabled() -> bool {
    std::env::var("RINE_LIVE_ORACLE").as_deref() == Ok("1")
}

fn connect_parts() -> (String, String, String) {
    let host = std::env::var("ORACLE_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port = std::env::var("ORACLE_PORT").unwrap_or_else(|_| "1521".into());
    let service = std::env::var("ORACLE_SERVICE").unwrap_or_else(|_| "XEPDB1".into());
    let user = std::env::var("ORACLE_USER").unwrap_or_else(|_| "rine".into());
    let password = std::env::var("ORACLE_PASSWORD").unwrap_or_else(|_| "RinePass123_".into());
    (user, password, format!("{host}:{port}/{service}"))
}

/// The XE container opens port 1521 before the PDB accepts logons, so retry.
async fn connect_retry() -> OracleDb {
    let (user, password, connect_string) = connect_parts();
    let mut last = String::new();
    for attempt in 1..=60 {
        let (u, p, cs) = (user.clone(), password.clone(), connect_string.clone());
        let r = tokio::task::spawn_blocking(move || OracleDb::connect(&u, &p, &cs)).await;
        match r {
            Ok(Ok(db)) => {
                eprintln!("connected to Oracle XE on attempt {attempt}");
                return db;
            }
            Ok(Err(e)) => {
                last = e.to_string();
            }
            Err(e) => {
                last = format!("task failed: {e}");
            }
        }
        eprintln!("connect attempt {attempt}/60 failed: {last}");
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    panic!("could not connect to Oracle XE after 60 attempts: {last}");
}

/// Nanos since the epoch: with the process id, a unique keyspace per run.
fn run_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

// Bounded end for a `prefix/` scan: etcd's lone-`[0]` end means
// unbounded above, so tests that need isolation increment the trailing
// slash instead.
fn prefix_end(prefix: &str) -> Vec<u8> {
    let mut end = prefix.as_bytes().to_vec();
    *end.last_mut().expect("non-empty prefix") += 1;
    end
}

/// The live tests share one XE schema with fixed table names, and one test
/// DROPs tables while the others grant into them. Hold this for the whole
/// test so a DROP can never land mid-grant (ORA-00942), no matter how the
/// runner schedules threads. Poisoning is tolerated so one failure cannot
/// cascade into misleading lock panics.
/// Async-aware counterpart: unlike `std::sync::Mutex`, holding its guard
/// across `.await` neither warns nor blocks an executor thread. A panicking
/// holder simply unlocks, so one failure cannot cascade into the next test.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn live_backend_crud_and_compact() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    // Fresh schema on every run (ignore ORA-00942 when a table is absent).
    // Leases are global to the table, not the keyspace, so `rine_leases`
    // resets here too instead of leaking ids across runs.
    let _ = db.execute(None, "DROP TABLE rine", vec![]).await;
    let _ = db.execute(None, "DROP TABLE rine_leases", vec![]).await;

    let backend = OracleBackend::new(Arc::new(db));
    // Creation path: table was just dropped, so this builds the schema.
    backend.initialize().await.expect("ensure_schema");
    assert!(backend.db_size().await >= 0);

    // --- CRUD + history + compact (shared conformance suite) ---
    // Unique keyspace per run: this binary runs twice per CI job against
    // the same XE, and the DROP above fails silently when a parallel test
    // holds locks — so fixed namespaces would collide with leftover live
    // keys and flake absent-guard creates with Conflict.
    let ns = format!("live-p{}-{}", std::process::id(), run_nanos());
    crud(&backend, &ns).await;
    history_compact_events(&backend, &ns).await;

    // Segment accounting must hold at least the bytes just stored (a 1MiB
    // value exercises the out-of-line LOB segment branch). Global to the
    // schema by design, so parallel runs can only add to it.
    kv_create(
        &backend,
        Bytes::from(format!("{ns}/big")),
        Bytes::from(vec![7u8; 1 << 20]),
        0,
    )
    .await
    .unwrap();
    assert!(backend.db_size().await >= (1 << 20));

    let range = format!("{ns}/range");
    let first = Bytes::from(format!("{range}/a"));
    let second = Bytes::from(format!("{range}/b"));
    kv_create(&backend, first.clone(), Bytes::from_static(b"value"), 0)
        .await
        .unwrap();
    let revision = kv_create(&backend, second, Bytes::from_static(b"second"), 0)
        .await
        .unwrap();
    let prefix = format!("{range}/");
    let end = format!("{range}0");
    let (header, rows, count) = backend
        .list(
            prefix.as_bytes(),
            Some(end.as_bytes()),
            ListOptions {
                limit: 1,
                keys_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!((header, rows.len(), count), (revision, 1, 2));
    assert_eq!(rows[0].key, first);
    assert!(rows[0].value.is_empty());
    let missing = format!("{range}/missing");
    let (header, rows, count) = backend
        .list(missing.as_bytes(), None, ListOptions::default())
        .await
        .unwrap();
    assert_eq!((header, rows.len(), count), (revision, 0, 0));
}

/// Solo delete/overwrite parity on live XE: tombstone deletes, absent-key
/// no-ops, stale predecessors conflicting, and lease attach surviving the
/// commit. Runs through the commit entry, so the `COMMIT_DEL` fast path
/// serves these; every assertion must hold on that path.
#[tokio::test]
async fn live_solo_delete_parity() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let _ = db.execute(None, "DROP TABLE rine", vec![]).await;
    let _ = db.execute(None, "DROP TABLE rine_leases", vec![]).await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");
    let ns = format!("live-solo-p{}-{}", std::process::id(), run_nanos());
    solo_delete_parity(&backend, &ns).await;
}

/// `COMMIT_DEL` on live XE: the tombstone fast path commits, validates,
/// and conflicts exactly like the guarded path. This is XE's first sight
/// of `COMMIT_DEL` (the unit suite cannot run PL/SQL).
#[tokio::test]
async fn live_commit_del_fast_path() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = Arc::new(connect_retry().await);
    let _ = db.execute(None, "DROP TABLE rine", vec![]).await;
    let _ = db.execute(None, "DROP TABLE rine_leases", vec![]).await;
    let backend = OracleBackend::new(db.clone());
    backend.initialize().await.expect("ensure_schema");
    let ns = format!("live-del-p{}-{}", std::process::id(), run_nanos());
    let k = Bytes::from(format!("{ns}/k"));

    // Absent key with no predecessor: tombstone, like the guarded path
    // (callers needing a no-op check existence first).
    let absent = Event {
        revision: 2,
        key: k.clone(),
        deleted: true,
        kv: None,
        prev_kv: None,
    };
    let r1 = db.try_commit_delete(&absent).await.unwrap().unwrap();
    assert!(r1 >= 2);

    // Live key: fast-path delete removes it and advances the revision.
    let rc = kv_create(&backend, k.clone(), Bytes::from_static(b"v"), 0)
        .await
        .unwrap();
    let (_, prev) = kv_get(&backend, &k, 0).await.unwrap();
    let prev = prev.unwrap();
    let del = Event {
        revision: rc + 1,
        key: k.clone(),
        deleted: true,
        kv: None,
        prev_kv: Some(prev.clone()),
    };
    let rd = db.try_commit_delete(&del).await.unwrap().unwrap();
    assert!(rd > rc);
    assert!(kv_get(&backend, &k, 0).await.unwrap().1.is_none());

    // The same predecessor is now stale: conflict, not a second tombstone.
    let err = db.try_commit_delete(&del).await.unwrap_err();
    assert!(matches!(err, Error::Conflict));

    // Lease attach survives the fast-path commit; detach stays post-commit.
    let lk = Bytes::from(format!("{ns}/leased"));
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let lease = backend.lease_grant(60, 0, now_ms).await.unwrap();
    kv_create(&backend, lk.clone(), Bytes::from_static(b"v"), lease)
        .await
        .unwrap();
    assert!(backend.lease_attach(lease, lk.to_vec()).await.unwrap());
    let (_, lprev) = kv_get(&backend, &lk, 0).await.unwrap();
    let lprev = lprev.unwrap();
    let cur = backend.current_revision().await;
    let ldel = Event {
        revision: cur + 1,
        key: lk.clone(),
        deleted: true,
        kv: None,
        prev_kv: Some(lprev),
    };
    db.try_commit_delete(&ldel).await.unwrap().unwrap();
    assert!(kv_get(&backend, &lk, 0).await.unwrap().1.is_none());
    let state = backend.lease_lookup(lease).await.unwrap().unwrap();
    assert!(state.keys.contains(&lk.to_vec()));
    backend.lease_detach(lease, &lk).await.unwrap();
}

/// Unary `put_one`/`delete_one` parity on live XE: exercises the one-unit
/// override directly, so every assertion must hold on that path (the KV
/// layer keeps Oracle unary writes on the existing solo route instead).
#[tokio::test]
async fn live_unary_one_parity() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let _ = db.execute(None, "DROP TABLE rine", vec![]).await;
    let _ = db.execute(None, "DROP TABLE rine_leases", vec![]).await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");
    let ns = format!("live-one-p{}-{}", std::process::id(), run_nanos());
    unary_one_parity(&backend, &ns).await;
    unary_one_watcher_parity(&backend, &format!("{ns}-w")).await;
}

/// Reads must stay correct across DROP + CREATE of the table on one connection.
///
/// The driver reuses cached SELECT statements; a cached SELECT re-executed
/// after the table was dropped and recreated could return a stale empty
/// result (or ORA-01002) instead of re-parsing. `OracleDb` reads bypass the
/// statement cache, so both generations must be visible. Uses an isolated
/// table (`rine_regen`) to avoid racing other tests on `rine`.
#[tokio::test]
async fn live_read_after_recreate() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;

    let db = connect_retry().await;
    const CREATE: &str = "CREATE TABLE rine_regen (id NUMBER GENERATED BY DEFAULT ON NULL AS IDENTITY PRIMARY KEY, name VARCHAR2(630), created NUMBER DEFAULT 0, deleted NUMBER DEFAULT 0, create_revision NUMBER DEFAULT 0, prev_revision NUMBER DEFAULT 0, lease NUMBER DEFAULT 0, version NUMBER DEFAULT 1, value BLOB)";
    const INSERT: &str = "INSERT INTO rine_regen (name, created, deleted, create_revision, prev_revision, lease, version, value) VALUES (:1, :2, :3, :4, :5, :6, :7, :8)";
    const LIVE: &str = "SELECT id, name, created, deleted, create_revision, prev_revision, lease, version, value FROM rine_regen WHERE name = :1 AND deleted = 0";

    let _ = db.execute(None, "DROP TABLE rine_regen", vec![]).await;
    for generation in 1i64..=2 {
        db.execute(None, CREATE, vec![]).await.expect("create");
        db.execute(
            None,
            INSERT,
            vec![
                SqlValue::Str("foo".into()),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::Int(1),
                SqlValue::Bytes(b"bar".to_vec()),
            ],
        )
        .await
        .expect("insert");
        let row = db
            .query_row(None, LIVE, vec![SqlValue::Str("foo".into())])
            .await
            .expect("query_row");
        assert!(
            row.is_some(),
            "gen {generation}: row must be visible via query_row"
        );
        let rows = db
            .query_all(None, LIVE, vec![SqlValue::Str("foo".into())])
            .await
            .expect("query_all");
        assert_eq!(
            rows.len(),
            1,
            "gen {generation}: query_all must see the row"
        );
        db.execute(None, "DROP TABLE rine_regen", vec![])
            .await
            .expect("drop");
    }
}

/// A commit guarding a key that moved is an optimistic concurrency conflict,
/// even when the batch itself is empty. Uses an isolated key; safe to run in
/// parallel with the other live tests on the same table.
/// Point count_only on XE returns the row for recording (then the KV
/// layer drops it): validates the Oracle point snapshot shape end to
/// end, which no local test can execute.
#[tokio::test]
async fn live_point_count_only_reports_row() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");
    let ns = format!("live-cnt-p{}-{}", std::process::id(), run_nanos());
    point_count_only_reports_row(&backend, &ns).await;
}

#[tokio::test]
async fn live_stale_point_read_is_conflict() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");
    let key = Bytes::from(format!("rine-live-guard-{}", std::process::id()));
    // Absent-key guard passes, then fails once the key is created elsewhere.
    let missing = ReadSet {
        points: vec![(key.clone(), None)],
        ranges: Vec::new(),
    };
    backend
        .commit(missing.clone(), vec![])
        .await
        .expect("absent guard");
    kv_create(&backend, key.clone(), Bytes::from("v"), 0)
        .await
        .expect("create");
    let err = backend.commit(missing, vec![]).await.unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // The live row's guard passes, then fails after an update.
    let (_, kv) = kv_get(&backend, &key, 0).await.expect("get");
    let prev = kv.expect("key exists");
    let live = ReadSet {
        points: vec![(key.clone(), Some(prev.mod_revision))],
        ranges: Vec::new(),
    };
    backend
        .commit(live.clone(), vec![])
        .await
        .expect("live guard");
    kv_update(&backend, key.clone(), Bytes::from("v2"), 0, 0)
        .await
        .expect("update");
    let err = backend.commit(live, vec![]).await.unwrap_err();
    assert!(matches!(err, Error::Conflict));

    let revision = prev.mod_revision + 1;
    let mut stale = prev.clone();
    stale.value = Bytes::from_static(b"stale");
    stale.mod_revision = revision;
    stale.version += 1;
    let mut watch = backend.subscribe();
    let err = backend
        .commit(
            ReadSet::default(),
            vec![Event {
                revision,
                key: key.clone(),
                deleted: false,
                kv: Some(stale),
                prev_kv: Some(prev),
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict));
    assert!(matches!(
        watch.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    let (_, current) = kv_get(&backend, &key, 0).await.unwrap();
    assert_eq!(current.unwrap().value, Bytes::from_static(b"v2"));
}

/// Concurrent point reads run on concurrent pooled sessions: 16 parallel
/// reads must all succeed with correct rows instead of serializing behind
/// one shared connection.
/// Ending a unit that was never begun is a no-op: no session is pinned,
/// Stale and foreign tokens fail loudly instead of silently joining the
/// wrong transaction: reusing a consumed token and nesting a second unit
/// are both logic bugs. Uses a real session so the validation runs the
/// production path, not a fake.
#[tokio::test]
async fn live_stale_and_nested_unit_tokens_fail_loudly() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let tok = db.begin_unit().await.expect("begin");
    // Units never nest: a second begin while one is open fails loudly
    // instead of orphaning the pinned session.
    let err = db.begin_unit().await.unwrap_err();
    assert!(
        matches!(err, Error::Backend(_)),
        "expected loud nested-unit error, got {err:?}"
    );
    db.end_unit(tok, true).await.expect("commit");
    // The consumed token is stale: reuse fails loudly, and a read carrying
    // it never touches another unit's session.
    let err = db.end_unit(tok, false).await.unwrap_err();
    assert!(
        matches!(err, Error::Backend(_)),
        "expected loud stale-token error, got {err:?}"
    );
    let err = db
        .query_all(Some(tok), "SELECT 1 FROM DUAL", vec![])
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Backend(_)),
        "expected loud stale-token error, got {err:?}"
    );
}

/// Locking a missing table fails the unit before anything is pinned: the
/// slot stays empty, so a second begin fails the same way (TableMissing)
/// rather than tripping on a stuck unit.
#[tokio::test]
async fn live_begin_unit_on_missing_table_fails_cleanly() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let _ = db.execute(None, "DROP TABLE rine", vec![]).await;
    let err = db.begin_unit().await.unwrap_err();
    assert!(
        matches!(err, Error::TableMissing(_)),
        "expected TableMissing, got {err:?}"
    );
    let err = db.begin_unit().await.unwrap_err();
    assert!(
        matches!(err, Error::TableMissing(_)),
        "failed begin must not pin a unit, got {err:?}"
    );
    OracleBackend::new(Arc::new(db))
        .initialize()
        .await
        .expect("schema restores");
}

/// Unreachable DB or bad credentials fail fast at connect time instead of
/// surfacing later as pool exhaustion.
#[tokio::test]
async fn live_connect_with_bad_credentials_fails_fast() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let (_user, _password, connect_string) = connect_parts();
    let err = tokio::task::spawn_blocking(move || {
        OracleDb::connect("no-such-user", "no-such-password", &connect_string)
    })
    .await
    .expect("task")
    .unwrap_err();
    assert!(!err.to_string().is_empty());
}

#[tokio::test]
async fn live_parallel_point_reads() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");

    let ns = format!("live-par{}-{}", std::process::id(), run_nanos());
    const N: usize = 16;
    for i in 0..N {
        kv_create(
            &backend,
            Bytes::from(format!("{ns}/k{i:02}")),
            Bytes::from(format!("v{i:02}")),
            0,
        )
        .await
        .expect("create");
    }
    let mut handles = Vec::with_capacity(N);
    for i in 0..N {
        let backend = backend.clone();
        let key = format!("{ns}/k{i:02}");
        handles.push(tokio::spawn(async move {
            let (_, kv) = kv_get(&backend, key.as_bytes(), 0).await.expect("get");
            assert_eq!(kv.unwrap().value, Bytes::from(format!("v{i:02}")));
        }));
    }
    for handle in handles {
        handle.await.expect("read task");
    }
}

/// Oracle `ORDER BY name` must match byte order for apiserver keys
/// (`-`, `_`, `/`, `.`): NLS settings that break this would silently
/// reorder Range results versus etcd.
#[tokio::test]
async fn live_key_order_matches_byte_order() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");

    let ns = format!("live-ord{}-{}", std::process::id(), run_nanos());
    let mut keys: Vec<String> = [
        "-", ".", "/", "0", "9", "A", "Z", "_", "a", "z", "+", "--", "-a", "a-", "a.a", "a/a",
        "a_a",
    ]
    .iter()
    .map(|s| format!("{ns}/{s}"))
    .collect();
    for k in &keys {
        kv_create(&backend, Bytes::from(k.clone()), Bytes::from("v"), 0)
            .await
            .expect("create");
    }
    keys.sort();
    let prefix = format!("{ns}/");
    // Bound the scan with valid UTF-8 (`/` < `0`): an open `[0]` end would
    // also match later keyspaces, and a 0xFF byte is not valid UTF-8 (the
    // backend must reject it — see the invalid-key test below).
    let end = format!("{ns}0");
    let (_, rows, count) = backend
        .list(
            prefix.as_bytes(),
            Some(end.as_bytes()),
            ListOptions::default(),
        )
        .await
        .expect("list");
    let got: Vec<String> = rows
        .iter()
        .map(|kv| String::from_utf8(kv.key.to_vec()).unwrap())
        .collect();
    assert_eq!(got, keys);
    assert_eq!(count, keys.len() as i64);

    // The revision-ordered index for watch replay and compaction exists.
    let db2 = connect_retry().await;
    let row = db2
        .query_row(
            None,
            "SELECT 1 FROM user_indexes WHERE index_name = 'RINE_CREATED_INDEX'",
            vec![],
        )
        .await
        .expect("index probe");
    assert!(row.is_some(), "rine_created_index must exist on Oracle");
}

/// `query_batch` (header + rows + count) observes one read-only snapshot:
/// concurrent commits from the same process never produce a header older
/// than a row, nor a count that disagrees with an unlimited list.
/// (Cross-connection proof lives in `live_two_sessions_see_one_snapshot`;
/// a same-process clone would serialize on the process exclusion and prove
/// nothing about rival nodes.)
#[tokio::test]
async fn live_query_batch_is_consistent_under_concurrent_write() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");

    let ns = format!("live-snap{}-{}", std::process::id(), run_nanos());
    for i in 0..4 {
        kv_create(
            &backend,
            Bytes::from(format!("{ns}/base{i}")),
            Bytes::from("v"),
            0,
        )
        .await
        .expect("create");
    }
    // Interleave reads with writes from a rival session for 50 rounds.
    for i in 0..50 {
        let reader = backend.clone();
        let writer = backend.clone();
        let ns_r = ns.clone();
        let ns_w = ns.clone();
        let (read_res, _) = tokio::join!(
            async move {
                reader
                    .list(
                        format!("{ns_r}/").as_bytes(),
                        Some(&[0]),
                        ListOptions::default(),
                    )
                    .await
            },
            async move {
                kv_create(
                    &writer,
                    Bytes::from(format!("{ns_w}/w{i}")),
                    Bytes::from("v"),
                    0,
                )
                .await
            },
        );
        let (header, rows, count) = read_res.expect("list");
        let max_row = rows.iter().map(|kv| kv.mod_revision).max().unwrap_or(1);
        assert!(
            header >= max_row,
            "header {header} older than a listed row {max_row}"
        );
        assert_eq!(count, rows.len() as i64, "unlimited list count must match");
    }
}

/// SQL backends reject non-UTF-8 and overlong keys explicitly instead of
/// mangling them; existing data stays intact.
#[tokio::test]
async fn live_rejects_invalid_keys_explicitly() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");

    let ns = format!("live-key{}-{}", std::process::id(), run_nanos());
    let good = Bytes::from(format!("{ns}/good"));
    kv_create(&backend, good.clone(), Bytes::from("v"), 0)
        .await
        .expect("create");
    let err = kv_create(&backend, Bytes::from(vec![0xff, 0xfe]), Bytes::from("v"), 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "got {err:?}");
    let long = Bytes::from(vec![b'k'; 631]);
    let err = kv_create(&backend, long, Bytes::from("v"), 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "got {err:?}");
    let (_, kv) = kv_get(&backend, &good, 0).await.expect("get");
    assert_eq!(kv.unwrap().value, Bytes::from("v"));
}

/// Lease state is a backend row, not process memory: grant, attach,
/// keepalive, expiry-take and revoke all run against Oracle (BLOB key set
/// included), so a restarted or rival node sees the same leases.
#[tokio::test]
async fn live_leases_live_in_the_backend() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");

    const NOW: u64 = 1_700_000_000_000;
    let id = backend.lease_grant(3600, 0, NOW).await.expect("grant");
    assert!(id > 0);
    assert!(backend.lease_attach(id, b"live-k".to_vec()).await.unwrap());
    let state = backend
        .lease_lookup(id)
        .await
        .unwrap()
        .expect("lease present");
    assert_eq!(state.granted_ttl, 3600);
    assert_eq!(state.expires_at_ms, NOW + 3_600_000);
    assert_eq!(state.keys, vec![b"live-k".to_vec()]);
    assert_eq!(
        backend.lease_keepalive(id, NOW + 1_000).await.unwrap(),
        Some(3600)
    );
    // A past-due grant is collected exactly once with its keys.
    let short = backend.lease_grant(0, 0, 1_000).await.expect("short grant");
    backend
        .lease_attach(short, b"short-k".to_vec())
        .await
        .unwrap();
    let taken = backend.lease_take_expired(1_001).await.unwrap();
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].0, short);
    assert!(backend.lease_take_expired(1_001).await.unwrap().is_empty());
    assert!(backend.lease_lookup(id).await.unwrap().is_some());
    backend.lease_detach(id, b"live-k").await.unwrap();
    assert!(backend.lease_revoke(id).await.unwrap().is_empty());
    assert!(backend.lease_lookup(id).await.unwrap().is_none());
}

/// 指摘1: reads from one session stay consistent while a *separate*
/// session (separate connection, rival node) commits between the
/// statements of a batch. Statement-level reads would intermittently
/// return a header older than a listed row or a count that disagrees
/// with an unlimited list; the read-only snapshot pins the whole batch.
/// A same-`OracleDb` clone would serialize on the process exclusion, so
/// this test deliberately uses two connections.
///
/// Probabilistic by nature (it needs a commit to land inside a read
/// window); the deterministic interleave is covered by the
/// `BarrierExec` unit tests. 100 rounds of back-to-back commit-while-list
/// plus one wide-list phase make a straddle overwhelmingly likely on
/// non-snapshot reads.
#[tokio::test]
async fn live_two_sessions_see_one_snapshot() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let reader = OracleBackend::new(Arc::new(connect_retry().await));
    reader.initialize().await.expect("ensure_schema");
    let writer = OracleBackend::new(Arc::new(connect_retry().await));
    writer.initialize().await.expect("ensure_schema");

    let ns = format!("live-2sess{}-{}", std::process::id(), run_nanos());
    for i in 0..4 {
        kv_create(
            &writer,
            Bytes::from(format!("{ns}/base{i}")),
            Bytes::from("v"),
            0,
        )
        .await
        .expect("create");
    }
    for i in 0..100 {
        let prefix = format!("{ns}/");
        let end = prefix_end(&prefix);
        let (read_res, _) = tokio::join!(
            reader.list(prefix.as_bytes(), Some(&end), ListOptions::default(),),
            kv_create(
                &writer,
                Bytes::from(format!("{ns}/w{i}")),
                Bytes::from("v"),
                0,
            ),
        );
        let (header, rows, count) = read_res.expect("list");
        let max_row = rows.iter().map(|kv| kv.mod_revision).max().unwrap_or(1);
        assert!(
            header >= max_row,
            "round {i}: header {header} older than a listed row {max_row}"
        );
        assert_eq!(count, rows.len() as i64, "round {i}: count must match");
    }
    // Wide list (longer read window) while a burst of commits lands.
    for i in 0..200 {
        kv_create(
            &writer,
            Bytes::from(format!("{ns}/big{i:03}")),
            Bytes::from("v"),
            0,
        )
        .await
        .expect("create");
    }
    let big_prefix = format!("{ns}/big");
    let big_end = prefix_end(&big_prefix);
    let (header, rows, count) = tokio::join!(
        reader.list(
            big_prefix.as_bytes(),
            Some(&big_end),
            ListOptions::default(),
        ),
        async {
            for i in 200..220 {
                kv_create(
                    &writer,
                    Bytes::from(format!("{ns}/big{i:03}")),
                    Bytes::from("v"),
                    0,
                )
                .await
                .expect("create");
            }
        },
    )
    .0
    .expect("wide list");
    let max_row = rows.iter().map(|kv| kv.mod_revision).max().unwrap_or(1);
    assert!(
        header >= max_row,
        "wide list: header {header} older than a listed row {max_row}"
    );
    assert_eq!(count, rows.len() as i64, "wide list: count must match");
}

/// 指摘1: a snapshot read issued immediately after neighbouring DDL must
/// succeed — ORA-01466 retries on a fresh snapshot with second-plus
/// backoff instead of failing the read. This is the scenario that
/// defeated the first snapshot attempt (immediate retries kept failing
/// for seconds); it passes trivially on pre-snapshot drivers, so it is
/// a recovery proof, not a fail-before test (that role belongs to the
/// deterministic `BarrierExec` unit tests plus the two-session test
/// above).
#[tokio::test]
async fn live_snapshot_survives_neighbouring_ddl() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");

    let ns = format!("live-ddl{}-{}", std::process::id(), run_nanos());
    kv_create(
        &backend,
        Bytes::from(format!("{ns}/k")),
        Bytes::from("v"),
        0,
    )
    .await
    .expect("create");
    // Neighbouring DDL from another session, committed in the same second
    // as the read below. (A column set with no pre-existing index: the
    // schema already indexes `(created)` alone.)
    let ddl = connect_retry().await;
    ddl.execute(
        None,
        "CREATE INDEX rine_tmp_ddl_probe ON rine(name, created)",
        vec![],
    )
    .await
    .expect("ddl");
    // A snapshot opened after the DDL commit must succeed (retrying past
    // ORA-01466 when the timestamps still collide). The bounded end keeps
    // the assertion exact no matter what other tests wrote: `[0]` alone
    // would scan unbounded above (etcd convention).
    let prefix = format!("{ns}/");
    let end = prefix_end(&prefix);
    let rows = backend
        .list(prefix.as_bytes(), Some(&end), ListOptions::default())
        .await
        .expect("snapshot read right after DDL must succeed");
    assert_eq!(rows.1.len(), 1);
    ddl.execute(None, "DROP INDEX rine_tmp_ddl_probe", vec![])
        .await
        .expect("drop ddl probe");
}

/// 指摘6: every pooled session pins byte-order NLS settings, so
/// `ORDER BY name` cannot depend on database NLS defaults.
#[tokio::test]
async fn live_sessions_pin_binary_nls() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    for param in ["NLS_SORT", "NLS_COMP"] {
        let row = db
            .query_row(
                None,
                "SELECT VALUE FROM NLS_SESSION_PARAMETERS WHERE PARAMETER = :1",
                vec![SqlValue::Str(param.into())],
            )
            .await
            .expect("nls probe")
            .expect("parameter present");
        assert_eq!(
            row.get_str(0).expect("value"),
            "BINARY",
            "{param} must be pinned"
        );
    }
}

/// 指摘5: a stats read that cannot reach the database surfaces as an
/// error instead of defaults masquerading as a small healthy store.
#[tokio::test]
async fn live_storage_stats_reports_db_failure() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");
    backend.storage_stats().await.expect("stats work");
    // Pull the watermark table: the next scrape must fail loudly, then
    // `initialize` converges the schema back.
    backend
        .lease_attach(1, b"stats-probe".to_vec())
        .await
        .expect("attach");
    let exec = OracleDb::connect(&connect_parts().0, &connect_parts().1, &connect_parts().2)
        .expect("raw connect");
    exec.execute(None, "DROP TABLE rine_meta", vec![])
        .await
        .expect("drop meta");
    assert!(
        backend.storage_stats().await.is_err(),
        "stats over a missing watermark table must error, not default"
    );
    backend.initialize().await.expect("schema converges back");
    backend.storage_stats().await.expect("stats work again");
}

/// 指摘6: lease attach refuses unrepresentable keys explicitly.
#[tokio::test]
async fn live_lease_attach_rejects_invalid_keys() {
    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let backend = OracleBackend::new(Arc::new(db));
    backend.initialize().await.expect("ensure_schema");
    let id = backend
        .lease_grant(3600, 0, 1_700_000_000_000)
        .await
        .expect("grant");
    let err = backend
        .lease_attach(id, vec![0xff, 0xfe])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "got {err:?}");
    assert!(
        backend
            .lease_lookup(id)
            .await
            .unwrap()
            .unwrap()
            .keys
            .is_empty()
    );
}

/// Commit-unit participation is explicit: a `List` issued while a unit holds
/// staged writes must not observe them, and an outsider write racing the
/// unit must not be absorbed into it (a later rollback must not erase it).
/// This is the cross-node proof the fake-based test cannot give: the probe
/// `List` runs on a *different pooled session* (never the unit's), so a
/// regression to flag-inferred routing shows the staged row here. Uses the
/// same deterministic structure as the SQLite twin (only a 2s promptness
/// bound on the failure path, which never fires post-fix here).
#[tokio::test]
async fn live_unit_isolation_holds_against_concurrent_outsiders() {
    use rine_store_executor::Dialect;
    use rine_store_oracle::OracleDialect;

    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = connect_retry().await;
    let b = Arc::new(OracleBackend::new(Arc::new(db.clone())));
    b.initialize().await.unwrap();

    // Seed K=v0 through the public API.
    kv_create(b.as_ref(), Bytes::from("live-unit-k"), Bytes::from("v0"), 0)
        .await
        .unwrap();
    let opts = || ListOptions {
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: false,
    };
    let names = |kvs: &[rine_etcd::backend::KeyValue]| {
        kvs.iter().map(|kv| kv.key.clone()).collect::<Vec<_>>()
    };
    let (before_rev, before_kvs, _) = b.list(b"live-unit-k", None, opts()).await.unwrap();
    assert!(names(&before_kvs).contains(&Bytes::from("live-unit-k")));

    // Head snapshot before opening the unit (outsider reads never join
    // the unit's session, so setup queries stay outside it).
    let head = db
        .query_all(None, &OracleDialect::commit_state_sql(0), vec![])
        .await
        .unwrap();
    let (head_rev, head_id) = (head[0].get_int(0).unwrap(), head[0].get_int(1).unwrap());
    let tok = db.begin_unit().await.unwrap();
    // Stage a new row at the next revision through the unit only.
    let staged = vec![(
        OracleDialect::insert_event_sql(),
        vec![
            SqlValue::Int(head_id + 1),
            SqlValue::Str("live-unit-staged".into()),
            SqlValue::Int(head_rev + 1),
            SqlValue::Int(0),
            SqlValue::Int(head_rev + 1),
            SqlValue::Int(0),
            SqlValue::Int(0),
            SqlValue::Int(1),
            SqlValue::Bytes(b"v1".to_vec()),
        ],
    )];
    db.execute_batch(Some(tok), staged).await.unwrap();

    // Outsider List on a different pooled session while the unit is open:
    // staged rows stay invisible even though the unit never blocks readers.
    let mut probe = tokio::spawn({
        let b = Arc::clone(&b);
        async move { b.list(b"live-unit-", Some(b"live-unit."), opts()).await }
    });
    // Outsider write while the unit is open: its own session/transaction,
    // never absorbed into the unit.
    let outsider = tokio::spawn({
        let db = db.clone();
        async move {
            let head = db
                .query_all(None, &OracleDialect::commit_state_sql(0), vec![])
                .await
                .unwrap();
            let (head_rev, head_id) = (head[0].get_int(0).unwrap(), head[0].get_int(1).unwrap());
            db.execute_batch(
                None,
                vec![(
                    OracleDialect::insert_event_sql(),
                    vec![
                        SqlValue::Int(head_id + 2),
                        SqlValue::Str("live-unit-outsider".into()),
                        SqlValue::Int(head_rev + 1),
                        SqlValue::Int(0),
                        SqlValue::Int(head_rev + 1),
                        SqlValue::Int(0),
                        SqlValue::Int(0),
                        SqlValue::Int(1),
                        SqlValue::Bytes(b"w".to_vec()),
                    ],
                )],
            )
            .await
        }
    });
    // Collect the probe while the unit is still open. The bound below is
    // a promptness bound on the *failure* path, not a sleep: a broken
    // (flag-inferred) routing completes the probe in milliseconds with the
    // staged row visible, so 2s is orders of magnitude of margin. Post-fix
    // the probe runs on its own pooled session and completes here; the
    // unit closes exactly once below.
    let completed_during_unit = tokio::select! {
        r = &mut probe => Some(r.unwrap().unwrap()),
        _ = tokio::time::sleep(Duration::from_secs(2)) => None,
    };
    // Roll back the unit: staged rows must vanish, the outsider write stays.
    db.end_unit(tok, false).await.unwrap();

    let (_, during_kvs, _) = match completed_during_unit {
        Some(d) => d,
        None => probe.await.unwrap().unwrap(),
    };
    assert!(
        !names(&during_kvs).contains(&Bytes::from("live-unit-staged")),
        "outsider List observed uncommitted staged rows"
    );
    outsider.await.unwrap().unwrap();
    let (after_rev, after_kvs, _) = b
        .list(b"live-unit-", Some(b"live-unit."), opts())
        .await
        .unwrap();
    let got: std::collections::HashMap<Bytes, Bytes> = after_kvs
        .iter()
        .map(|kv| (kv.key.clone(), kv.value.clone()))
        .collect();
    assert_eq!(
        got.get(&Bytes::from("live-unit-k")),
        Some(&Bytes::from("v0"))
    );
    assert!(
        !got.contains_key(&Bytes::from("live-unit-staged")),
        "rolled-back staged row survived"
    );
    assert_eq!(
        got.get(&Bytes::from("live-unit-outsider")),
        Some(&Bytes::from("w"))
    );
    assert_eq!(after_rev, before_rev + 1);
}

/// A failed unit `COMMIT` on live XE rolls back and leaves a reusable
/// pooled session: a deferred foreign key (checked at COMMIT, not at
/// INSERT) forces the commit itself to fail with staged rows pending. The
/// failure is loud, the staged rows vanish, and the next unit opens and
/// commits on the recycled session.
#[tokio::test]
async fn live_end_unit_commit_failure_rolls_back_and_reuses() {
    use rine_store_executor::Dialect as _;
    use rine_store_oracle::OracleDialect;

    if !live_enabled() {
        eprintln!("skipping live OracleBackend test (RINE_LIVE_ORACLE != 1)");
        return;
    }
    let _serial = SERIAL.lock().await;
    let db = Arc::new(connect_retry().await);
    let backend = OracleBackend::new(db.clone());
    backend.initialize().await.expect("ensure_schema");
    let uniq = run_nanos() % 1_000_000;
    let parent = format!("t1p{uniq}");
    let child = format!("t1c{uniq}");
    let _ = db
        .execute(None, &format!("DROP TABLE {child}"), vec![])
        .await;
    let _ = db
        .execute(None, &format!("DROP TABLE {parent}"), vec![])
        .await;
    db.execute(
        None,
        &format!("CREATE TABLE {parent} (id NUMBER PRIMARY KEY)"),
        vec![],
    )
    .await
    .unwrap();
    db.execute(
        None,
        &format!(
            "CREATE TABLE {child} (id NUMBER PRIMARY KEY, \
             pid NUMBER REFERENCES {parent}(id) DEFERRABLE INITIALLY DEFERRED)"
        ),
        vec![],
    )
    .await
    .unwrap();

    // Explicit staged id, like the commit path (snapshot max + 1).
    let head = db
        .query_row(None, "SELECT COALESCE(MAX(id), 0) FROM rine", vec![])
        .await
        .unwrap()
        .map(|r| r.get_int(0).unwrap())
        .unwrap_or(0);
    let tok = db.begin_unit().await.unwrap();
    db.execute_batch(
        Some(tok),
        vec![(
            OracleDialect::insert_event_sql(),
            vec![
                SqlValue::Int(head + 1),
                SqlValue::Str("live-unit-staged-fk".into()),
                SqlValue::Int(1),
                SqlValue::Int(0),
                SqlValue::Int(1),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::Int(1),
                SqlValue::Bytes(b"v".to_vec()),
            ],
        )],
    )
    .await
    .unwrap();
    db.execute_batch(
        Some(tok),
        vec![(
            format!("INSERT INTO {child} (id, pid) VALUES (:1, :2)"),
            vec![SqlValue::Int(1), SqlValue::Int(999)],
        )],
    )
    .await
    .unwrap();
    // COMMIT itself fails (deferred FK): loud, never a silent success.
    let err = db.end_unit(tok, true).await.unwrap_err();
    assert!(
        matches!(err, Error::Backend(_)),
        "expected loud backend failure, got {err:?}"
    );
    assert!(
        err.to_string().contains("2291"),
        "expected the ORA-02291 FK violation to surface, got {err:?}"
    );

    // The session is recycled: a fresh unit opens and commits, and neither
    // staged row survived the rollback.
    let tok2 = db.begin_unit().await.unwrap();
    db.end_unit(tok2, true).await.unwrap();
    let staged = db
        .query_row(
            None,
            "SELECT COUNT(*) FROM rine WHERE name = :1",
            vec![SqlValue::Str("live-unit-staged-fk".into())],
        )
        .await
        .unwrap()
        .map(|r| r.get_int(0).unwrap())
        .unwrap_or(0);
    assert_eq!(staged, 0, "staged rine row survived the failed commit");
    let kids = db
        .query_row(None, &format!("SELECT COUNT(*) FROM {child}"), vec![])
        .await
        .unwrap()
        .map(|r| r.get_int(0).unwrap())
        .unwrap_or(0);
    assert_eq!(kids, 0, "staged child row survived the failed commit");

    let _ = db
        .execute(None, &format!("DROP TABLE {child}"), vec![])
        .await;
    let _ = db
        .execute(None, &format!("DROP TABLE {parent}"), vec![])
        .await;
}
