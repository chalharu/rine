//! `SqliteBackend` integration tests on a real (in-memory) database:
//! backend-specific behavior plus the shared conformance suite.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rine_etcd::backend::{Backend, ListOptions};
use rine_store_conformance::{
    commit_duplicate_events_conflict_atomically, commit_guards_per_key, crud,
    history_compact_events, kv_create, kv_delete, kv_get, kv_update, point_count_only_reports_row,
    solo_delete_parity, unary_one_parity, unary_one_watcher_parity, watch_stream,
};
use rine_store_executor::SqlExecutor;
use rine_store_sqlite::{SqliteBackend, SqliteDb};

async fn backend() -> SqliteBackend {
    let db = SqliteDb::open_in_memory().unwrap();
    let b = SqliteBackend::new(Arc::new(db));
    b.initialize().await.unwrap();
    b
}

#[tokio::test]
async fn conformance_crud() {
    crud(&backend().await, "t").await;
}

#[tokio::test]
async fn conformance_history_compact_events() {
    let b = backend().await;
    history_compact_events(&b, "t").await;
    assert!(b.db_size().await >= 0);
}

#[tokio::test]
async fn conformance_watch_stream() {
    watch_stream(&backend().await, "t").await;
}

#[tokio::test]
async fn conformance_commit_guards_per_key() {
    commit_guards_per_key(&backend().await, "t").await;
}

#[tokio::test]
async fn conformance_commit_duplicate_events_conflict_atomically() {
    commit_duplicate_events_conflict_atomically(&backend().await, "t").await;
}

#[tokio::test]
async fn conformance_point_count_only_reports_row() {
    point_count_only_reports_row(&backend().await, "t").await;
}

#[tokio::test]
async fn conformance_solo_delete_parity() {
    solo_delete_parity(&backend().await, "t").await;
}

#[tokio::test]
async fn conformance_unary_one_parity() {
    unary_one_parity(&backend().await, "t").await;
}

#[tokio::test]
async fn conformance_unary_one_watcher_parity() {
    unary_one_watcher_parity(&backend().await, "t").await;
}

/// `put_one`/`delete_one` advance the stats counters exactly like commits:
/// history on every write, live only for created or removed keys.
#[tokio::test]
async fn sqlite_unary_one_advances_stats() {
    use rine_etcd::backend::PutOneRequest;
    let db = SqliteDb::open_in_memory().unwrap();
    let backend = SqliteBackend::new(std::sync::Arc::new(db));
    backend.initialize().await.unwrap();
    let put = |key: &[u8], value: &[u8]| PutOneRequest {
        key: Bytes::from(key.to_vec()),
        value: Bytes::from(value.to_vec()),
        lease: 0,
        ignore_value: false,
        ignore_lease: false,
        want_prev_kv: false,
    };
    let stats = || async {
        let s = backend.storage_stats().await.unwrap();
        (s.history_rows, s.live_keys)
    };
    backend.put_one(put(b"sk", b"v")).await.unwrap();
    assert_eq!(stats().await, (1, 1));
    backend.put_one(put(b"sk", b"v2")).await.unwrap();
    assert_eq!(stats().await, (2, 1));
    assert!(
        backend
            .delete_one(Bytes::from("sk"), false)
            .await
            .unwrap()
            .deleted
    );
    assert_eq!(stats().await, (3, 0));
    // An absent-key no-op stores nothing: counters stand still.
    assert!(
        !backend
            .delete_one(Bytes::from("nope"), false)
            .await
            .unwrap()
            .deleted
    );
    assert_eq!(stats().await, (3, 0));
}

#[tokio::test]
async fn sqlite_db_size_tracks_file_growth() {
    // Page accounting must hold at least the bytes just stored.
    let b = backend().await;
    kv_create(&b, Bytes::from("big"), Bytes::from(vec![7u8; 1 << 20]), 0)
        .await
        .unwrap();
    assert!(b.db_size().await >= (1 << 20));
}

#[tokio::test]
async fn sqlite_ensure_schema_is_idempotent() {
    let db = SqliteDb::open_in_memory().unwrap();
    let b = SqliteBackend::new(Arc::new(db));
    b.initialize().await.unwrap();
    b.initialize().await.unwrap();
    kv_create(&b, Bytes::from("a"), Bytes::from("1"), 0)
        .await
        .unwrap();
    let (_, kv) = kv_get(&b, b"a", 0).await.unwrap();
    assert_eq!(kv.unwrap().value, Bytes::from("1"));
}

#[tokio::test]
async fn sqlite_live_range_counts_only_visible_rows_before_limiting() {
    let b = backend().await;
    for key in ["a", "b", "c"] {
        kv_create(
            &b,
            Bytes::from_static(key.as_bytes()),
            Bytes::from_static(b"value"),
            0,
        )
        .await
        .unwrap();
    }
    let (old_revision, _) = kv_delete(&b, b"b").await.unwrap();
    let current = kv_update(
        &b,
        Bytes::from_static(b"a"),
        Bytes::from_static(b"new"),
        0,
        0,
    )
    .await
    .unwrap();
    b.compact(old_revision).await.unwrap();

    for revision in [0, old_revision] {
        let opts = ListOptions {
            revision,
            limit: 1,
            keys_only: true,
            ..Default::default()
        };
        let (header, rows, count) = b.list(b"a", Some(&[0]), opts.clone()).await.unwrap();
        assert_eq!((header, rows.len(), count), (current, 1, 2));
        assert_eq!(rows[0].key, b"a".as_slice());
        assert!(rows[0].value.is_empty());

        let (header, rows, count) = b
            .list(
                b"a",
                Some(&[0]),
                ListOptions {
                    count_only: true,
                    ..opts
                },
            )
            .await
            .unwrap();
        assert_eq!((header, rows.len(), count), (current, 0, 2));
    }
    let (_, rows, count) = b
        .list(b"b", Some(b"c"), ListOptions::default())
        .await
        .unwrap();
    assert!(rows.is_empty());
    assert_eq!(count, 0);
}

/// The solo fast paths commit, validate, and conflict exactly like the
/// guarded path, in one `BEGIN IMMEDIATE` unit each.
#[tokio::test]
async fn sqlite_solo_put_and_delete_fast_paths() {
    use rine_etcd::{
        backend::{Event, KeyValue},
        error::Error,
    };

    let db = SqliteDb::open_in_memory().unwrap();
    let b = SqliteBackend::new(Arc::new(db.clone()));
    b.initialize().await.unwrap();
    let key = Bytes::from("solo");
    let put = |revision: i64, create: i64, prev: Option<KeyValue>| Event {
        revision,
        key: key.clone(),
        deleted: false,
        kv: Some(KeyValue {
            key: key.clone(),
            value: Bytes::from("v"),
            create_revision: create,
            mod_revision: revision,
            version: 1,
            lease: 0,
        }),
        prev_kv: prev,
    };

    // Fresh put takes the fast path.
    let r1 = SqlExecutor::try_commit_put(&db, &put(2, 2, None))
        .await
        .unwrap()
        .unwrap();
    assert!(r1 >= 2);
    // A put over the now-live key with no predecessor is stale: conflict,
    // like the guarded unique-index backstop.
    let err = SqlExecutor::try_commit_put(&db, &put(r1 + 1, r1 + 1, None))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // Overwrite with the fetched predecessor commits.
    let (_, rows, _) = b.list(&key, None, ListOptions::default()).await.unwrap();
    let prev = rows.into_iter().next().unwrap();
    let mut over = put(
        prev.mod_revision + 1,
        prev.create_revision,
        Some(prev.clone()),
    );
    if let Some(kv) = over.kv.as_mut() {
        kv.version = prev.version + 1;
    }
    let r2 = SqlExecutor::try_commit_put(&db, &over)
        .await
        .unwrap()
        .unwrap();
    assert!(r2 > r1);

    // Delete with the fetched predecessor takes the fast path.
    let (_, rows, _) = b.list(&key, None, ListOptions::default()).await.unwrap();
    let prev = rows.into_iter().next().unwrap();
    let del = Event {
        revision: prev.mod_revision + 1,
        key: key.clone(),
        deleted: true,
        kv: None,
        prev_kv: Some(prev.clone()),
    };
    let r3 = SqlExecutor::try_commit_delete(&db, &del)
        .await
        .unwrap()
        .unwrap();
    assert!(r3 > r2);
    assert!(
        b.list(&key, None, ListOptions::default())
            .await
            .unwrap()
            .1
            .is_empty()
    );
    // The same predecessor is now stale: conflict, not a second tombstone.
    let err = SqlExecutor::try_commit_delete(&db, &del).await.unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // Absent key with no predecessor: tombstone, like the guarded path
    // (callers needing a no-op check existence first).
    let gone = Event {
        revision: r3 + 1,
        key: Bytes::from("gone"),
        deleted: true,
        kv: None,
        prev_kv: None,
    };
    let r4 = SqlExecutor::try_commit_delete(&db, &gone)
        .await
        .unwrap()
        .unwrap();
    assert!(r4 > r3);

    // Shape guards: puts never take the delete path and vice versa.
    assert!(
        SqlExecutor::try_commit_delete(&db, &put(r4 + 1, r4 + 1, None))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        SqlExecutor::try_commit_put(&db, &del)
            .await
            .unwrap()
            .is_none()
    );
}

/// With a commit unit open, the solo fast paths stand down (`None`): the
/// group path stages in the unit instead of committing beside it.
#[tokio::test]
async fn sqlite_solo_fast_paths_stand_down_while_unit_open() {
    use rine_etcd::backend::{Event, KeyValue};
    let db = SqliteDb::open_in_memory().unwrap();
    let backend = SqliteBackend::new(std::sync::Arc::new(db.clone()));
    backend.initialize().await.unwrap();
    let key = Bytes::from("unit-stand-down");
    let put = Event {
        revision: 1,
        key: key.clone(),
        deleted: false,
        kv: Some(KeyValue {
            key: key.clone(),
            value: Bytes::from("v"),
            create_revision: 1,
            mod_revision: 1,
            version: 1,
            lease: 0,
        }),
        prev_kv: None,
    };
    let del = Event {
        revision: 2,
        key: key.clone(),
        deleted: true,
        kv: None,
        prev_kv: None,
    };
    let tok = db.begin_unit().await.unwrap();
    assert!(
        SqlExecutor::try_commit_put(&db, &put)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        SqlExecutor::try_commit_delete(&db, &del)
            .await
            .unwrap()
            .is_none()
    );
    db.end_unit(tok, false).await.unwrap();
    // The unit above committed nothing: the key is still absent.
    assert!(
        backend
            .list(&key, None, ListOptions::default())
            .await
            .unwrap()
            .1
            .is_empty()
    );
    // And the guarded path still drives a real commit afterwards.
    kv_create(&backend, key.clone(), Bytes::from("v2"), 0)
        .await
        .unwrap();
    assert_eq!(
        backend
            .list(&key, None, ListOptions::default())
            .await
            .unwrap()
            .1
            .into_iter()
            .next()
            .unwrap()
            .value,
        Bytes::from("v2")
    );
}

/// On a file DB, an out-of-unit read never waits out an open unit: it
/// rides the read-only connection (WAL snapshot of committed state).
/// Fails before the read-connection split (the read blocks on the `tx`
/// scope until `end_unit`); passes after.
#[tokio::test]
async fn sqlite_outsider_reads_do_not_wait_for_open_unit() {
    let path = std::env::temp_dir().join(format!(
        "rine-read-split-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_file(&path);
    let db = SqliteDb::open(&path).unwrap();
    let backend = SqliteBackend::new(Arc::new(db.clone()));
    backend.initialize().await.unwrap();
    kv_create(&backend, Bytes::from("k"), Bytes::from("v1"), 0)
        .await
        .unwrap();
    // Hold the write scope with an open unit (BEGIN IMMEDIATE on the
    // write connection, released only by `end_unit` below).
    let tok = db.begin_unit().await.unwrap();
    // The outsider read must complete while the unit is still open, and
    // see the pre-unit committed state.
    let (_, got) = tokio::time::timeout(Duration::from_secs(10), kv_get(&backend, b"k", 0))
        .await
        .expect("outsider read blocked by the open unit")
        .unwrap();
    assert_eq!(got.unwrap().value, Bytes::from("v1"));
    db.end_unit(tok, true).await.unwrap();
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

/// On a file DB, a unit carrying staged rows still serves outsiders the
/// pre-commit snapshot without waiting, while participants observe the
/// staged rows and a rollback erases them — all in one test. Fails before
/// the read-connection split (the outsider read blocks on the `tx` scope
/// until `end_unit`, tripping the timeout); passes after.
#[tokio::test]
async fn sqlite_file_staged_unit_snapshot_pins() {
    use rine_store_executor::{Dialect, SqlValue};
    use rine_store_sqlite::SqliteDialect;

    let path = std::env::temp_dir().join(format!(
        "rine-staged-snapshot-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_file(&path);
    let db = SqliteDb::open(&path).unwrap();
    let backend = SqliteBackend::new(Arc::new(db.clone()));
    backend.initialize().await.unwrap();
    kv_create(&backend, Bytes::from("k"), Bytes::from("v0"), 0)
        .await
        .unwrap();
    // Setup reads run outside the unit (before the split they would block
    // on the scope once the unit below opens).
    let head = db
        .query_all(None, &SqliteDialect::commit_state_sql(0), vec![])
        .await
        .unwrap();
    let (head_rev, head_id) = (head[0].get_int(0).unwrap(), head[0].get_int(1).unwrap());
    let cur = db
        .query_all(
            None,
            "SELECT id, created, version FROM rine WHERE name = ? ORDER BY id DESC LIMIT 1",
            vec![SqlValue::Str("k".into())],
        )
        .await
        .unwrap();
    let (prev_id, create_rev, version) = (
        cur[0].get_int(0).unwrap(),
        cur[0].get_int(1).unwrap(),
        cur[0].get_int(2).unwrap(),
    );
    let tok = db.begin_unit().await.unwrap();
    // Stage k=v1 through the unit only (an overwrite of the same key).
    db.execute_batch(
        Some(tok),
        vec![(
            SqliteDialect::insert_event_sql(),
            vec![
                SqlValue::Int(head_id + 1),
                SqlValue::Str("k".into()),
                SqlValue::Int(head_rev + 1),
                SqlValue::Int(0),
                SqlValue::Int(create_rev),
                SqlValue::Int(prev_id),
                SqlValue::Int(0),
                SqlValue::Int(version + 1),
                SqlValue::Bytes(b"v1".to_vec()),
            ],
        )],
    )
    .await
    .unwrap();
    // Outsider: completes while the unit is still open, on the pre-commit
    // value — proving the snapshot, not just non-blocking.
    let (_, got) = tokio::time::timeout(Duration::from_secs(10), kv_get(&backend, b"k", 0))
        .await
        .expect("outsider read blocked by the staged unit")
        .unwrap();
    assert_eq!(got.unwrap().value, Bytes::from("v0"));
    // Participant: observes the staged row through the unit.
    let staged = db
        .query_all(
            Some(tok),
            "SELECT value FROM rine WHERE name = ? ORDER BY id DESC LIMIT 1",
            vec![SqlValue::Str("k".into())],
        )
        .await
        .unwrap();
    assert_eq!(staged[0].get_bytes(0).unwrap(), b"v1");
    // Rollback erases the staged row; outsiders still see v0.
    db.end_unit(tok, false).await.unwrap();
    let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
    assert_eq!(got.unwrap().value, Bytes::from("v0"));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

/// In-memory DBs have no second connection (it would be a second,
/// empty database), so out-of-unit reads still wait out the `tx` scope.
/// This pins the documented exception to the read-connection split.
#[tokio::test]
async fn sqlite_in_memory_outsider_reads_wait_out_the_scope() {
    let db = SqliteDb::open_in_memory().unwrap();
    let backend = SqliteBackend::new(Arc::new(db.clone()));
    backend.initialize().await.unwrap();
    kv_create(&backend, Bytes::from("k"), Bytes::from("v1"), 0)
        .await
        .unwrap();
    let tok = db.begin_unit().await.unwrap();
    let mut read = Box::pin(kv_get(&backend, b"k", 0));
    // Still blocked after a grace period: the scope is held by the unit.
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut read)
            .await
            .is_err(),
        "in-memory outsider read must wait out the open unit"
    );
    db.end_unit(tok, true).await.unwrap();
    let (_, got) = tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .expect("read never completed after the unit closed")
        .unwrap();
    assert_eq!(got.unwrap().value, Bytes::from("v1"));
}

/// `open(":memory:")` and `open("")` stay single-connection: an ephemeral
/// database has no file for a second connection to share, so a read-only
/// handle would open a *different*, empty database. Fails before the
/// ephemeral fallback (reads hit TableMissing on the empty read
/// connection); passes after.
#[tokio::test]
async fn sqlite_open_ephemeral_stays_single_connection() {
    for path in [":memory:", ""] {
        let db = SqliteDb::open(path).unwrap();
        let backend = SqliteBackend::new(Arc::new(db));
        backend.initialize().await.unwrap();
        kv_create(&backend, Bytes::from("k"), Bytes::from("v1"), 0)
            .await
            .unwrap();
        let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
        assert_eq!(got.unwrap().value, Bytes::from("v1"));
    }
}

/// Memory `file:` URIs (`file::memory:?cache=shared`,
/// `file:name?mode=memory`) have no shared file either: the read handle
/// must not exist, so these take the single connection with the normal
/// `tune`. Fails before the URI classification (the read handle opens the
/// URI as a literal filename and `open()` itself fails); passes after.
#[tokio::test]
async fn sqlite_open_memory_uri_stays_single_connection() {
    for path in ["file::memory:?cache=shared", "file:memdb1?mode=memory"] {
        let db = SqliteDb::open(path).unwrap();
        let backend = SqliteBackend::new(Arc::new(db));
        backend.initialize().await.unwrap();
        kv_create(&backend, Bytes::from("k"), Bytes::from("v1"), 0)
            .await
            .unwrap();
        let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
        assert_eq!(got.unwrap().value, Bytes::from("v1"), "memory URI {path:?}");
    }
}

/// Percent-encoded memory URIs read their own database even when a
/// same-name real file exists: SQLite decodes the URI before the write
/// handle opens it, so classification must decode too. The decoy file
/// holds `WRONG`; the memory database gets `RIGHT`, and the test asserts
/// `RIGHT`. Fails before the decoding fix: the rewritten read URI (mode
/// rewritten to `ro`) resolves to the decoy file and reads its `WRONG`
/// row silently (confirmed by probing the read URI directly); end to end
/// the failure surfaces at `initialize` on this toolchain because the
/// write side is an empty memory database. Passes after (single
/// connection, no read handle).
#[tokio::test]
async fn sqlite_encoded_memory_uri_reads_own_db() {
    let decoy = std::env::temp_dir().join(format!(
        "rine-uri-decoy-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    // Plant a real WAL database at the decoy path holding a wrong row.
    {
        let db = SqliteDb::open(&decoy).unwrap();
        let backend = SqliteBackend::new(Arc::new(db));
        backend.initialize().await.unwrap();
        kv_create(&backend, Bytes::from("k"), Bytes::from("WRONG"), 0)
            .await
            .unwrap();
    }
    for uri in [
        format!("file:{}?mode=%6demory", decoy.display()),
        format!("file:{}?mo%64e=memory", decoy.display()),
    ] {
        let db = SqliteDb::open(&uri).unwrap();
        let backend = SqliteBackend::new(Arc::new(db));
        backend.initialize().await.unwrap();
        kv_create(&backend, Bytes::from("k"), Bytes::from("RIGHT"), 0)
            .await
            .unwrap();
        let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
        assert_eq!(
            got.unwrap().value,
            Bytes::from("RIGHT"),
            "encoded memory URI {uri:?} must not read the decoy file"
        );
    }
    let _ = std::fs::remove_file(&decoy);
    let _ = std::fs::remove_file(decoy.with_extension("db-wal"));
    let _ = std::fs::remove_file(decoy.with_extension("db-shm"));
}

/// Fragment and NUL cuts are not reproduced by the classifier: SQLite
/// drops `#junk` and truncates at a `%00`-decoded NUL, so these URIs are
/// memory databases while a naive split hands the read handle a `mode=ro`
/// URI naming the same-name real file. The decoy file holds `WRONG`;
/// each URI's own database gets `RIGHT`, and the test asserts `RIGHT`.
/// Fails before the fallback fix: the rewritten read URI resolves to the
/// decoy file and reads its `WRONG` row silently (confirmed by probing
/// the read URI directly); end to end the failure surfaces at
/// `initialize` on this toolchain because the write side is an empty
/// memory database. Passes after (single connection, no read handle).
#[tokio::test]
async fn sqlite_fragment_nul_memory_uri_reads_own_db() {
    let decoy = std::env::temp_dir().join(format!(
        "rine-uri-frag-decoy-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    // Plant a real WAL database at the decoy path holding a wrong row.
    {
        let db = SqliteDb::open(&decoy).unwrap();
        let backend = SqliteBackend::new(Arc::new(db));
        backend.initialize().await.unwrap();
        kv_create(&backend, Bytes::from("k"), Bytes::from("WRONG"), 0)
            .await
            .unwrap();
    }
    for uri in [
        format!("file:{}?mode=memory#junk", decoy.display()),
        format!("file:{}?mode=memory%00junk", decoy.display()),
        format!("file:{}?mode%00=memory", decoy.display()),
    ] {
        let db = SqliteDb::open(&uri).unwrap();
        let backend = SqliteBackend::new(Arc::new(db));
        backend.initialize().await.unwrap();
        kv_create(&backend, Bytes::from("k"), Bytes::from("RIGHT"), 0)
            .await
            .unwrap();
        let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
        assert_eq!(
            got.unwrap().value,
            Bytes::from("RIGHT"),
            "fragment/NUL memory URI {uri:?} must not read the decoy file"
        );
    }
    let _ = std::fs::remove_file(&decoy);
    let _ = std::fs::remove_file(decoy.with_extension("db-wal"));
    let _ = std::fs::remove_file(decoy.with_extension("db-shm"));
}

/// A fragment after a memory path is dropped by SQLite too:
/// `file::memory:#x` opens the single connection. Fails before the
/// fallback fix (the split's read handle opens a different, empty
/// database and reads fail); passes after.
#[tokio::test]
async fn sqlite_memory_path_with_fragment_stays_single_connection() {
    let db = SqliteDb::open("file::memory:#x").unwrap();
    let backend = SqliteBackend::new(Arc::new(db));
    backend.initialize().await.unwrap();
    kv_create(&backend, Bytes::from("k"), Bytes::from("v1"), 0)
        .await
        .unwrap();
    let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
    assert_eq!(got.unwrap().value, Bytes::from("v1"));
}

/// Empty-path `file:` URIs are private temporary databases in SQLite
/// (`file:`, `file:?mode=rwc`, `file:?cache=shared`, `file://`,
/// `file://localhost`, `file:#junk` — the fragment is dropped before
/// the path comparison): each opens, writes, and reads its own database.
/// Fails before the Temp routing (the split's WAL switch fails the open
/// loudly); passes after. `file:%00junk` is SQLite-temp as well and
/// lands in Temp via the empty-path rule (checked before the raw-`%00`
/// single-connection rule, whose WAL tune would fail on a temp
/// database) — same open/write/read proof.
#[tokio::test]
async fn sqlite_empty_path_file_uris_open_temp_db() {
    for uri in [
        "file:?mode=rwc",
        "file:?cache=shared",
        "file://",
        "file://localhost",
        "file:%00junk",
        "file:#junk",
    ] {
        let db = SqliteDb::open(uri).unwrap();
        let backend = SqliteBackend::new(Arc::new(db));
        backend.initialize().await.unwrap();
        kv_create(&backend, Bytes::from("k"), Bytes::from("v1"), 0)
            .await
            .unwrap();
        let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
        assert_eq!(
            got.unwrap().value,
            Bytes::from("v1"),
            "empty-path URI {uri:?}"
        );
    }
}

/// An encoded `:memory:` path is memory too: `file:%3Amemory%3A` opens
/// the single connection. Fails before the decoding fix (the read handle
/// opens a different, empty database and reads fail); passes after.
#[tokio::test]
async fn sqlite_encoded_memory_path_stays_single_connection() {
    let db = SqliteDb::open("file:%3Amemory%3A").unwrap();
    let backend = SqliteBackend::new(Arc::new(db));
    backend.initialize().await.unwrap();
    kv_create(&backend, Bytes::from("k"), Bytes::from("v1"), 0)
        .await
        .unwrap();
    let (_, got) = kv_get(&backend, b"k", 0).await.unwrap();
    assert_eq!(got.unwrap().value, Bytes::from("v1"));
}

/// A real-file `file:` URI keeps the read split: the read handle carries
/// the URI flag, so it opens the same database the write handle sees.
/// The unit-held outsider read proves the split end to end — a
/// misclassification as single-connection would block on the `tx` scope
/// and trip the timeout. Fails before the URI flag (`open()` itself fails
/// at the read handle: `access mode not allowed: rwc`); passes after.
#[tokio::test]
async fn sqlite_file_uri_keeps_read_split() {
    let file = std::env::temp_dir().join(format!(
        "rine-file-uri-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let uri = format!("file:{}?mode=rwc", file.display());
    let db = SqliteDb::open(&uri).unwrap();
    // The write handle interpreted the URI: the file exists at the URI path.
    assert!(file.exists(), "write handle must create {uri:?}");
    let backend = SqliteBackend::new(Arc::new(db.clone()));
    backend.initialize().await.unwrap();
    kv_create(&backend, Bytes::from("k"), Bytes::from("v0"), 0)
        .await
        .unwrap();
    let tok = db.begin_unit().await.unwrap();
    let (_, got) = tokio::time::timeout(Duration::from_secs(10), kv_get(&backend, b"k", 0))
        .await
        .expect("outsider read blocked by the open unit on a file URI")
        .unwrap();
    assert_eq!(got.unwrap().value, Bytes::from("v0"));
    db.end_unit(tok, true).await.unwrap();
    let _ = std::fs::remove_file(&file);
    let _ = std::fs::remove_file(file.with_extension("db-wal"));
    let _ = std::fs::remove_file(file.with_extension("db-shm"));
}

/// Direct executor calls validate keys too: overlong and non-UTF-8 keys
/// are refused before any database write, exactly like the commit entry.
#[tokio::test]
async fn sqlite_solo_fast_paths_validate_keys() {
    use rine_etcd::{
        backend::{Event, KeyValue},
        error::Error,
    };
    let db = SqliteDb::open_in_memory().unwrap();
    let event = |key: Bytes| Event {
        revision: 1,
        key: key.clone(),
        deleted: false,
        kv: Some(KeyValue {
            key,
            value: Bytes::from("v"),
            create_revision: 1,
            mod_revision: 1,
            version: 1,
            lease: 0,
        }),
        prev_kv: None,
    };
    let err = SqlExecutor::try_commit_put(&db, &event(Bytes::from(vec![b'k'; 631])))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
    let del = Event {
        revision: 1,
        key: Bytes::from(vec![0xff, 0xfe]),
        deleted: true,
        kv: None,
        prev_kv: None,
    };
    let err = SqlExecutor::try_commit_delete(&db, &del).await.unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
    // Validation runs before the unit check: an unrepresentable key is an
    // error even while a unit is open, never a silent stand-down.
    let tok = db.begin_unit().await.unwrap();
    let err = SqlExecutor::try_commit_put(&db, &event(Bytes::from(vec![b'k'; 631])))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
    db.end_unit(tok, false).await.unwrap();
}

#[tokio::test]
async fn sqlite_driver_errors_are_typed() {
    use rine_etcd::error::Error;

    let db = SqliteDb::open_in_memory().unwrap();
    // Missing table surfaces as TableMissing, not a plain Backend string.
    let err = db
        .query_row(None, "SELECT 1 FROM no_such_table_xyz", vec![])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::TableMissing(_)), "got {err:?}");
    // A concurrent creator's DDL surfaces as AlreadyExists.
    db.execute(None, "CREATE TABLE dup (id INTEGER PRIMARY KEY)", vec![])
        .await
        .unwrap();
    let err = db
        .execute(None, "CREATE TABLE dup (id INTEGER PRIMARY KEY)", vec![])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::AlreadyExists(_)), "got {err:?}");
}

#[tokio::test]
async fn sqlite_ensure_schema_adds_missing_unique_index() {
    use rine_store_executor::Dialect as _;
    use rine_store_sqlite::SqliteDialect;

    // A DBA-prepared table without the backstop index: startup must add the
    // index itself instead of failing or running degraded.
    let db = SqliteDb::open_in_memory().unwrap();
    db.execute(None, SqliteDialect::create_table_sql(), vec![])
        .await
        .unwrap();
    let before = db
        .query_row(
            None,
            "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'rine_name_prev_revision_uindex'",
            vec![],
        )
        .await
        .unwrap();
    assert!(before.is_none());
    let b = SqliteBackend::new(Arc::new(db.clone()));
    b.initialize().await.unwrap();
    let after = db
        .query_row(
            None,
            "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'rine_name_prev_revision_uindex'",
            vec![],
        )
        .await
        .unwrap();
    assert!(after.is_some());
    // The backend is fully functional on the adopted table.
    kv_create(&b, Bytes::from("a"), Bytes::from("1"), 0)
        .await
        .unwrap();
    assert!(
        kv_create(&b, Bytes::from("a"), Bytes::from("x"), 0)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn sqlite_ensure_schema_adds_created_index_without_data_loss() {
    // Pre-existing DB without `rine_created_index` (e.g. created before the
    // index existed): startup must add it and keep the data intact.
    let db = SqliteDb::open_in_memory().unwrap();
    db.execute(
        None,
        "CREATE TABLE rine (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(630), created INTEGER DEFAULT 0, deleted INTEGER DEFAULT 0, create_revision INTEGER DEFAULT 0, prev_revision INTEGER DEFAULT 0, lease INTEGER DEFAULT 0, version INTEGER DEFAULT 1, value BLOB)",
        vec![],
    )
    .await
    .unwrap();
    db.execute(
        None,
        "CREATE TABLE rine_meta (name VARCHAR(64) PRIMARY KEY, val INTEGER)",
        vec![],
    )
    .await
    .unwrap();
    db.execute(None, "CREATE TABLE rine_leases (id INTEGER PRIMARY KEY, granted_ttl INTEGER DEFAULT 0, expires_at_ms INTEGER DEFAULT 0, keys BLOB)", vec![])
        .await
        .unwrap();
    // Pre-existing *data* before any backend startup: insert straight
    // into the old-schema tables, then let `initialize` converge.
    db.execute(
        None,
        "INSERT INTO rine (name, created, deleted, create_revision, prev_revision, lease, version, value) \
         VALUES ('idx', 2, 0, 2, 0, 0, 1, x'76')",
        vec![],
    )
    .await
    .unwrap();
    let b = SqliteBackend::new(Arc::new(db.clone()));
    b.initialize().await.unwrap();
    let row = db
        .query_row(
            None,
            "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'rine_created_index'",
            vec![],
        )
        .await
        .unwrap();
    assert!(row.is_some(), "rine_created_index must converge");
    let (_, kv) = kv_get(&b, b"idx", 0).await.unwrap();
    assert_eq!(kv.unwrap().value, Bytes::from("v"));
    // Events path uses the indexed `created` range.
    let cur = b.current_revision().await;
    assert!(!b.events(1, cur).await.unwrap().is_empty());
}

#[tokio::test]
async fn sqlite_rejects_non_utf8_and_overlong_keys_explicitly() {
    use rine_etcd::error::Error;
    use rine_store_conformance::kv_create;

    let b = backend().await;
    kv_create(&b, Bytes::from("good"), Bytes::from("v"), 0)
        .await
        .unwrap();
    // Non-UTF-8 keys must not be mangled into collisions.
    let err = kv_create(&b, Bytes::from(vec![0xff, 0xfe]), Bytes::from("v"), 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "got {err:?}");
    // Keys over VARCHAR2(630) must not fail obscurely inside Oracle.
    let long = Bytes::from(vec![b'k'; 631]);
    let err = kv_create(&b, long, Bytes::from("v"), 0).await.unwrap_err();
    assert!(matches!(err, Error::InvalidKey(_)), "got {err:?}");
    // 630 bytes is the boundary and still accepted.
    kv_create(&b, Bytes::from(vec![b'k'; 630]), Bytes::from("v"), 0)
        .await
        .unwrap();
    // Existing data is untouched by the rejected writes.
    let (_, kv) = kv_get(&b, b"good", 0).await.unwrap();
    assert_eq!(kv.unwrap().value, Bytes::from("v"));
}

#[tokio::test]
async fn sqlite_storage_stats_track_write_delete_compact() {
    let b = backend().await;
    let mut stats = b.storage_stats().await.unwrap();
    assert_eq!((stats.live_keys, stats.history_rows), (0, 0));
    assert_eq!(stats.current_revision, 1);
    kv_create(&b, Bytes::from("a"), Bytes::from("1"), 0)
        .await
        .unwrap();
    kv_create(&b, Bytes::from("b"), Bytes::from("1"), 0)
        .await
        .unwrap();
    stats = b.storage_stats().await.unwrap();
    assert_eq!(stats.live_keys, 2);
    assert_eq!(stats.history_rows, 2);
    assert!(stats.current_revision >= 3);
    assert_eq!(stats.oldest_revision, 2);
    let (del_rev, _) = kv_delete(&b, b"a").await.unwrap();
    stats = b.storage_stats().await.unwrap();
    assert_eq!(stats.live_keys, 1);
    assert_eq!(stats.history_rows, 3);
    b.compact(del_rev).await.unwrap();
    stats = b.storage_stats().await.unwrap();
    assert_eq!(stats.live_keys, 1);
    assert!(stats.history_rows <= 3);
    assert_eq!(stats.compacted_revision, del_rev);
}

#[tokio::test]
async fn sqlite_unique_violation_maps_to_conflict() {
    use rine_etcd::error::Error;
    use rine_store_executor::{Dialect, SqlExecutor, SqlValue};
    use rine_store_sqlite::SqliteDialect;

    let db = SqliteDb::open_in_memory().unwrap();
    let b = SqliteBackend::new(Arc::new(db.clone()));
    b.initialize().await.unwrap();
    // (id, name, revision, deleted, create_rev, prev_rev, lease, version, value):
    // the second identical insert violates the (name, prev_revision) index.
    let row = || {
        vec![
            SqlValue::Int(1),
            SqlValue::Str("k".into()),
            SqlValue::Int(1),
            SqlValue::Int(0),
            SqlValue::Int(1),
            SqlValue::Int(0),
            SqlValue::Int(0),
            SqlValue::Int(1),
            SqlValue::Bytes(b"v".to_vec()),
        ]
    };
    db.execute(None, &SqliteDialect::insert_event_sql(), row())
        .await
        .unwrap();
    let err = db
        .execute(None, &SqliteDialect::insert_event_sql(), row())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict), "got {err:?}");
}

#[tokio::test]
async fn sqlite_historical_reads_cover_snapshot_paths() {
    let b = backend().await;
    kv_create(&b, Bytes::from("h"), Bytes::from("v1"), 0)
        .await
        .unwrap();
    kv_create(&b, Bytes::from("h2"), Bytes::from("v1"), 0)
        .await
        .unwrap();
    let r2 = kv_update(&b, Bytes::from("h"), Bytes::from("v2"), 0, 0)
        .await
        .unwrap();
    // Point read at an old revision.
    let (_, kv) = kv_get(&b, b"h", r2 - 1).await.unwrap();
    assert_eq!(kv.unwrap().value, Bytes::from("v1"));
    // Historical range with an explicit end exercises the snapshot query.
    let (_, rows, count) = b
        .list(
            b"h",
            Some(b"h3"),
            ListOptions {
                revision: r2 - 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(count, 2);
    assert!(rows.iter().any(|kv| kv.value == "v1"));
    // Historical count-only, limit, and keys-only variants.
    for opts in [
        ListOptions {
            revision: r2 - 1,
            count_only: true,
            ..Default::default()
        },
        ListOptions {
            revision: r2 - 1,
            limit: 1,
            ..Default::default()
        },
        ListOptions {
            revision: r2 - 1,
            keys_only: true,
            ..Default::default()
        },
    ] {
        let (cur, _, _) = b.list(b"h", Some(b"h3"), opts).await.unwrap();
        assert!(cur >= r2);
    }
    // A future revision is rejected.
    let err = b
        .list(
            b"h",
            None,
            ListOptions {
                revision: r2 + 1000,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, rine_etcd::error::Error::FutureRev { .. }));
}

#[tokio::test]
async fn sqlite_commit_guards_ranges_and_allows_compact_rev_key() {
    use rine_etcd::backend::{ObservedRange, ReadSet};
    use rine_etcd::error::Error;

    let b = backend().await;
    kv_create(&b, Bytes::from("g/a"), Bytes::from("1"), 0)
        .await
        .unwrap();
    kv_create(&b, Bytes::from("g/b"), Bytes::from("2"), 0)
        .await
        .unwrap();
    let (_, kvs, count) = b
        .list(b"g/", Some(&[0u8]), ListOptions::default())
        .await
        .unwrap();
    let observed = ObservedRange {
        prefix: Bytes::from("g/"),
        range_end: Some(Bytes::copy_from_slice(&[0u8])),
        opts: ListOptions::default(),
        observed: kvs
            .iter()
            .map(|kv| (kv.key.clone(), kv.mod_revision))
            .collect(),
        count,
    };
    // A matching snapshot commits cleanly.
    b.commit(
        ReadSet {
            points: Vec::new(),
            ranges: vec![observed.clone()],
        },
        vec![],
    )
    .await
    .unwrap();
    // Moving a key under the range conflicts.
    kv_update(&b, Bytes::from("g/a"), Bytes::from("3"), 0, 0)
        .await
        .unwrap();
    let err = b
        .commit(
            ReadSet {
                points: Vec::new(),
                ranges: vec![observed],
            },
            vec![],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // A guard on a deleted key observes no live revision.
    kv_delete(&b, b"g/a").await.unwrap();
    b.commit(
        ReadSet {
            points: vec![(Bytes::from("g/a"), None)],
            ranges: Vec::new(),
        },
        vec![],
    )
    .await
    .unwrap();
    // `compact_rev_key` used to be a reserved sentinel row for the compaction
    // watermark; it now lives in `rine_meta`, so the key is an ordinary
    // user key (e.g. `etcdctl make-mirror` of a cluster containing it).
    kv_create(&b, Bytes::from("compact_rev_key"), Bytes::from("v"), 0)
        .await
        .unwrap();
    let (_, kv) = kv_get(&b, b"compact_rev_key", 0).await.unwrap();
    assert_eq!(kv.unwrap().value, Bytes::from("v"));
}

#[tokio::test]
async fn sqlite_executor_edges_and_lifecycle() {
    use rine_store_executor::SqlExecutor as _;

    let db = SqliteDb::open_in_memory().unwrap();
    let b = SqliteBackend::new(Arc::new(db.clone()));
    b.initialize().await.unwrap();
    // Batch writes outside a commit unit run in their own transaction.
    db.execute_batch(
        None,
        vec![(
            "CREATE TABLE t (id INTEGER PRIMARY KEY)".to_string(),
            vec![],
        )],
    )
    .await
    .unwrap();
    // A REAL value cannot be read as a row cell.
    let err = db.query_all(None, "SELECT 1.5", vec![]).await.unwrap_err();
    assert!(matches!(err, rine_etcd::error::Error::Backend(_)));
    assert!(!format!("{err:?}").is_empty());
    // Batch reads inside a unit bypass the extra transaction; errors surface.
    let tok = db.begin_unit().await.unwrap();
    let rows = db
        .query_batch(Some(tok), vec![("SELECT 1".to_string(), vec![])])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    db.end_unit(tok, true).await.unwrap();
    // A consumed token is stale: reuse fails loudly.
    let err = db
        .query_batch(Some(tok), vec![("SELECT 1".to_string(), vec![])])
        .await
        .unwrap_err();
    assert!(matches!(err, rine_etcd::error::Error::Backend(_)));
    let err = db
        .query_batch(
            None,
            vec![("SELECT * FROM no_such_table_xyz".to_string(), vec![])],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, rine_etcd::error::Error::TableMissing(_)));
    // File open plus the factory path.
    let dir = std::env::temp_dir().join(format!("rine-test-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&dir);
    let file_db = SqliteDb::open(&dir).unwrap();
    use rine_etcd::backend::BackendFactory as _;
    let factory = rine_store_sqlite::SqliteFactory::new(rine_store_sqlite::SqliteConfig {
        path: dir.clone(),
    });
    assert_eq!(factory.name(), "sqlite");
    let backend = factory.build().unwrap();
    backend.initialize().await.unwrap();
    drop(file_db);
    let _ = std::fs::remove_file(&dir);
}

#[tokio::test]
async fn sqlite_conformance_helper_edges() {
    use rine_etcd::error::Error;

    let b = backend().await;
    // Duplicate create, conflicting update, and missing-key delete paths.
    kv_create(&b, Bytes::from("e"), Bytes::from("1"), 0)
        .await
        .unwrap();
    let err = kv_create(&b, Bytes::from("e"), Bytes::from("x"), 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict), "got {err:?}");
    let err = kv_update(&b, Bytes::from("gone"), Bytes::from("x"), 0, 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict), "got {err:?}");
    let err = kv_update(&b, Bytes::from("e"), Bytes::from("x"), 1, 999)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict), "got {err:?}");
    let (_, prev) = kv_delete(&b, b"missing").await.unwrap();
    assert!(prev.is_none());
}

#[tokio::test]
async fn sqlite_leases_live_in_the_backend() {
    use rine_etcd::backend::LeaseState;

    const NOW: u64 = 1_700_000_000_000;
    let b = backend().await;
    // Auto ids are backend-unique and positive; requested ids are honored.
    let auto = b.lease_grant(60, 0, NOW).await.unwrap();
    assert!(auto > 0);
    assert_eq!(b.lease_grant(60, 42, NOW).await.unwrap(), 42);
    assert_ne!(auto, 42);
    // Re-granting an id replaces it: deadline and keys reset.
    b.lease_attach(auto, b"k".to_vec()).await.unwrap();
    b.lease_grant(60, auto, NOW + 1).await.unwrap();
    assert_eq!(
        b.lease_lookup(auto).await.unwrap().unwrap(),
        LeaseState {
            granted_ttl: 60,
            expires_at_ms: NOW + 1 + 60_000,
            keys: Vec::new(),
        }
    );
    // Keepalive moves the deadline out; unknown leases stay unknown.
    assert_eq!(b.lease_keepalive(999_999, NOW + 2).await.unwrap(), None);
    assert_eq!(b.lease_keepalive(auto, NOW + 2).await.unwrap(), Some(60));
    assert_eq!(
        b.lease_lookup(auto).await.unwrap().unwrap().expires_at_ms,
        NOW + 2 + 60_000
    );
    // Attach dedups; unknown leases refuse; detach tolerates the unknown.
    assert!(b.lease_attach(auto, b"k1".to_vec()).await.unwrap());
    assert!(b.lease_attach(auto, b"k1".to_vec()).await.unwrap());
    assert!(!b.lease_attach(999_999, b"k".to_vec()).await.unwrap());
    b.lease_detach(auto, b"missing").await.unwrap();
    b.lease_detach(999_999, b"k").await.unwrap();
    b.lease_detach(auto, b"k1").await.unwrap();
    assert!(b.lease_lookup(auto).await.unwrap().unwrap().keys.is_empty());
    let mut ids = b.lease_ids().await.unwrap();
    ids.sort_unstable();
    assert_eq!(ids, vec![auto.min(42), auto.max(42)]);
    // Expiry takes only the past-due leases with their keys; the second
    // take is empty, so rival expiry loops never work the same lease twice.
    // Binary names still round-trip through the BLOB codec (see the codec
    // unit test), but they cannot attach: unrepresentable keys are refused
    // explicitly instead of sticking around forever.
    let short = b.lease_grant(0, 0, 1_000).await.unwrap();
    b.lease_attach(short, b"gone".to_vec()).await.unwrap();
    let err = b.lease_attach(short, vec![0, 255, 1, 2]).await.unwrap_err();
    assert!(
        matches!(err, rine_etcd::error::Error::InvalidKey(_)),
        "binary lease key must be refused, got: {err:?}"
    );
    let taken = b.lease_take_expired(1_001).await.unwrap();
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].0, short);
    let mut keys = taken[0].1.clone();
    keys.sort();
    assert_eq!(keys, vec![b"gone".to_vec()]);
    assert!(b.lease_take_expired(1_001).await.unwrap().is_empty());
    assert!(b.lease_lookup(auto).await.unwrap().is_some());
    // Revoke hands back keys and drops the lease; unknown revokes are empty.
    b.lease_attach(auto, b"victim".to_vec()).await.unwrap();
    assert_eq!(
        b.lease_revoke(auto).await.unwrap(),
        vec![b"victim".to_vec()]
    );
    assert!(b.lease_lookup(auto).await.unwrap().is_none());
    assert!(b.lease_revoke(auto).await.unwrap().is_empty());
}

#[tokio::test]
async fn sqlite_leases_survive_reopen() {
    let path = std::env::temp_dir().join(format!(
        "rine-lease-reopen-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_file(&path);
    const NOW: u64 = 1_700_000_000_000;
    let id = {
        let db = SqliteDb::open(&path).unwrap();
        let b = SqliteBackend::new(Arc::new(db));
        b.initialize().await.unwrap();
        let id = b.lease_grant(3600, 0, NOW).await.unwrap();
        b.lease_attach(id, b"keep".to_vec()).await.unwrap();
        id
    };
    {
        let db = SqliteDb::open(&path).unwrap();
        let b = SqliteBackend::new(Arc::new(db));
        b.initialize().await.unwrap();
        let state = b.lease_lookup(id).await.unwrap().unwrap();
        assert_eq!(state.granted_ttl, 3600);
        assert_eq!(state.expires_at_ms, NOW + 3_600_000);
        assert_eq!(state.keys, vec![b"keep".to_vec()]);
        // Keepalive works after reopen: the deadline recomputes from the
        // stored TTL, and expiry still collects the lease afterwards.
        assert_eq!(
            b.lease_keepalive(id, NOW + 1_000).await.unwrap(),
            Some(3600)
        );
        assert_eq!(
            b.lease_take_expired(NOW + 3_600_001 + 1_000)
                .await
                .unwrap()
                .len(),
            1
        );
    }
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

/// Commit-unit participation is explicit: a `List` issued while a unit holds
/// staged writes must not observe them, and an outsider write racing the
/// unit must not be absorbed into it (a later rollback must not erase it).
/// Uses a real database, not a fake: the routing under test lives in the
/// driver. Deterministic — the only wait is a 2s promptness bound on the
/// failure path (post-fix SQLite it always elapses structurally); the outsider calls carry
/// no token, so pre-fix (flag-inferred) routing shows the staged row and
/// loses the outsider write on rollback.
#[tokio::test]
async fn sqlite_unit_isolation_holds_against_concurrent_outsiders() {
    use rine_store_executor::{Dialect, SqlValue};
    use rine_store_sqlite::SqliteDialect;

    let db = SqliteDb::open_in_memory().unwrap();
    let b = Arc::new(SqliteBackend::new(Arc::new(db.clone())));
    b.initialize().await.unwrap();

    // Seed K=v0 through the public API.
    kv_create(b.as_ref(), Bytes::from("k"), Bytes::from("v0"), 0)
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
    let (before_rev, before_kvs, _) = b.list(b"", Some(&[0]), opts()).await.unwrap();
    assert_eq!(names(&before_kvs), vec![Bytes::from("k")]);

    // Head snapshot before opening the unit: an outsider read issued while
    // the unit is open waits for the unit to close (it never joins the
    // unit's transaction), so even this test's own setup queries must run
    // outside the unit.
    let head = db
        .query_all(None, &SqliteDialect::commit_state_sql(0), vec![])
        .await
        .unwrap();
    let (head_rev, head_id) = (head[0].get_int(0).unwrap(), head[0].get_int(1).unwrap());
    let tok = db.begin_unit().await.unwrap();
    // Stage STAGED=v1 at the next revision through the unit only.
    let staged = vec![(
        SqliteDialect::insert_event_sql(),
        vec![
            SqlValue::Int(head_id + 1),
            SqlValue::Str("staged".into()),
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

    // Outsider List issued while the unit is open: staged rows stay invisible.
    let mut probe = tokio::spawn({
        let b = Arc::clone(&b);
        async move { b.list(b"", Some(&[0]), opts()).await }
    });
    // Outsider write issued while the unit is open: never absorbed into it.
    let outsider = tokio::spawn({
        let db = db.clone();
        async move {
            let head = db
                .query_all(None, &SqliteDialect::commit_state_sql(0), vec![])
                .await
                .unwrap();
            let (head_rev, head_id) = (head[0].get_int(0).unwrap(), head[0].get_int(1).unwrap());
            db.execute_batch(
                None,
                vec![(
                    SqliteDialect::insert_event_sql(),
                    vec![
                        SqlValue::Int(head_id + 2),
                        SqlValue::Str("outsider".into()),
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
    // the probe structurally pends behind the unit here (scope wait), so
    // the bound always elapses and the unit closes exactly once below.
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
        !names(&during_kvs).contains(&Bytes::from("staged")),
        "outsider List observed uncommitted staged rows"
    );
    outsider.await.unwrap().unwrap();
    let (after_rev, after_kvs, _) = b.list(b"", Some(&[0]), opts()).await.unwrap();
    let got: std::collections::HashMap<Bytes, Bytes> = after_kvs
        .iter()
        .map(|kv| (kv.key.clone(), kv.value.clone()))
        .collect();
    assert_eq!(got.get(&Bytes::from("k")), Some(&Bytes::from("v0")));
    assert!(
        !got.contains_key(&Bytes::from("staged")),
        "rolled-back staged row survived"
    );
    assert_eq!(got.get(&Bytes::from("outsider")), Some(&Bytes::from("w")));
    assert_eq!(after_rev, before_rev + 1);
}

/// A failed unit `COMMIT` rolls back and leaves a reusable connection: the
/// violation (a deferred foreign key, checked at COMMIT rather than at
/// INSERT) forces the commit itself to fail with staged rows pending. The
/// failure is loud, the staged rows vanish, and the next unit opens and
/// commits normally.
#[tokio::test]
async fn sqlite_end_unit_commit_failure_rolls_back_and_reuses() {
    use rine_etcd::error::Error;
    use rine_store_executor::{Dialect as _, SqlValue};
    use rine_store_sqlite::SqliteDialect;

    let db = SqliteDb::open_in_memory().unwrap();
    db.execute(None, SqliteDialect::create_table_sql(), vec![])
        .await
        .unwrap();
    db.execute(
        None,
        "CREATE TABLE t1_parent (id INTEGER PRIMARY KEY)",
        vec![],
    )
    .await
    .unwrap();
    db.execute(
        None,
        "CREATE TABLE t1_child (id INTEGER PRIMARY KEY, \
         pid INTEGER REFERENCES t1_parent(id) DEFERRABLE INITIALLY DEFERRED)",
        vec![],
    )
    .await
    .unwrap();
    db.execute(None, "PRAGMA foreign_keys=ON", vec![])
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
    // Stage a rine row plus the FK-violating row in the same unit: both
    // must vanish when the commit fails.
    db.execute_batch(
        Some(tok),
        vec![(
            SqliteDialect::insert_event_sql(),
            vec![
                SqlValue::Int(head + 1),
                SqlValue::Str("staged".into()),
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
            "INSERT INTO t1_child (id, pid) VALUES (?, ?)".into(),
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
        err.to_string().to_lowercase().contains("foreign key"),
        "expected the FK violation to surface, got {err:?}"
    );

    // The connection is reusable: a fresh unit opens and commits, and
    // neither staged row survived the rollback.
    let tok2 = db.begin_unit().await.unwrap();
    db.end_unit(tok2, true).await.unwrap();
    for (table, want) in [("rine", 0), ("t1_child", 0)] {
        let rows = db
            .query_all(None, &format!("SELECT COUNT(*) FROM {table}"), vec![])
            .await
            .unwrap();
        assert_eq!(
            rows[0].get_int(0).unwrap(),
            want,
            "staged rows survived in {table}"
        );
    }
}

/// `COMMIT` with no open transaction fails, so the follow-up `ROLLBACK`
/// fails too — but the connection is back in autocommit (nothing staged),
/// so it stays reusable instead of being discarded.
#[tokio::test]
async fn sqlite_end_unit_double_failure_without_txn_stays_reusable() {
    let db = SqliteDb::open_in_memory().unwrap();
    db.execute(None, "CREATE TABLE rine (id INTEGER PRIMARY KEY)", vec![])
        .await
        .unwrap();

    let tok = db.begin_unit().await.unwrap();
    // Close the unit's transaction out of band: the unit close then has no
    // transaction to commit, and the follow-up rollback errors as well.
    db.execute(Some(tok), "COMMIT", vec![]).await.unwrap();
    db.end_unit(tok, true).await.unwrap_err();

    // Still usable (and not fenced): the next unit opens and closes.
    let tok2 = db.begin_unit().await.unwrap();
    db.end_unit(tok2, true).await.unwrap();
}
