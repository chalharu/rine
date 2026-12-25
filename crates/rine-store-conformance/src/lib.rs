//! Shared conformance suite for [`Backend`](rine_etcd::backend::Backend)
//! implementations: CRUD, history/compaction, watch delivery, and commit
//! guards.
//!
//! Every storage backend (memory, SQLite, Oracle) upholds the same
//! MVCC contract; these scenarios are generic over the [`Backend`] trait, so
//! each backend crate only wires construction (plus its backend-specific
//! behavior) and gets the contract coverage for free. `ns` namespaces all
//! keys, keeping runs against a shared database (the live Oracle test)
//! parallel-safe.

use bytes::Bytes;
use rine_etcd::{
    backend::{Backend, Event, KeyValue, LeaseId, ListOptions, PutOneRequest, ReadSet, Revision},
    error::{Error, Result},
};

fn key(ns: &str, name: &str) -> Bytes {
    Bytes::from(format!("{ns}/{name}"))
}

fn val(s: &str) -> Bytes {
    Bytes::from(s.to_owned())
}

/// Single-key read over [`Backend::list`].
pub async fn kv_get<B: Backend>(
    b: &B,
    key: &[u8],
    revision: Revision,
) -> Result<(Revision, Option<KeyValue>)> {
    let (cur, rows, _) = b
        .list(
            key,
            None,
            ListOptions {
                revision,
                ..Default::default()
            },
        )
        .await?;
    Ok((cur, rows.into_iter().next()))
}

/// Unconditional create over [`Backend::commit`]: fails when the key exists.
pub async fn kv_create<B: Backend>(
    b: &B,
    key: Bytes,
    value: Bytes,
    lease: LeaseId,
) -> Result<Revision> {
    let revision = b.current_revision().await + 1;
    let reads = ReadSet {
        points: vec![(key.clone(), None)],
        ranges: Vec::new(),
    };
    let event = Event {
        revision,
        key: key.clone(),
        deleted: false,
        kv: Some(KeyValue {
            key,
            value,
            create_revision: revision,
            mod_revision: revision,
            version: 1,
            lease,
        }),
        prev_kv: None,
    };
    b.commit(reads, vec![event]).await
}

/// Read-modify-write over [`Backend::commit`]: fails when the key is missing.
pub async fn kv_update<B: Backend>(
    b: &B,
    key: Bytes,
    value: Bytes,
    expected_mod_revision: Revision,
    lease: LeaseId,
) -> Result<Revision> {
    let (_, prev) = kv_get(b, &key, 0).await?;
    let Some(prev) = prev else {
        return Err(Error::Conflict);
    };
    if expected_mod_revision != 0 && prev.mod_revision != expected_mod_revision {
        return Err(Error::Conflict);
    }
    let revision = b.current_revision().await + 1;
    let reads = ReadSet {
        points: vec![(key.clone(), Some(prev.mod_revision))],
        ranges: Vec::new(),
    };
    let event = Event {
        revision,
        key: key.clone(),
        deleted: false,
        kv: Some(KeyValue {
            key,
            value,
            create_revision: prev.create_revision,
            mod_revision: revision,
            version: prev.version + 1,
            lease,
        }),
        prev_kv: Some(prev),
    };
    b.commit(reads, vec![event]).await
}

/// Delete over [`Backend::commit`]: missing keys succeed with `None`.
pub async fn kv_delete<B: Backend>(b: &B, key: &[u8]) -> Result<(Revision, Option<KeyValue>)> {
    let (_, prev) = kv_get(b, key, 0).await?;
    let Some(prev) = prev else {
        return Ok((b.current_revision().await, None));
    };
    let revision = b.current_revision().await + 1;
    let reads = ReadSet {
        points: vec![(Bytes::copy_from_slice(key), Some(prev.mod_revision))],
        ranges: Vec::new(),
    };
    let fresh = b
        .commit(
            reads,
            vec![Event {
                revision,
                key: Bytes::copy_from_slice(key),
                deleted: true,
                kv: None,
                prev_kv: Some(prev.clone()),
            }],
        )
        .await?;
    Ok((fresh, Some(prev)))
}

/// CRUD lifecycle: create, duplicate-create rejection, get, update (version
/// and create-revision bookkeeping), list, delete, tombstone reads.
pub async fn crud<B: Backend>(b: &B, ns: &str) {
    let a = key(ns, "a");
    let r1 = kv_create(b, a.clone(), val("1"), 0).await.unwrap();
    let err = kv_create(b, a.clone(), val("x"), 0).await.unwrap_err();
    assert!(matches!(err, Error::Conflict));
    let (_, kv) = kv_get(b, &a, 0).await.unwrap();
    assert_eq!(kv.unwrap().value, val("1"));
    kv_update(b, a.clone(), val("2"), 0, 0).await.unwrap();
    let (_, kvs, count) = b.list(&a, None, ListOptions::default()).await.unwrap();
    assert_eq!(count, 1);
    assert_eq!(kvs[0].version, 2);
    assert_eq!(kvs[0].create_revision, r1);
    kv_delete(b, &a).await.unwrap();
    assert!(kv_get(b, &a, 0).await.unwrap().1.is_none());
}

/// History reads, event log, compaction, and post-compaction behavior: the
/// compacted revision errors while the live row survives as the read base.
pub async fn history_compact_events<B: Backend>(b: &B, ns: &str) {
    let k = key(ns, "k");
    kv_create(b, k.clone(), val("v1"), 0).await.unwrap();
    let r2 = kv_update(b, k.clone(), val("v2"), 0, 0).await.unwrap();
    let (_, kv) = kv_get(b, &k, r2 - 1).await.unwrap();
    assert_eq!(kv.unwrap().value, val("v1"));
    let evs = b.events(r2 - 1, r2).await.unwrap();
    assert_eq!(evs.len(), 2);
    b.compact(r2).await.unwrap();
    assert!(kv_get(b, &k, r2 - 1).await.is_err());
    let (_, kv) = kv_get(b, &k, 0).await.unwrap();
    assert_eq!(kv.unwrap().value, val("v2"));
    assert!(b.events(r2 - 1, r2).await.is_err());
}

/// Solo delete/overwrite parity: single-key deletes and overwrites behave
/// identically whether the backend serves them from a solo fast path or
/// the guarded path. Covers tombstone deletes, absent-key no-ops, stale
/// predecessors conflicting, and lease attach surviving the commit
/// (detach stays the KV layer's post-commit job, on both paths alike).
pub async fn solo_delete_parity<B: Backend>(b: &B, ns: &str) {
    // Overwrite keeps create_revision and bumps version.
    let k = key(ns, "solo");
    let r1 = kv_create(b, k.clone(), val("v1"), 0).await.unwrap();
    let r2 = kv_update(b, k.clone(), val("v2"), 0, 0).await.unwrap();
    let (_, kv) = kv_get(b, &k, 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(kv.version, 2);
    assert_eq!(kv.create_revision, r1);
    assert_eq!(kv.mod_revision, r2);
    // A stale overwrite conflicts instead of rebasing.
    let err = kv_update(b, k.clone(), val("stale"), r1, 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // Delete removes the key and reports its predecessor.
    let (rd, prev) = kv_delete(b, &k).await.unwrap();
    assert!(prev.is_some());
    assert!(rd > r2);
    assert!(kv_get(b, &k, 0).await.unwrap().1.is_none());
    // Deleting again is a no-op reporting the current revision.
    let (rd2, prev2) = kv_delete(b, &k).await.unwrap();
    assert!(prev2.is_none());
    assert_eq!(rd2, b.current_revision().await);
    assert_eq!(rd2, rd);
    // A stale delete conflicts instead of relinking.
    let prev = prev.unwrap();
    let stale = Event {
        revision: rd + 1,
        key: k.clone(),
        deleted: true,
        kv: None,
        prev_kv: Some(prev.clone()),
    };
    let err = b
        .commit(
            ReadSet {
                points: vec![(k.clone(), Some(prev.mod_revision))],
                ranges: Vec::new(),
            },
            vec![stale],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // Lease attach survives the commit: detach stays the caller's
    // post-commit job, so the lease still lists the deleted key here.
    let lk = key(ns, "leased");
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let lease = b.lease_grant(60, 0, now_ms).await.unwrap();
    kv_create(b, lk.clone(), val("v"), lease).await.unwrap();
    assert!(b.lease_attach(lease, lk.to_vec()).await.unwrap());
    kv_delete(b, &lk).await.unwrap();
    let state = b.lease_lookup(lease).await.unwrap().unwrap();
    assert!(state.keys.contains(&lk.to_vec()));
    b.lease_detach(lease, &lk).await.unwrap();
}

/// Unary fast-lane parity: `put_one`/`delete_one` behave identically
/// whether the backend folds them into one commit unit or composes them
/// from fetch-then-commit. Covers overwrites, absent-key deletes, leases,
/// `prev_kv` requests, and the ignore flags (including their missing-key
/// and unknown-lease errors).
fn one(key: Bytes, value: Bytes, lease: LeaseId, want_prev_kv: bool) -> PutOneRequest {
    PutOneRequest {
        key,
        value,
        lease,
        ignore_value: false,
        ignore_lease: false,
        want_prev_kv,
    }
}

pub async fn unary_one_parity<B: Backend>(b: &B, ns: &str) {
    // Fresh put: no predecessor to return.
    let k = key(ns, "one");
    let r1 = b.put_one(one(k.clone(), val("v1"), 0, true)).await.unwrap();
    assert!(r1.prev_kv.is_none());
    // Overwrite with prev_kv: version bumps, create stays.
    let r2 = b.put_one(one(k.clone(), val("v2"), 0, true)).await.unwrap();
    assert!(r2.revision > r1.revision);
    let prev = r2.prev_kv.unwrap();
    assert_eq!(prev.value, val("v1"));
    let (_, kv) = kv_get(b, &k, 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!((kv.version, kv.create_revision), (2, r1.revision));
    // Unknown lease fails before anything is stored.
    let err = b
        .put_one(one(key(ns, "leased"), val("v"), 999_999, false))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeaseNotFound(999_999)));
    assert!(kv_get(b, &key(ns, "leased"), 0).await.unwrap().1.is_none());
    // Ignore flags resolve from the predecessor ...
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let lease = b.lease_grant(60, 0, now_ms).await.unwrap();
    let kr = key(ns, "keep");
    b.put_one(one(kr.clone(), val("orig"), lease, false))
        .await
        .unwrap();
    let kept = b
        .put_one(PutOneRequest {
            ignore_value: true,
            ignore_lease: true,
            ..one(kr.clone(), val("other"), 0, false)
        })
        .await
        .unwrap();
    let (_, kv) = kv_get(b, &kr, 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(kv.value, val("orig"));
    assert_eq!(kv.lease, lease);
    assert_eq!(kv.mod_revision, kept.revision);
    // Lease attach is effective, not just accepted: the lease row holds
    // the key afterwards.
    let attached = b.lease_lookup(lease).await.unwrap().unwrap();
    assert!(attached.keys.contains(&kr.to_vec()));
    // ... but on a missing key they are invalid (nothing to keep).
    let err = b
        .put_one(PutOneRequest {
            ignore_value: true,
            ..one(key(ns, "missing"), val("v"), 0, false)
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)));
    // Delete with prev_kv, then an absent-key no-op.
    let d1 = b.delete_one(k.clone(), true).await.unwrap();
    assert!(d1.deleted);
    assert_eq!(d1.prev_kv.unwrap().value, val("v2"));
    assert!(kv_get(b, &k, 0).await.unwrap().1.is_none());
    let cur = b.current_revision().await;
    let d2 = b.delete_one(k.clone(), true).await.unwrap();
    assert!(!d2.deleted);
    assert!(d2.prev_kv.is_none());
    assert_eq!(d2.revision, cur);
    // Deleting the leased key detaches it.
    let dk = b.delete_one(kr.clone(), false).await.unwrap();
    assert!(dk.deleted);
    let state = b.lease_lookup(lease).await.unwrap().unwrap();
    assert!(!state.keys.contains(&kr.to_vec()));
    // Key validation is enforced on the fast lane exactly like the commit
    // entry: overlong and non-UTF-8 keys are refused before any write.
    let long = Bytes::from(vec![b'k'; 631]);
    let bad = Bytes::from(vec![0xff, 0xfe]);
    for key in [long, bad] {
        let err = b
            .put_one(one(key.clone(), val("v"), 0, false))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
        let err = b.delete_one(key, false).await.unwrap_err();
        assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
    }
}

/// Watchers observe `put_one`/`delete_one` writes with their in-unit
/// predecessors, on both the composed default and the one-unit override.
pub async fn unary_one_watcher_parity<B: Backend>(b: &B, ns: &str) {
    let k = key(ns, "watch-one");
    let mut sub = b.subscribe();
    let r1 = b.put_one(one(k.clone(), val("a"), 0, true)).await.unwrap();
    assert!(r1.prev_kv.is_none());
    let r2 = b.put_one(one(k.clone(), val("b"), 0, true)).await.unwrap();
    let r3 = b.delete_one(k.clone(), true).await.unwrap();
    assert!(r3.deleted);
    for (want_rev, want_prev, want_deleted) in [
        (r1.revision, false, false),
        (r2.revision, true, false),
        (r3.revision, true, true),
    ] {
        let batch = tokio::time::timeout(std::time::Duration::from_secs(10), sub.recv())
            .await
            .expect("watch event arrives")
            .unwrap();
        let ev = batch.iter().find(|e| e.key == k).expect("key event");
        assert_eq!(ev.revision, want_rev);
        assert_eq!(ev.prev_kv.is_some(), want_prev);
        assert_eq!(ev.deleted, want_deleted);
    }
    assert_eq!(r2.prev_kv.unwrap().value, val("a"));
    assert_eq!(
        r3.prev_kv.unwrap().value,
        val("b"),
        "tombstone carries the overwritten value"
    );
}

/// Committed events reach subscribers.
pub async fn watch_stream<B: Backend>(b: &B, ns: &str) {
    let mut rx = b.subscribe();
    kv_create(b, key(ns, "w"), val("1"), 0).await.unwrap();
    let ev = rx.recv().await.unwrap().pop().unwrap();
    assert!(!ev.deleted);
    assert_eq!(ev.kv.unwrap().version, 1);
}

/// Per-key guard validation: unrelated writes never conflict, while a moved
/// guarded key — present or absent — is a conflict.
pub async fn commit_guards_per_key<B: Backend>(b: &B, ns: &str) {
    let other = key(ns, "other");
    // Unrelated writes never conflict: an empty read set commits cleanly
    // no matter how far the revision moved.
    b.commit(ReadSet::default(), vec![]).await.unwrap();
    kv_create(b, other.clone(), val("v"), 0).await.unwrap();
    b.commit(ReadSet::default(), vec![]).await.unwrap();

    // A guarded key that moved is a conflict.
    let (_, kv) = kv_get(b, &other, 0).await.unwrap();
    let guard = ReadSet {
        points: vec![(other.clone(), kv.map(|kv| kv.mod_revision))],
        ranges: Vec::new(),
    };
    b.commit(guard.clone(), vec![]).await.unwrap();
    kv_update(b, other.clone(), val("v2"), 0, 0).await.unwrap();
    let err = b.commit(guard, vec![]).await.unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // Absent-key guards work the same way.
    let gone = key(ns, "gone");
    let missing = ReadSet {
        points: vec![(gone.clone(), None)],
        ranges: Vec::new(),
    };
    b.commit(missing.clone(), vec![]).await.unwrap();
    kv_create(b, gone.clone(), val("v"), 0).await.unwrap();
    let err = b.commit(missing, vec![]).await.unwrap_err();
    assert!(matches!(err, Error::Conflict));
}

/// Point count_only returns the row (the KV layer records the point
/// observation from it, then drops the rows), so a count-only point read
/// inside a transaction observes the live revision instead of recording
/// absence and conflicting spuriously. Range count_only still returns no
/// rows. Covers all backends, including the Oracle point snapshot on XE.
pub async fn point_count_only_reports_row<B: Backend>(b: &B, ns: &str) {
    let k = key(ns, "cnt");
    kv_create(b, k.clone(), val("v"), 0).await.unwrap();
    let (_, rows, count) = b
        .list(
            &k,
            None,
            ListOptions {
                count_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, k);
    // A recorded observation of that revision validates cleanly.
    let guard = ReadSet {
        points: vec![(k.clone(), rows.first().map(|kv| kv.mod_revision))],
        ranges: Vec::new(),
    };
    b.commit(guard, vec![]).await.unwrap();
    // A revision-pinned point read honors the same contract through the
    // history path: the row comes back for recording instead of absence.
    let cur = b.current_revision().await;
    let (_, rows, count) = b
        .list(
            &k,
            None,
            ListOptions {
                revision: cur,
                count_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, k);
}

/// A batch violating the unique backstop fails atomically: conflict error,
/// unchanged revision, no visible rows, no published events.
pub async fn commit_duplicate_events_conflict_atomically<B: Backend>(b: &B, ns: &str) {
    let k = key(ns, "k");
    let cur = b.current_revision().await;
    let put = || Event {
        revision: cur + 1,
        key: k.clone(),
        deleted: false,
        kv: Some(KeyValue {
            key: k.clone(),
            value: val("v"),
            create_revision: cur + 1,
            mod_revision: cur + 1,
            version: 1,
            lease: 0,
        }),
        prev_kv: None,
    };
    // Same key twice in one batch violates the (name, prev_revision)
    // unique index on the second row.
    let mut watch = b.subscribe();
    let err = b
        .commit(ReadSet::default(), vec![put(), put()])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Conflict));
    // The failed batch left nothing behind.
    assert_eq!(b.current_revision().await, cur);
    assert!(kv_get(b, &k, 0).await.unwrap().1.is_none());
    assert!(matches!(
        watch.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}
