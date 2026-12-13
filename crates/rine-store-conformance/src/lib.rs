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

/// Unconditional single-key put over [`Backend::put_one`]: fresh create,
/// overwrite (with and without the predecessor echo), ignore-flag
/// resolution against a live key, their rejection on a missing key, unknown
/// leases, and last-writer-wins (no read set, no conflicts).
pub async fn put_one_roundtrip<B: Backend>(b: &B, ns: &str) {
    let k = key(ns, "one");
    let put = |value: &[u8], want_prev_kv: bool| PutOneRequest {
        key: k.clone(),
        value: Bytes::copy_from_slice(value),
        lease: 0,
        ignore_value: false,
        ignore_lease: false,
        want_prev_kv,
    };

    // Fresh create: version 1, no predecessor echoed.
    let r1 = b.put_one(put(b"v1", true)).await.unwrap();
    assert!(r1.prev_kv.is_none());
    let (_, kv) = kv_get(b, &k, 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(
        (kv.value, kv.version, kv.mod_revision),
        (val("v1"), 1, r1.revision)
    );

    // Overwrite echoes the predecessor when asked, stays silent otherwise.
    let r2 = b.put_one(put(b"v2", true)).await.unwrap();
    assert_eq!(r2.prev_kv.unwrap().value, val("v1"));
    let r3 = b.put_one(put(b"v3", false)).await.unwrap();
    assert!(r3.prev_kv.is_none());
    let (_, kv) = kv_get(b, &k, 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(kv.value, val("v3"));
    assert_eq!(kv.version, 3);
    assert_eq!(kv.create_revision, r1.revision);

    // ignore_value keeps the stored value while bumping the version.
    let r4 = b
        .put_one(PutOneRequest {
            ignore_value: true,
            ..put(b"ignored", false)
        })
        .await
        .unwrap();
    let (_, kv) = kv_get(b, &k, 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(
        (kv.value, kv.version, kv.mod_revision),
        (val("v3"), 4, r4.revision)
    );

    // ignore_* on a missing key is invalid (nothing to keep), as is an
    // unknown lease.
    let missing = key(ns, "missing-one");
    let err = b
        .put_one(PutOneRequest {
            key: missing.clone(),
            value: val("x"),
            lease: 0,
            ignore_value: true,
            ignore_lease: false,
            want_prev_kv: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
    let err = b
        .put_one(PutOneRequest {
            key: missing,
            value: val("x"),
            lease: 999_199,
            ignore_value: false,
            ignore_lease: false,
            want_prev_kv: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeaseNotFound(999_199)), "got {err:?}");

    // Leased puts attach, rewrites move the attachment.
    let lease = b.lease_grant(60, 0, 1_700_000_000_000).await.unwrap();
    let lease2 = b.lease_grant(60, 0, 1_700_000_000_000).await.unwrap();
    let lk = key(ns, "leased-one");
    b.put_one(PutOneRequest {
        key: lk.clone(),
        value: val("l1"),
        lease,
        ignore_value: false,
        ignore_lease: false,
        want_prev_kv: false,
    })
    .await
    .unwrap();
    assert!(
        b.lease_lookup(lease)
            .await
            .unwrap()
            .unwrap()
            .keys
            .contains(&lk.to_vec())
    );
    b.put_one(PutOneRequest {
        key: lk.clone(),
        value: val("l2"),
        lease: lease2,
        ignore_value: false,
        ignore_lease: false,
        want_prev_kv: false,
    })
    .await
    .unwrap();
    assert!(
        !b.lease_lookup(lease)
            .await
            .unwrap()
            .unwrap()
            .keys
            .contains(&lk.to_vec())
    );
    assert!(
        b.lease_lookup(lease2)
            .await
            .unwrap()
            .unwrap()
            .keys
            .contains(&lk.to_vec())
    );
    // ignore_lease keeps the previous attachment.
    b.put_one(PutOneRequest {
        key: lk.clone(),
        value: val("l3"),
        lease: 0,
        ignore_value: false,
        ignore_lease: true,
        want_prev_kv: false,
    })
    .await
    .unwrap();
    let (_, kv) = kv_get(b, &lk, 0).await.unwrap();
    assert_eq!(kv.unwrap().lease, lease2);
    assert!(
        b.lease_lookup(lease2)
            .await
            .unwrap()
            .unwrap()
            .keys
            .contains(&lk.to_vec())
    );
}

/// Single-key delete over [`Backend::delete_one`]: missing keys no-op
/// (reporting the current revision, storing nothing), live keys tombstone
/// with an optional predecessor echo, and deletes detach the lease.
pub async fn delete_one_roundtrip<B: Backend>(b: &B, ns: &str) {
    let k = key(ns, "del-one");
    let before = b.current_revision().await;

    // Missing key: no-op, current revision, nothing stored or published.
    let mut watch = b.subscribe();
    let res = b.delete_one(k.clone(), true).await.unwrap();
    assert!(!res.deleted);
    assert!(res.prev_kv.is_none());
    assert_eq!(res.revision, before);
    assert!(matches!(
        watch.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));

    // Live key: tombstone, predecessor echo on request, lease detached.
    let lease = b.lease_grant(60, 0, 1_700_000_000_100).await.unwrap();
    let created = b
        .put_one(PutOneRequest {
            key: k.clone(),
            value: val("gone"),
            lease,
            ignore_value: false,
            ignore_lease: false,
            want_prev_kv: false,
        })
        .await
        .unwrap();
    assert!(
        b.lease_lookup(lease)
            .await
            .unwrap()
            .unwrap()
            .keys
            .contains(&k.to_vec())
    );
    let res = b.delete_one(k.clone(), true).await.unwrap();
    assert!(res.deleted);
    assert_eq!(res.prev_kv.unwrap().value, val("gone"));
    assert!(kv_get(b, &k, 0).await.unwrap().1.is_none());
    assert!(
        !b.lease_lookup(lease)
            .await
            .unwrap()
            .unwrap()
            .keys
            .contains(&k.to_vec())
    );
    // A second delete is a no-op on the tombstone: same outcome shape as a
    // missing key, no new revision.
    let second = b.delete_one(k.clone(), false).await.unwrap();
    assert!(!second.deleted);
    assert!(second.prev_kv.is_none());
    assert_eq!(second.revision, res.revision);
    // Re-create after delete starts over at version 1 with a fresh create
    // revision, chaining across the put_one/delete_one APIs.
    let r = b
        .put_one(PutOneRequest {
            key: k.clone(),
            value: val("back"),
            lease: 0,
            ignore_value: false,
            ignore_lease: false,
            want_prev_kv: false,
        })
        .await
        .unwrap();
    let (_, kv) = kv_get(b, &k, 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!((kv.version, kv.create_revision), (1, r.revision));
    assert!(created.revision < r.revision);
}
