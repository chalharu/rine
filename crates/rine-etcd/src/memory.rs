//! In-memory backend.
//!
//! Ordered key maps support range scans; an event history supports historical
//! reads and watch replay.
//! Events carry full before/after snapshots so Watch responses include the
//! metadata (create/mod revision, version, lease) etcd clients expect.

use std::{
    collections::{BTreeMap, HashMap},
    ops::Bound::{self, Excluded, Included, Unbounded},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{RwLock, broadcast};

use crate::{
    backend::{
        BROADCAST_CAP, Backend, BackendFactory, Event, KeyValue, LeaseId, LeaseState, ListOptions,
        ObservedRange, ReadSet, Revision, in_range,
    },
    error::{Error, Result},
};

struct Inner {
    rev: Revision,
    compact_rev: Revision,
    kvs: BTreeMap<Bytes, KeyValue>,
    compacted: BTreeMap<Bytes, KeyValue>,
    /// revision -> events at that revision (Txn may emit several).
    /// Map (not a Vec) so `compact` frees history instead of leaking
    /// empty slots as the revision grows.
    history: BTreeMap<Revision, Vec<Event>>,
}

pub struct MemoryBackend {
    inner: Arc<RwLock<Inner>>,
    leases: Arc<RwLock<HashMap<i64, LeaseState>>>,
    next_lease: Arc<AtomicI64>,
    tx: broadcast::Sender<Vec<Event>>,
}

/// Factory for the in-process [`MemoryBackend`]; takes no configuration.
pub struct MemoryFactory;

impl BackendFactory for MemoryFactory {
    fn name(&self) -> &'static str {
        "memory"
    }

    fn build(&self) -> anyhow::Result<Arc<dyn Backend>> {
        Ok(Arc::new(MemoryBackend::new()))
    }
}

/// In-process backend; takes no configuration.
impl Default for MemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryBackend {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAP);
        Self {
            inner: Arc::new(RwLock::new(Inner {
                rev: 1,
                compact_rev: 0,
                kvs: BTreeMap::new(),
                compacted: BTreeMap::new(),
                history: BTreeMap::new(),
            })),
            leases: Arc::new(RwLock::new(HashMap::new())),
            next_lease: Arc::new(AtomicI64::new(1)),
            tx,
        }
    }

    fn publish(g: &mut Inner, tx: &broadcast::Sender<Vec<Event>>, events: Vec<Event>) {
        g.history
            .entry(g.rev)
            .or_default()
            .extend(events.iter().cloned());
        let _ = tx.send(events);
    }

    fn check_range(g: &Inner, range: &ObservedRange) -> Result<()> {
        let mut opts = range.opts.clone();
        opts.revision = 0;
        let (_, kvs, count) =
            Self::list_locked(g, &range.prefix, range.range_end.as_deref(), opts)?;
        range.revalidate(&kvs, count)
    }

    /// Guard a historical read: reject compacted revisions and reads past
    /// the current revision. Returns the live revision for the snapshot.
    fn check_readable(g: &Inner, revision: Revision) -> Result<Revision> {
        if revision > 0 && revision < g.compact_rev {
            return Err(Error::Compacted {
                requested: revision,
                compacted: g.compact_rev,
            });
        }
        if revision > g.rev {
            return Err(Error::FutureRev {
                requested: revision,
                current: g.rev,
            });
        }
        Ok(g.rev)
    }

    /// Replay the post-compaction event log over the compacted snapshot so
    /// a historical read observes exactly the keys live at `revision`.
    fn replay_history(
        g: &Inner,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        revision: Revision,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> BTreeMap<Bytes, KeyValue> {
        let mut snapshot = BTreeMap::new();
        snapshot.extend(
            g.compacted
                .range::<[u8], _>(bounds)
                .map(|(k, v)| (k.clone(), v.clone())),
        );
        // Empty when reading exactly at the compaction revision (the range
        // would start past its end).
        if g.compact_rev < revision {
            for events in g
                .history
                .range((g.compact_rev + 1)..=revision)
                .map(|(_, v)| v)
            {
                for event in events
                    .iter()
                    .filter(|e| in_range(&e.key, prefix, range_end))
                {
                    if let Some(kv) = &event.kv {
                        snapshot.insert(event.key.clone(), kv.clone());
                    } else {
                        snapshot.remove(event.key.as_ref());
                    }
                }
            }
        }
        snapshot
    }

    fn list_locked(
        g: &Inner,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        opts: ListOptions,
    ) -> Result<(Revision, Vec<KeyValue>, i64)> {
        let rev = Self::check_readable(g, opts.revision)?;
        let upper = match range_end {
            None | Some([]) => Included(prefix),
            Some([0]) => Unbounded,
            Some(end) if end > prefix => Excluded(end),
            Some(_) => return Ok((rev, Vec::new(), 0)),
        };
        let bounds = (Included(prefix), upper);
        let owned;
        let values = if opts.revision <= 0 || opts.revision == rev {
            &g.kvs
        } else {
            owned = Self::replay_history(g, prefix, range_end, opts.revision, bounds);
            &owned
        };
        let project = |kv: &KeyValue| {
            if opts.keys_only {
                KeyValue {
                    value: Bytes::new(),
                    ..kv.clone()
                }
            } else {
                kv.clone()
            }
        };
        if matches!(range_end, None | Some([])) {
            // Point reads always return the row, even for count_only: the
            // caller records the point observation from it, then drops the
            // rows (mirrors the SQL backends' point snapshot).
            let kv = values.get(prefix);
            let out: Vec<KeyValue> = kv.into_iter().map(project).collect();
            return Ok((rev, out, i64::from(kv.is_some())));
        }
        let mut rows = values.range::<[u8], _>(bounds);
        if opts.count_only {
            return Ok((rev, Vec::new(), rows.count() as i64));
        }
        let limit = if opts.limit > 0 {
            usize::try_from(opts.limit).unwrap_or(usize::MAX)
        } else {
            usize::MAX
        };
        let out: Vec<_> = rows
            .by_ref()
            .take(limit)
            .map(|(_, kv)| project(kv))
            .collect();
        let count = (out.len() + rows.count()) as i64;
        Ok((rev, out, count))
    }
}

#[async_trait]
impl Backend for MemoryBackend {
    async fn current_revision(&self) -> Revision {
        self.inner.read().await.rev
    }

    async fn initialize(&self) -> Result<()> {
        Ok(())
    }

    async fn commit(&self, reads: ReadSet, events: Vec<Event>) -> Result<Revision> {
        let mut g = self.inner.write().await;
        for (key, expected) in &reads.points {
            let current = g.kvs.get(key.as_ref()).map(|kv| kv.mod_revision);
            if current != *expected {
                return Err(Error::Conflict);
            }
        }
        for range in &reads.ranges {
            Self::check_range(&g, range)?;
        }
        if events.is_empty() {
            return Ok(g.rev);
        }
        let fresh = g.rev + 1;
        let mut rebased = Vec::with_capacity(events.len());
        for mut event in events {
            let staged = event.revision;
            event.revision = fresh;
            if let Some(kv) = event.kv.as_mut() {
                kv.mod_revision = fresh;
                if kv.create_revision == staged {
                    kv.create_revision = fresh;
                }
                g.kvs.insert(event.key.clone(), kv.clone());
            } else {
                g.kvs.remove(event.key.as_ref());
            }
            rebased.push(event);
        }
        g.rev = fresh;
        Self::publish(&mut g, &self.tx, rebased);
        Ok(fresh)
    }

    async fn list(
        &self,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        opts: ListOptions,
    ) -> Result<(Revision, Vec<KeyValue>, i64)> {
        let g = self.inner.read().await;
        Self::list_locked(&g, prefix, range_end, opts)
    }

    async fn compact(&self, revision: Revision) -> Result<Revision> {
        let mut g = self.inner.write().await;
        if revision > g.rev {
            return Err(Error::FutureRev {
                requested: revision,
                current: g.rev,
            });
        }
        if revision <= g.compact_rev {
            return Err(Error::Compacted {
                requested: revision,
                compacted: g.compact_rev,
            });
        }
        // Drain only revisions that actually hold events instead of stepping
        // one by one over a possibly huge sparse gap.
        let stale: Vec<Revision> = g
            .history
            .range((g.compact_rev + 1)..=revision)
            .map(|(r, _)| *r)
            .collect();
        for r in stale {
            if let Some(events) = g.history.remove(&r) {
                for event in events {
                    if let Some(kv) = event.kv {
                        g.compacted.insert(event.key, kv);
                    } else {
                        g.compacted.remove(event.key.as_ref());
                    }
                }
            }
        }
        g.compact_rev = revision;
        Ok(g.rev)
    }

    async fn db_size(&self) -> i64 {
        let g = self.inner.read().await;
        g.kvs
            .iter()
            .map(|(k, v)| (k.len() + v.value.len()) as i64)
            .sum()
    }

    async fn storage_stats(&self) -> Result<crate::backend::StorageStats> {
        let g = self.inner.read().await;
        let live = g.kvs.len() as i64;
        let history_events: i64 = g.history.values().map(|v| v.len() as i64).sum();
        // SQL counts one row per event plus one live row per key; mirror
        // that shape here so the series moves the same way on write,
        // delete, and compact in tests.
        let history_rows = live + history_events + g.compacted.len() as i64;
        let mut oldest = g.rev;
        for kv in g.kvs.values() {
            oldest = oldest.min(kv.mod_revision);
        }
        for r in g.history.keys() {
            oldest = oldest.min(*r);
        }
        for kv in g.compacted.values() {
            oldest = oldest.min(kv.mod_revision);
        }
        Ok(crate::backend::StorageStats {
            history_rows,
            live_keys: live,
            current_revision: g.rev,
            compacted_revision: g.compact_rev,
            oldest_revision: oldest.max(1),
        })
    }

    async fn events(&self, from: Revision, to: Revision) -> Result<Vec<Event>> {
        let g = self.inner.read().await;
        if from <= g.compact_rev {
            return Err(Error::Compacted {
                requested: from,
                compacted: g.compact_rev,
            });
        }
        let mut out = Vec::new();
        let hi = to.min(g.rev);
        for (_, evs) in g.history.range(from.max(1)..=hi) {
            out.extend(evs.iter().cloned());
        }
        Ok(out)
    }

    fn subscribe(&self) -> broadcast::Receiver<Vec<Event>> {
        self.tx.subscribe()
    }

    async fn lease_grant(&self, ttl: i64, requested: LeaseId, now_ms: u64) -> Result<LeaseId> {
        let id = if requested != 0 {
            requested
        } else {
            self.next_lease.fetch_add(1, Ordering::Relaxed)
        };
        self.leases.write().await.insert(
            id,
            LeaseState {
                granted_ttl: ttl,
                expires_at_ms: LeaseState::deadline(ttl, now_ms),
                keys: Vec::new(),
            },
        );
        Ok(id)
    }

    async fn lease_lookup(&self, id: LeaseId) -> Result<Option<LeaseState>> {
        Ok(self.leases.read().await.get(&id).cloned())
    }

    async fn lease_keepalive(&self, id: LeaseId, now_ms: u64) -> Result<Option<i64>> {
        Ok(self.leases.write().await.get_mut(&id).map(|e| {
            e.expires_at_ms = LeaseState::deadline(e.granted_ttl, now_ms);
            e.granted_ttl
        }))
    }

    async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> Result<bool> {
        Ok(match self.leases.write().await.get_mut(&id) {
            Some(e) => {
                if !e.keys.contains(&key) {
                    e.keys.push(key);
                }
                true
            }
            None => false,
        })
    }

    async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> Result<()> {
        if let Some(e) = self.leases.write().await.get_mut(&id) {
            e.keys.retain(|k| k != key);
        }
        Ok(())
    }

    async fn lease_take_expired(&self, now_ms: u64) -> Result<Vec<(LeaseId, Vec<Vec<u8>>)>> {
        let mut leases = self.leases.write().await;
        let expired: Vec<LeaseId> = leases
            .iter()
            .filter(|(_, e)| e.expires_at_ms <= now_ms)
            .map(|(id, _)| *id)
            .collect();
        Ok(expired
            .into_iter()
            .filter_map(|id| leases.remove(&id).map(|e| (id, e.keys)))
            .collect())
    }

    async fn lease_revoke(&self, id: LeaseId) -> Result<Vec<Vec<u8>>> {
        Ok(self
            .leases
            .write()
            .await
            .remove(&id)
            .map(|e| e.keys)
            .unwrap_or_default())
    }

    async fn lease_ids(&self) -> Result<Vec<LeaseId>> {
        Ok(self.leases.read().await.keys().copied().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::PutOneRequest;

    /// Test-only single-key writes over `commit`.
    pub(super) async fn put(b: &MemoryBackend, key: &[u8], value: &[u8]) -> Revision {
        let key = Bytes::copy_from_slice(key);
        let revision = b.current_revision().await + 1;
        b.commit(
            ReadSet {
                points: vec![(key.clone(), None)],
                ranges: Vec::new(),
            },
            vec![Event {
                revision,
                key: key.clone(),
                deleted: false,
                kv: Some(KeyValue {
                    key,
                    value: Bytes::copy_from_slice(value),
                    create_revision: revision,
                    mod_revision: revision,
                    version: 1,
                    lease: 0,
                }),
                prev_kv: None,
            }],
        )
        .await
        .unwrap()
    }

    pub(super) async fn update(b: &MemoryBackend, key: &[u8], value: &[u8]) -> Revision {
        let (_, prev) = get(b, key, 0).await;
        let prev = prev.unwrap();
        let key = Bytes::copy_from_slice(key);
        let revision = b.current_revision().await + 1;
        b.commit(
            ReadSet {
                points: vec![(key.clone(), Some(prev.mod_revision))],
                ranges: Vec::new(),
            },
            vec![Event {
                revision,
                key: key.clone(),
                deleted: false,
                kv: Some(KeyValue {
                    key,
                    value: Bytes::copy_from_slice(value),
                    create_revision: prev.create_revision,
                    mod_revision: revision,
                    version: prev.version + 1,
                    lease: 0,
                }),
                prev_kv: Some(prev),
            }],
        )
        .await
        .unwrap()
    }

    pub(super) async fn del(b: &MemoryBackend, key: &[u8]) {
        let (_, prev) = get(b, key, 0).await;
        if let Some(prev) = prev {
            let key = Bytes::copy_from_slice(key);
            let revision = b.current_revision().await + 1;
            b.commit(
                ReadSet {
                    points: vec![(key.clone(), Some(prev.mod_revision))],
                    ranges: Vec::new(),
                },
                vec![Event {
                    revision,
                    key,
                    deleted: true,
                    kv: None,
                    prev_kv: Some(prev),
                }],
            )
            .await
            .unwrap();
        }
    }

    pub(super) async fn get(
        b: &MemoryBackend,
        key: &[u8],
        rev: Revision,
    ) -> (Revision, Option<KeyValue>) {
        let (cur, rows, _) = b
            .list(
                key,
                None,
                ListOptions {
                    revision: rev,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        (cur, rows.into_iter().next())
    }

    /// The default `put_one`/`delete_one` (fetch-then-commit) on the
    /// in-memory backend: the same contract the SQL overrides fold into
    /// one commit unit.
    #[tokio::test]
    async fn unary_one() {
        let b = MemoryBackend::new();
        let r1 = b
            .put_one(PutOneRequest {
                key: Bytes::from("u"),
                value: Bytes::from("v1"),
                lease: 0,
                ignore_value: false,
                ignore_lease: false,
                want_prev_kv: true,
            })
            .await
            .unwrap();
        assert!(r1.prev_kv.is_none());
        let r2 = b
            .put_one(PutOneRequest {
                key: Bytes::from("u"),
                value: Bytes::from("v2"),
                lease: 0,
                ignore_value: true,
                ignore_lease: false,
                want_prev_kv: true,
            })
            .await
            .unwrap();
        // `ignore_value` keeps the predecessor's value.
        assert_eq!(r2.prev_kv.unwrap().value, Bytes::from("v1"));
        let (_, kv) = get(&b, b"u", 0).await;
        assert_eq!(kv.unwrap().value, Bytes::from("v1"));
        assert!(r2.revision > r1.revision);
        // Ignore flags on a missing key are invalid.
        let err = b
            .put_one(PutOneRequest {
                key: Bytes::from("absent"),
                value: Bytes::from("v"),
                lease: 0,
                ignore_value: true,
                ignore_lease: false,
                want_prev_kv: false,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)));
        let d1 = b.delete_one(Bytes::from("u"), true).await.unwrap();
        assert!(d1.deleted);
        assert!(d1.prev_kv.is_some());
        let d2 = b.delete_one(Bytes::from("u"), false).await.unwrap();
        assert!(!d2.deleted);
        assert!(d2.prev_kv.is_none());
    }

    #[tokio::test]
    async fn crud() {
        let b = MemoryBackend::new();
        let r1 = put(&b, b"a", b"1").await;
        assert!(r1 > 1);
        let (_, kv) = get(&b, b"a", 0).await;
        assert_eq!(kv.unwrap().value, Bytes::from("1"));
        update(&b, b"a", b"2").await;
        let (_, kvs, count) = b.list(b"a", None, ListOptions::default()).await.unwrap();
        assert_eq!(count, 1);
        assert_eq!(kvs[0].value, Bytes::from("2"));
        // prefix convention checks
        let (_, kvs_all, _) = b
            .list(b"a", Some(&[0u8]), ListOptions::default())
            .await
            .unwrap();
        assert_eq!(kvs_all.len(), 1);
        del(&b, b"a").await;
        let (_, kv) = get(&b, b"a", 0).await;
        assert!(kv.is_none());
    }

    #[tokio::test]
    async fn ordered_ranges_preserve_etcd_bounds() {
        let b = MemoryBackend::new();
        for key in [b"\xff".as_slice(), b"a\0", b"b", b"a"] {
            put(&b, key, b"value").await;
        }
        for (start, end, expected) in [
            (b"a".as_slice(), None, vec![b"a".as_slice()]),
            (b"a", Some(b"".as_slice()), vec![b"a".as_slice()]),
            (b"a", Some(b"b".as_slice()), vec![b"a".as_slice(), b"a\0"]),
            (b"b", Some(b"\0".as_slice()), vec![b"b".as_slice(), b"\xff"]),
            (b"b", Some(b"b".as_slice()), vec![]),
            (b"b", Some(b"a".as_slice()), vec![]),
        ] {
            let (_, kvs, count) = b.list(start, end, ListOptions::default()).await.unwrap();
            let keys: Vec<_> = kvs.iter().map(|kv| kv.key.as_ref()).collect();
            assert_eq!(keys, expected);
            assert_eq!(count as usize, expected.len());
        }
    }

    #[tokio::test]
    async fn historical_range_keeps_order_and_count_with_limit() {
        let b = MemoryBackend::new();
        put(&b, b"a", b"old").await;
        let point = put(&b, b"b", b"other").await;
        b.compact(point).await.unwrap();
        del(&b, b"a").await;
        let (_, kvs, count) = b
            .list(
                b"a",
                Some(b"c"),
                ListOptions {
                    revision: point,
                    limit: 1,
                    keys_only: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(kvs.len(), 1);
        assert_eq!(kvs[0].key.as_ref(), b"a");
        assert!(kvs[0].value.is_empty());
    }

    #[tokio::test]
    async fn storage_stats_track_write_delete_compact() {
        use crate::backend::StorageStats;

        let b = MemoryBackend::new();
        let empty = StorageStats {
            history_rows: 0,
            live_keys: 0,
            current_revision: 1,
            compacted_revision: 0,
            oldest_revision: 1,
        };
        assert_eq!(b.storage_stats().await.unwrap(), empty);
        put(&b, b"a", b"1").await;
        put(&b, b"b", b"1").await;
        let stats = b.storage_stats().await.unwrap();
        assert_eq!(stats.live_keys, 2);
        assert_eq!(stats.history_rows, 4);
        assert_eq!(stats.current_revision, 3);
        del(&b, b"a").await;
        let stats = b.storage_stats().await.unwrap();
        assert_eq!(stats.live_keys, 1);
        assert_eq!(stats.history_rows, 4);
        b.compact(stats.current_revision).await.unwrap();
        let stats = b.storage_stats().await.unwrap();
        assert_eq!(stats.live_keys, 1);
        assert_eq!(stats.history_rows, 2);
        assert_eq!(stats.compacted_revision, stats.current_revision);
        assert_eq!(stats.oldest_revision, 3);
    }

    #[tokio::test]
    async fn history_and_compact() {
        let b = MemoryBackend::new();
        put(&b, b"k", b"v1").await;
        let r2 = update(&b, b"k", b"v2").await;
        let (_, kv) = get(&b, b"k", r2 - 1).await;
        assert_eq!(kv.unwrap().value, Bytes::from("v1"));
        b.compact(r2).await.unwrap();
        assert!(
            b.list(
                b"k",
                None,
                ListOptions {
                    revision: r2 - 1,
                    ..Default::default()
                },
            )
            .await
            .is_err()
        );
        assert!(b.events(r2 - 1, r2).await.is_err());
    }
}

#[cfg(test)]
mod coverage_tests {
    use super::*;
    use crate::backend::ObservedRange;

    #[tokio::test]
    async fn factory_and_default() {
        let f = MemoryFactory;
        assert_eq!(f.name(), "memory");
        let b = f.build().unwrap();
        b.initialize().await.unwrap();
        let d = MemoryBackend::default();
        assert_eq!(d.db_size().await, 0);
    }

    #[tokio::test]
    async fn future_revision_and_counts() {
        let b = MemoryBackend::new();
        super::tests::put(&b, b"a", b"1").await;
        let err = b
            .list(
                b"a",
                None,
                ListOptions {
                    revision: 99,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::FutureRev { .. }));
        // Point count-only returns the row (the KV layer records the
        // point observation from it, then drops the rows); range
        // count-only returns none.
        let (rev, rows, count) = b
            .list(
                b"a",
                None,
                ListOptions {
                    count_only: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(rows.len() == 1 && count == 1 && rev > 1);
        let (_, rows, count) = b
            .list(
                b"a",
                Some(&[0u8]),
                ListOptions {
                    count_only: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(rows.is_empty() && count == 1);
        assert!(b.db_size().await > 0);
    }

    #[tokio::test]
    async fn historical_delete_replay_and_compacted_events() {
        let b = MemoryBackend::new();
        super::tests::put(&b, b"a", b"1").await;
        let r2 = b.current_revision().await;
        b.compact(r2).await.unwrap();
        // Reading exactly at the compaction revision needs no replay.
        let (_, kv) = super::tests::get(&b, b"a", r2).await;
        assert_eq!(kv.unwrap().value, Bytes::from("1"));
        // A delete after compaction is replayed out of the compacted
        // snapshot for historical reads past the compaction revision.
        super::tests::put(&b, b"b", b"1").await;
        super::tests::del(&b, b"a").await;
        let del_rev = b.current_revision().await;
        super::tests::put(&b, b"c", b"1").await;
        let (_, kv) = super::tests::get(&b, b"a", del_rev).await;
        assert!(kv.is_none());
        let (_, kv) = super::tests::get(&b, b"b", del_rev).await;
        assert_eq!(kv.unwrap().value, Bytes::from("1"));
        let err = b.events(r2 - 1, r2).await.unwrap_err();
        assert!(matches!(err, Error::Compacted { .. }));
    }

    #[tokio::test]
    async fn range_commit_guards_snapshot() {
        use crate::backend::Backend as _;
        let b = MemoryBackend::new();
        super::tests::put(&b, b"r/a", b"1").await;
        super::tests::put(&b, b"r/b", b"2").await;
        let (_, kvs, count) = b
            .list(b"r/", Some(&[0u8]), ListOptions::default())
            .await
            .unwrap();
        let observed = ObservedRange {
            prefix: Bytes::from("r/"),
            range_end: Some(Bytes::copy_from_slice(&[0u8])),
            opts: ListOptions::default(),
            observed: kvs
                .iter()
                .map(|kv| (kv.key.clone(), kv.mod_revision))
                .collect(),
            count,
        };
        let reads = ReadSet {
            points: Vec::new(),
            ranges: vec![observed.clone()],
        };
        b.commit(reads, vec![]).await.unwrap();
        // Moving a key under the observed range conflicts.
        super::tests::update(&b, b"r/a", b"3").await;
        let reads = ReadSet {
            points: Vec::new(),
            ranges: vec![observed],
        };
        let err = b.commit(reads, vec![]).await.unwrap_err();
        assert!(matches!(err, Error::Conflict));
    }
}
