//! Storage contract for the etcd-compatible MVCC layer.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::broadcast;

use crate::error::{Error, Result};
pub type Revision = i64;
pub use crate::error::LeaseId;

/// Mutual exclusion between user writes and lease expiry/revoke.
/// Owned by the server and shared by the RPC services and `LeaseManager`;
/// storage-level serialization additionally lives in each `Backend`.
pub type CommitLock = Arc<tokio::sync::Mutex<()>>;

/// Durable lease record. `expires_at_ms` is wall-clock milliseconds since
/// the UNIX epoch, so deadlines survive restarts and are comparable across
/// nodes. `keys` are the names attached since the last grant; they are
/// verified against the live rows before any delete, so a key that moved
/// to another lease (or away) is never removed.
#[derive(Debug, Clone, PartialEq)]
pub struct LeaseState {
    pub granted_ttl: i64,
    pub expires_at_ms: u64,
    pub keys: Vec<Vec<u8>>,
}

impl LeaseState {
    /// Wall-clock deadline for `ttl` seconds from `now_ms`.
    pub fn deadline(ttl: i64, now_ms: u64) -> u64 {
        now_ms.saturating_add((ttl.max(0) as u64).saturating_mul(1000))
    }
}

/// Capacity of each backend's watch broadcast channel.
pub const BROADCAST_CAP: usize = 1024;

/// Single-member cluster identity (k8s apiserver health/discovery only).
pub const CLUSTER_ID: u64 = 0x7269_6e65_0000_0001;
pub const MEMBER_ID: u64 = 0x7269_6e65_0000_0002;
/// Pinned so k8s apiserver health checks accept `Status.version`.
pub const VERSION: &str = "3.5.0";

pub fn header(revision: Revision) -> crate::etcdserverpb::ResponseHeader {
    crate::etcdserverpb::ResponseHeader {
        cluster_id: CLUSTER_ID,
        member_id: MEMBER_ID,
        revision,
        raft_term: 0,
    }
}

/// Etcd range predicate: empty end = single key, `[0]` = `>= key`, else `[key, end)`.
pub fn in_range(key: &[u8], start: &[u8], end: Option<&[u8]>) -> bool {
    match end {
        None | Some([]) => key == start,
        Some([0]) => key >= start,
        Some(end) => key >= start && key < end,
    }
}

#[derive(Debug, Clone)]
pub struct KeyValue {
    pub key: Bytes,
    pub value: Bytes,
    pub create_revision: Revision,
    pub mod_revision: Revision,
    pub version: i64,
    pub lease: LeaseId,
}

#[derive(Debug, Clone)]
pub struct Event {
    pub revision: Revision,
    pub key: Bytes,
    /// true = delete event
    pub deleted: bool,
    /// State after the event (None for deletes).
    pub kv: Option<KeyValue>,
    /// State before the event.
    pub prev_kv: Option<KeyValue>,
}

/// Unconditional single-key put for [`Backend::put_one`]: everything the KV
/// layer would otherwise fetch first (predecessor value/lease for the
/// ignore flags, lease existence) is resolved inside the commit unit.
#[derive(Debug, Clone)]
pub struct PutOneRequest {
    pub key: Bytes,
    pub value: Bytes,
    pub lease: LeaseId,
    pub ignore_value: bool,
    pub ignore_lease: bool,
    /// Return the predecessor (for `Put --prev-kv` responses).
    pub want_prev_kv: bool,
}

/// Outcome of [`Backend::put_one`]: the assigned revision plus the
/// predecessor when requested (and present).
#[derive(Debug, Clone)]
pub struct PutOneResponse {
    pub revision: Revision,
    pub prev_kv: Option<KeyValue>,
}

/// Outcome of [`Backend::delete_one`]: the assigned (or current, when the
/// key was missing) revision, whether a tombstone was stored, and the
/// predecessor when requested (and present).
#[derive(Debug, Clone)]
pub struct DeleteOneResponse {
    pub revision: Revision,
    pub deleted: bool,
    pub prev_kv: Option<KeyValue>,
}

#[derive(Debug, Clone, Default)]
pub struct ListOptions {
    pub revision: Revision,
    pub limit: i64,
    pub keys_only: bool,
    pub count_only: bool,
}

/// Point and range reads a transaction observed at its base state.
///
/// `commit` revalidates these under the database commit lock and rejects the
/// batch with [`crate::error::Error::Conflict`] when any of them moved.
/// Reads performed to fetch a write predecessor (unconditional `Put`/`Delete`)
/// are deliberately *not* recorded: they are rebased onto the newest state
/// instead of conflicting.
#[derive(Debug, Clone, Default)]
pub struct ReadSet {
    /// Single-key reads: key plus the observed live `mod_revision`
    /// (`None` when the key was absent). First observation wins.
    pub points: Vec<(Bytes, Option<Revision>)>,
    /// Range reads with the backend-level result snapshot.
    pub ranges: Vec<ObservedRange>,
}

/// One backend-level range read inside a transaction.
#[derive(Debug, Clone)]
pub struct ObservedRange {
    pub prefix: Bytes,
    pub range_end: Option<Bytes>,
    pub opts: ListOptions,
    /// Backend-level rows before any overlay, in returned order.
    pub observed: Vec<(Bytes, Revision)>,
    /// Full count before limiting.
    pub count: i64,
}

impl ObservedRange {
    /// True when a fresh backend-level read still shows the same snapshot.
    pub fn matches_snapshot(&self, kvs: &[(Bytes, Revision)], count: i64) -> bool {
        count == self.count
            && kvs.len() == self.observed.len()
            && kvs
                .iter()
                .zip(self.observed.iter())
                .all(|((k, r), (ek, er))| k == ek && r == er)
    }

    /// Reject with [`crate::error::Error::Conflict`] when a fresh
    /// backend-level read no longer shows the recorded snapshot.
    pub fn revalidate(&self, kvs: &[KeyValue], count: i64) -> Result<()> {
        let snapshot: Vec<(Bytes, Revision)> = kvs
            .iter()
            .map(|kv| (kv.key.clone(), kv.mod_revision))
            .collect();
        if self.matches_snapshot(&snapshot, count) {
            Ok(())
        } else {
            Err(crate::error::Error::Conflict)
        }
    }
}

#[async_trait]
pub trait Backend: Send + Sync + 'static {
    async fn current_revision(&self) -> Revision;

    async fn initialize(&self) -> Result<()>;

    /// Validate `reads` under the commit lock, then store and publish `events`
    /// at a freshly assigned revision (`MAX(revision) + 1`). Returns that new
    /// revision so callers can rewrite response headers staged at `base + 1`.
    /// A moved read is an optimistic-concurrency conflict, never a backend
    /// error. An empty `events` batch still validates `reads` and returns the
    /// current revision. Dropping the returned future can never leave storage
    /// or watch publication incomplete.
    async fn commit(&self, reads: ReadSet, events: Vec<Event>) -> Result<Revision>;

    /// Commit several request batches in one commit unit, assigning successive
    /// revisions in input order. Per-request outcomes stay isolated: a
    /// conflict fails only its own request, while a hard failure fails every
    /// request staged in the unit. The default runs one [`commit`](Self::commit)
    /// per batch; backends with a real commit unit override this to share it.
    async fn commit_batch(&self, batches: Vec<(ReadSet, Vec<Event>)>) -> Vec<Result<Revision>> {
        let mut out = Vec::with_capacity(batches.len());
        for (reads, events) in batches {
            out.push(self.commit(reads, events).await);
        }
        out
    }

    /// Whether the KV layer may route solo unary writes through
    /// [`put_one`](Self::put_one)/[`delete_one`](Self::delete_one).
    /// Backends whose solo commit already runs in fewer round trips
    /// than the one-unit override (reached through the normal solo
    /// path) return `false` to keep the existing route. Defaults to
    /// `true`.
    fn supports_fast_one(&self) -> bool {
        true
    }

    /// Unconditional single-key put in one commit unit: predecessor fetch,
    /// validation, write, and lease transitions share the unit.
    /// Unconditional means last-writer-wins: no read set is recorded and a
    /// concurrently moved predecessor never conflicts (it links onto the
    /// latest state instead), unlike [`commit`](Self::commit)'s optimistic
    /// guards. One commit unit is the contract — not one backend round
    /// trip: the SQLite override still takes several round trips inside
    /// its unit, and Oracle stays on its existing solo path behind the
    /// gate, so no current backend folds this into a single round trip.
    /// The default instead composes [`list`](Self::list),
    /// [`commit`](Self::commit) and the lease primitives — the same round
    /// trips as the KV layer's fetch-then-commit flow, kept for uniform
    /// routing and lease semantics; it still skips the group machinery (no
    /// linger, no batching). Either way the commit step carries `commit`'s
    /// cancel-safety. The default is not detached (unlike the SQL
    /// overrides): dropping it between the commit and the lease steps
    /// leaves a committed write whose lease steps never run — best-effort
    /// like the KV layer's existing post-commit lease handling (a lease
    /// failure surfaces but never unpublishes the write).
    async fn put_one(&self, req: PutOneRequest) -> Result<PutOneResponse> {
        self.validate_key(&req.key)?;
        let (_, rows, _) = self.list(&req.key, None, ListOptions::default()).await?;
        let prev = rows.into_iter().next();
        let (value, lease) = match (req.ignore_value, req.ignore_lease) {
            (false, false) => (req.value, req.lease),
            _ => {
                let Some(p) = &prev else {
                    return Err(Error::InvalidArgument(
                        "etcdserver: ignore_value/ignore_lease on missing key".into(),
                    ));
                };
                (
                    if req.ignore_value {
                        p.value.clone()
                    } else {
                        req.value
                    },
                    if req.ignore_lease { p.lease } else { req.lease },
                )
            }
        };
        if lease != 0 && self.lease_lookup(lease).await?.is_none() {
            return Err(Error::LeaseNotFound(lease));
        }
        let revision = self.current_revision().await + 1;
        let key = req.key.clone();
        let event = Event {
            revision,
            key: key.clone(),
            deleted: false,
            kv: Some(KeyValue {
                key,
                value,
                lease,
                mod_revision: revision,
                create_revision: prev.as_ref().map_or(revision, |kv| kv.create_revision),
                version: prev.as_ref().map_or(1, |kv| kv.version + 1),
            }),
            prev_kv: prev.clone(),
        };
        let old_lease = prev.as_ref().map_or(0, |kv| kv.lease);
        let fresh = self.commit(ReadSet::default(), vec![event]).await?;
        if old_lease != 0 {
            self.lease_detach(old_lease, &req.key).await?;
        }
        if lease != 0 && !self.lease_attach(lease, req.key.to_vec()).await? {
            return Err(Error::LeaseNotFound(lease));
        }
        Ok(PutOneResponse {
            revision: fresh,
            prev_kv: req.want_prev_kv.then_some(prev).flatten(),
        })
    }

    /// Unconditional single-key delete in one commit unit, mirroring
    /// [`put_one`](Self::put_one): predecessor fetch, tombstone write, and
    /// lease detach share the unit. A missing key is a no-op reporting
    /// `deleted: false` (no tombstone is stored), exactly like the
    /// fetch-then-commit flow. The default composes the same primitives
    /// without a unit (same drop story as `put_one`); backends with a real
    /// commit unit override this to fold them into one commit unit.
    async fn delete_one(&self, key: Bytes, want_prev_kv: bool) -> Result<DeleteOneResponse> {
        self.validate_key(&key)?;
        let (_, rows, _) = self.list(&key, None, ListOptions::default()).await?;
        let Some(prev) = rows.into_iter().next() else {
            return Ok(DeleteOneResponse {
                revision: self.current_revision().await,
                deleted: false,
                prev_kv: None,
            });
        };
        let revision = self.current_revision().await + 1;
        let old_lease = prev.lease;
        let fresh = self
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision,
                    key: Bytes::copy_from_slice(&key),
                    deleted: true,
                    kv: None,
                    prev_kv: Some(prev.clone()),
                }],
            )
            .await?;
        if old_lease != 0 {
            self.lease_detach(old_lease, &key).await?;
        }
        Ok(DeleteOneResponse {
            revision: fresh,
            deleted: true,
            prev_kv: want_prev_kv.then_some(prev),
        })
    }

    /// Return keys in ascending key order and the full count before limiting.
    ///
    /// Projection contract: `keys_only` strips values, `count_only` drops
    /// the response rows — except that a *point* read (`range_end` empty)
    /// always returns its row even for `count_only`. The caller records the
    /// point observation from that row (recording absence for an existing
    /// key would conflict spuriously at commit) and drops the rows itself.
    /// Range `count_only` returns no rows; the count still covers the full
    /// range before limiting.
    async fn list(
        &self,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        opts: ListOptions,
    ) -> Result<(Revision, Vec<KeyValue>, i64)>;
    async fn compact(&self, revision: Revision) -> Result<Revision>;
    async fn db_size(&self) -> i64;

    /// Capacity/history observability for `/metrics` and alerting.
    /// Implementations must not full-scan per call; exact in-process
    /// counters or O(1)/index-only engine stats (marked approximate in
    /// HELP when they are) are acceptable. Defaults are zeros so
    /// test-only fakes keep compiling.
    ///
    /// Fallible: a backend whose stats cannot be read reports `Err` and
    /// the scraper flags it, instead of serving defaults that look like a
    /// small healthy store.
    async fn storage_stats(&self) -> Result<StorageStats> {
        Ok(StorageStats::default())
    }

    /// Reject a key this backend cannot store. SQL backends refuse
    /// non-UTF-8 and overlong keys explicitly instead of mangling or
    /// colliding them; the in-memory backend keeps raw byte keys. Checked
    /// on every path that records a key: commits, lists, watch creates
    /// (key and range end), and lease attaches.
    fn validate_key(&self, _key: &[u8]) -> Result<()> {
        Ok(())
    }

    /// Events in [from, to] for watch replay.
    /// Returns `Error::Compacted` when `from` is at or below the compaction watermark.
    async fn events(&self, from: Revision, to: Revision) -> Result<Vec<Event>>;

    /// Committed events, grouped by revision.
    fn subscribe(&self) -> broadcast::Receiver<Vec<Event>>;

    /// Durably store a lease and return its id: `requested` when non-zero
    /// (replacing any previous lease under that id), otherwise a
    /// backend-unique id. The deadline is `now_ms` plus `ttl` seconds.
    /// Allocation and storage are atomic, so rival nodes never hand out
    /// the same id.
    async fn lease_grant(&self, ttl: i64, requested: LeaseId, now_ms: u64) -> Result<LeaseId>;
    /// Fetch one lease, if present.
    async fn lease_lookup(&self, id: LeaseId) -> Result<Option<LeaseState>>;
    /// Move a live lease's deadline out to `now_ms` plus its granted TTL.
    /// Returns the granted TTL, or `None` for an unknown lease.
    async fn lease_keepalive(&self, id: LeaseId, now_ms: u64) -> Result<Option<i64>>;
    /// Record `key` on a live lease. Returns false for an unknown lease.
    async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> Result<bool>;
    /// Forget `key` on a lease; a no-op when either is unknown.
    async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> Result<()>;
    /// Atomically drop every lease at or past its deadline and hand back
    /// their ids with attached keys, so rival expiry loops never work the
    /// same lease twice. Key deletion itself stays with the caller, which
    /// revalidates each key against the live rows first.
    async fn lease_take_expired(&self, now_ms: u64) -> Result<Vec<(LeaseId, Vec<Vec<u8>>)>>;
    /// Atomically drop one lease and hand back its attached keys
    /// (empty when the lease is unknown).
    async fn lease_revoke(&self, id: LeaseId) -> Result<Vec<Vec<u8>>>;
    /// Ids of all live leases.
    async fn lease_ids(&self) -> Result<Vec<LeaseId>>;
}

/// Point-in-time capacity/history numbers for `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageStats {
    /// Total rows in the event log (live + history).
    pub history_rows: i64,
    /// Currently live keys.
    pub live_keys: i64,
    /// Current revision (`MAX(created)`).
    pub current_revision: Revision,
    /// Compaction watermark.
    pub compacted_revision: Revision,
    /// Oldest retained revision (`MIN(created)`; 1 on a fresh table).
    pub oldest_revision: Revision,
}

/// Construction of one named [`Backend`] implementation.
///
/// Each storage crate provides a factory over its own CLI config struct
/// (a `clap::Args` derive); the server binary registers every compiled-in
/// factory and selects one via `--backend`. The [`name`](Self::name) is
/// both the selector and the unknown-backend error text, so flag values
/// can never drift from the implementations.
pub trait BackendFactory: Send + Sync {
    /// Backend identifier used with `--backend`.
    fn name(&self) -> &'static str;
    /// Build the backend (open files, connect). Does not provision the
    /// schema; call [`Backend::initialize`] afterwards.
    fn build(&self) -> anyhow::Result<Arc<dyn Backend>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_predicate_covers_bounds() {
        assert!(in_range(b"a", b"a", None));
        assert!(!in_range(b"b", b"a", None));
        assert!(in_range(b"b", b"a", Some(&[0])));
        assert!(!in_range(b"a", b"b", Some(&[0])));
        assert!(in_range(b"a", b"a", Some(b"c".as_slice())));
        assert!(!in_range(b"c", b"a", Some(b"c".as_slice())));
    }

    #[test]
    fn snapshot_match_rejects_moved_reads() {
        let observed = ObservedRange {
            prefix: Bytes::from("k"),
            range_end: None,
            opts: ListOptions::default(),
            observed: vec![(Bytes::from("k"), 2)],
            count: 1,
        };
        assert!(observed.matches_snapshot(&[(Bytes::from("k"), 2)], 1));
        assert!(!observed.matches_snapshot(&[(Bytes::from("k"), 3)], 1));
        assert!(!observed.matches_snapshot(&[(Bytes::from("k"), 2), (Bytes::from("x"), 1)], 2));
        assert!(!observed.matches_snapshot(&[], 0));
    }
}
