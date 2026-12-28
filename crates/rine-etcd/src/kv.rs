//! KV service: Range/Put/DeleteRange/Txn/Compact over any `Backend`.
//!
//! Txn implements full compare/branch/apply semantics (nested txn included),
//! so the k8s apiserver patterns (create/cas/delete/compact-on-key) work
//! alongside generic clients.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use bytes::Bytes;
use tokio::sync::{Mutex, OwnedMutexGuard, oneshot};

use crate::{
    backend::{
        Backend, CommitLock, Event, KeyValue, LeaseId, ListOptions, ObservedRange, PutOneRequest,
        ReadSet, Revision, header, in_range,
    },
    error::{Error, status_err},
    etcdserverpb::{
        CompactionRequest, CompactionResponse, Compare, DeleteRangeRequest, DeleteRangeResponse,
        PutRequest, PutResponse, RangeRequest, RangeResponse, RequestOp, ResponseOp, TxnRequest,
        TxnResponse,
        kv_server::Kv,
        range_request::{SortOrder, SortTarget},
        response_op::Response,
    },
    mvccpb,
};

const MAX_TXN_DEPTH: usize = 8;

struct WriteBatch {
    base: i64,
    reads: ReadSet,
    events: Vec<Event>,
}

impl WriteBatch {
    fn revision(&self) -> i64 {
        if self.events.is_empty() {
            self.base
        } else {
            self.base + 1
        }
    }

    fn push(&mut self, event: Event) -> Result<(), tonic::Status> {
        if self.events.iter().any(|e| e.key == event.key) {
            return Err(tonic::Status::invalid_argument(
                "etcdserver: duplicate key given in txn request",
            ));
        }
        self.events.push(event);
        Ok(())
    }

    /// Record a single-key read at the base state. Only the first observation
    /// of a key counts: later reads see this transaction's own staged writes.
    fn record_point(&mut self, key: &[u8], observed: Option<i64>) {
        if !self.reads.points.iter().any(|(k, _)| k.as_ref() == key) {
            self.reads
                .points
                .push((Bytes::copy_from_slice(key), observed));
        }
    }

    /// Record a range read at the base state (pre-overlay snapshot).
    fn record_range(
        &mut self,
        key: &[u8],
        end: Option<&[u8]>,
        opts: &ListOptions,
        kvs: &[KeyValue],
        count: i64,
    ) {
        self.reads.ranges.push(ObservedRange {
            prefix: Bytes::copy_from_slice(key),
            range_end: end.map(Bytes::copy_from_slice),
            opts: opts.clone(),
            observed: kvs
                .iter()
                .map(|kv| (kv.key.clone(), kv.mod_revision))
                .collect(),
            count,
        });
    }
}

#[derive(Clone)]
pub(crate) struct KvService {
    backend: Arc<dyn Backend>,
    writes: CommitLock,
    metrics: Arc<crate::http::Metrics>,
    /// Queue for write coalescing: each Put/DeleteRange/Txn enqueues here,
    /// and whoever acquires the commit lock drains everything pending into
    /// one group — built sequentially, committed in one backend unit.
    /// Contending writes batch; a solo write takes the exact previous path.
    pending: Arc<Mutex<VecDeque<PendingRpc>>>,
    /// Exponential moving average of group commit latency (microseconds).
    /// Drives the adaptive linger below: slow backends collect bigger
    /// groups, fast ones skip the wait entirely.
    commit_ema_us: Arc<AtomicU64>,
    /// Consecutive groups that stayed solo (size 1), saturating. While the
    /// workload shows no contention, the linger below stays off so a purely
    /// sequential writer pays nothing for grouping it never uses.
    solo_streak: Arc<AtomicUsize>,
    /// Validated `RINE_PREFETCH_WIDTH` (see [`MAX_PREFETCH_WIDTH`]): read
    /// once at construction so an over-ceiling value refuses the server at
    /// startup. A sweep restarts the server per point, so per-point env
    /// still applies without any per-round re-read.
    prefetch_width: usize,
}

/// One queued write RPC. Each is answered through its own channel, so
/// per-request responses (revision or error) stay isolated in a group.
enum PendingRpc {
    Put(
        PutRequest,
        oneshot::Sender<Result<PutResponse, tonic::Status>>,
    ),
    Delete(
        DeleteRangeRequest,
        oneshot::Sender<Result<DeleteRangeResponse, tonic::Status>>,
    ),
    Txn(
        TxnRequest,
        oneshot::Sender<Result<TxnResponse, tonic::Status>>,
    ),
}

impl PendingRpc {
    /// True once the client went away: answering is impossible, so the job
    /// must not be built or committed by a group that forms afterwards.
    /// Jobs already past the drain (in-flight builds/commits) still run to
    /// completion — only pre-drain cancellation is discarded.
    fn responder_closed(&self) -> bool {
        match self {
            PendingRpc::Put(_, respond) => respond.is_closed(),
            PendingRpc::Delete(_, respond) => respond.is_closed(),
            PendingRpc::Txn(_, respond) => respond.is_closed(),
        }
    }
}

/// One built group member: everything the commit needs plus the staged
/// response to retarget and the channel to answer.
enum BuiltJob {
    Put {
        batch: WriteBatch,
        response: PutResponse,
        respond: oneshot::Sender<Result<PutResponse, tonic::Status>>,
    },
    Delete {
        batch: WriteBatch,
        response: DeleteRangeResponse,
        respond: oneshot::Sender<Result<DeleteRangeResponse, tonic::Status>>,
    },
    Txn {
        req: TxnRequest,
        batch: WriteBatch,
        response: TxnResponse,
        respond: oneshot::Sender<Result<TxnResponse, tonic::Status>>,
    },
}

impl BuiltJob {
    fn batch(&self) -> &WriteBatch {
        match self {
            BuiltJob::Put { batch, .. } => batch,
            BuiltJob::Delete { batch, .. } => batch,
            BuiltJob::Txn { batch, .. } => batch,
        }
    }

    fn batch_mut(&mut self) -> &mut WriteBatch {
        match self {
            BuiltJob::Put { batch, .. } => batch,
            BuiltJob::Delete { batch, .. } => batch,
            BuiltJob::Txn { batch, .. } => batch,
        }
    }

    fn is_txn(&self) -> bool {
        matches!(self, BuiltJob::Txn { .. })
    }

    fn respond_err(self, status: tonic::Status) {
        match self {
            BuiltJob::Put { respond, .. } => {
                let _ = respond.send(Err(status));
            }
            BuiltJob::Delete { respond, .. } => {
                let _ = respond.send(Err(status));
            }
            BuiltJob::Txn { respond, .. } => {
                let _ = respond.send(Err(status));
            }
        }
    }
}

/// Hard ceiling for the `RINE_PREFETCH_WIDTH` measurement knob. A chunk
/// spawns one concurrent backend read per key, each holding a pooled
/// session on Oracle: an unbounded width lets a typo'd env fan a single
/// 512-key round into hundreds of concurrent sessions and convoy the pool.
/// The default (4) and the sweep range (2-8) sit far below this ceiling,
/// so hitting it is operator error, not tuning — hence loud refusal below
/// instead of a silent clamp that would hide the typo.
const MAX_PREFETCH_WIDTH: usize = 64;

/// Parse the `RINE_PREFETCH_WIDTH` override: a positive integer wins,
/// anything else (unset, unparsable, zero) keeps `default`. Values above
/// [`MAX_PREFETCH_WIDTH`] are an error instead of widening the pool
/// without bound. Pure for unit tests; the env read lives in
/// [`KvService::new`], so an over-ceiling value refuses the server at
/// startup instead of panicking mid-request.
fn parse_prefetch_width(raw: Option<&str>, default: usize) -> Result<usize, String> {
    let parsed = raw
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&w| w >= 1)
        .unwrap_or(default);
    if parsed <= MAX_PREFETCH_WIDTH {
        Ok(parsed)
    } else {
        Err(format!(
            "RINE_PREFETCH_WIDTH={parsed} exceeds maximum {MAX_PREFETCH_WIDTH} \
             (measurement knob: default {default}; values above the ceiling are rejected, not clamped)"
        ))
    }
}

/// Lease transitions of committed events: `(key, old lease, new lease)` for
/// every event whose lease changed.
fn lease_changes(events: &[Event]) -> Vec<(Bytes, LeaseId, LeaseId)> {
    events
        .iter()
        .filter_map(|event| {
            let old = event.prev_kv.as_ref().map_or(0, |kv| kv.lease);
            let new = event.kv.as_ref().map_or(0, |kv| kv.lease);
            (old != new).then(|| (event.key.clone(), old, new))
        })
        .collect()
}

impl KvService {
    pub fn new(
        backend: Arc<dyn Backend>,
        writes: CommitLock,
        metrics: Arc<crate::http::Metrics>,
    ) -> anyhow::Result<Self> {
        // The sweep knob is validated here — once per server startup — so
        // an over-ceiling value fails the startup loudly instead of
        // panicking on the first wide transaction mid-request.
        let prefetch_width = parse_prefetch_width(
            std::env::var("RINE_PREFETCH_WIDTH").ok().as_deref(),
            Self::PREFETCH_WIDTH,
        )
        .map_err(|msg| anyhow::anyhow!("{msg}"))?;
        Ok(Self {
            backend,
            writes,
            metrics,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            commit_ema_us: Arc::new(AtomicU64::new(0)),
            solo_streak: Arc::new(AtomicUsize::new(0)),
            prefetch_width,
        })
    }

    /// Linger before draining, scaled to recent commit latency (1/16th,
    /// capped): slow backends give late joiners time to queue while fast
    /// ones skip the wait entirely. The wait also stays off while recent
    /// groups show no contention at all, so a purely sequential writer
    /// never pays for batching it cannot use.
    const MAX_LINGER: std::time::Duration = std::time::Duration::from_millis(25);
    /// Solo groups in a row after which the linger disables itself.
    const SOLO_STREAK_DISABLE: usize = 4;

    fn linger_delay(&self) -> std::time::Duration {
        if self.solo_streak.load(Ordering::Relaxed) >= Self::SOLO_STREAK_DISABLE {
            return std::time::Duration::ZERO;
        }
        let ema_us = self.commit_ema_us.load(Ordering::Relaxed);
        let linger = std::time::Duration::from_micros(ema_us / 16);
        if linger < std::time::Duration::from_millis(1) {
            std::time::Duration::ZERO
        } else {
            linger.min(Self::MAX_LINGER)
        }
    }

    // ---- core handlers (shared by unary RPCs and Txn branches) ----

    async fn batch(&self) -> WriteBatch {
        WriteBatch {
            base: self.backend.current_revision().await,
            reads: ReadSet::default(),
            events: Vec::new(),
        }
    }

    /// Commit one batch and return the freshly assigned revision. Unrelated
    /// concurrent commits never fail us: only our own read set is revalidated.
    /// `Backend::commit` is cancel-safe, so a direct call suffices.
    async fn commit(&self, batch: WriteBatch) -> Result<i64, Error> {
        if batch.events.is_empty() {
            return Ok(self.backend.current_revision().await);
        }
        let changes = lease_changes(&batch.events);
        let start = std::time::Instant::now();
        let fresh = self.backend.commit(batch.reads, batch.events).await?;
        self.metrics.observe_commit(start.elapsed());
        self.apply_lease_vec(changes).await?;
        Ok(fresh)
    }

    /// Lease attach/detach for committed events. Runs after the commit
    /// resolves, both on the solo path and once per request in a group.
    /// A vanished `new` lease surfaces as `LeaseNotFound` — the same answer
    /// the unary fast lane (`put_one`) gives — instead of silently keeping
    /// a key bound to a dead lease. The write itself stays committed either
    /// way; only the RPC response changes. This also affects plain Txn
    /// traffic by construction: every grouped write funnels through here.
    async fn apply_lease_vec(&self, changes: Vec<(Bytes, LeaseId, LeaseId)>) -> Result<(), Error> {
        let mut first: Option<Error> = None;
        for (key, old, new) in changes {
            // Every change runs even when an earlier one failed: the kv
            // rows are already committed, so stopping early would leave a
            // later key bound with no expiry-deletion entry — a silent
            // leak. Only the first error surfaces; the write stays
            // committed either way.
            if old != 0 {
                let err = self.backend.lease_detach(old, &key).await.err();
                if first.is_none() {
                    first = err;
                }
            }
            if new != 0 {
                let err = match self.backend.lease_attach(new, key.to_vec()).await {
                    Ok(true) => None,
                    Ok(false) => Some(Error::LeaseNotFound(new)),
                    Err(e) => Some(e),
                };
                if first.is_none() {
                    first = err;
                }
            }
        }
        match first {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Rewrite staged (`base + 1`) header revisions with the assigned one.
    fn retarget(op: &mut ResponseOp, revision: i64) {
        let response = match op.response.as_mut() {
            Some(r) => r,
            None => return,
        };
        match response {
            Response::ResponseRange(r) => {
                if let Some(h) = r.header.as_mut() {
                    h.revision = revision;
                }
            }
            Response::ResponsePut(r) => {
                if let Some(h) = r.header.as_mut() {
                    h.revision = revision;
                }
            }
            Response::ResponseDeleteRange(r) => {
                if let Some(h) = r.header.as_mut() {
                    h.revision = revision;
                }
            }
            Response::ResponseTxn(t) => {
                if let Some(h) = t.header.as_mut() {
                    h.revision = revision;
                }
                for inner in &mut t.responses {
                    Self::retarget(inner, revision);
                }
            }
        }
    }

    /// Newest group-staged event for `key`, if any. Group builds run
    /// sequentially under one commit lock, so the last staged event is the
    /// authoritative newer state for later builds in the same group.
    fn staged_for<'a>(group: &'a [Event], key: &[u8]) -> Option<&'a Event> {
        group.iter().rev().find(|e| e.key.as_ref() == key)
    }

    /// True when any group-staged event falls in `[key, end)`.
    fn group_covers(group: &[Event], key: &[u8], end: Option<&[u8]>) -> bool {
        group.iter().any(|e| in_range(&e.key, key, end))
    }

    /// Point read against group-staged writes, if any.
    fn staged_point(group: &[Event], key: &[u8]) -> Option<(i64, Vec<KeyValue>, i64)> {
        let staged = Self::staged_for(group, key)?;
        let kvs: Vec<KeyValue> = staged.kv.clone().into_iter().collect();
        let count = kvs.len() as i64;
        Some((staged.revision, kvs, count))
    }

    /// Point read against the concurrently prefetched predecessors, if hit.
    fn pre_point(
        pre: &HashMap<Bytes, Option<KeyValue>>,
        key: &[u8],
    ) -> Option<(i64, Vec<KeyValue>, i64)> {
        let cached = pre.get(key)?;
        let kvs: Vec<KeyValue> = cached.clone().into_iter().collect();
        let rev = kvs.first().map(|kv| kv.mod_revision).unwrap_or(0);
        let count = kvs.len() as i64;
        Some((rev, kvs, count))
    }

    /// Record a point read into the transaction's read set.
    fn record_point_read(batch: &mut Option<&mut WriteBatch>, key: &[u8], kvs: &[KeyValue]) {
        if let Some(batch) = batch.as_mut() {
            batch.record_point(key, kvs.first().map(|kv| kv.mod_revision));
        }
    }

    /// Whether a range read must merge staged writes into the snapshot.
    fn needs_range_overlay(
        opts: &ListOptions,
        batch: &Option<&mut WriteBatch>,
        end: Option<&[u8]>,
        group: &[Event],
        key: &[u8],
    ) -> bool {
        opts.revision <= 0
            && batch.is_some()
            && end.is_some()
            && Self::group_covers(group, key, end)
    }

    /// Re-read without limit and merge every staged event in range.
    async fn merge_range_overlay(
        &self,
        key: &[u8],
        end: Option<&[u8]>,
        opts: &ListOptions,
        group: &[Event],
    ) -> Result<(i64, Vec<KeyValue>, i64), tonic::Status> {
        let mut full_opts = opts.clone();
        full_opts.limit = 0;
        let (full_rev, full_rows, _) = self
            .backend
            .list(key, end, full_opts)
            .await
            .map_err(status_err)?;
        let mut rev = full_rev;
        let mut merged: BTreeMap<Bytes, KeyValue> = full_rows
            .into_iter()
            .map(|kv| (kv.key.clone(), kv))
            .collect();
        for event in group.iter().filter(|e| in_range(&e.key, key, end)) {
            rev = rev.max(event.revision);
            Self::apply_overlay_event(&mut merged, event, opts.keys_only);
        }
        let count = merged.len() as i64;
        let mut kvs: Vec<KeyValue> = merged.into_values().collect();
        if opts.limit > 0 {
            kvs.truncate(opts.limit as usize);
        }
        if opts.count_only {
            kvs.clear();
        }
        Ok((rev, kvs, count))
    }

    /// Fold one staged event into a merged range snapshot.
    fn apply_overlay_event(merged: &mut BTreeMap<Bytes, KeyValue>, event: &Event, keys_only: bool) {
        if let Some(kv) = &event.kv {
            if keys_only {
                let mut kv = kv.clone();
                kv.value = Bytes::new();
                merged.insert(event.key.clone(), kv);
            } else {
                merged.insert(event.key.clone(), kv.clone());
            }
        } else {
            merged.remove(&event.key);
        }
    }

    /// Record the completed read into the transaction's read set.
    fn record_fetch(
        batch: &mut Option<&mut WriteBatch>,
        key: &[u8],
        end: Option<&[u8]>,
        opts: &ListOptions,
        kvs: &[KeyValue],
        count: i64,
    ) {
        if opts.revision > 0 {
            return;
        }
        let Some(batch) = batch.as_mut() else {
            return;
        };
        match end {
            None => batch.record_point(key, kvs.first().map(|kv| kv.mod_revision)),
            Some(end) => batch.record_range(key, Some(end), opts, kvs, count),
        }
    }

    /// Backend-level read plus read-set recording for the active transaction.
    /// Returns `(revision, rows, full count)`; callers overlay staged writes
    /// or project/filter afterwards.
    ///
    /// In a group, earlier staged writes are newer than anything committed:
    /// point reads hit them first, and range reads merge them into both the
    /// returned rows and the recorded snapshot, so commit-time validation
    /// compares against the same state it will see in the unit.
    async fn fetch(
        &self,
        key: &[u8],
        end: Option<&[u8]>,
        opts: ListOptions,
        batch: &mut Option<&mut WriteBatch>,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<(i64, Vec<KeyValue>, i64), tonic::Status> {
        if end.is_none() && opts.revision <= 0 {
            // Group prefetch: one earlier concurrent read of this key, newer
            // than anything committed. Staged numbers rewritten later match
            // the real revisions, so recording stays exact.
            if let Some((rev, kvs, count)) =
                Self::staged_point(group, key).or_else(|| Self::pre_point(pre, key))
            {
                // Record the full observation first, then project exactly
                // like the backend path (values stripped for keys_only,
                // rows cleared for count_only). A count-only point read
                // observes the live revision either way — recording
                // absence instead would turn every such read on an
                // existing key into a spurious conflict at commit.
                Self::record_point_read(batch, key, &kvs);
                let mut kvs = kvs;
                if opts.keys_only {
                    for kv in &mut kvs {
                        kv.value = Bytes::new();
                    }
                }
                if opts.count_only {
                    kvs.clear();
                }
                return Ok((rev, kvs, count));
            }
        }
        let (mut rev, mut kvs, mut count) = self
            .backend
            .list(key, end, opts.clone())
            .await
            .map_err(status_err)?;
        if Self::needs_range_overlay(&opts, batch, end, group, key) {
            // Exact accounting for the recorded snapshot: refetch without
            // the limit, merge every staged event, and record the merged
            // state — commit-time validation compares against the merged
            // in-unit state, not the pre-group one.
            (rev, kvs, count) = self.merge_range_overlay(key, end, &opts, group).await?;
        }
        Self::record_fetch(batch, key, end, &opts, &kvs, count);
        // Point count_only reads recorded the live revision above (the
        // backends return the row for points); drop the rows here so the
        // response carries none. Range count_only rows never arrive.
        if opts.count_only {
            kvs.clear();
        }
        Ok((rev, kvs, count))
    }

    /// Fold staged or group events in range into a row set.
    fn merge_events(
        kvs: Vec<KeyValue>,
        events: &[Event],
        key: &[u8],
        end: Option<&[u8]>,
    ) -> Vec<KeyValue> {
        let mut merged: BTreeMap<Bytes, KeyValue> =
            kvs.into_iter().map(|kv| (kv.key.clone(), kv)).collect();
        for event in events.iter().filter(|e| in_range(&e.key, key, end)) {
            if let Some(kv) = &event.kv {
                merged.insert(event.key.clone(), kv.clone());
            } else {
                merged.remove(&event.key);
            }
        }
        merged.into_values().collect()
    }

    async fn list(
        &self,
        key: &[u8],
        end: &[u8],
        revision: i64,
        mut batch: Option<&mut WriteBatch>,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<(i64, Vec<KeyValue>), tonic::Status> {
        let end = (!end.is_empty()).then_some(end);
        let opts = ListOptions {
            revision,
            ..Default::default()
        };
        let (rev, kvs, _) = self.fetch(key, end, opts, &mut batch, group, pre).await?;
        if revision > 0 {
            return Ok((rev, kvs));
        }
        // Merge order is oldest-first: group-staged writes, then this
        // request's own staged writes. Re-merging group state already
        // folded in by `fetch` is idempotent.
        let mut kvs = kvs;
        let mut rev = rev;
        if !group.is_empty() {
            kvs = Self::merge_events(kvs, group, key, end);
        }
        let Some(batch) = batch.filter(|batch| !batch.events.is_empty()) else {
            return Ok((rev, kvs));
        };
        kvs = Self::merge_events(kvs, &batch.events, key, end);
        rev = batch.revision();
        Ok((rev, kvs))
    }

    /// Whether a range can use the backend fast path (no overlay, no
    /// revision filters, key order or count-only).
    fn range_fast_path(req: &RangeRequest, overlay: bool) -> bool {
        let filtered = req.min_mod_revision != 0
            || req.max_mod_revision != 0
            || req.min_create_revision != 0
            || req.max_create_revision != 0;
        let key_order = req.sort_order == SortOrder::None as i32
            || (req.sort_order == SortOrder::Ascend as i32
                && req.sort_target == SortTarget::Key as i32);
        !overlay && !filtered && (key_order || req.count_only)
    }

    /// Fast path: single backend read with limit/count pushed down.
    async fn do_range_fast(
        &self,
        req: &RangeRequest,
        mut batch: Option<&mut WriteBatch>,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<RangeResponse, tonic::Status> {
        let end = (!req.range_end.is_empty()).then_some(req.range_end.as_slice());
        let opts = ListOptions {
            revision: req.revision,
            limit: req.limit,
            keys_only: req.keys_only,
            count_only: req.count_only,
        };
        let (rev, kvs, count) = self
            .fetch(&req.key, end, opts, &mut batch, group, pre)
            .await?;
        Ok(RangeResponse {
            header: Some(header(rev)),
            kvs: kvs.into_iter().map(to_proto_kv).collect(),
            more: req.limit > 0 && count > req.limit,
            count,
        })
    }

    /// Apply min/max revision filters (0 = unset).
    fn filter_range_kvs(kvs: &mut Vec<KeyValue>, req: &RangeRequest) {
        kvs.retain(|kv| {
            (req.min_mod_revision == 0 || kv.mod_revision >= req.min_mod_revision)
                && (req.max_mod_revision == 0 || kv.mod_revision <= req.max_mod_revision)
                && (req.min_create_revision == 0 || kv.create_revision >= req.min_create_revision)
                && (req.max_create_revision == 0 || kv.create_revision <= req.max_create_revision)
        });
    }

    /// Sort, project, and truncate a filtered range result.
    fn finish_range_kvs(mut kvs: Vec<KeyValue>, req: &RangeRequest) -> (Vec<KeyValue>, bool, i64) {
        let count = kvs.len() as i64;
        sort_kvs(&mut kvs, req.sort_order, req.sort_target);
        if req.keys_only {
            for kv in &mut kvs {
                kv.value = Bytes::new();
            }
        }
        let (out, more) = if req.limit > 0 && (kvs.len() as i64) > req.limit {
            kvs.truncate(req.limit as usize);
            (kvs, true)
        } else {
            (kvs, false)
        };
        (out, more, count)
    }

    async fn do_range(
        &self,
        req: &RangeRequest,
        batch: Option<&mut WriteBatch>,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<RangeResponse, tonic::Status> {
        Self::check_range_args(req)?;
        let overlay = batch
            .as_ref()
            .is_some_and(|b| req.revision <= 0 && !b.events.is_empty())
            || (req.revision <= 0 && !group.is_empty());
        if Self::range_fast_path(req, overlay) {
            return self.do_range_fast(req, batch, group, pre).await;
        }
        let (rev, mut kvs) = self
            .list(&req.key, &req.range_end, req.revision, batch, group, pre)
            .await?;
        Self::filter_range_kvs(&mut kvs, req);
        let (out, more, count) = Self::finish_range_kvs(kvs, req);
        Ok(RangeResponse {
            header: Some(header(rev)),
            kvs: if req.count_only {
                Vec::new()
            } else {
                out.into_iter().map(to_proto_kv).collect()
            },
            more,
            count,
        })
    }

    /// Validate range request enums and key presence.
    fn check_range_args(req: &RangeRequest) -> Result<(), tonic::Status> {
        if req.key.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "etcdserver: key is not provided",
            ));
        }
        if SortOrder::try_from(req.sort_order).is_err() {
            return Err(tonic::Status::invalid_argument(
                "etcdserver: invalid sort order",
            ));
        }
        if SortTarget::try_from(req.sort_target).is_err() {
            return Err(tonic::Status::invalid_argument(
                "etcdserver: invalid sort target",
            ));
        }
        Ok(())
    }

    /// Resolve put value/lease honoring ignore flags. Missing predecessors
    /// with ignore flags set are invalid (etcd: nothing to keep).
    fn resolve_put_value(
        req: &PutRequest,
        prev: &Option<KeyValue>,
    ) -> Result<(Bytes, LeaseId), tonic::Status> {
        match (req.ignore_value, req.ignore_lease) {
            (false, false) => Ok((Bytes::copy_from_slice(&req.value), req.lease)),
            _ => {
                let Some(p) = prev else {
                    return Err(tonic::Status::invalid_argument(
                        "etcdserver: ignore_value/ignore_lease on missing key",
                    ));
                };
                let value = if req.ignore_value {
                    p.value.clone()
                } else {
                    Bytes::copy_from_slice(&req.value)
                };
                let lease = if req.ignore_lease { p.lease } else { req.lease };
                Ok((value, lease))
            }
        }
    }

    /// Reject unknown non-zero leases before staging the write.
    async fn check_lease(&self, lease: LeaseId) -> Result<(), tonic::Status> {
        if lease == 0 {
            return Ok(());
        }
        let found = self
            .backend
            .lease_lookup(lease)
            .await
            .map_err(status_err)?
            .is_some();
        if found {
            Ok(())
        } else {
            Err(tonic::Status::failed_precondition(
                "etcdserver: requested lease not found",
            ))
        }
    }

    async fn do_put(
        &self,
        req: &PutRequest,
        batch: &mut WriteBatch,
        unary: bool,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<PutResponse, tonic::Status> {
        if req.key.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "etcdserver: key is not provided",
            ));
        }
        // Predecessor fetch, deliberately *not* recorded in the read set:
        // the commit revalidates written keys against its batched snapshot.
        // The group overlay applies, so a same-group overwrite chains
        // versions correctly.
        let (revision, rows, _) = self
            .fetch(
                &req.key,
                None,
                ListOptions::default(),
                &mut None,
                group,
                pre,
            )
            .await?;
        if unary && group.is_empty() {
            batch.base = revision;
        }
        let prev = rows.into_iter().next();
        let (value, lease) = Self::resolve_put_value(req, &prev)?;
        self.check_lease(lease).await?;

        let rev = batch.base + 1;
        let key = Bytes::copy_from_slice(&req.key);
        batch.push(Event {
            revision: rev,
            key: key.clone(),
            deleted: false,
            kv: Some(KeyValue {
                key,
                value,
                lease,
                mod_revision: rev,
                create_revision: prev.as_ref().map_or(rev, |kv| kv.create_revision),
                version: prev.as_ref().map_or(1, |kv| kv.version + 1),
            }),
            prev_kv: prev.clone(),
        })?;
        Ok(PutResponse {
            header: Some(header(rev)),
            prev_kv: if req.prev_kv {
                prev.map(to_proto_kv)
            } else {
                None
            },
        })
    }

    async fn do_delete(
        &self,
        req: &DeleteRangeRequest,
        batch: &mut WriteBatch,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<DeleteRangeResponse, tonic::Status> {
        if req.key.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "etcdserver: key is not provided",
            ));
        }
        let (_, kvs) = self
            .list(&req.key, &req.range_end, 0, None, group, pre)
            .await?;
        let mut prev_kvs = Vec::new();
        for kv in &kvs {
            batch.push(Event {
                revision: batch.base + 1,
                key: kv.key.clone(),
                deleted: true,
                kv: None,
                prev_kv: Some(kv.clone()),
            })?;
            if req.prev_kv {
                prev_kvs.push(to_proto_kv(kv.clone()));
            }
        }
        Ok(DeleteRangeResponse {
            header: Some(header(batch.revision())),
            deleted: kvs.len() as i64,
            prev_kvs,
        })
    }

    /// Ordering of one key against a compare target.
    fn compare_ord(
        target: &crate::etcdserverpb::compare::CompareTarget,
        union: &crate::etcdserverpb::compare::TargetUnion,
        kv: Option<&KeyValue>,
    ) -> Result<std::cmp::Ordering, tonic::Status> {
        use crate::etcdserverpb::compare::{CompareTarget, TargetUnion};
        match (target, union) {
            (CompareTarget::Version, TargetUnion::Version(v)) => {
                Ok(kv.map_or(0, |kv| kv.version).cmp(v))
            }
            (CompareTarget::Create, TargetUnion::CreateRevision(v)) => {
                Ok(kv.map_or(0, |kv| kv.create_revision).cmp(v))
            }
            (CompareTarget::Mod, TargetUnion::ModRevision(v)) => {
                Ok(kv.map_or(0, |kv| kv.mod_revision).cmp(v))
            }
            (CompareTarget::Value, TargetUnion::Value(v)) => {
                Ok(kv.map_or(&[][..], |kv| kv.value.as_ref()).cmp(v.as_slice()))
            }
            (CompareTarget::Lease, TargetUnion::Lease(v)) => Ok(kv.map_or(0, |kv| kv.lease).cmp(v)),
            _ => Err(tonic::Status::invalid_argument(
                "etcdserver: compare target/type mismatch",
            )),
        }
    }

    /// Whether one ordering satisfies the compare result.
    fn compare_holds(
        result: &crate::etcdserverpb::compare::CompareResult,
        ord: std::cmp::Ordering,
    ) -> bool {
        use crate::etcdserverpb::compare::CompareResult;
        match result {
            CompareResult::Equal => ord.is_eq(),
            CompareResult::Greater => ord.is_gt(),
            CompareResult::Less => ord.is_lt(),
            CompareResult::NotEqual => !ord.is_eq(),
        }
    }

    /// Check one covered key (None = missing) against result/target/union.
    fn check_compare_one(
        result: &crate::etcdserverpb::compare::CompareResult,
        target: &crate::etcdserverpb::compare::CompareTarget,
        union: &crate::etcdserverpb::compare::TargetUnion,
        kv: Option<&KeyValue>,
    ) -> Result<bool, tonic::Status> {
        use crate::etcdserverpb::compare::CompareTarget;
        if kv.is_none() && *target == CompareTarget::Value {
            return Ok(false);
        }
        let ord = Self::compare_ord(target, union, kv)?;
        Ok(Self::compare_holds(result, ord))
    }

    async fn eval_compare(
        &self,
        c: &Compare,
        batch: &mut WriteBatch,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<bool, tonic::Status> {
        use crate::etcdserverpb::compare::{CompareResult, CompareTarget};
        let result = CompareResult::try_from(c.result)
            .map_err(|_| tonic::Status::invalid_argument("etcdserver: bad compare result"))?;
        let target = CompareTarget::try_from(c.target)
            .map_err(|_| tonic::Status::invalid_argument("etcdserver: bad compare target"))?;
        let union = c.target_union.as_ref().ok_or_else(|| {
            tonic::Status::invalid_argument("etcdserver: compare target_union missing")
        })?;

        // Every covered key must satisfy the comparison. A missing key only
        // counts as zeros for non-value targets (etcd: no value to compare).
        let (_, kvs) = self
            .list(&c.key, &c.range_end, 0, Some(batch), group, pre)
            .await?;
        if kvs.is_empty() {
            return Self::check_compare_one(&result, &target, union, None);
        }
        for kv in &kvs {
            if !Self::check_compare_one(&result, &target, union, Some(kv))? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn apply_op(
        &self,
        op: &RequestOp,
        depth: usize,
        batch: &mut WriteBatch,
        group: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Result<ResponseOp, tonic::Status> {
        use crate::etcdserverpb::{request_op::Request, response_op::Response};
        match op.request.as_ref() {
            Some(Request::RequestRange(r)) => Ok(ResponseOp {
                response: Some(Response::ResponseRange(
                    self.do_range(r, Some(batch), group, pre).await?,
                )),
            }),
            Some(Request::RequestPut(p)) => Ok(ResponseOp {
                response: Some(Response::ResponsePut(
                    self.do_put(p, batch, false, group, pre).await?,
                )),
            }),
            Some(Request::RequestDeleteRange(d)) => Ok(ResponseOp {
                response: Some(Response::ResponseDeleteRange(
                    self.do_delete(d, batch, group, pre).await?,
                )),
            }),
            Some(Request::RequestTxn(t)) => Ok(ResponseOp {
                response: Some(Response::ResponseTxn(
                    self.do_txn(t, depth + 1, batch, group, pre).await?,
                )),
            }),
            None => Err(tonic::Status::invalid_argument(
                "etcdserver: empty request op",
            )),
        }
    }

    fn do_txn<'a>(
        &'a self,
        req: &'a TxnRequest,
        depth: usize,
        batch: &'a mut WriteBatch,
        group: &'a [Event],
        pre: &'a HashMap<Bytes, Option<KeyValue>>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<TxnResponse, tonic::Status>> + Send + 'a>,
    > {
        Box::pin(async move {
            if depth > MAX_TXN_DEPTH {
                return Err(tonic::Status::invalid_argument(
                    "etcdserver: txn nested too deep",
                ));
            }
            let mut ok = true;
            for c in &req.compare {
                if !self.eval_compare(c, batch, group, pre).await? {
                    ok = false;
                    break;
                }
            }
            let ops = if ok { &req.success } else { &req.failure };
            let mut responses = Vec::with_capacity(ops.len());
            for op in ops {
                responses.push(self.apply_op(op, depth, batch, group, pre).await?);
            }
            Ok(TxnResponse {
                header: Some(header(batch.revision())),
                succeeded: ok,
                responses,
            })
        })
    }

    /// Rewrite staged revisions (`base + 1` and friends) to the group's
    /// running staged number. Builds in a group share one running counter
    /// that counts non-empty requests in order, so rewritten numbers match
    /// the real revisions the backend will assign in the same order.
    fn renumber(batch: &mut WriteBatch, orig: i64, staged: i64) {
        if orig == staged {
            return;
        }
        for event in &mut batch.events {
            if event.revision == orig {
                event.revision = staged;
            }
            if let Some(kv) = event.kv.as_mut() {
                if kv.mod_revision == orig {
                    kv.mod_revision = staged;
                }
                if kv.create_revision == orig {
                    kv.create_revision = staged;
                }
            }
        }
    }

    /// Enqueue one write RPC and lead the group if first: whoever acquires
    /// the commit lock drains everything pending, so contending writes build
    /// sequentially and commit in one backend unit, while a solo write takes
    /// the exact previous path.
    ///
    /// Everything past the lock runs detached from this RPC's lifetime: a
    /// client timeout cancels only the wait below, never the group. The
    /// detached task lingers, drains, and runs the group promptly, so a
    /// leader cancelled mid-linger neither strands its jobs in the queue
    /// (to be completed later by an unrelated write under changed state)
    /// nor drops drained joiners with `Internal`. The lock still serializes
    /// groups exactly as before.
    ///
    /// The drain additionally discards jobs whose responder is already
    /// closed: a request cancelled while queued (e.g. parked on the guard
    /// behind a slow group) never builds or commits inside a group that
    /// forms afterwards, so it cannot observe — and succeed on — state
    /// changes that land after its cancellation. Cancellation past the
    /// drain (in-flight build/commit) still runs to completion.
    async fn submit(&self, job: PendingRpc) {
        {
            let mut queue = self.pending.lock().await;
            queue.push_back(job);
        }
        let guard = self.writes.clone().lock_owned().await;
        if self.pending.lock().await.is_empty() {
            // Answered as a follower of an earlier drain: no linger, since
            // there is nothing to lead.
            return;
        }
        let this = self.clone();
        let handle = tokio::spawn(async move {
            // Adaptive linger: on slow backends the leader holds the lock a
            // moment so late joiners land in this group instead of starting
            // their own unit. Fast backends compute ZERO here and skip it.
            let linger = this.linger_delay();
            if !linger.is_zero() {
                tokio::time::sleep(linger).await;
            }
            let mut jobs: Vec<PendingRpc> = this.pending.lock().await.drain(..).collect();
            if jobs.is_empty() {
                // Drained by a rival between the peek and the drain.
                return;
            }
            jobs.retain(|job| !job.responder_closed());
            if jobs.is_empty() {
                // Every queued job was cancelled while waiting: nothing to
                // build, and — critically — nothing left to succeed later
                // on state this drain has not seen yet.
                return;
            }
            tracing::debug!(size = jobs.len(), "building write group");
            this.run_group(jobs, guard).await;
        });
        // Detached on our own cancellation; a panicking group is loud here
        // instead of surfacing as dropped jobs downstream.
        if let Err(err) = handle.await {
            tracing::error!(error = %err, "write group task failed");
        }
    }

    /// Build one queued RPC against the backend plus `staged` (earlier group
    /// writes) and `pre` (concurrently prefetched predecessors). A build
    /// error answers that RPC immediately and excludes it from the group,
    /// like a failing solo RPC never reaching commit.
    async fn build_job(
        &self,
        job: PendingRpc,
        staged: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Option<BuiltJob> {
        match job {
            PendingRpc::Put(req, respond) => {
                // No `batch()` revision fetch: `do_put` sets `base` from its
                // own predecessor fetch for unary puts (skipped in groups —
                // the running staged number below takes over instead).
                let mut batch = WriteBatch {
                    base: 0,
                    reads: ReadSet::default(),
                    events: Vec::new(),
                };
                match self.do_put(&req, &mut batch, true, staged, pre).await {
                    Ok(response) => Some(BuiltJob::Put {
                        batch,
                        response,
                        respond,
                    }),
                    Err(status) => {
                        let _ = respond.send(Err(status));
                        None
                    }
                }
            }
            PendingRpc::Delete(req, respond) => {
                let mut batch = self.batch().await;
                match self.do_delete(&req, &mut batch, staged, pre).await {
                    Ok(response) => Some(BuiltJob::Delete {
                        batch,
                        response,
                        respond,
                    }),
                    Err(status) => {
                        let _ = respond.send(Err(status));
                        None
                    }
                }
            }
            PendingRpc::Txn(req, respond) => {
                let mut batch = self.batch().await;
                // Solo transaction: prefetch its point keys in one bounded
                // round instead of one backend read per op. A group build
                // already prefetched above, so it reuses that map instead
                // of reading twice.
                let owned;
                let pre = if pre.is_empty() {
                    owned = self.prefetch_txn(&req).await;
                    &owned
                } else {
                    pre
                };
                match self.do_txn(&req, 0, &mut batch, staged, pre).await {
                    Ok(response) => Some(BuiltJob::Txn {
                        req,
                        batch,
                        response,
                        respond,
                    }),
                    Err(status) => {
                        let _ = respond.send(Err(status));
                        None
                    }
                }
            }
        }
    }

    /// Bound for one group: enough to amortize the commit unit, small enough
    /// to bound the slowest member's latency.
    const MAX_GROUP: usize = 128;

    /// Concurrently read the live predecessors of point keys the group is
    /// likely to touch: top-level puts, single-key deletes, point gets, and
    /// every point key under a transaction (compares plus put/delete/get
    /// keys in both branches, recursively). Bounded parallelism instead of
    /// one backend read per build; misses and failures simply fall back to
    /// per-build reads. Range operations stay on the per-build path: they
    /// need limit/order handling the point cache cannot serve. A hint only:
    /// commit-time read-set revalidation still decides conflicts, so a
    /// stale prefetch surfaces as a conflict, never as a wrong commit.
    async fn prefetch(&self, jobs: &[PendingRpc]) -> HashMap<Bytes, Option<KeyValue>> {
        let mut keys = Vec::new();
        for job in jobs {
            // Same early cutoff as the tree walk: a wide group must not
            // collect-then-discard an unbounded key set before truncating.
            if keys.len() >= Self::MAX_PREFETCH_KEYS {
                break;
            }
            match job {
                PendingRpc::Put(req, _) => keys.push(Bytes::copy_from_slice(&req.key)),
                PendingRpc::Delete(req, _) if req.range_end.is_empty() => {
                    keys.push(Bytes::copy_from_slice(&req.key));
                }
                PendingRpc::Txn(req, _) => Self::txn_point_keys(req, &mut keys),
                _ => {}
            }
        }
        self.prefetch_keys(&keys).await
    }

    /// Point keys one transaction's tree may read (entry at depth 0; see
    /// `txn_point_keys_at` for the bounded recursive walk): point compares
    /// plus every point put, single-key delete, and point get in both
    /// branches, nested transactions included. Range operations are
    /// excluded: the point cache cannot serve their limit/order handling.
    fn txn_point_keys(req: &TxnRequest, out: &mut Vec<Bytes>) {
        Self::txn_point_keys_at(req, 0, out);
    }

    /// Recursive worker: `depth` mirrors the build's nesting depth, so the
    /// walk stops where the build would reject the nest instead of recursing
    /// without bound. Stops pushing at `MAX_PREFETCH_KEYS` up front rather
    /// than collecting the whole tree and truncating afterwards; anything
    /// past the cap falls back to per-build reads.
    fn txn_point_keys_at(req: &TxnRequest, depth: usize, out: &mut Vec<Bytes>) {
        for c in &req.compare {
            if out.len() >= Self::MAX_PREFETCH_KEYS {
                return;
            }
            if c.range_end.is_empty() {
                out.push(Bytes::copy_from_slice(&c.key));
            }
        }
        for op in req.success.iter().chain(&req.failure) {
            if out.len() >= Self::MAX_PREFETCH_KEYS {
                return;
            }
            Self::op_point_keys(op, depth, out);
        }
    }

    /// Point keys one transaction operation may read, if any.
    fn op_point_keys(op: &RequestOp, depth: usize, out: &mut Vec<Bytes>) {
        use crate::etcdserverpb::request_op::Request;
        match op.request.as_ref() {
            Some(Request::RequestPut(p)) => out.push(Bytes::copy_from_slice(&p.key)),
            Some(Request::RequestDeleteRange(d)) if d.range_end.is_empty() => {
                out.push(Bytes::copy_from_slice(&d.key));
            }
            Some(Request::RequestRange(r)) if r.range_end.is_empty() && r.revision <= 0 => {
                out.push(Bytes::copy_from_slice(&r.key));
            }
            // Same cutoff as the build (`depth > MAX_TXN_DEPTH` rejects):
            // a deeper nest fails at build, so its keys are never read.
            Some(Request::RequestTxn(t)) if depth < MAX_TXN_DEPTH => {
                Self::txn_point_keys_at(t, depth + 1, out);
            }
            _ => {}
        }
    }

    /// One transaction's point-key predecessors in a single bounded round.
    /// Used for solo transactions, whose builds would otherwise read one
    /// key per backend round trip; group builds already prefetched above.
    async fn prefetch_txn(&self, req: &TxnRequest) -> HashMap<Bytes, Option<KeyValue>> {
        let mut keys = Vec::new();
        Self::txn_point_keys(req, &mut keys);
        self.prefetch_keys(&keys).await
    }

    /// Max point keys prefetched in one round. Hint-only: keys past the cap
    /// fall back to per-build reads, so correctness never depends on it.
    /// Sized above etcd's default max-txn-ops (128) times two branches
    /// plus compares, so realistic transactions never truncate.
    const MAX_PREFETCH_KEYS: usize = 512;
    /// Max concurrent backend reads in one prefetch round. One snapshot per
    /// key on Oracle, checked out of a 16-session pool that a cold start
    /// must also establish on demand: a wide group alone must never
    /// saturate it, or concurrent groups convoy behind session setup until
    /// client deadlines hit. The rest queue behind this bound.
    const PREFETCH_WIDTH: usize = 4;

    /// Effective prefetch width: the startup-validated `RINE_PREFETCH_WIDTH`
    /// (measurement knob for the wide-transaction tail; unset, unparsable,
    /// or < 1 falls back to the default; above 64 refuses the startup —
    /// see [`MAX_PREFETCH_WIDTH`]). Cached from construction: a sweep
    /// restarts the server per point, so per-point env still applies.
    fn prefetch_width(&self) -> usize {
        self.prefetch_width
    }

    /// Concurrently read the live predecessors of `keys` (deduped, capped).
    /// Pooled backends serve a chunk in parallel; single-connection ones
    /// serialize it, degenerating to the sequential cost. Either way a miss
    /// or a failure simply falls back to the per-build read. Keys the
    /// backend cannot store fail at build with an explicit error, so they
    /// are validated (not read) here.
    async fn prefetch_keys(&self, keys: &[Bytes]) -> HashMap<Bytes, Option<KeyValue>> {
        let mut sorted: Vec<Bytes> = keys.to_vec();
        sorted.sort();
        sorted.dedup();
        // Keys the backend cannot store fail at build with an explicit
        // error; reading them here would only waste a backend round trip.
        sorted.retain(|key| self.backend.validate_key(key).is_ok());
        sorted.truncate(Self::MAX_PREFETCH_KEYS);
        let mut out = HashMap::with_capacity(sorted.len());
        if sorted.is_empty() {
            return out;
        }
        // Bounded parallelism: one chunk in flight at a time, so an
        // unbounded key set can never fan out into unbounded queries.
        // The width is startup-validated to be >= 1, so `chunks` here
        // cannot panic on a zero width.
        let width = self.prefetch_width();
        for chunk in sorted.chunks(width) {
            let mut set = tokio::task::JoinSet::new();
            for key in chunk {
                let backend = self.backend.clone();
                let key = key.clone();
                set.spawn(async move {
                    let res = backend.list(&key, None, ListOptions::default()).await;
                    (key, res)
                });
            }
            while let Some(joined) = set.join_next().await {
                if let Ok((key, Ok((_, mut kvs, _)))) = joined {
                    out.insert(key, kvs.pop());
                }
            }
        }
        out
    }

    /// Drain the group: a solo unary Put / single-key DeleteRange commits
    /// through the backend's one-unit fast lane ([`Backend::put_one`] /
    /// [`delete_one`](Backend::delete_one)) — but only while recent groups
    /// show no contention at all (the same signal that disables the grouping
    /// linger) and the backend's own solo path does not already beat the
    /// fast lane (Oracle keeps its one-round-trip `COMMIT_PUT`/`COMMIT_DEL`
    /// route). Under contention every request batches as before, so joining
    /// a group is never traded for a solo fast write; a sequential writer
    /// skips the fetch it could never batch anyway. Holds the commit lock
    /// throughout, so the group is equivalent to the same RPCs run one
    /// after another.
    ///
    /// After each solo fast write, re-drains: requests that arrived while
    /// it ran join the next round instead of starting their own unit — the
    /// same coalescing the build path provides, without the extra fetch.
    /// An idle write still commits alone with no added wait.
    async fn run_group(&self, jobs: Vec<PendingRpc>, _guard: OwnedMutexGuard<()>) {
        let mut queued: VecDeque<PendingRpc> = jobs.into();
        loop {
            if queued.len() == 1
                && self.solo_streak.load(Ordering::Relaxed) >= Self::SOLO_STREAK_DISABLE
                && self.backend.supports_fast_one()
                && Self::fast_one_eligible(&queued[0])
            {
                let job = queued.pop_front().expect("length checked above");
                self.finish_fast_one(job).await;
                let more: Vec<PendingRpc> = self.pending.lock().await.drain(..).collect();
                if more.is_empty() {
                    return;
                }
                queued = more.into();
                continue;
            }
            let built = self.build_group_jobs(queued.into_iter().collect()).await;
            if built.is_empty() {
                return;
            }
            self.track_contention(built.len());
            let (results, leases, elapsed) = self.commit_built(built).await;
            self.finish_built(results, leases, elapsed).await;
            return;
        }
    }

    /// Whether a queued RPC can take the solo fast lane: unary Put and
    /// single-key DeleteRange with non-empty keys. Empty keys stay on the
    /// normal path so the missing-key `InvalidArgument` surfaces exactly as
    /// before; Txn and range deletes keep the build-then-commit path
    /// (compare/branch semantics, multi-key atomicity, range overlay). Txn
    /// never takes the fast lane, so the apiserver path is untouched.
    fn fast_one_eligible(job: &PendingRpc) -> bool {
        match job {
            PendingRpc::Put(req, _) => !req.key.is_empty(),
            PendingRpc::Delete(req, _) => !req.key.is_empty() && req.range_end.is_empty(),
            PendingRpc::Txn(..) => false,
        }
    }

    /// Commit one fast-lane request and answer it: the backend folds
    /// predecessor fetch and write into one unit, so this skips the build
    /// plus group commit entirely. Accounting mirrors
    /// [`finish_built`](Self::finish_built) for a solo request: latency
    /// feeds the adaptive linger, the solo streak, and the commit metrics.
    /// A hard failure answers only this request; joiners were already
    /// re-drained by the caller.
    async fn finish_fast_one(&self, job: PendingRpc) {
        let start = Instant::now();
        match job {
            PendingRpc::Put(req, respond) => {
                let result = self
                    .backend
                    .put_one(PutOneRequest {
                        key: Bytes::copy_from_slice(&req.key),
                        value: Bytes::copy_from_slice(&req.value),
                        lease: req.lease,
                        ignore_value: req.ignore_value,
                        ignore_lease: req.ignore_lease,
                        want_prev_kv: req.prev_kv,
                    })
                    .await;
                let elapsed = start.elapsed();
                self.record_commit_latency(elapsed);
                self.metrics.observe_commit(elapsed);
                self.track_contention(1);
                let status = match result {
                    Ok(out) => Ok(PutResponse {
                        header: Some(header(out.revision)),
                        prev_kv: out.prev_kv.map(to_proto_kv),
                    }),
                    Err(e) => Err(status_err(e)),
                };
                let _ = respond.send(status);
            }
            PendingRpc::Delete(req, respond) => {
                let result = self
                    .backend
                    .delete_one(Bytes::copy_from_slice(&req.key), req.prev_kv)
                    .await;
                let elapsed = start.elapsed();
                self.record_commit_latency(elapsed);
                self.metrics.observe_commit(elapsed);
                self.track_contention(1);
                let status = match result {
                    Ok(out) => Ok(DeleteRangeResponse {
                        header: Some(header(out.revision)),
                        deleted: i64::from(out.deleted),
                        prev_kvs: out.prev_kv.map(to_proto_kv).into_iter().collect(),
                    }),
                    Err(e) => Err(status_err(e)),
                };
                let _ = respond.send(status);
            }
            PendingRpc::Txn(..) => {
                unreachable!("Txn never takes the fast lane (see fast_one_eligible)")
            }
        }
    }

    /// Phase 1: build each request against the backend plus earlier staged
    /// writes, rewriting staged numbers to one running counter. Re-drains
    /// joiners that arrived while builds ran.
    async fn build_group_jobs(&self, jobs: Vec<PendingRpc>) -> Vec<BuiltJob> {
        // Phase 0: prefetch predecessors in one concurrent round.
        let mut pre = self.prefetch(&jobs).await;
        let mut staged: Vec<Event> = Vec::new();
        let mut running: Revision = self.backend.current_revision().await;
        let mut built: Vec<BuiltJob> = Vec::with_capacity(jobs.len());
        let mut queued: VecDeque<PendingRpc> = jobs.into();
        loop {
            while let Some(job) = queued.pop_front() {
                if let Some(b) = self.build_next(job, &staged, &pre).await
                    && Self::stage_built(b, &mut running, &mut staged, &mut built)
                {
                    self.overflow_to_pending(&mut queued).await;
                    return built;
                }
            }
            let more: Vec<PendingRpc> = self.pending.lock().await.drain(..).collect();
            if more.is_empty() {
                break;
            }
            // Prefetch the joiners' keys as well, in one more round.
            pre.extend(self.prefetch(&more).await);
            queued.extend(more);
        }
        built
    }

    /// Build one queued RPC and append it. True when the group is full.
    /// A job cancelled before its build — while guard-waiting, or while an
    /// earlier build ran (joiner re-drain) — is skipped here instead of
    /// being built on state it must not observe. Both the initial drain
    /// and the joiner re-drain funnel through this choke point.
    async fn build_next(
        &self,
        job: PendingRpc,
        staged: &[Event],
        pre: &HashMap<Bytes, Option<KeyValue>>,
    ) -> Option<BuiltJob> {
        if job.responder_closed() {
            return None;
        }
        self.build_job(job, staged, pre).await
    }

    /// Renumber plus stage one built job. True when the group reached cap.
    fn stage_built(
        b: BuiltJob,
        running: &mut Revision,
        staged: &mut Vec<Event>,
        built: &mut Vec<BuiltJob>,
    ) -> bool {
        let mut b = b;
        if !b.batch().events.is_empty() {
            *running += 1;
            let orig = b.batch().base + 1;
            Self::renumber(b.batch_mut(), orig, *running);
            staged.extend(b.batch().events.iter().cloned());
        }
        built.push(b);
        built.len() >= Self::MAX_GROUP
    }

    /// Return overflow beyond `MAX_GROUP` to the queue for the next group
    /// instead of dropping their responders.
    async fn overflow_to_pending(&self, queued: &mut VecDeque<PendingRpc>) {
        let mut pending = self.pending.lock().await;
        while let Some(j) = queued.pop_front() {
            pending.push_front(j);
        }
    }

    /// Track contention for the linger gate: multi-request groups reset
    /// the solo streak (linger stays on); solo groups extend it until
    /// the linger disables itself for sequential writers.
    fn track_contention(&self, built_len: usize) {
        if built_len <= 1 {
            let streak = self.solo_streak.load(Ordering::Relaxed);
            self.solo_streak
                .store(streak.saturating_add(1), Ordering::Relaxed);
        } else {
            self.solo_streak.store(0, Ordering::Relaxed);
        }
    }

    /// Phase 2: one backend unit for the whole group. Returns per-request
    /// results, lease changes, and the commit latency.
    async fn commit_built(
        &self,
        mut built: Vec<BuiltJob>,
    ) -> (
        Vec<(BuiltJob, Result<Revision, Error>)>,
        Vec<Vec<(Bytes, LeaseId, LeaseId)>>,
        std::time::Duration,
    ) {
        let mut inputs = Vec::with_capacity(built.len());
        let mut leases = Vec::with_capacity(built.len());
        for job in &mut built {
            let batch = std::mem::replace(
                job.batch_mut(),
                WriteBatch {
                    base: 0,
                    reads: ReadSet::default(),
                    events: Vec::new(),
                },
            );
            leases.push(lease_changes(&batch.events));
            inputs.push((batch.reads, batch.events));
        }
        let start = std::time::Instant::now();
        let mut results = self.backend.commit_batch(inputs).await;
        let elapsed = start.elapsed();
        self.record_commit_latency(elapsed);
        if results.len() != built.len() {
            // Join failure: fail every request rather than misattributing.
            results.clear();
            results.resize_with(built.len(), || {
                Err(Error::Backend("commit group dropped".into()))
            });
        }
        let paired = built.into_iter().zip(results).collect();
        (paired, leases, elapsed)
    }

    /// Track commit latency for the adaptive linger in `submit`.
    fn record_commit_latency(&self, elapsed: std::time::Duration) {
        let elapsed_us = elapsed.as_micros().min(u64::MAX as u128) as u64;
        // Best-effort EMA update; a lost race merely delays adaptation.
        let ema = self.commit_ema_us.load(Ordering::Relaxed);
        let next = if ema == 0 {
            elapsed_us
        } else {
            ema - ema / 16 + elapsed_us / 16
        };
        self.commit_ema_us.store(next, Ordering::Relaxed);
    }

    /// Phase 3: per-request finish.
    async fn finish_built(
        &self,
        paired: Vec<(BuiltJob, Result<Revision, Error>)>,
        leases: Vec<Vec<(Bytes, LeaseId, LeaseId)>>,
        elapsed: std::time::Duration,
    ) {
        for ((job, result), lease) in paired.into_iter().zip(leases) {
            match result {
                Ok(fresh) => self.finish_job(job, fresh, lease, elapsed).await,
                Err(Error::Conflict) if job.is_txn() => self.retry_txn(job).await,
                Err(e) => job.respond_err(status_err(e)),
            }
        }
    }

    /// Retarget staged headers to the assigned revision, record lease
    /// changes, and answer the RPC.
    async fn finish_job(
        &self,
        job: BuiltJob,
        fresh: Revision,
        lease: Vec<(Bytes, LeaseId, LeaseId)>,
        elapsed: std::time::Duration,
    ) {
        self.metrics.observe_commit(elapsed);
        match job {
            BuiltJob::Put {
                mut response,
                respond,
                ..
            } => {
                if let Some(h) = response.header.as_mut() {
                    h.revision = fresh;
                }
                let status = match self.apply_lease_vec(lease).await {
                    Ok(()) => Ok(response),
                    Err(e) => Err(status_err(e)),
                };
                let _ = respond.send(status);
            }
            BuiltJob::Delete {
                mut response,
                respond,
                ..
            } => {
                if let Some(h) = response.header.as_mut() {
                    h.revision = fresh;
                }
                let status = match self.apply_lease_vec(lease).await {
                    Ok(()) => Ok(response),
                    Err(e) => Err(status_err(e)),
                };
                let _ = respond.send(status);
            }
            BuiltJob::Txn {
                mut response,
                respond,
                ..
            } => {
                if let Some(h) = response.header.as_mut() {
                    h.revision = fresh;
                }
                for op in &mut response.responses {
                    Self::retarget(op, fresh);
                }
                let status = match self.apply_lease_vec(lease).await {
                    Ok(()) => Ok(response),
                    Err(e) => Err(status_err(e)),
                };
                let _ = respond.send(status);
            }
        }
    }

    /// Failure-branch retry for a conflicted group transaction: the group
    /// already committed, so the backend now shows the new state — rebuild
    /// the failure branch against it with no overlay and commit it solo,
    /// exactly like the pre-grouping path. A job cancelled while its group
    /// committed never reaches the retry: rebuilding it would commit the
    /// failure branch on post-cancel state.
    async fn retry_txn(&self, job: BuiltJob) {
        let (req, respond) = match job {
            BuiltJob::Txn { req, respond, .. } => (req, respond),
            job => {
                job.respond_err(tonic::Status::internal("not a transaction"));
                return;
            }
        };
        if respond.is_closed() {
            return;
        }
        let mut retry = self.batch().await;
        let mut responses = Vec::with_capacity(req.failure.len());
        for op in &req.failure {
            match self.apply_op(op, 0, &mut retry, &[], &HashMap::new()).await {
                Ok(response) => responses.push(response),
                Err(status) => {
                    let _ = respond.send(Err(status));
                    return;
                }
            }
        }
        match self.commit(retry).await {
            Ok(fresh) => {
                for op in &mut responses {
                    Self::retarget(op, fresh);
                }
                let _ = respond.send(Ok(TxnResponse {
                    header: Some(header(fresh)),
                    succeeded: false,
                    responses,
                }));
            }
            Err(e) => {
                let _ = respond.send(Err(status_err(e)));
            }
        }
    }
}

pub(crate) fn to_proto_kv(kv: KeyValue) -> mvccpb::KeyValue {
    mvccpb::KeyValue {
        key: kv.key.to_vec(),
        create_revision: kv.create_revision,
        mod_revision: kv.mod_revision,
        version: kv.version,
        value: kv.value.to_vec(),
        lease: kv.lease,
    }
}

fn sort_kvs(kvs: &mut [KeyValue], order: i32, target: i32) {
    if order == SortOrder::None as i32 {
        return;
    }
    let asc = order == SortOrder::Ascend as i32;
    kvs.sort_by(|a, b| {
        let o = match target {
            x if x == SortTarget::Key as i32 => a.key.cmp(&b.key),
            x if x == SortTarget::Version as i32 => a.version.cmp(&b.version),
            x if x == SortTarget::Create as i32 => a.create_revision.cmp(&b.create_revision),
            x if x == SortTarget::Mod as i32 => a.mod_revision.cmp(&b.mod_revision),
            x if x == SortTarget::Value as i32 => a.value.cmp(&b.value),
            _ => a.key.cmp(&b.key),
        };
        if asc { o } else { o.reverse() }
    });
}

#[tonic::async_trait]
impl Kv for KvService {
    async fn range(
        &self,
        request: tonic::Request<RangeRequest>,
    ) -> Result<tonic::Response<RangeResponse>, tonic::Status> {
        self.metrics.mvcc_range.inc();
        self.metrics
            .observe("etcdserverpb.KV", "Range", async {
                Ok(tonic::Response::new(
                    self.do_range(&request.into_inner(), None, &[], &HashMap::new())
                        .await?,
                ))
            })
            .await
    }

    async fn put(
        &self,
        request: tonic::Request<PutRequest>,
    ) -> Result<tonic::Response<PutResponse>, tonic::Status> {
        self.metrics.mvcc_put.inc();
        self.metrics
            .observe("etcdserverpb.KV", "Put", async {
                let (tx, rx) = oneshot::channel();
                self.submit(PendingRpc::Put(request.into_inner(), tx)).await;
                let response = rx
                    .await
                    .map_err(|_| tonic::Status::internal("write group dropped"))??;
                Ok(tonic::Response::new(response))
            })
            .await
    }

    async fn delete_range(
        &self,
        request: tonic::Request<DeleteRangeRequest>,
    ) -> Result<tonic::Response<DeleteRangeResponse>, tonic::Status> {
        self.metrics.mvcc_delete.inc();
        self.metrics
            .observe("etcdserverpb.KV", "DeleteRange", async {
                let (tx, rx) = oneshot::channel();
                self.submit(PendingRpc::Delete(request.into_inner(), tx))
                    .await;
                let response = rx
                    .await
                    .map_err(|_| tonic::Status::internal("write group dropped"))??;
                Ok(tonic::Response::new(response))
            })
            .await
    }

    async fn txn(
        &self,
        request: tonic::Request<TxnRequest>,
    ) -> Result<tonic::Response<TxnResponse>, tonic::Status> {
        self.metrics.mvcc_txn.inc();
        self.metrics
            .observe("etcdserverpb.KV", "Txn", async {
                let (tx, rx) = oneshot::channel();
                self.submit(PendingRpc::Txn(request.into_inner(), tx)).await;
                let response = rx
                    .await
                    .map_err(|_| tonic::Status::internal("write group dropped"))??;
                Ok(tonic::Response::new(response))
            })
            .await
    }

    async fn compact(
        &self,
        request: tonic::Request<CompactionRequest>,
    ) -> Result<tonic::Response<CompactionResponse>, tonic::Status> {
        // No write lock: compaction only drops non-live history below the
        // watermark (live rows are never touched), and the backend serializes
        // the watermark plus each delete chunk on its own lock, so writers
        // keep committing between chunks instead of stalling.
        self.metrics
            .observe("etcdserverpb.KV", "Compact", async {
                let req = request.into_inner();
                let cur = self.backend.current_revision().await;
                if req.revision <= 0 || req.revision > cur {
                    return Err(tonic::Status::out_of_range(
                        "etcdserver: mvcc: required revision is a future revision",
                    ));
                }
                let rev = self
                    .backend
                    .compact(req.revision)
                    .await
                    .map_err(status_err)?;
                Ok(tonic::Response::new(CompactionResponse {
                    header: Some(header(rev)),
                }))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Revision;

    fn kv(key: &[u8], version: i64, create: Revision, modified: Revision) -> KeyValue {
        KeyValue {
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(key),
            create_revision: create,
            mod_revision: modified,
            version,
            lease: 0,
        }
    }

    fn rows() -> Vec<KeyValue> {
        vec![kv(b"b", 1, 2, 4), kv(b"a", 3, 1, 5), kv(b"c", 2, 3, 3)]
    }

    fn keys(kvs: &[KeyValue]) -> Vec<&[u8]> {
        kvs.iter().map(|kv| kv.key.as_ref()).collect()
    }

    #[test]
    fn sort_kvs_covers_targets_and_directions() {
        use crate::etcdserverpb::range_request::{SortOrder, SortTarget};
        let none = SortOrder::None as i32;
        let asc = SortOrder::Ascend as i32;
        let desc = SortOrder::Descend as i32;
        let (key, version, create, modr, value) = (
            SortTarget::Key as i32,
            SortTarget::Version as i32,
            SortTarget::Create as i32,
            SortTarget::Mod as i32,
            SortTarget::Value as i32,
        );
        let mut kvs = rows();
        sort_kvs(&mut kvs, none, version);
        assert_eq!(keys(&kvs), vec![b"b".as_slice(), b"a", b"c"]);
        sort_kvs(&mut kvs, asc, key);
        assert_eq!(keys(&kvs), vec![b"a".as_slice(), b"b", b"c"]);
        sort_kvs(&mut kvs, desc, key);
        assert_eq!(keys(&kvs), vec![b"c".as_slice(), b"b", b"a"]);
        sort_kvs(&mut kvs, asc, version);
        assert_eq!(keys(&kvs), vec![b"b".as_slice(), b"c", b"a"]);
        sort_kvs(&mut kvs, desc, version);
        assert_eq!(keys(&kvs), vec![b"a".as_slice(), b"c", b"b"]);
        sort_kvs(&mut kvs, asc, create);
        assert_eq!(keys(&kvs), vec![b"a".as_slice(), b"b", b"c"]);
        sort_kvs(&mut kvs, asc, modr);
        assert_eq!(keys(&kvs), vec![b"c".as_slice(), b"b", b"a"]);
        sort_kvs(&mut kvs, desc, value);
        assert_eq!(keys(&kvs), vec![b"c".as_slice(), b"b", b"a"]);
        // Unknown targets fall back to key order.
        sort_kvs(&mut kvs, asc, 999);
        assert_eq!(keys(&kvs), vec![b"a".as_slice(), b"b", b"c"]);
        sort_kvs(&mut kvs, desc, 999);
        assert_eq!(keys(&kvs), vec![b"c".as_slice(), b"b", b"a"]);
    }

    #[test]
    fn write_batch_dedupes_and_tracks_revision() {
        let mut batch = WriteBatch {
            base: 7,
            reads: ReadSet::default(),
            events: Vec::new(),
        };
        assert_eq!(batch.revision(), 7);
        let event = |key: &[u8]| Event {
            revision: 8,
            key: Bytes::copy_from_slice(key),
            deleted: false,
            kv: None,
            prev_kv: None,
        };
        batch.push(event(b"a")).unwrap();
        assert_eq!(batch.revision(), 8);
        let err = batch.push(event(b"a")).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        // Point reads keep the first observation; ranges accumulate.
        batch.record_point(b"p", Some(3));
        batch.record_point(b"p", Some(4));
        assert_eq!(batch.reads.points, vec![(Bytes::from("p"), Some(3))]);
        batch.record_range(b"r", None, &ListOptions::default(), &[], 0);
        batch.record_range(b"r", None, &ListOptions::default(), &[], 0);
        assert_eq!(batch.reads.ranges.len(), 2);
    }

    #[test]
    fn txn_point_keys_collects_points_recursively() {
        use crate::etcdserverpb::{
            Compare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest,
            request_op::Request,
        };
        let op = |request: Request| RequestOp {
            request: Some(request),
        };
        let req = TxnRequest {
            compare: vec![
                Compare {
                    key: b"cmp-point".to_vec(),
                    ..Default::default()
                },
                Compare {
                    key: b"cmp-range".to_vec(),
                    range_end: b"cmp-range0".to_vec(),
                    ..Default::default()
                },
            ],
            success: vec![
                op(Request::RequestPut(PutRequest {
                    key: b"put".to_vec(),
                    ..Default::default()
                })),
                op(Request::RequestDeleteRange(DeleteRangeRequest {
                    key: b"del-point".to_vec(),
                    ..Default::default()
                })),
                op(Request::RequestDeleteRange(DeleteRangeRequest {
                    key: b"del-range".to_vec(),
                    range_end: vec![0],
                    ..Default::default()
                })),
                op(Request::RequestRange(RangeRequest {
                    key: b"get-point".to_vec(),
                    ..Default::default()
                })),
                op(Request::RequestTxn(TxnRequest {
                    compare: vec![Compare {
                        key: b"nested-cmp".to_vec(),
                        ..Default::default()
                    }],
                    success: vec![op(Request::RequestPut(PutRequest {
                        key: b"nested-put".to_vec(),
                        ..Default::default()
                    }))],
                    ..Default::default()
                })),
            ],
            failure: vec![op(Request::RequestRange(RangeRequest {
                key: b"get-ranged".to_vec(),
                range_end: b"z".to_vec(),
                ..Default::default()
            }))],
        };
        let mut keys = Vec::new();
        KvService::txn_point_keys(&req, &mut keys);
        let mut got: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                b"cmp-point".to_vec(),
                b"del-point".to_vec(),
                b"get-point".to_vec(),
                b"nested-cmp".to_vec(),
                b"nested-put".to_vec(),
                b"put".to_vec(),
            ]
        );
    }

    #[test]
    fn txn_point_keys_stops_at_max_depth() {
        use crate::etcdserverpb::{PutRequest, RequestOp, TxnRequest, request_op::Request};
        use std::collections::HashSet;
        let put = |key: Vec<u8>| RequestOp {
            request: Some(Request::RequestPut(PutRequest {
                key,
                ..Default::default()
            })),
        };
        // Twelve nested layers, one key per layer; the build evaluates
        // depths 0..=MAX_TXN_DEPTH and rejects deeper nests.
        let mut inner = TxnRequest {
            success: vec![put(b"depth-12".to_vec())],
            ..Default::default()
        };
        for d in (0..12).rev() {
            inner = TxnRequest {
                success: vec![
                    put(format!("depth-{d}").into_bytes()),
                    RequestOp {
                        request: Some(Request::RequestTxn(inner)),
                    },
                ],
                ..Default::default()
            };
        }
        let mut keys = Vec::new();
        KvService::txn_point_keys(&inner, &mut keys);
        let got: HashSet<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
        for d in 0..=MAX_TXN_DEPTH {
            assert!(
                got.contains(&format!("depth-{d}").into_bytes()),
                "depth {d} collected"
            );
        }
        for d in (MAX_TXN_DEPTH + 1)..=12 {
            assert!(
                !got.contains(&format!("depth-{d}").into_bytes()),
                "depth {d} cut off"
            );
        }
    }

    #[test]
    fn txn_point_keys_truncates_at_cap() {
        use crate::etcdserverpb::{PutRequest, RequestOp, TxnRequest, request_op::Request};
        let req = TxnRequest {
            success: (0..600)
                .map(|i| RequestOp {
                    request: Some(Request::RequestPut(PutRequest {
                        key: format!("cap-{i:04}").into_bytes(),
                        ..Default::default()
                    })),
                })
                .collect(),
            ..Default::default()
        };
        let mut keys = Vec::new();
        KvService::txn_point_keys(&req, &mut keys);
        // Early truncation: exactly the cap, never the full 600.
        assert_eq!(keys.len(), KvService::MAX_PREFETCH_KEYS);
    }

    #[test]
    fn txn_point_keys_covers_failure_branch_and_defers_validation() {
        use crate::etcdserverpb::{PutRequest, RequestOp, TxnRequest, request_op::Request};
        let put = |key: Vec<u8>| RequestOp {
            request: Some(Request::RequestPut(PutRequest {
                key,
                ..Default::default()
            })),
        };
        // Invalid keys are collected raw here; prefetch_keys rejects them
        // via validate_key before any backend read (see next test).
        let req = TxnRequest {
            failure: vec![put(b"failure-put".to_vec()), put(vec![0xff, 0xfe])],
            ..Default::default()
        };
        let mut keys = Vec::new();
        KvService::txn_point_keys(&req, &mut keys);
        let got: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
        assert!(got.contains(&b"failure-put".to_vec()));
        assert!(got.contains(&vec![0xff, 0xfe]));
    }

    #[test]
    fn retarget_rewrites_nested_txn_headers() {
        let mut op = ResponseOp {
            response: Some(Response::ResponseTxn(crate::etcdserverpb::TxnResponse {
                header: Some(crate::etcdserverpb::ResponseHeader {
                    revision: 1,
                    ..Default::default()
                }),
                responses: vec![ResponseOp {
                    response: Some(Response::ResponsePut(crate::etcdserverpb::PutResponse {
                        header: Some(crate::etcdserverpb::ResponseHeader {
                            revision: 1,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            })),
        };
        KvService::retarget(&mut op, 9);
        let inner_put = match op.response.as_ref().unwrap() {
            Response::ResponseTxn(t) => match t.responses[0].response.as_ref().unwrap() {
                Response::ResponsePut(p) => p,
                _ => panic!("expected put"),
            },
            _ => panic!("expected txn"),
        };
        assert_eq!(inner_put.header.as_ref().unwrap().revision, 9);
        // A response without header or body is a no-op, not a panic.
        let mut bare = ResponseOp { response: None };
        KvService::retarget(&mut bare, 9);
        for response in [
            Response::ResponseRange(crate::etcdserverpb::RangeResponse::default()),
            Response::ResponsePut(crate::etcdserverpb::PutResponse::default()),
            Response::ResponseDeleteRange(crate::etcdserverpb::DeleteRangeResponse::default()),
            Response::ResponseTxn(crate::etcdserverpb::TxnResponse::default()),
        ] {
            let mut no_header = ResponseOp {
                response: Some(response),
            };
            KvService::retarget(&mut no_header, 9);
        }
    }
}

#[cfg(test)]
mod eval_tests {
    use super::*;
    use crate::{MemoryBackend, backend::ReadSet};

    async fn service() -> KvService {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let writes: CommitLock = Arc::new(tokio::sync::Mutex::new(()));
        KvService::new(backend, writes, Arc::new(crate::http::Metrics::new()))
            .expect("default knobs validate at construction")
    }

    fn cmp_value(key: &[u8]) -> Compare {
        use crate::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
        Compare {
            result: CompareResult::Equal as i32,
            target: CompareTarget::Value as i32,
            key: key.to_vec(),
            target_union: Some(TargetUnion::Value(b"x".to_vec())),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn missing_key_value_compare_is_false() {
        let svc = service().await;
        let mut batch = WriteBatch {
            base: 1,
            reads: ReadSet::default(),
            events: Vec::new(),
        };
        assert!(
            !svc.eval_compare(&cmp_value(b"absent"), &mut batch, &[], &HashMap::new())
                .await
                .unwrap()
        );
    }

    async fn seed(svc: &KvService, key: &[u8], value: &[u8]) {
        let key = Bytes::copy_from_slice(key);
        svc.backend
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 0,
                    key: key.clone(),
                    deleted: false,
                    kv: Some(KeyValue {
                        key,
                        value: Bytes::copy_from_slice(value),
                        create_revision: 0,
                        mod_revision: 0,
                        version: 1,
                        lease: 0,
                    }),
                    prev_kv: None,
                }],
            )
            .await
            .unwrap();
    }

    /// Group prefetch walks the whole transaction tree: compares plus
    /// put/delete/get keys in both branches, including nested transactions.
    /// Range operations stay out (the point cache cannot serve them).
    #[tokio::test]
    async fn prefetch_collects_txn_branch_keys() {
        use crate::etcdserverpb::request_op::Request;
        let svc = service().await;
        for (key, value) in [
            (b"cmp".as_slice(), b"v".as_slice()),
            (b"put".as_slice(), b"v".as_slice()),
            (b"nested".as_slice(), b"v".as_slice()),
        ] {
            seed(&svc, key, value).await;
        }
        let op = |request: Request| RequestOp {
            request: Some(request),
        };
        let req = TxnRequest {
            compare: vec![Compare {
                key: b"cmp".to_vec(),
                ..Default::default()
            }],
            success: vec![
                op(Request::RequestPut(PutRequest {
                    key: b"put".to_vec(),
                    ..Default::default()
                })),
                op(Request::RequestRange(RangeRequest {
                    key: b"get".to_vec(),
                    ..Default::default()
                })),
                op(Request::RequestTxn(TxnRequest {
                    success: vec![op(Request::RequestPut(PutRequest {
                        key: b"nested".to_vec(),
                        ..Default::default()
                    }))],
                    ..Default::default()
                })),
            ],
            failure: vec![op(Request::RequestDeleteRange(DeleteRangeRequest {
                key: b"del".to_vec(),
                ..Default::default()
            }))],
        };
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let pre = svc.prefetch(&[PendingRpc::Txn(req, tx)]).await;
        for key in [b"cmp".as_slice(), b"put", b"nested", b"get", b"del"] {
            assert!(pre.contains_key(key), "missing prefetch for {key:?}");
        }
        // Seeded keys resolve; missing keys map to None (per-build reads
        // still run for them).
        assert!(pre[&Bytes::from("put")].is_some());
        assert!(pre[&Bytes::from("del")].is_none());
    }

    /// Commit gate for cancellation tests: blocks `commit`/`commit_batch`
    /// until released, so a group can be held mid-flight deterministically.
    /// Counts `list` calls so prefetch-round tests can prove reuse.
    /// Optionally also blocks backend `list` calls (the build-window
    /// prefetch) on the same release, so a group can be held mid-build.
    struct GateBackend {
        inner: MemoryBackend,
        entered: std::sync::atomic::AtomicBool,
        released: std::sync::atomic::AtomicBool,
        release: tokio::sync::Notify,
        lists: std::sync::atomic::AtomicUsize,
        block_lists: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl Backend for GateBackend {
        async fn current_revision(&self) -> Revision {
            self.inner.current_revision().await
        }
        async fn initialize(&self) -> crate::error::Result<()> {
            self.inner.initialize().await
        }
        async fn list(
            &self,
            prefix: &[u8],
            range_end: Option<&[u8]>,
            opts: ListOptions,
        ) -> crate::error::Result<(Revision, Vec<KeyValue>, i64)> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            while self.block_lists.load(Ordering::SeqCst) && !self.released.load(Ordering::SeqCst) {
                self.release.notified().await;
            }
            self.inner.list(prefix, range_end, opts).await
        }
        async fn commit(
            &self,
            reads: ReadSet,
            events: Vec<Event>,
        ) -> crate::error::Result<Revision> {
            self.entered.store(true, Ordering::SeqCst);
            if !self.released.load(Ordering::SeqCst) {
                self.release.notified().await;
            }
            self.inner.commit(reads, events).await
        }
        async fn commit_batch(
            &self,
            batches: Vec<(ReadSet, Vec<Event>)>,
        ) -> Vec<crate::error::Result<Revision>> {
            self.entered.store(true, Ordering::SeqCst);
            if !self.released.load(Ordering::SeqCst) {
                self.release.notified().await;
            }
            self.inner.commit_batch(batches).await
        }
        async fn compact(&self, rev: Revision) -> crate::error::Result<Revision> {
            self.inner.compact(rev).await
        }
        async fn db_size(&self) -> i64 {
            self.inner.db_size().await
        }
        async fn storage_stats(&self) -> crate::error::Result<crate::backend::StorageStats> {
            self.inner.storage_stats().await
        }
        fn validate_key(&self, key: &[u8]) -> crate::error::Result<()> {
            self.inner.validate_key(key)
        }
        async fn events(&self, from: Revision, to: Revision) -> crate::error::Result<Vec<Event>> {
            self.inner.events(from, to).await
        }
        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Event>> {
            self.inner.subscribe()
        }
        async fn lease_grant(
            &self,
            ttl: i64,
            requested: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<LeaseId> {
            self.inner.lease_grant(ttl, requested, now_ms).await
        }
        async fn lease_lookup(
            &self,
            id: LeaseId,
        ) -> crate::error::Result<Option<crate::backend::LeaseState>> {
            self.inner.lease_lookup(id).await
        }
        async fn lease_keepalive(
            &self,
            id: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<Option<i64>> {
            self.inner.lease_keepalive(id, now_ms).await
        }
        async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> crate::error::Result<bool> {
            self.inner.lease_attach(id, key).await
        }
        async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> crate::error::Result<()> {
            self.inner.lease_detach(id, key).await
        }
        async fn lease_take_expired(
            &self,
            now_ms: u64,
        ) -> crate::error::Result<Vec<(LeaseId, Vec<Vec<u8>>)>> {
            self.inner.lease_take_expired(now_ms).await
        }
        async fn lease_revoke(&self, id: LeaseId) -> crate::error::Result<Vec<Vec<u8>>> {
            self.inner.lease_revoke(id).await
        }
        async fn lease_ids(&self) -> crate::error::Result<Vec<LeaseId>> {
            self.inner.lease_ids().await
        }
    }

    /// Backend whose `list` always fails: models a storage outage for the
    /// prefetch-amplification test. Counts calls so the test can prove the
    /// failure path runs a bounded number of rounds, never a retry loop.
    struct FailListBackend {
        inner: MemoryBackend,
        lists: std::sync::atomic::AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Backend for FailListBackend {
        async fn current_revision(&self) -> Revision {
            self.inner.current_revision().await
        }
        async fn initialize(&self) -> crate::error::Result<()> {
            self.inner.initialize().await
        }
        async fn list(
            &self,
            _prefix: &[u8],
            _range_end: Option<&[u8]>,
            _opts: ListOptions,
        ) -> crate::error::Result<(Revision, Vec<KeyValue>, i64)> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            Err(Error::Backend(Box::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "outage",
            ))))
        }
        async fn commit(
            &self,
            reads: ReadSet,
            events: Vec<Event>,
        ) -> crate::error::Result<Revision> {
            self.inner.commit(reads, events).await
        }
        async fn compact(&self, rev: Revision) -> crate::error::Result<Revision> {
            self.inner.compact(rev).await
        }
        async fn db_size(&self) -> i64 {
            self.inner.db_size().await
        }
        fn validate_key(&self, key: &[u8]) -> crate::error::Result<()> {
            self.inner.validate_key(key)
        }
        async fn events(&self, from: Revision, to: Revision) -> crate::error::Result<Vec<Event>> {
            self.inner.events(from, to).await
        }
        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Event>> {
            self.inner.subscribe()
        }
        async fn lease_grant(
            &self,
            ttl: i64,
            requested: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<LeaseId> {
            self.inner.lease_grant(ttl, requested, now_ms).await
        }
        async fn lease_lookup(
            &self,
            id: LeaseId,
        ) -> crate::error::Result<Option<crate::backend::LeaseState>> {
            self.inner.lease_lookup(id).await
        }
        async fn lease_keepalive(
            &self,
            id: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<Option<i64>> {
            self.inner.lease_keepalive(id, now_ms).await
        }
        async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> crate::error::Result<bool> {
            self.inner.lease_attach(id, key).await
        }
        async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> crate::error::Result<()> {
            self.inner.lease_detach(id, key).await
        }
        async fn lease_take_expired(
            &self,
            now_ms: u64,
        ) -> crate::error::Result<Vec<(LeaseId, Vec<Vec<u8>>)>> {
            self.inner.lease_take_expired(now_ms).await
        }
        async fn lease_revoke(&self, id: LeaseId) -> crate::error::Result<Vec<Vec<u8>>> {
            self.inner.lease_revoke(id).await
        }
        async fn lease_ids(&self) -> crate::error::Result<Vec<LeaseId>> {
            self.inner.lease_ids().await
        }
    }

    /// Lease-failing backend wrapper: delegates everything to the memory
    /// backend except `lease_attach`/`lease_detach`, which fail while the
    /// flag is set. Models a lease-table outage after the write committed.
    struct FailLeaseBackend {
        inner: MemoryBackend,
        fail: std::sync::atomic::AtomicBool,
        /// When set, `lease_attach` reports the lease as vanished
        /// (`Ok(false)`) instead of failing: the grant exists at check time
        /// but is gone by the post-commit attach.
        vanish: std::sync::atomic::AtomicBool,
        /// Per-lease variant of `vanish`: only these ids report vanished,
        /// so a test can fail one change in a multi-lease batch while the
        /// rest attach normally.
        vanish_ids: std::sync::Mutex<Vec<LeaseId>>,
    }
    #[async_trait::async_trait]
    impl Backend for FailLeaseBackend {
        async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> crate::error::Result<bool> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(crate::error::Error::Backend(
                    "injected lease failure".into(),
                ));
            }
            if self.vanish.load(Ordering::SeqCst) || self.vanish_ids.lock().unwrap().contains(&id) {
                return Ok(false);
            }
            self.inner.lease_attach(id, key).await
        }
        async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> crate::error::Result<()> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(crate::error::Error::Backend(
                    "injected lease failure".into(),
                ));
            }
            self.inner.lease_detach(id, key).await
        }
        async fn current_revision(&self) -> Revision {
            self.inner.current_revision().await
        }
        async fn initialize(&self) -> crate::error::Result<()> {
            self.inner.initialize().await
        }
        async fn commit(
            &self,
            reads: crate::backend::ReadSet,
            events: Vec<Event>,
        ) -> crate::error::Result<Revision> {
            self.inner.commit(reads, events).await
        }
        async fn list(
            &self,
            prefix: &[u8],
            range_end: Option<&[u8]>,
            opts: ListOptions,
        ) -> crate::error::Result<(Revision, Vec<KeyValue>, i64)> {
            self.inner.list(prefix, range_end, opts).await
        }
        async fn compact(&self, rev: Revision) -> crate::error::Result<Revision> {
            self.inner.compact(rev).await
        }
        async fn db_size(&self) -> i64 {
            self.inner.db_size().await
        }
        async fn events(&self, from: Revision, to: Revision) -> crate::error::Result<Vec<Event>> {
            self.inner.events(from, to).await
        }
        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Event>> {
            self.inner.subscribe()
        }
        async fn lease_grant(
            &self,
            ttl: i64,
            requested: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<LeaseId> {
            self.inner.lease_grant(ttl, requested, now_ms).await
        }
        async fn lease_lookup(
            &self,
            id: LeaseId,
        ) -> crate::error::Result<Option<crate::backend::LeaseState>> {
            self.inner.lease_lookup(id).await
        }
        async fn lease_keepalive(
            &self,
            id: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<Option<i64>> {
            self.inner.lease_keepalive(id, now_ms).await
        }
        async fn lease_take_expired(
            &self,
            now_ms: u64,
        ) -> crate::error::Result<Vec<(LeaseId, Vec<Vec<u8>>)>> {
            self.inner.lease_take_expired(now_ms).await
        }
        async fn lease_revoke(&self, id: LeaseId) -> crate::error::Result<Vec<Vec<u8>>> {
            self.inner.lease_revoke(id).await
        }
        async fn lease_ids(&self) -> crate::error::Result<Vec<LeaseId>> {
            self.inner.lease_ids().await
        }
    }

    /// Counting backend wrapper for fast-lane routing tests: records
    /// `put_one`/`delete_one`/`commit` calls so tests prove which path a
    /// write took, and gates the fast lane via `supports_fast_one`. Sits
    /// above [`FailLeaseBackend`] so lease outages hit both paths.
    struct SpyBackend {
        inner: FailLeaseBackend,
        fast_one: std::sync::atomic::AtomicBool,
        put_ones: std::sync::atomic::AtomicUsize,
        delete_ones: std::sync::atomic::AtomicUsize,
        commits: std::sync::atomic::AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Backend for SpyBackend {
        fn supports_fast_one(&self) -> bool {
            self.fast_one.load(Ordering::SeqCst)
        }
        async fn put_one(
            &self,
            req: crate::backend::PutOneRequest,
        ) -> crate::error::Result<crate::backend::PutOneResponse> {
            self.put_ones.fetch_add(1, Ordering::SeqCst);
            self.inner.put_one(req).await
        }
        async fn delete_one(
            &self,
            key: Bytes,
            want_prev_kv: bool,
        ) -> crate::error::Result<crate::backend::DeleteOneResponse> {
            self.delete_ones.fetch_add(1, Ordering::SeqCst);
            self.inner.delete_one(key, want_prev_kv).await
        }
        async fn commit(
            &self,
            reads: crate::backend::ReadSet,
            events: Vec<Event>,
        ) -> crate::error::Result<Revision> {
            self.commits.fetch_add(1, Ordering::SeqCst);
            self.inner.commit(reads, events).await
        }
        async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> crate::error::Result<bool> {
            self.inner.lease_attach(id, key).await
        }
        async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> crate::error::Result<()> {
            self.inner.lease_detach(id, key).await
        }
        async fn current_revision(&self) -> Revision {
            self.inner.current_revision().await
        }
        async fn initialize(&self) -> crate::error::Result<()> {
            self.inner.initialize().await
        }
        async fn list(
            &self,
            prefix: &[u8],
            range_end: Option<&[u8]>,
            opts: ListOptions,
        ) -> crate::error::Result<(Revision, Vec<KeyValue>, i64)> {
            self.inner.list(prefix, range_end, opts).await
        }
        async fn compact(&self, rev: Revision) -> crate::error::Result<Revision> {
            self.inner.compact(rev).await
        }
        async fn db_size(&self) -> i64 {
            self.inner.db_size().await
        }
        async fn events(&self, from: Revision, to: Revision) -> crate::error::Result<Vec<Event>> {
            self.inner.events(from, to).await
        }
        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Event>> {
            self.inner.subscribe()
        }
        async fn lease_grant(
            &self,
            ttl: i64,
            requested: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<LeaseId> {
            self.inner.lease_grant(ttl, requested, now_ms).await
        }
        async fn lease_lookup(
            &self,
            id: LeaseId,
        ) -> crate::error::Result<Option<crate::backend::LeaseState>> {
            self.inner.lease_lookup(id).await
        }
        async fn lease_keepalive(
            &self,
            id: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<Option<i64>> {
            self.inner.lease_keepalive(id, now_ms).await
        }
        async fn lease_take_expired(
            &self,
            now_ms: u64,
        ) -> crate::error::Result<Vec<(LeaseId, Vec<Vec<u8>>)>> {
            self.inner.lease_take_expired(now_ms).await
        }
        async fn lease_revoke(&self, id: LeaseId) -> crate::error::Result<Vec<Vec<u8>>> {
            self.inner.lease_revoke(id).await
        }
        async fn lease_ids(&self) -> crate::error::Result<Vec<LeaseId>> {
            self.inner.lease_ids().await
        }
    }

    /// A stale prefetch is only a hint: the build records the stale
    /// observation, and the commit revalidates it into a conflict instead
    /// of committing over the rival write.
    #[tokio::test]
    async fn stale_prefetch_is_revalidated_as_conflict() {
        let svc = service().await;
        seed(&svc, b"s", b"v1").await;
        let (_, rows, _) = svc
            .backend
            .list(b"s", None, ListOptions::default())
            .await
            .unwrap();
        let stale_kv = rows.into_iter().next();
        // Rival write moves the key after the prefetch-shaped snapshot.
        seed(&svc, b"s", b"v2").await;
        let mut batch = svc.batch().await;
        let stale = HashMap::from([(Bytes::from("s"), stale_kv)]);
        let mut slot = Some(&mut batch);
        svc.fetch(b"s", None, ListOptions::default(), &mut slot, &[], &stale)
            .await
            .unwrap();
        let err = svc
            .backend
            .commit(slot.unwrap().reads.clone(), Vec::new())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Conflict));
    }

    /// Only solo unary puts and single-key deletes with keys take the
    /// fast lane; empty keys, range deletes, and transactions stay on the
    /// build-then-commit path, so the apiserver (Txn) path is untouched.
    #[test]
    fn fast_lane_eligibility() {
        fn put_rpc(key: &[u8]) -> PendingRpc {
            let (tx, _rx) = tokio::sync::oneshot::channel();
            PendingRpc::Put(put_req(key, b"v"), tx)
        }
        fn del_rpc(key: &[u8], end: &[u8]) -> PendingRpc {
            let (tx, _rx) = tokio::sync::oneshot::channel();
            PendingRpc::Delete(
                DeleteRangeRequest {
                    key: key.to_vec(),
                    range_end: end.to_vec(),
                    ..Default::default()
                },
                tx,
            )
        }
        fn txn_rpc() -> PendingRpc {
            let (tx, _rx) = tokio::sync::oneshot::channel();
            PendingRpc::Txn(TxnRequest::default(), tx)
        }
        assert!(KvService::fast_one_eligible(&put_rpc(b"k")));
        assert!(!KvService::fast_one_eligible(&put_rpc(b"")));
        assert!(KvService::fast_one_eligible(&del_rpc(b"k", b"")));
        assert!(!KvService::fast_one_eligible(&del_rpc(b"", b"")));
        assert!(!KvService::fast_one_eligible(&del_rpc(b"k", b"z")));
        assert!(!KvService::fast_one_eligible(&txn_rpc()));
    }

    /// A solo unary put/delete with a quiet streak commits through the
    /// fast lane (fetch skipped, predecessor honored); empty keys and
    /// transactions stay on the existing path with identical outcomes.
    #[tokio::test]
    async fn fast_lane_serves_solo_unary_writes() {
        use crate::etcdserverpb::{
            compare::{CompareResult, CompareTarget, TargetUnion},
            request_op::Request,
        };
        let svc = service().await;
        // Quiet streak: the fast lane is armed from the first write.
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        async fn run_put(svc: &KvService, req: PutRequest) -> PutResponse {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let guard = svc.writes.clone().lock_owned().await;
            svc.run_group(vec![PendingRpc::Put(req, tx)], guard).await;
            rx.await.unwrap().unwrap()
        }
        async fn run_del(svc: &KvService, req: DeleteRangeRequest) -> DeleteRangeResponse {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let guard = svc.writes.clone().lock_owned().await;
            svc.run_group(vec![PendingRpc::Delete(req, tx)], guard)
                .await;
            rx.await.unwrap().unwrap()
        }
        // Overwrite chain answers with predecessors when asked.
        run_put(&svc, put_req(b"u", b"v0")).await;
        let mut req = put_req(b"u", b"v1");
        req.prev_kv = true;
        let resp = run_put(&svc, req).await;
        assert_eq!(resp.prev_kv.unwrap().value, b"v0");
        assert_eq!(resp.header.unwrap().revision, 3);
        // Single-key delete, then its absent-key no-op.
        let del = |prev_kv: bool| DeleteRangeRequest {
            key: b"u".to_vec(),
            prev_kv,
            ..Default::default()
        };
        let resp = run_del(&svc, del(true)).await;
        assert_eq!(resp.deleted, 1);
        assert_eq!(resp.prev_kvs[0].value, b"v1");
        let resp = run_del(&svc, del(false)).await;
        assert_eq!(resp.deleted, 0);
        assert!(resp.prev_kvs.is_empty());
        // A solo transaction never takes the fast lane: compare semantics
        // still decide the branch, committed through the group path.
        let txn = TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Version as i32,
                key: b"t".to_vec(),
                target_union: Some(TargetUnion::Version(0)),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"t", b"v"))),
            }],
            ..Default::default()
        };
        let (probe_tx, _probe_rx) = tokio::sync::oneshot::channel();
        assert!(!KvService::fast_one_eligible(&PendingRpc::Txn(
            txn.clone(),
            probe_tx
        )));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let guard = svc.writes.clone().lock_owned().await;
        svc.run_group(vec![PendingRpc::Txn(txn, tx)], guard).await;
        let resp = rx.await.unwrap().unwrap();
        assert!(resp.succeeded);
        assert_eq!(resp.header.unwrap().revision, 5);
        // Empty keys stay on the existing path with the same error.
        let err = svc
            .put(tonic::Request::new(put_req(b"", b"v")))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    /// Collected keys the backend cannot store never reach a backend read:
    /// `prefetch_keys` filters them through `validate_key`, so the round
    /// cannot fail on them; the build rejects them later with an explicit
    /// error instead.
    #[tokio::test]
    async fn prefetch_keys_tolerates_collected_invalid_keys() {
        // Collection passes keys through raw; the permissive memory
        // backend reads them as misses, while SQL backends filter them in
        // prefetch_keys' validate_key retain. Either way an invalid
        // collected key never fails the prefetch round.
        let svc = service().await;
        seed(&svc, b"valid", b"v").await;
        let out = svc
            .prefetch_keys(&[Bytes::from_static(b"valid"), Bytes::from(vec![0xff, 0xfe])])
            .await;
        assert_eq!(
            out.get(&Bytes::from_static(b"valid"))
                .unwrap()
                .as_ref()
                .unwrap()
                .key,
            Bytes::from_static(b"valid")
        );
        assert!(
            out.get(&Bytes::from(vec![0xff, 0xfe])).unwrap().is_none(),
            "invalid key reads as a miss on a permissive backend"
        );
    }

    #[test]
    fn prefetch_width_override_parses_positive_ints_only() {
        // The measurement knob: a positive integer wins, anything else
        // keeps the default — a typo'd env must never wedge or widen the
        // prefetch beyond the pool the default was sized against.
        assert_eq!(parse_prefetch_width(None, 4), Ok(4));
        assert_eq!(parse_prefetch_width(Some("8"), 4), Ok(8));
        assert_eq!(parse_prefetch_width(Some("1"), 4), Ok(1));
        assert_eq!(parse_prefetch_width(Some("64"), 4), Ok(64));
        assert_eq!(parse_prefetch_width(Some("0"), 4), Ok(4));
        assert_eq!(parse_prefetch_width(Some("wide"), 4), Ok(4));
        assert_eq!(parse_prefetch_width(Some(""), 4), Ok(4));
        assert_eq!(parse_prefetch_width(Some("-2"), 4), Ok(4));
    }

    #[test]
    fn prefetch_width_override_rejects_values_above_the_ceiling() {
        // Loud refusal, not a silent clamp: a huge width would fan one
        // round into hundreds of concurrent backend reads and convoy the
        // Oracle pool, so operator error must surface as an error the
        // startup propagates — never hide, never panic mid-request.
        // (Before the fix this panicked via assert!: the request-time panic
        // the review flagged.)
        let err = parse_prefetch_width(Some("65"), 4).expect_err("65 must exceed the ceiling");
        assert!(err.contains("exceeds maximum"), "unexpected: {err}");
    }

    #[test]
    fn prefetch_width_override_rejects_huge_values() {
        // The unbounded-knob failure mode from the review: a typo with
        // several zeros must not widen concurrency without bound.
        let err =
            parse_prefetch_width(Some("1000000"), 4).expect_err("1000000 must exceed the ceiling");
        assert!(err.contains("exceeds maximum"), "unexpected: {err}");
    }

    // Construction-time refusal (startup, not request-time panic) is pinned
    // by scripts/env-knob-guard-test.sh against the real binary in a
    // separate process: env mutation here would race the parallel
    // KvService::new constructions in the other unit tests, so the
    // in-process suite pins the parser and the shell test pins the wiring.

    /// Strict delegate for collection tests: permissive in-memory reads,
    /// but SQL-like key rejection (non-UTF-8 or over 630 bytes — the same
    /// two rules `check_sql_key` enforces, proved against the real thing
    /// in the executor's `validate_key` test). Proves `prefetch_keys`
    /// consults `validate_key`: without the retain the rejected keys would
    /// each cost a backend read (three `list` calls here instead of one).
    struct StrictBackend {
        inner: MemoryBackend,
        lists: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Backend for StrictBackend {
        async fn current_revision(&self) -> Revision {
            self.inner.current_revision().await
        }
        async fn initialize(&self) -> crate::error::Result<()> {
            self.inner.initialize().await
        }
        async fn commit(
            &self,
            reads: ReadSet,
            events: Vec<Event>,
        ) -> crate::error::Result<Revision> {
            self.inner.commit(reads, events).await
        }
        async fn list(
            &self,
            prefix: &[u8],
            range_end: Option<&[u8]>,
            opts: ListOptions,
        ) -> crate::error::Result<(Revision, Vec<KeyValue>, i64)> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.inner.list(prefix, range_end, opts).await
        }
        async fn compact(&self, revision: Revision) -> crate::error::Result<Revision> {
            self.inner.compact(revision).await
        }
        async fn db_size(&self) -> i64 {
            self.inner.db_size().await
        }
        fn validate_key(&self, key: &[u8]) -> crate::error::Result<()> {
            std::str::from_utf8(key)
                .map_err(|_| crate::error::Error::InvalidKey("key is not valid UTF-8".into()))
                .and_then(|s| {
                    if s.len() > 630 {
                        Err(crate::error::Error::InvalidKey(format!(
                            "key exceeds 630 bytes (got {})",
                            s.len()
                        )))
                    } else {
                        Ok(())
                    }
                })
        }
        async fn events(&self, from: Revision, to: Revision) -> crate::error::Result<Vec<Event>> {
            self.inner.events(from, to).await
        }
        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Event>> {
            self.inner.subscribe()
        }
        async fn lease_grant(
            &self,
            ttl: i64,
            requested: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<LeaseId> {
            self.inner.lease_grant(ttl, requested, now_ms).await
        }
        async fn lease_lookup(
            &self,
            id: LeaseId,
        ) -> crate::error::Result<Option<crate::backend::LeaseState>> {
            self.inner.lease_lookup(id).await
        }
        async fn lease_keepalive(
            &self,
            id: LeaseId,
            now_ms: u64,
        ) -> crate::error::Result<Option<i64>> {
            self.inner.lease_keepalive(id, now_ms).await
        }
        async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> crate::error::Result<bool> {
            self.inner.lease_attach(id, key).await
        }
        async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> crate::error::Result<()> {
            self.inner.lease_detach(id, key).await
        }
        async fn lease_take_expired(
            &self,
            now_ms: u64,
        ) -> crate::error::Result<Vec<(LeaseId, Vec<Vec<u8>>)>> {
            self.inner.lease_take_expired(now_ms).await
        }
        async fn lease_revoke(&self, id: LeaseId) -> crate::error::Result<Vec<Vec<u8>>> {
            self.inner.lease_revoke(id).await
        }
        async fn lease_ids(&self) -> crate::error::Result<Vec<LeaseId>> {
            self.inner.lease_ids().await
        }
    }

    /// Collection-time filtering consults the backend's own `validate_key`:
    /// rejected collected keys are retained out before any backend read
    /// (exactly one `list` runs here, for the valid key), while a valid one
    /// resolves. Removing the retain issues three reads instead of one, so
    /// this fails before and passes after.
    #[tokio::test]
    async fn prefetch_keys_retains_sql_rejected_keys() {
        let strict = Arc::new(StrictBackend {
            inner: MemoryBackend::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
        });
        let svc = KvService::new(
            strict.clone(),
            Arc::new(tokio::sync::Mutex::new(())),
            Arc::new(crate::http::Metrics::new()),
        )
        .expect("default knobs validate at construction");
        seed(&svc, b"valid", b"v").await;
        // The seed commit is not a `list`; reset the counter so the round
        // below is measured exactly.
        strict.lists.store(0, Ordering::SeqCst);
        let bad_utf8 = Bytes::from(vec![0xff, 0xfe]);
        let bad_long = Bytes::from(vec![b'k'; 631]);
        let out = svc
            .prefetch_keys(&[
                Bytes::from_static(b"valid"),
                bad_utf8.clone(),
                bad_long.clone(),
            ])
            .await;
        assert_eq!(
            out.get(&Bytes::from_static(b"valid"))
                .unwrap()
                .as_ref()
                .unwrap()
                .key,
            Bytes::from_static(b"valid")
        );
        assert!(
            !out.contains_key(&bad_utf8),
            "non-UTF-8 key reached a backend read"
        );
        assert!(
            !out.contains_key(&bad_long),
            "overlong key reached a backend read"
        );
        assert_eq!(
            strict.lists.load(Ordering::SeqCst),
            1,
            "rejected keys must not reach backend reads"
        );
    }

    /// Group collection stops at the cap instead of gathering every job's
    /// keys and truncating: 600 puts pushed in reverse key order keep the
    /// first-collected (largest) keys, which truncating the full set would
    /// have dropped. Fails before the early cutoff; passes after.
    #[tokio::test]
    async fn group_prefetch_stops_collecting_at_cap() {
        let svc = service().await;
        let jobs: Vec<PendingRpc> = (0..600u32)
            .map(|i| {
                let (tx, _rx) = tokio::sync::oneshot::channel();
                let key = format!("k{:03}", 599 - i);
                PendingRpc::Put(put_req(key.as_bytes(), b"v"), tx)
            })
            .collect();
        let pre = svc.prefetch(&jobs).await;
        assert_eq!(pre.len(), KvService::MAX_PREFETCH_KEYS);
        assert!(
            pre.contains_key(&Bytes::from_static(b"k599")),
            "early cutoff lost the first-collected keys"
        );
    }

    /// A solo transaction reuses a non-empty group prefetch instead of
    /// re-reading: exactly one backend round serves the whole build.
    #[tokio::test]
    async fn solo_txn_reuses_nonempty_group_prefetch() {
        use crate::etcdserverpb::{RequestOp, TxnRequest, request_op::Request};
        let gate = Arc::new(GateBackend {
            inner: MemoryBackend::new(),
            entered: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(true),
            release: tokio::sync::Notify::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
            block_lists: std::sync::atomic::AtomicBool::new(false),
        });
        let mut svc = service().await;
        svc.backend = gate.clone();
        seed(&svc, b"k", b"v").await;
        let req = TxnRequest {
            success: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"k", b"v2"))),
            }],
            ..Default::default()
        };
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let built = svc.build_group_jobs(vec![PendingRpc::Txn(req, tx)]).await;
        assert_eq!(built.len(), 1);
        assert_eq!(
            gate.lists.load(Ordering::SeqCst),
            1,
            "group prefetch round serves the solo build with no re-read"
        );
    }

    /// A backend outage does not amplify into repeated prefetch rounds: the
    /// group round fails, the solo round fails once, the build read fails,
    /// and the transaction errors out — three reads total, no retry loop.
    #[tokio::test]
    async fn failed_prefetch_does_not_amplify() {
        use crate::etcdserverpb::{RequestOp, TxnRequest, request_op::Request};
        let backend = Arc::new(FailListBackend {
            inner: MemoryBackend::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut svc = service().await;
        svc.backend = backend.clone();
        let req = TxnRequest {
            success: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"k", b"v"))),
            }],
            ..Default::default()
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let built = svc.build_group_jobs(vec![PendingRpc::Txn(req, tx)]).await;
        assert!(built.is_empty());
        rx.await.unwrap().unwrap_err();
        assert_eq!(
            backend.lists.load(Ordering::SeqCst),
            3,
            "group round + solo round + build read, then the error surfaces"
        );
    }

    /// Solo-write routing helpers: run one unary Put/Delete through a full
    /// group drain and report the RPC outcome.
    async fn run_put(
        svc: &KvService,
        req: crate::etcdserverpb::PutRequest,
    ) -> Result<crate::etcdserverpb::PutResponse, tonic::Status> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let guard = svc.writes.clone().lock_owned().await;
        svc.run_group(vec![PendingRpc::Put(req, tx)], guard).await;
        rx.await.unwrap()
    }
    async fn run_delete(
        svc: &KvService,
        req: crate::etcdserverpb::DeleteRangeRequest,
    ) -> Result<crate::etcdserverpb::DeleteRangeResponse, tonic::Status> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let guard = svc.writes.clone().lock_owned().await;
        svc.run_group(vec![PendingRpc::Delete(req, tx)], guard)
            .await;
        rx.await.unwrap()
    }
    async fn spy_service() -> (KvService, std::sync::Arc<SpyBackend>) {
        let mut svc = service().await;
        let spy = std::sync::Arc::new(SpyBackend {
            inner: FailLeaseBackend {
                inner: MemoryBackend::new(),
                fail: std::sync::atomic::AtomicBool::new(false),
                vanish: std::sync::atomic::AtomicBool::new(false),
                vanish_ids: std::sync::Mutex::new(Vec::new()),
            },
            fast_one: std::sync::atomic::AtomicBool::new(true),
            put_ones: std::sync::atomic::AtomicUsize::new(0),
            delete_ones: std::sync::atomic::AtomicUsize::new(0),
            commits: std::sync::atomic::AtomicUsize::new(0),
        });
        svc.backend = spy.clone();
        (svc, spy)
    }

    /// The fast lane serves an armed solo put: exactly one `put_one`
    /// backend call, no group commit.
    #[tokio::test]
    async fn fast_lane_serves_armed_solo_put() {
        let (svc, spy) = spy_service().await;
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        let resp = run_put(&svc, put_req(b"f1", b"v")).await.unwrap();
        assert_eq!(resp.header.unwrap().revision, 2);
        assert_eq!(spy.put_ones.load(Ordering::SeqCst), 1);
        assert_eq!(spy.commits.load(Ordering::SeqCst), 0);
    }

    /// Same for a single-key delete.
    #[tokio::test]
    async fn fast_lane_serves_armed_solo_delete() {
        use crate::etcdserverpb::DeleteRangeRequest;
        let (svc, spy) = spy_service().await;
        run_put(&svc, put_req(b"f2", b"v")).await.unwrap();
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        let resp = run_delete(
            &svc,
            DeleteRangeRequest {
                key: b"f2".to_vec(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(resp.deleted > 0);
        assert_eq!(spy.delete_ones.load(Ordering::SeqCst), 1);
    }

    /// Below the streak threshold the same write takes the group path:
    /// a real commit, no `put_one`.
    #[tokio::test]
    async fn cold_streak_falls_back_to_group_path() {
        let (svc, spy) = spy_service().await;
        svc.solo_streak.store(0, Ordering::SeqCst);
        run_put(&svc, put_req(b"c1", b"v")).await.unwrap();
        assert_eq!(spy.put_ones.load(Ordering::SeqCst), 0);
        assert_eq!(spy.commits.load(Ordering::SeqCst), 1);
    }

    /// A backend that cannot beat its own solo path keeps the existing
    /// route even with an armed streak: Oracle's one-round-trip solo
    /// commits must never be displaced by the multi-step override.
    #[tokio::test]
    async fn fast_lane_respects_backend_gate() {
        let (svc, spy) = spy_service().await;
        spy.fast_one.store(false, Ordering::SeqCst);
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        let resp = run_put(&svc, put_req(b"g1", b"v")).await.unwrap();
        assert_eq!(resp.header.unwrap().revision, 2);
        assert_eq!(spy.put_ones.load(Ordering::SeqCst), 0);
        assert_eq!(spy.commits.load(Ordering::SeqCst), 1);
    }

    /// A fast-lane error still feeds the adaptive linger and the streak,
    /// exactly like a group batch that records latency and contention
    /// regardless of per-request outcomes.
    #[tokio::test]
    async fn fast_lane_error_advances_streak_and_ema() {
        let (svc, spy) = spy_service().await;
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        let mut req = put_req(b"missing", b"v");
        req.ignore_value = true;
        let err = run_put(&svc, req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            svc.solo_streak.load(Ordering::SeqCst),
            KvService::SOLO_STREAK_DISABLE + 1
        );
        assert!(svc.commit_ema_us.load(Ordering::SeqCst) > 0);
        assert_eq!(spy.put_ones.load(Ordering::SeqCst), 1);
    }

    /// Transaction traffic never takes the fast lane, even solo and armed:
    /// the apiserver (Txn-centered) path keeps its build plus group commit
    /// exactly as before.
    #[tokio::test]
    async fn txn_never_takes_fast_lane() {
        use crate::etcdserverpb::{RequestOp, TxnRequest, request_op::Request};
        let (svc, spy) = spy_service().await;
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        let req = TxnRequest {
            success: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"t1", b"v"))),
            }],
            ..Default::default()
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let guard = svc.writes.clone().lock_owned().await;
        svc.run_group(vec![PendingRpc::Txn(req, tx)], guard).await;
        let resp = rx.await.unwrap().unwrap();
        assert_eq!(resp.responses.len(), 1);
        assert_eq!(spy.put_ones.load(Ordering::SeqCst), 0);
        assert_eq!(spy.delete_ones.load(Ordering::SeqCst), 0);
        assert_eq!(spy.commits.load(Ordering::SeqCst), 1);
    }

    /// A post-commit lease outage answers the same on both paths: the
    /// write stays published, the client sees `Internal` either way.
    #[tokio::test]
    async fn fast_lane_lease_failure_matches_existing_path() {
        let (svc, spy) = spy_service().await;
        let lease = svc.backend.lease_grant(60, 0, 60_000).await.unwrap();
        spy.inner.fail.store(true, Ordering::SeqCst);
        let mut sub = svc.backend.subscribe();
        // Existing path: group commit, then the KV layer's post-commit
        // lease step fails.
        let mut req = put_req(b"lease-group", b"v");
        req.lease = lease;
        let group_err = run_put(&svc, req).await.unwrap_err();
        let group_events = sub.try_recv().expect("group write publishes");
        assert!(
            group_events
                .iter()
                .any(|e| e.key == Bytes::from_static(b"lease-group"))
        );
        // Fast lane: same shape, one unit instead of fetch-then-commit.
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        let mut sub = svc.backend.subscribe();
        let mut req = put_req(b"lease-fast", b"v");
        req.lease = lease;
        let fast_err = run_put(&svc, req).await.unwrap_err();
        let fast_events = sub.try_recv().expect("fast write publishes");
        assert!(
            fast_events
                .iter()
                .any(|e| e.key == Bytes::from_static(b"lease-fast"))
        );
        assert_eq!(group_err.code(), fast_err.code());
        assert_eq!(group_err.code(), tonic::Code::Internal);
        assert_eq!(svc.backend.current_revision().await, 3);
    }

    /// A lease that vanishes between the existence check and the
    /// post-commit attach answers identically on both unary routes:
    /// `FailedPrecondition` (`LeaseNotFound`), with the write committed
    /// either way. Before the `apply_lease_vec` fix the grouped route
    /// answered success while the fast lane errored, so the same RPC
    /// changed meaning at streak 4.
    #[tokio::test]
    async fn vanished_lease_answers_identically_on_both_unary_paths() {
        let (svc, spy) = spy_service().await;
        let lease = svc.backend.lease_grant(60, 0, 60_000).await.unwrap();
        spy.inner.vanish.store(true, Ordering::SeqCst);
        // Grouped route: build, commit, then the KV layer's post-commit
        // lease step meets the vanished lease.
        let mut req = put_req(b"lease-group", b"v");
        req.lease = lease;
        let group = run_put(&svc, req).await;
        // Prove the first leg actually took the grouped route (a cold
        // streak never reaches `put_one`): without this, both legs could
        // pass through the same route and the parity would prove nothing.
        assert_eq!(spy.put_ones.load(Ordering::SeqCst), 0);
        assert_eq!(spy.commits.load(Ordering::SeqCst), 1);
        // Fast lane: the streak gate routes the same RPC to `put_one`.
        svc.solo_streak
            .store(KvService::SOLO_STREAK_DISABLE, Ordering::SeqCst);
        let mut req = put_req(b"lease-fast", b"v");
        req.lease = lease;
        let fast = run_put(&svc, req).await;
        assert_eq!(spy.put_ones.load(Ordering::SeqCst), 1);
        assert!(
            group.is_err() && fast.is_err(),
            "both routes must error on a vanished lease (group ok: {}, fast ok: {})",
            group.is_ok(),
            fast.is_ok()
        );
        let (group_err, fast_err) = (group.unwrap_err(), fast.unwrap_err());
        assert_eq!(group_err.code(), fast_err.code());
        assert_eq!(group_err.code(), tonic::Code::FailedPrecondition);
        assert!(group_err.message().contains("lease not found"));
        assert!(fast_err.message().contains("lease not found"));
        // Both writes stayed committed: only the response changed.
        let (_, rows, _) = svc
            .backend
            .list(b"lease-group", None, ListOptions::default())
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let (_, rows, _) = svc
            .backend
            .list(b"lease-fast", None, ListOptions::default())
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
    }

    /// Every lease change runs even when an earlier one fails: the kv rows
    /// are already committed, so stopping at the first vanished lease
    /// would leave the later key attached with no expiry-deletion entry —
    /// a silent leak. The first error still surfaces and the write stays
    /// committed. Fails before the fix (the second attach never runs, so
    /// the live lease holds no keys); passes after.
    #[tokio::test]
    async fn apply_lease_vec_processes_all_changes_after_first_failure() {
        use crate::etcdserverpb::request_op::Request;
        // The build-time lease check passes (both grants exist); only the
        // post-commit attach of `bad` reports vanished, so the group
        // commits and the fix is what carries the second attach through.
        let (svc, spy) = spy_service().await;
        let bad = svc.backend.lease_grant(60, 0, 0).await.unwrap();
        let good = svc.backend.lease_grant(60, 0, 0).await.unwrap();
        spy.inner.vanish_ids.lock().unwrap().push(bad);
        let put = |key: &'static [u8], lease: LeaseId| RequestOp {
            request: Some(Request::RequestPut({
                let mut r = put_req(key, b"v");
                r.lease = lease;
                r
            })),
        };
        let txn = TxnRequest {
            compare: vec![],
            success: vec![put(b"lk1", bad), put(b"lk2", good)],
            ..Default::default()
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let guard = svc.writes.clone().lock_owned().await;
        svc.run_group(vec![PendingRpc::Txn(txn, tx)], guard).await;
        let res = rx.await.unwrap();
        assert!(res.is_err());
        assert_eq!(res.unwrap_err().code(), tonic::Code::FailedPrecondition);
        // The second attach ran despite the first failure: lk2 is
        // registered on the live lease, so it expires with it.
        let state = svc
            .backend
            .lease_lookup(good)
            .await
            .unwrap()
            .expect("live lease present");
        assert!(state.keys.iter().any(|k| k == b"lk2"));
        let expired = svc.backend.lease_take_expired(u64::MAX).await.unwrap();
        assert!(
            expired
                .iter()
                .any(|(id, keys)| *id == good && keys.iter().any(|k| k == b"lk2")),
            "lk2 must be expiry-deleted with its lease"
        );
    }

    #[tokio::test]
    async fn cancelled_leader_does_not_drop_queued_joiners() {
        use std::time::Duration;
        let gate = Arc::new(GateBackend {
            inner: MemoryBackend::new(),
            entered: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
            release: tokio::sync::Notify::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
            block_lists: std::sync::atomic::AtomicBool::new(false),
        });
        let mut svc = service().await;
        svc.backend = gate.clone();
        // Slow backend: the leader lingers, so the joiner lands in the
        // same group instead of starting its own unit.
        svc.commit_ema_us.store(1_600_000, Ordering::SeqCst);
        let svc = Arc::new(svc);
        let submit = |svc: Arc<KvService>, key: &'static [u8]| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let svc2 = svc.clone();
            let handle = tokio::spawn(async move {
                svc2.submit(PendingRpc::Put(put_req(key, b"v"), tx)).await;
            });
            (handle, rx)
        };
        // The leader drains during its linger and blocks in the commit.
        let (leader, _rx1) = submit(svc.clone(), b"a");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let (_follower, rx2) = submit(svc.clone(), b"b");
        for _ in 0..100 {
            if gate.entered.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(gate.entered.load(Ordering::SeqCst));
        // The leader's client times out mid-commit: the group must survive
        // it and still answer the joiner.
        leader.abort();
        gate.released.store(true, Ordering::SeqCst);
        gate.release.notify_waiters();
        let resp = tokio::time::timeout(Duration::from_secs(10), rx2)
            .await
            .expect("joiner answered after leader cancel")
            .expect("joiner channel open")
            .unwrap();
        assert_eq!(resp.header.unwrap().revision, 3);
    }

    /// Branch point gets honor keys_only/count_only on a prefetch hit:
    /// a key prefetched via compare (or via a later put in the same
    /// branch) must not leak values into a keys-only get, nor rows into
    /// a count-only get.
    #[tokio::test]
    async fn branch_point_gets_apply_projection_opts_on_prefetch_hit() {
        use crate::etcdserverpb::{
            compare::{CompareResult, CompareTarget, TargetUnion},
            response_op::Response,
        };
        let svc = service().await;
        seed(&svc, b"pk", b"secret").await;
        seed(&svc, b"ck", b"v").await;
        async fn run_txn(svc: &KvService, req: TxnRequest) -> TxnResponse {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let guard = svc.writes.clone().lock_owned().await;
            svc.run_group(vec![PendingRpc::Txn(req, tx)], guard).await;
            rx.await.unwrap().unwrap()
        }
        fn range_resp(mut resp: TxnResponse) -> RangeResponse {
            // First response: both txns below put the probed get first.
            match resp.responses.remove(0).response.unwrap() {
                Response::ResponseRange(rr) => rr,
                other => panic!("expected range response, got {other:?}"),
            }
        }
        // keys_only get of a compare-prefetched key: no staged events, so
        // the fast path serves it straight from the prefetch.
        let resp = run_txn(
            &svc,
            TxnRequest {
                compare: vec![Compare {
                    result: CompareResult::Equal as i32,
                    target: CompareTarget::Version as i32,
                    key: b"pk".to_vec(),
                    target_union: Some(TargetUnion::Version(1)),
                    ..Default::default()
                }],
                success: vec![RequestOp {
                    request: Some(crate::etcdserverpb::request_op::Request::RequestRange(
                        RangeRequest {
                            key: b"pk".to_vec(),
                            keys_only: true,
                            ..Default::default()
                        },
                    )),
                }],
                ..Default::default()
            },
        )
        .await;
        assert!(resp.succeeded);
        let rr = range_resp(resp);
        assert_eq!(rr.count, 1);
        assert_eq!(rr.kvs.len(), 1);
        assert!(rr.kvs[0].value.is_empty(), "keys_only leaked a value");
        // count_only get of a put-prefetched key (get runs before the put
        // stages anything, so the fast path hits the prefetch).
        let resp = run_txn(
            &svc,
            TxnRequest {
                success: vec![
                    RequestOp {
                        request: Some(crate::etcdserverpb::request_op::Request::RequestRange(
                            RangeRequest {
                                key: b"ck".to_vec(),
                                count_only: true,
                                ..Default::default()
                            },
                        )),
                    },
                    RequestOp {
                        request: Some(crate::etcdserverpb::request_op::Request::RequestPut(
                            put_req(b"ck", b"v2"),
                        )),
                    },
                ],
                ..Default::default()
            },
        )
        .await;
        assert!(resp.succeeded);
        let rr = range_resp(resp);
        assert_eq!(rr.count, 1);
        assert!(rr.kvs.is_empty(), "count_only leaked rows");
    }

    /// A leader cancelled mid-linger neither strands its job nor leaves it
    /// for a later write: the detached group drains promptly and discards
    /// the closed job, exactly once — cancellation before the drain never
    /// commits, so a timed-out CAS cannot succeed on later state. (An
    /// earlier revision of this test pinned prompt execution instead;
    /// the drain-discard rule for guard-wait cancellation supersedes it:
    /// both outcomes were allowed ("execute or discard"), and only discard
    /// keeps a cancelled job from observing post-cancel state.)
    #[tokio::test]
    async fn cancelled_leader_during_linger_discards_promptly() {
        use std::time::Duration;
        let gate = Arc::new(GateBackend {
            inner: MemoryBackend::new(),
            entered: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
            release: tokio::sync::Notify::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
            block_lists: std::sync::atomic::AtomicBool::new(false),
        });
        let mut svc = service().await;
        svc.backend = gate.clone();
        // Slow backend: the leader lingers 25ms, so the abort below lands
        // mid-linger, before any drain.
        svc.commit_ema_us.store(1_600_000, Ordering::SeqCst);
        let svc = Arc::new(svc);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let leader = {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.submit(PendingRpc::Put(put_req(b"la", b"v"), tx)).await;
            })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        leader.abort();
        drop(rx);
        // No further submit happens from here except `lb` below: the
        // detached group must still drain on its own and discard the
        // closed job instead of committing it.
        gate.released.store(true, Ordering::SeqCst);
        gate.release.notify_waiters();
        // A subsequent unrelated write executes alone: the cancelled job
        // was discarded at the drain, not left pending to complete later.
        // `lb` is served by the leader's own drain and is the only commit.
        let (tx, rx) = tokio::sync::oneshot::channel();
        svc.submit(PendingRpc::Put(put_req(b"lb", b"v"), tx)).await;
        let resp = tokio::time::timeout(Duration::from_secs(10), rx)
            .await
            .expect("unrelated write commits")
            .expect("write channel open")
            .unwrap();
        assert_eq!(resp.header.unwrap().revision, 2);
        let (_, rows, _) = svc
            .backend
            .list(b"la", None, ListOptions::default())
            .await
            .unwrap();
        assert!(
            rows.is_empty(),
            "cancelled job committed after its client went away"
        );
    }

    /// A follower cancelled while waiting for the commit guard must never
    /// succeed later inside an unrelated write's group: the next drain
    /// discards jobs whose responder is already closed, so a compare that
    /// the gated group flips true afterwards can never resurrect them.
    ///
    /// Shaped so the bug is deterministic: the state change is the gated
    /// preceding group's own commit (a later submit would sweep the
    /// stranded job into its group while the change is still uncommitted,
    /// hiding the bug). Before the fix the unrelated write's group builds
    /// the cancelled CAS against the flipped state and commits it.
    #[tokio::test]
    async fn cancelled_guard_waiter_never_succeeds_in_later_group() {
        use crate::etcdserverpb::{
            compare::{CompareResult, CompareTarget, TargetUnion},
            request_op::Request,
        };
        use std::time::Duration;
        let gate = Arc::new(GateBackend {
            inner: MemoryBackend::new(),
            entered: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(true),
            release: tokio::sync::Notify::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
            block_lists: std::sync::atomic::AtomicBool::new(false),
        });
        let mut svc = service().await;
        svc.backend = gate.clone();
        seed(&svc, b"c", b"v1").await;
        // Arm the gate only after seeding: every backend commit (including
        // the seed) passes through it, so reset `entered` — it must signal
        // the preceding group's commit, not the seed. Otherwise the
        // follower could join the preceding group pre-drain (observing its
        // staged write legitimately) instead of guard-waiting behind it.
        gate.entered.store(false, Ordering::SeqCst);
        gate.released.store(false, Ordering::SeqCst);
        let svc = Arc::new(svc);
        // Preceding group holds the guard inside its commit; its commit is
        // the state change that flips the follower's compare true.
        let (gtx, _grx) = tokio::sync::oneshot::channel();
        let g = {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.submit(PendingRpc::Put(put_req(b"c", b"vS"), gtx)).await;
            })
        };
        for _ in 0..100 {
            if gate.entered.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(gate.entered.load(Ordering::SeqCst));
        // Follower CAS: true only once `c` reaches version 2 — false now.
        // It queues behind the gated group, then its client times out.
        let cas = TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Version as i32,
                key: b"c".to_vec(),
                target_union: Some(TargetUnion::Version(2)),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"c", b"vF"))),
            }],
            ..Default::default()
        };
        let (ftx, frx) = tokio::sync::oneshot::channel();
        let f = {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.submit(PendingRpc::Txn(cas, ftx)).await;
            })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        f.abort();
        drop(frx);
        // Gate release commits the state change; the unrelated write that
        // follows must not carry the cancelled CAS to success.
        gate.released.store(true, Ordering::SeqCst);
        gate.release.notify_waiters();
        let (wtx, wrx) = tokio::sync::oneshot::channel();
        svc.submit(PendingRpc::Put(put_req(b"w", b"v"), wtx)).await;
        tokio::time::timeout(Duration::from_secs(10), wrx)
            .await
            .expect("unrelated write commits")
            .expect("write channel open")
            .unwrap();
        let (_, rows, _) = svc
            .backend
            .list(b"c", None, ListOptions::default())
            .await
            .unwrap();
        let kv = rows.into_iter().next().unwrap();
        assert_eq!(kv.value, Bytes::from("vS"));
        assert_eq!(kv.version, 2, "cancelled CAS succeeded in a later group");
        drop(g);
    }

    /// A joiner that arrives while the preceding group builds — then times
    /// out — is skipped at build time instead of being absorbed into that
    /// group: cancelling during the build window can never commit on the
    /// state the release lands afterwards. The state change goes through a
    /// direct backend commit: any submit would sweep the stranded job into
    /// its own group pre-state and hide the bug.
    #[tokio::test]
    async fn cancelled_build_window_joiner_never_succeeds() {
        use crate::etcdserverpb::{
            compare::{CompareResult, CompareTarget, TargetUnion},
            request_op::Request,
        };
        use std::time::Duration;
        let gate = Arc::new(GateBackend {
            inner: MemoryBackend::new(),
            entered: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(true),
            release: tokio::sync::Notify::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
            block_lists: std::sync::atomic::AtomicBool::new(false),
        });
        let mut svc = service().await;
        svc.backend = gate.clone();
        seed(&svc, b"c", b"v1").await;
        // Arm the build-window hold: the seed already passed through.
        gate.entered.store(false, Ordering::SeqCst);
        gate.block_lists.store(true, Ordering::SeqCst);
        gate.released.store(false, Ordering::SeqCst);
        let svc = Arc::new(svc);
        // Preceding group parks in its build-window prefetch.
        let (gtx, _grx) = tokio::sync::oneshot::channel();
        let g = {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.submit(PendingRpc::Put(put_req(b"g", b"v"), gtx)).await;
            })
        };
        for _ in 0..100 {
            if gate.lists.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(gate.lists.load(Ordering::SeqCst) >= 1);
        // Joiner arrives mid-build, then times out. Its compare is false
        // now and turns true with the state change below.
        let cas = TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Version as i32,
                key: b"c".to_vec(),
                target_union: Some(TargetUnion::Version(2)),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"c", b"vF"))),
            }],
            ..Default::default()
        };
        let (ftx, frx) = tokio::sync::oneshot::channel();
        let f = {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.submit(PendingRpc::Txn(cas, ftx)).await;
            })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        f.abort();
        drop(frx);
        // State change, then release: the group finishes its build and
        // commits. The cancelled joiner must not observe it.
        let (_, rows, _) = gate
            .inner
            .list(b"c", None, ListOptions::default())
            .await
            .unwrap();
        let cur = rows.into_iter().next().unwrap();
        gate.inner
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 0,
                    key: Bytes::from_static(b"c"),
                    deleted: false,
                    kv: Some(KeyValue {
                        key: Bytes::from_static(b"c"),
                        value: Bytes::from_static(b"vS"),
                        create_revision: cur.create_revision,
                        mod_revision: 0,
                        version: cur.version + 1,
                        lease: 0,
                    }),
                    prev_kv: None,
                }],
            )
            .await
            .unwrap();
        gate.released.store(true, Ordering::SeqCst);
        gate.release.notify_waiters();
        tokio::time::timeout(Duration::from_secs(10), g)
            .await
            .expect("preceding group commits")
            .unwrap();
        let (_, rows, _) = svc
            .backend
            .list(b"c", None, ListOptions::default())
            .await
            .unwrap();
        let kv = rows.into_iter().next().unwrap();
        assert_eq!(kv.value, Bytes::from("vS"));
        assert_eq!(
            kv.version, 2,
            "cancelled joiner committed in the build window"
        );
    }

    /// A job cancelled while its conflicted group committed never runs the
    /// failure-branch retry: rebuilding it would commit on post-cancel
    /// state. The conflict here is real (a rival lands between build and
    /// commit), and the cancel lands deterministically while the group is
    /// parked in its commit.
    #[tokio::test]
    async fn cancelled_conflict_retry_never_commits() {
        use crate::etcdserverpb::{
            compare::{CompareResult, CompareTarget, TargetUnion},
            request_op::Request,
        };
        use std::time::Duration;
        let gate = Arc::new(GateBackend {
            inner: MemoryBackend::new(),
            entered: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(true),
            release: tokio::sync::Notify::new(),
            lists: std::sync::atomic::AtomicUsize::new(0),
            block_lists: std::sync::atomic::AtomicBool::new(false),
        });
        let mut svc = service().await;
        svc.backend = gate.clone();
        seed(&svc, b"r", b"v1").await;
        gate.entered.store(false, Ordering::SeqCst);
        gate.released.store(false, Ordering::SeqCst);
        let svc = Arc::new(svc);
        // Txn whose compare holds at build time.
        let txn = TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Version as i32,
                key: b"r".to_vec(),
                target_union: Some(TargetUnion::Version(1)),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"r", b"vR"))),
            }],
            failure: vec![RequestOp {
                request: Some(Request::RequestPut(put_req(b"rf", b"vF"))),
            }],
        };
        let (ttx, trx) = tokio::sync::oneshot::channel();
        let t = {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.submit(PendingRpc::Txn(txn, ttx)).await;
            })
        };
        for _ in 0..100 {
            if gate.entered.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(gate.entered.load(Ordering::SeqCst));
        // Rival lands between build and commit: the group will conflict.
        let (_, rows, _) = gate
            .inner
            .list(b"r", None, ListOptions::default())
            .await
            .unwrap();
        let cur = rows.into_iter().next().unwrap();
        gate.inner
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 0,
                    key: Bytes::from_static(b"r"),
                    deleted: false,
                    kv: Some(KeyValue {
                        key: Bytes::from_static(b"r"),
                        value: Bytes::from_static(b"vW"),
                        create_revision: cur.create_revision,
                        mod_revision: 0,
                        version: cur.version + 1,
                        lease: 0,
                    }),
                    prev_kv: None,
                }],
            )
            .await
            .unwrap();
        // Cancel while the group is parked in its commit, then release:
        // the conflict surfaces, and the retry must not run it.
        t.abort();
        drop(trx);
        gate.released.store(true, Ordering::SeqCst);
        gate.release.notify_waiters();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (_, rows, _) = svc
            .backend
            .list(b"rf", None, ListOptions::default())
            .await
            .unwrap();
        assert!(
            rows.is_empty(),
            "cancelled txn ran its failure-branch retry after cancel"
        );
        let (_, rows, _) = svc
            .backend
            .list(b"r", None, ListOptions::default())
            .await
            .unwrap();
        assert_eq!(rows.into_iter().next().unwrap().value, Bytes::from("vW"));
    }

    #[tokio::test]
    async fn linger_scales_with_ema_and_caps() {
        let svc = service().await;
        assert!(svc.linger_delay().is_zero());
        // 16ms EMA -> 1ms linger.
        svc.commit_ema_us.store(16_000, Ordering::SeqCst);
        assert_eq!(svc.linger_delay(), std::time::Duration::from_millis(1));
        // 1.6s EMA -> 100ms uncapped, clamped to 25ms.
        svc.commit_ema_us.store(1_600_000, Ordering::SeqCst);
        assert_eq!(svc.linger_delay(), std::time::Duration::from_millis(25));
        // 2ms EMA (fast backend) -> sub-millisecond -> no linger.
        svc.commit_ema_us.store(2_000, Ordering::SeqCst);
        assert!(svc.linger_delay().is_zero());
        // High EMA but a long solo streak -> gated off for sequential writers.
        svc.commit_ema_us.store(1_600_000, Ordering::SeqCst);
        svc.solo_streak.store(4, Ordering::SeqCst);
        assert!(svc.linger_delay().is_zero());
        // ...until contention resets the streak.
        svc.solo_streak.store(0, Ordering::SeqCst);
        assert_eq!(svc.linger_delay(), std::time::Duration::from_millis(25));
    }

    /// Group sizes drive the solo streak: multi-request groups reset it,
    /// solo groups extend it.
    #[tokio::test]
    async fn group_sizes_drive_solo_streak() {
        let svc = service().await;
        let guard = || svc.writes.clone().lock_owned();
        let one = || async {
            let (tx, rx) = tokio::sync::oneshot::channel();
            (PendingRpc::Put(put_req(b"s", b"v"), tx), rx)
        };
        // Solo group -> streak 1.
        let (job, rx) = one().await;
        svc.run_group(vec![job], guard().await).await;
        rx.await.unwrap().unwrap();
        assert_eq!(svc.solo_streak.load(Ordering::SeqCst), 1);
        // Two-request group -> streak resets.
        let (job1, rx1) = one().await;
        let (job2, rx2) = one().await;
        svc.run_group(vec![job1, job2], guard().await).await;
        rx1.await.unwrap().unwrap();
        rx2.await.unwrap().unwrap();
        assert_eq!(svc.solo_streak.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn error_paths_report_invalid_argument() {
        let svc = service().await;
        // Empty key on range.
        let err = svc
            .do_range(
                &RangeRequest {
                    key: Vec::new(),
                    ..Default::default()
                },
                None,
                &[],
                &HashMap::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        // Future revision on a point read.
        let err = svc
            .fetch(
                b"k",
                None,
                ListOptions {
                    revision: 99,
                    ..Default::default()
                },
                &mut None,
                &[],
                &HashMap::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::OutOfRange);
        // Compacted revision on a point read.
        let backend = Arc::new(MemoryBackend::new());
        let key = Bytes::from("k");
        backend
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 2,
                    key: key.clone(),
                    deleted: false,
                    kv: Some(KeyValue {
                        key: key.clone(),
                        value: Bytes::from("v"),
                        create_revision: 2,
                        mod_revision: 2,
                        version: 1,
                        lease: 0,
                    }),
                    prev_kv: None,
                }],
            )
            .await
            .unwrap();
        backend.compact(2).await.unwrap();
        let svc2 = KvService::new(
            backend,
            Arc::new(tokio::sync::Mutex::new(())),
            Arc::new(crate::http::Metrics::new()),
        )
        .expect("default knobs validate at construction");
        let err = svc2
            .fetch(
                b"k",
                None,
                ListOptions {
                    revision: 1,
                    ..Default::default()
                },
                &mut None,
                &[],
                &HashMap::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::OutOfRange);
    }

    fn put_req(key: &[u8], value: &[u8]) -> PutRequest {
        PutRequest {
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        }
    }

    /// Concurrent puts take successive revisions, whether or not they end up
    /// in one group.
    #[tokio::test]
    async fn concurrent_puts_take_successive_revisions() {
        let svc = std::sync::Arc::new(service().await);
        let mut handles = Vec::new();
        for i in 0..8u8 {
            let svc = svc.clone();
            handles.push(tokio::spawn(async move {
                svc.put(tonic::Request::new(put_req(&[b'k', i], b"v")))
                    .await
                    .unwrap()
                    .into_inner()
                    .header
                    .unwrap()
                    .revision
            }));
        }
        let mut revs = Vec::new();
        for handle in handles {
            revs.push(handle.await.unwrap());
        }
        revs.sort_unstable();
        assert_eq!(revs, vec![2, 3, 4, 5, 6, 7, 8, 9]);
    }

    /// Same-key concurrent puts chain versions through the group overlay:
    /// the second build sees the first's staged write.
    #[tokio::test]
    async fn concurrent_same_key_puts_chain_versions() {
        let svc = std::sync::Arc::new(service().await);
        let mut handles = Vec::new();
        for _ in 0..4 {
            let svc = svc.clone();
            handles.push(tokio::spawn(async move {
                svc.put(tonic::Request::new(put_req(b"k", b"v")))
                    .await
                    .unwrap();
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        let range = svc
            .range(tonic::Request::new(RangeRequest {
                key: b"k".to_vec(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(range.kvs.len(), 1);
        assert_eq!(range.kvs[0].version, 4);
        assert_eq!(range.kvs[0].mod_revision, 5);
    }

    /// A staged group write is visible to later compares in the same group.
    #[tokio::test]
    async fn group_overlay_is_visible_to_compares() {
        let svc = service().await;
        let pre = HashMap::new();
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let staged = match svc
            .build_job(PendingRpc::Put(put_req(b"k", b"x"), tx), &[], &pre)
            .await
            .expect("put builds")
        {
            BuiltJob::Put { batch, .. } => batch.events,
            _ => panic!("expected put"),
        };
        assert_eq!(staged.len(), 1);
        let mut batch = WriteBatch {
            base: 1,
            reads: ReadSet::default(),
            events: Vec::new(),
        };
        assert!(
            svc.eval_compare(&cmp_value(b"k"), &mut batch, &staged, &pre)
                .await
                .unwrap()
        );
        // Without the overlay the key is absent, so the same compare fails.
        let mut batch = WriteBatch {
            base: 1,
            reads: ReadSet::default(),
            events: Vec::new(),
        };
        assert!(
            !svc.eval_compare(&cmp_value(b"k"), &mut batch, &[], &pre)
                .await
                .unwrap()
        );
    }

    /// A prefetched predecessor is visible without a backend read.
    #[tokio::test]
    async fn prefetch_serves_predecessor_reads() {
        let svc = service().await;
        let key = Bytes::from("k");
        svc.backend
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 2,
                    key: key.clone(),
                    deleted: false,
                    kv: Some(KeyValue {
                        key: key.clone(),
                        value: Bytes::from("v"),
                        create_revision: 2,
                        mod_revision: 2,
                        version: 1,
                        lease: 0,
                    }),
                    prev_kv: None,
                }],
            )
            .await
            .unwrap();
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let fetched = svc
            .prefetch(&[PendingRpc::Put(put_req(b"k", b"v2"), tx)])
            .await;
        let prev = fetched.get(b"k".as_slice()).unwrap_or(&None).clone();
        assert_eq!(prev.map(|kv| kv.version), Some(1));
    }
}
