use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::Future,
    marker::PhantomData,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use rine_etcd::{
    backend::{
        BROADCAST_CAP, Backend, DeleteOneResponse, Event, KeyValue, LeaseId, LeaseState,
        ListOptions, ObservedRange, PutOneRequest, PutOneResponse, ReadSet, Revision, StorageStats,
        in_range,
    },
    error::{Error, Result},
};
use tokio::sync::{Mutex, OwnedMutexGuard, broadcast, oneshot};

use crate::{
    dialect::Dialect,
    executor::{Row, SqlExecutor, SqlValue, UnitToken},
};

/// MVCC event log over the `rine` table.
///
/// Physical row IDs link per-key history; a batch can give several rows the
/// same logical revision. Commits validate the transaction's read set under a
/// database commit lock, then assign `MAX(revision) + 1`, so writers on any
/// node serialize without false conflicts on untouched keys.
pub struct SqlBackend<E: SqlExecutor, D: Dialect> {
    exec: Arc<E>,
    tx: broadcast::Sender<Vec<Event>>,
    writes: Arc<Mutex<()>>,
    /// Queue for group commit: every [`commit`](Backend::commit) enqueues
    /// here, and whoever acquires `writes` drains everything pending into a
    /// single commit unit. Contending commits batch; a solo commit behaves
    /// exactly as before (no wait window, no size cap).
    pending: Arc<Mutex<VecDeque<PendingCommit>>>,
    /// In-process row counters for `/metrics` (O(1) per scrape, no scans).
    /// Backfilled once at startup; updated on every commit/compact in this
    /// process. With a shared database, rival nodes' writes are invisible
    /// here — use the DB's own space accounting for capacity planning.
    stats: Arc<BackendStats>,
    _dialect: PhantomData<D>,
}

/// O(1) row counters backing [`Backend::storage_stats`].
#[derive(Default)]
struct BackendStats {
    history: AtomicI64,
    live: AtomicI64,
}

/// One queued commit request. Each request is answered through its own
/// channel, so per-request outcomes (revision or conflict) stay isolated
/// inside a shared commit unit.
struct PendingCommit {
    reads: ReadSet,
    events: Vec<Event>,
    respond: oneshot::Sender<Result<Revision>>,
}

impl<E: SqlExecutor, D: Dialect> Clone for SqlBackend<E, D> {
    fn clone(&self) -> Self {
        Self {
            exec: self.exec.clone(),
            tx: self.tx.clone(),
            writes: self.writes.clone(),
            pending: self.pending.clone(),
            stats: self.stats.clone(),
            _dialect: PhantomData,
        }
    }
}

/// Pre-group commit snapshot: head revision, next row id, live state per key.
type Snapshot = (Revision, i64, HashMap<String, (i64, Option<Revision>)>);

/// One staged group member: responder, assigned revision, rebased events.
type StagedEntry = (oneshot::Sender<Result<Revision>>, Revision, Vec<Event>);

/// Mutable build state for one commit group: running revision/id,
/// snapshot overlaid with staged writes, batched statements, and the
/// per-request outcomes collected so far.
struct GroupBuild {
    fresh: Revision,
    id: i64,
    latest: HashMap<String, (i64, Option<Revision>)>,
    statements: Vec<(String, Vec<SqlValue>)>,
    staged_events: Vec<Event>,
    staged: Vec<StagedEntry>,
    history_add: i64,
    live_delta: i64,
}

impl GroupBuild {
    fn new(snapshot: Snapshot) -> Self {
        let (fresh, id, latest) = snapshot;
        Self {
            fresh,
            id,
            latest,
            statements: Vec::new(),
            staged_events: Vec::new(),
            staged: Vec::new(),
            history_add: 0,
            live_delta: 0,
        }
    }

    /// Point reads against the snapshot overlaid with staged writes.
    fn point_conflicted(&self, reads: &ReadSet) -> bool {
        let mut expected: HashMap<&[u8], Option<Revision>> = HashMap::new();
        for (key, rev) in &reads.points {
            expected.entry(key.as_ref()).or_insert(*rev);
        }
        for (key, rev) in &expected {
            if self.latest.get(&key_str(key)).and_then(|(_, live)| *live) != *rev {
                return true;
            }
        }
        false
    }

    fn stage_empty(&mut self, respond: oneshot::Sender<Result<Revision>>) {
        self.staged.push((respond, self.fresh - 1, Vec::new()));
    }

    /// Stage one non-empty request: build statements, rebase events, and
    /// advance the running snapshot so later requests chain onto it.
    /// Duplicates inside one request still collide below on the unique
    /// index.
    fn stage_write<D: Dialect>(
        &mut self,
        events: Vec<Event>,
        respond: oneshot::Sender<Result<Revision>>,
    ) {
        let assigned = self.fresh;
        self.fresh += 1;
        let id_before = self.id;
        for e in &events {
            let old_live = self
                .latest
                .get(&key_str(&e.key))
                .and_then(|(_, live)| *live)
                .is_some() as i64;
            let new_live = e.kv.is_some() as i64;
            self.live_delta += new_live - old_live;
        }
        self.history_add += events.len() as i64;
        stage_events::<D>(
            &events,
            &self.latest,
            &mut self.id,
            assigned,
            &mut self.statements,
        );
        let rebased: Vec<Event> = events.into_iter().map(|e| rebase(e, assigned)).collect();
        for (j, ev) in rebased.iter().enumerate() {
            self.latest.insert(
                key_str(&ev.key),
                (id_before + j as i64 + 1, ev.kv.as_ref().map(|_| assigned)),
            );
        }
        self.staged_events.extend(rebased.iter().cloned());
        self.staged.push((respond, assigned, rebased));
    }
}

/// Outcome of validating plus staging one group member.
enum GroupStep {
    /// Staged (or skipped on conflict); keep draining.
    Continue,
    /// A sibling range read failed hard: the current request was already
    /// answered, the unit must roll back.
    Abort,
}

/// Maximum keys per commit-lookup statement (Oracle caps `IN` lists at 1000;
/// larger batches run the same statement once per chunk and merge).
const COMMIT_NAMES_PER_QUERY: usize = 1000;

impl<E: SqlExecutor + 'static, D: Dialect> SqlBackend<E, D> {
    pub fn new(exec: Arc<E>) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAP);
        Self {
            exec,
            tx,
            writes: Arc::new(Mutex::new(())),
            pending: Arc::new(Mutex::new(VecDeque::new())),
            stats: Arc::new(BackendStats::default()),
            _dialect: PhantomData,
        }
    }

    /// Bring the schema to the state the backend needs (server startup path).
    /// A concurrent creator racing us surfaces `AlreadyExists`, which is
    /// tolerated. Classification happens in the driver (`cvt_error`), so the
    /// generic code matches typed variants instead of parsing messages.
    ///
    /// A concurrent DROP can pull the table from under a single pass,
    /// surfacing `TableMissing` from an index statement or probe. That is
    /// transient by definition — someone else is converging the schema — so
    /// the whole pass restarts on `TableMissing` (bounded). Anything else
    /// fails fast.
    async fn ensure_schema(&self) -> Result<()> {
        let mut delay = Duration::from_millis(50);
        for _ in 0..10 {
            match self.ensure_schema_once().await {
                Ok(()) => return Ok(()),
                Err(Error::TableMissing(_)) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
                Err(e) => return Err(e),
            }
        }
        self.ensure_schema_once().await
    }

    /// Probe one table, creating it when absent. A concurrent creator's
    /// `AlreadyExists` converges; anything else fails fast.
    async fn ensure_table(&self, probe: &str, create: &str) -> Result<()> {
        match self.exec.query_row(None, probe, vec![]).await {
            Ok(_) => Ok(()),
            Err(Error::TableMissing(_)) => self.create_statement_with_retry(create).await,
            Err(e) => Err(e),
        }
    }

    async fn ensure_schema_once(&self) -> Result<()> {
        self.ensure_table(D::probe_sql(), D::create_table_sql())
            .await?;
        // One index list for fresh and pre-existing tables alike: re-running
        // tolerates a concurrent creator via `AlreadyExists`, so tables
        // created before an index existed converge here instead of failing
        // or running degraded.
        for stmt in D::create_indexes_sql() {
            self.create_statement_with_retry(stmt).await?;
        }
        // Durable leases live beside the event log; a pre-existing database
        // from before leases converges here the same way.
        self.ensure_table(D::leases_probe_sql(), D::create_leases_table_sql())
            .await?;
        // Compaction watermark lives in its own table (`rine_meta`), outside
        // the user keyspace, so no user key is ever reserved.
        self.ensure_table(D::meta_probe_sql(), D::create_meta_table_sql())
            .await
    }

    /// Run the DDL. Each statement tolerates a concurrent creator
    /// (already-exists) and retries a transient lock conflict with a
    /// concurrent writer (e.g. `CREATE INDEX` racing DML on a fresh database),
    /// so simultaneous startups on any number of nodes converge.
    /// Migrations are out of scope for now.
    async fn create_statement_with_retry(&self, stmt: &str) -> Result<()> {
        let mut delay = Duration::from_millis(50);
        for _ in 0..10 {
            match self.exec.execute(None, stmt, vec![]).await {
                Ok(_) => return Ok(()),
                Err(Error::AlreadyExists(_)) => return Ok(()),
                Err(Error::LockContention(_)) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
                Err(e) => return Err(e),
            }
        }
        self.exec.execute(None, stmt, vec![]).await.map(|_| ())
    }

    /// Single-key commit snapshot for the unary one-unit paths: current max
    /// revision/id plus this key's latest physical id and live revision.
    /// One `query_batch` (one snapshot) of two point lookups — never the
    /// history-sized `GROUP BY` of [`read_commit_snapshot`](Self::read_commit_snapshot),
    /// so the cost is independent of the key's history length. Shape and
    /// defaults mirror the group snapshot: callers stage through
    /// [`stage_events`] exactly like the group path.
    async fn read_point_snapshot(
        &self,
        name: &str,
        tok: UnitToken,
    ) -> Result<(Revision, i64, HashMap<String, (i64, Option<Revision>)>)> {
        let (head_sql, prev_sql) = D::commit_point_sql();
        let mut results = self
            .exec
            .query_batch(
                Some(tok),
                vec![
                    (head_sql.into(), vec![]),
                    (prev_sql.into(), vec![SqlValue::Str(name.to_owned())]),
                ],
            )
            .await?
            .into_iter();
        let head = results.next().and_then(|rows| rows.into_iter().next());
        let (fresh, id) = match head {
            Some(row) => (row.get_int(1)? + 1, row.get_int(0)?),
            None => (2, 1),
        };
        let prev = results
            .next()
            .and_then(|rows| rows.into_iter().next())
            .map(|row| -> Result<(i64, Option<Revision>)> {
                let live = if row.is_null(1) {
                    None
                } else {
                    Some(row.get_int(1)?)
                };
                Ok((row.get_int(0)?, live))
            })
            .transpose()?;
        let mut latest = HashMap::with_capacity(1);
        if let Some((prev_id, live)) = prev {
            latest.insert(name.to_owned(), (prev_id, live));
        }
        Ok((fresh, id, latest))
    }

    async fn put_one_inner(&self, req: PutOneRequest) -> Result<PutOneResponse> {
        let PutOneRequest {
            key,
            value,
            lease,
            ignore_value,
            ignore_lease,
            want_prev_kv,
        } = req;
        let name = key_str(&key);
        let post_key = key.clone();
        let (fresh, event) = self
            .lease_unit(|tok| async move {
                let (_, rows, _) = self
                    .list_inner(&key, None, &ListOptions::default(), Some(tok))
                    .await?;
                let prev = rows.into_iter().next();
                let (value, lease) = match (ignore_value, ignore_lease) {
                    (false, false) => (value, lease),
                    _ => {
                        let Some(p) = &prev else {
                            return Err(Error::InvalidArgument(
                                "etcdserver: ignore_value/ignore_lease on missing key".into(),
                            ));
                        };
                        (
                            if ignore_value { p.value.clone() } else { value },
                            if ignore_lease { p.lease } else { lease },
                        )
                    }
                };
                if lease != 0 && self.lease_row(lease, Some(tok)).await?.is_none() {
                    return Err(Error::LeaseNotFound(lease));
                }
                let (fresh, mut id, latest) = self.read_point_snapshot(&name, tok).await?;
                let event = Event {
                    revision: fresh,
                    key: key.clone(),
                    deleted: false,
                    kv: Some(KeyValue {
                        key: key.clone(),
                        value,
                        lease,
                        mod_revision: fresh,
                        create_revision: prev.as_ref().map_or(fresh, |kv| kv.create_revision),
                        version: prev.as_ref().map_or(1, |kv| kv.version + 1),
                    }),
                    prev_kv: prev,
                };
                let mut statements = Vec::new();
                stage_events::<D>(
                    std::slice::from_ref(&event),
                    &latest,
                    &mut id,
                    fresh,
                    &mut statements,
                );
                self.exec.execute_batch(Some(tok), statements).await?;
                Ok((fresh, event))
            })
            .await?;
        // Publish at commit time, before the post-commit lease steps: a
        // lease failure below surfaces (like the KV layer's post-commit
        // lease step) but the committed write stays published and counted.
        self.stats.history.fetch_add(1, Ordering::Relaxed);
        if event.prev_kv.is_none() {
            self.stats.live.fetch_add(1, Ordering::Relaxed);
        }
        let _ = self.tx.send(vec![event.clone()]);
        let old_lease = event.prev_kv.as_ref().map_or(0, |kv| kv.lease);
        let new_lease = event.kv.as_ref().map_or(0, |kv| kv.lease);
        if old_lease != 0 {
            self.lease_detach(old_lease, &post_key).await?;
        }
        if new_lease != 0 && !self.lease_attach(new_lease, post_key.to_vec()).await? {
            // The lease vanished between the in-unit existence check and
            // the attach: report it instead of silently keeping a key
            // bound to a dead lease.
            return Err(Error::LeaseNotFound(new_lease));
        }
        Ok(PutOneResponse {
            revision: fresh,
            prev_kv: want_prev_kv.then_some(event.prev_kv).flatten(),
        })
    }

    async fn delete_one_inner(&self, key: Bytes, want_prev_kv: bool) -> Result<DeleteOneResponse> {
        let name = key_str(&key);
        let post_key = key.clone();
        let out = self
            .lease_unit(|tok| async move {
                let (_, rows, _) = self
                    .list_inner(&key, None, &ListOptions::default(), Some(tok))
                    .await?;
                let Some(prev) = rows.into_iter().next() else {
                    return Ok(None);
                };
                let (fresh, mut id, latest) = self.read_point_snapshot(&name, tok).await?;
                let event = Event {
                    revision: fresh,
                    key: key.clone(),
                    deleted: true,
                    kv: None,
                    prev_kv: Some(prev),
                };
                let mut statements = Vec::new();
                stage_events::<D>(
                    std::slice::from_ref(&event),
                    &latest,
                    &mut id,
                    fresh,
                    &mut statements,
                );
                self.exec.execute_batch(Some(tok), statements).await?;
                Ok(Some((fresh, event)))
            })
            .await?;
        let Some((fresh, event)) = out else {
            return Ok(DeleteOneResponse {
                revision: self.current_revision().await,
                deleted: false,
                prev_kv: None,
            });
        };
        // Publish at commit time, before the post-commit detach: a detach
        // failure surfaces (like the KV layer's post-commit lease step)
        // but the committed tombstone stays published and counted.
        self.stats.history.fetch_add(1, Ordering::Relaxed);
        self.stats.live.fetch_add(-1, Ordering::Relaxed);
        let _ = self.tx.send(vec![event.clone()]);
        let old_lease = event.prev_kv.as_ref().map_or(0, |kv| kv.lease);
        if old_lease != 0 {
            self.lease_detach(old_lease, &post_key).await?;
        }
        Ok(DeleteOneResponse {
            revision: fresh,
            deleted: true,
            prev_kv: want_prev_kv.then_some(event.prev_kv).flatten(),
        })
    }

    /// Pre-group commit snapshot: current max revision/id plus the live state
    /// of every touched key. One lookup per chunk (empty input still reads
    /// the metadata row). The newest physical row carries the highest logical
    /// revision. Shared by the solo and group paths so both validate against
    /// the same snapshot shape.
    async fn read_commit_snapshot(
        &self,
        names: &[String],
        tok: UnitToken,
    ) -> Result<(Revision, i64, HashMap<String, (i64, Option<Revision>)>)> {
        let mut chunks: Vec<&[String]> = names.chunks(COMMIT_NAMES_PER_QUERY).collect();
        if chunks.is_empty() {
            chunks.push(&[]);
        }
        let mut latest = HashMap::new();
        let (mut fresh, mut id) = (0, 0);
        for chunk in chunks {
            let rows = self
                .exec
                .query_all(
                    Some(tok),
                    &D::commit_state_sql(chunk.len()),
                    chunk
                        .iter()
                        .map(|name| SqlValue::Str(name.clone()))
                        .collect(),
                )
                .await?;
            let meta = rows
                .first()
                .ok_or_else(|| Error::Backend("missing commit metadata".into()))?;
            fresh = meta.get_int(0)? + 1;
            id = meta.get_int(1)?;
            for row in &rows {
                if !row.is_null(2) {
                    let live = if row.is_null(4) {
                        None
                    } else {
                        Some(row.get_int(4)?)
                    };
                    latest.insert(row.get_str(2)?, (row.get_int(3)?, live));
                }
            }
        }
        Ok((fresh, id, latest))
    }

    /// Single-integer watermark (`current_revision`, `compacted_revision`):
    /// missing or NULL reads as `default` (fresh table, absent watermark row).
    async fn watermark(
        &self,
        sql: &str,
        default: Revision,
        unit: Option<UnitToken>,
    ) -> Result<Revision> {
        match self.exec.query_row(unit, sql, vec![]).await? {
            Some(r) if !r.is_null(0) => Ok(r.get_int(0)?),
            _ => Ok(default),
        }
    }

    async fn current_rev_inner(&self, unit: Option<UnitToken>) -> Result<Revision> {
        self.watermark(&D::current_revision_sql(), 1, unit)
            .await
            .map(|v| v.max(1))
    }

    async fn compacted_inner(&self, unit: Option<UnitToken>) -> Result<Revision> {
        self.watermark(D::compacted_rev_sql(), 0, unit).await
    }

    /// First column of the first row, or `default` when the query is empty
    /// (fresh table). A present but NULL cell is a schema bug, not emptiness.
    fn cell(rows: Option<Vec<Row>>, default: i64) -> Result<i64> {
        match rows.and_then(|r| r.into_iter().next()) {
            Some(r) => r.get_int(0),
            None => Ok(default),
        }
    }

    /// Backend-level range/list read. Every path below issues its reads as
    /// one `query_batch`, which the executor guarantees to serve from a
    /// single snapshot — header, rows, count, and compaction bounds can
    /// never straddle a rival commit, with any number of nodes or readers.
    /// `unit` is `Some` only when the caller participates in the open
    /// commit unit (the batch then observes the unit's staged writes);
    /// `None` always takes a fresh snapshot, even while a unit is open.
    async fn list_inner(
        &self,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        opts: &ListOptions,
        unit: Option<UnitToken>,
    ) -> Result<(Revision, Vec<KeyValue>, i64)> {
        if opts.revision <= 0 {
            return self.list_latest(prefix, range_end, opts, unit).await;
        }
        self.list_history(prefix, range_end, opts, unit).await
    }

    /// Latest reads ride one `query_batch` (revision + rows + count), which
    /// the executor serves from a single snapshot: no commit from any node
    /// can land between the three statements, so header, rows, and count
    /// are mutually consistent. Rows come back in index order with LIMIT,
    /// the count (when needed) from a covering index — no `COUNT(*) OVER`
    /// `()` sort over the full range.
    async fn list_latest(
        &self,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        opts: &ListOptions,
        unit: Option<UnitToken>,
    ) -> Result<(Revision, Vec<KeyValue>, i64)> {
        // Point Gets ride one statement (header plus the live row);
        // ranges keep the split header/rows/count batch.
        if matches!(range_end, None | Some([])) {
            return self.list_point_latest(prefix, opts, unit).await;
        }
        let (rows_sql, count_sql) = D::live_range_queries(range_end, opts);
        let mut params = vec![SqlValue::Str(key_str(prefix))];
        if let Some(end) = range_end.filter(|end| !end.is_empty() && *end != [0]) {
            params.push(SqlValue::Str(key_str(end)));
        }
        let has_rows = rows_sql.is_some();
        let has_count = count_sql.is_some();
        let mut queries = vec![(D::current_revision_sql(), vec![])];
        if let Some(sql) = rows_sql {
            let mut binds = params.clone();
            if opts.limit > 0 {
                binds.push(SqlValue::Int(opts.limit));
            }
            queries.push((sql, binds));
        }
        if let Some(sql) = count_sql {
            queries.push((sql, params));
        }
        let mut results = self.exec.query_batch(unit, queries).await?.into_iter();
        let revision = Self::cell(results.next(), 1)?.max(1);
        let mut kvs = Vec::new();
        if has_rows {
            let rows = results
                .next()
                .ok_or_else(|| Error::Backend("missing range result".into()))?;
            kvs.reserve(rows.len());
            for r in &rows {
                kvs.push(row_to_kv(r)?);
            }
        }
        let total = if has_count {
            results
                .next()
                .and_then(|rows| rows.into_iter().next())
                .ok_or_else(|| Error::Backend("missing range count".into()))?
                .get_int(0)?
        } else {
            kvs.len() as i64
        };
        Ok((revision, kvs, total))
    }

    /// Point Get in one statement: header plus the live row ride a single
    /// query, which observes one snapshot by construction — header and row
    /// can never straddle a rival commit, with any number of nodes or
    /// readers, and no process-side exclusion. A missing key still yields
    /// its header row (all-NULL row columns via the `LEFT JOIN`), so the
    /// response revision stays exact. Inside a commit unit the statement
    /// runs on the pinned session and observes the unit's staged writes,
    /// exactly like the batch path.
    async fn list_point_latest(
        &self,
        prefix: &[u8],
        opts: &ListOptions,
        unit: Option<UnitToken>,
    ) -> Result<(Revision, Vec<KeyValue>, i64)> {
        let sql = D::live_point_sql(opts.keys_only, opts.limit);
        let mut params = vec![SqlValue::Str(key_str(prefix))];
        if opts.limit > 0 {
            params.push(SqlValue::Int(opts.limit));
        }
        let mut results = self
            .exec
            .query_batch(unit, vec![(sql, params)])
            .await?
            .into_iter();
        let row = results
            .next()
            .and_then(|rows| rows.into_iter().next())
            .ok_or_else(|| Error::Backend("point read returned no row".into()))?;
        let revision = row.get_int(0)?.max(1);
        let mut kvs = Vec::new();
        if !row.is_null(1) {
            kvs.push(row_to_kv(&Row {
                values: row.values[1..].to_vec(),
            })?);
        }
        let total = kvs.len() as i64;
        Ok((revision, kvs, total))
    }

    async fn list_history(
        &self,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        opts: &ListOptions,
        unit: Option<UnitToken>,
    ) -> Result<(Revision, Vec<KeyValue>, i64)> {
        // Watermarks and rows ride one `query_batch`, i.e. one snapshot:
        // the FutureRev/Compacted bounds are judged against the exact state
        // the rows come from. A compaction (watermark advance plus deletes)
        // landing anywhere around the batch stays consistent — an older
        // snapshot sees the complete pre-compact rows with the old
        // watermark, a newer one judges the new watermark against the
        // post-compact rows. Rows always come from the revision-pinned
        // snapshot path (even when `revision == cur`): a live-row shortcut
        // could straddle a concurrent commit and return newer rows than
        // the header.
        let mut params = vec![SqlValue::Str(key_str(prefix))];
        if let Some(end) = range_end.filter(|end| !end.is_empty() && *end != [0]) {
            params.push(SqlValue::Str(key_str(end)));
        }
        let sql = D::snapshot_sql(range_end);
        params.push(SqlValue::Int(opts.revision));
        let mut results = self
            .exec
            .query_batch(
                unit,
                vec![
                    (D::current_revision_sql(), vec![]),
                    (D::compacted_rev_sql().into(), vec![]),
                    (sql, params),
                ],
            )
            .await?
            .into_iter();
        let cur = Self::cell(results.next(), 1)?.max(1);
        let c = Self::cell(results.next(), 0)?;
        if opts.revision < c {
            return Err(Error::Compacted {
                requested: opts.revision,
                compacted: c,
            });
        }
        if opts.revision > cur {
            return Err(Error::FutureRev {
                requested: opts.revision,
                current: cur,
            });
        }
        let rows = results
            .next()
            .ok_or_else(|| Error::Backend("missing history rows".into()))?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            out.push(row_to_kv(r)?);
        }
        let count = out.len() as i64;
        // Point reads keep the row even for `count_only` (same contract as
        // the live path): the caller records the point observation from it
        // instead of absence, then drops the rows itself. Only range
        // `count_only` skips the row payload here. (`Some([0])` is a
        // `>= key` range, not a point — same split as `range_predicate`.)
        let point = matches!(range_end, None | Some([]));
        if opts.count_only && !point {
            return Ok((cur, Vec::new(), count));
        }
        if opts.limit > 0 && (out.len() as i64) > opts.limit {
            out.truncate(opts.limit as usize);
        }
        if opts.keys_only {
            for kv in &mut out {
                kv.value = Bytes::new();
            }
        }
        Ok((cur, out, count))
    }

    /// Revalidate one observed range against the current committed state.
    /// Always called as a unit participant: the token is the unit's own.
    async fn check_range(&self, observed: &ObservedRange, tok: UnitToken) -> Result<()> {
        let (_, kvs, count) = self
            .list_inner(
                &observed.prefix,
                observed.range_end.as_deref(),
                &observed.opts,
                Some(tok),
            )
            .await?;
        observed.revalidate(&kvs, count)
    }

    /// Validate `reads`, assign `MAX(revision) + 1` to `events`, and write
    /// them. The caller holds the commit unit (cross-node lock) across this.
    ///
    /// Guard reads (including keys this batch also writes, the k8s
    /// compare-and-write-same-key pattern) are validated against one batched
    /// per-key snapshot, so no key costs an extra round trip.
    async fn commit_guarded(
        &self,
        reads: &ReadSet,
        events: Vec<Event>,
        tok: UnitToken,
    ) -> Result<(Revision, Vec<Event>)> {
        // First observation wins, mirroring the transaction's own recording.
        let mut expected: HashMap<&[u8], Option<Revision>> = HashMap::new();
        for (key, rev) in &reads.points {
            expected.entry(key.as_ref()).or_insert(*rev);
        }
        let written: HashSet<&[u8]> = events.iter().map(|e| e.key.as_ref()).collect();
        let names: Vec<String> = expected
            .keys()
            .copied()
            .chain(written.iter().copied())
            .collect::<HashSet<_>>()
            .into_iter()
            .map(key_str)
            .collect();
        let (fresh, mut id, latest) = self.read_commit_snapshot(&names, tok).await?;
        for (key, rev) in &expected {
            if latest.get(&key_str(key)).and_then(|(_, live)| *live) != *rev {
                return Err(Error::Conflict);
            }
        }
        for range in &reads.ranges {
            self.check_range(range, tok).await?;
        }
        if events.is_empty() {
            return Ok((fresh - 1, events));
        }
        let mut statements = Vec::new();
        stage_events::<D>(&events, &latest, &mut id, fresh, &mut statements);
        self.exec.execute_batch(Some(tok), statements).await?;
        let mut live_delta = 0i64;
        for e in &events {
            let old_live = latest
                .get(&key_str(&e.key))
                .and_then(|(_, live)| *live)
                .is_some() as i64;
            let new_live = e.kv.is_some() as i64;
            live_delta += new_live - old_live;
        }
        self.stats
            .history
            .fetch_add(events.len() as i64, Ordering::Relaxed);
        self.stats.live.fetch_add(live_delta, Ordering::Relaxed);
        let rebased = events
            .into_iter()
            .map(|event| rebase(event, fresh))
            .collect();
        Ok((fresh, rebased))
    }

    /// Run one commit request to completion through the shared funnel below.
    /// Dropping the [`commit`](Backend::commit) future never leaves a
    /// database transaction open — every unit pairs `begin_unit` with
    /// `end_unit` — so `commit` stays cancel-safe.
    async fn commit_inner(&self, reads: ReadSet, events: Vec<Event>) -> Result<Revision> {
        let mut out = self.commit_batch_inner(vec![(reads, events)]).await;
        out.pop().expect("one result per input")
    }

    /// Funnel every commit through the write exclusion: whoever acquires it
    /// drains everything pending, so contending commits batch into one unit
    /// while a solo commit takes the exact previous path (no wait window is
    /// ever added). Results come back in input order.
    async fn commit_batch_inner(
        &self,
        batches: Vec<(ReadSet, Vec<Event>)>,
    ) -> Vec<Result<Revision>> {
        let mut rxs = Vec::with_capacity(batches.len());
        {
            let mut queue = self.pending.lock().await;
            for (reads, events) in batches {
                let (tx, rx) = oneshot::channel();
                queue.push_back(PendingCommit {
                    reads,
                    events,
                    respond: tx,
                });
                rxs.push(rx);
            }
        }
        let guard = self.writes.clone().lock_owned().await;
        let batch: Vec<PendingCommit> = {
            let mut queue = self.pending.lock().await;
            queue.drain(..).collect()
        };
        if batch.is_empty() {
            // Everything (including ours) was answered as followers of an
            // earlier drain. Just collect our results below.
            drop(guard);
        } else if batch.len() == 1 {
            drop(guard);
            let req = batch.into_iter().next().expect("length checked above");
            let res = self.commit_solo(req.reads, req.events).await;
            let _ = req.respond.send(res);
        } else {
            self.commit_group(batch, guard).await;
        }
        let mut out = Vec::with_capacity(rxs.len());
        for rx in rxs {
            out.push(match rx.await {
                Ok(res) => res,
                Err(_) => Err(Error::Backend("commit group dropped".into())),
            });
        }
        out
    }

    /// Previous solo-commit behavior, unchanged: the single-event fast paths
    /// first (Put, then Delete), otherwise validation plus writes in one
    /// commit unit.
    async fn commit_solo(&self, reads: ReadSet, events: Vec<Event>) -> Result<Revision> {
        // The guarded path rides the same unit helper as the lease
        // read-modify-write cycles; publication follows the commit.
        // (The helper takes the write lock itself, so the fast paths below
        // hold it directly instead of nesting the same mutex.)
        let guard = self.writes.clone().lock_owned().await;
        if let [event] = events.as_slice()
            && reads.ranges.is_empty()
            && reads.points.iter().all(|(key, revision)| {
                *key == event.key && *revision == event.prev_kv.as_ref().map(|kv| kv.mod_revision)
            })
            && let Some(fresh) = if event.deleted {
                self.exec.try_commit_delete(event).await?
            } else {
                self.exec.try_commit_put(event).await?
            }
        {
            self.stats.history.fetch_add(1, Ordering::Relaxed);
            if event.prev_kv.is_none() && !event.deleted {
                self.stats.live.fetch_add(1, Ordering::Relaxed);
            } else if event.prev_kv.is_some() && event.deleted {
                self.stats.live.fetch_add(-1, Ordering::Relaxed);
            }
            let _ = self.tx.send(vec![rebase(event.clone(), fresh)]);
            return Ok(fresh);
        }
        drop(guard);
        let (fresh, rebased) = self
            .lease_unit(|tok| async move { self.commit_guarded(&reads, events, tok).await })
            .await?;
        if !rebased.is_empty() {
            let _ = self.tx.send(rebased);
        }
        Ok(fresh)
    }

    /// Run a drained batch in one commit unit: the funnel guard serializes
    /// the unit against lease units, `begin_unit` serializes it across
    /// nodes, and each request validates against one shared pre-group snapshot
    /// plus the group's own staged writes, chaining revisions exactly like
    /// sequential commits but with one snapshot lookup and one batched write
    /// for the whole group instead of one per request. Outcomes stay
    /// per-request: a conflict skips only its own request, while a hard
    /// failure rolls the unit back and fails every request in it.
    async fn commit_group(&self, batch: Vec<PendingCommit>, _guard: OwnedMutexGuard<()>) {
        let tok = match self.exec.begin_unit().await {
            Ok(tok) => tok,
            Err(e) => {
                self.fail_requests(batch, format!("commit group cannot open: {e}"))
                    .await;
                return;
            }
        };
        // Union of touched keys (recorded points plus written keys) for one
        // shared snapshot lookup. Range reads revalidate against re-reads.
        let names = Self::group_keys(&batch);
        let snapshot = match self.read_commit_snapshot(&names, tok).await {
            Ok(snapshot) => snapshot,
            Err(e) => {
                let _ = self.exec.end_unit(tok, false).await;
                self.fail_requests(batch, format!("commit group cannot snapshot: {e}"))
                    .await;
                return;
            }
        };
        let mut build = GroupBuild::new(snapshot);
        // Validation-phase conflicts skip only their own request: under the
        // held unit no rival writer exists (same node funnels through
        // `writes`, other nodes block on the commit lock), so a conflict
        // cannot come from this group's own staging and the unit stays clean.
        let (rest, aborted) = self.drain_requests(batch.into(), &mut build, tok).await;
        if aborted {
            self.abort_built(
                build,
                rest,
                "commit group aborted after sibling failure".into(),
                tok,
            )
            .await;
            return;
        }
        if let Err(msg) = self.flush_statements(&mut build, tok).await {
            self.abort_built(build, rest, msg, tok).await;
            return;
        }
        if let Err(msg) = self.close_unit(&build, tok).await {
            self.fail_staged(build, msg).await;
            return;
        }
        self.stats
            .history
            .fetch_add(build.history_add, Ordering::Relaxed);
        self.stats
            .live
            .fetch_add(build.live_delta, Ordering::Relaxed);
        for (respond, fresh, rebased) in build.staged {
            if !rebased.is_empty() {
                let _ = self.tx.send(rebased);
            }
            let _ = respond.send(Ok(fresh));
        }
    }

    /// Keys touched by the group (recorded points plus written keys).
    fn group_keys(batch: &[PendingCommit]) -> Vec<String> {
        let mut seen: HashSet<Bytes> = HashSet::new();
        for req in batch {
            for (key, _) in &req.reads.points {
                seen.insert(key.clone());
            }
            for event in &req.events {
                seen.insert(event.key.clone());
            }
        }
        seen.iter().map(|k| key_str(k)).collect()
    }

    /// Answer every request in `batch` with the same backend failure.
    async fn fail_requests(&self, batch: Vec<PendingCommit>, msg: String) {
        for req in batch {
            let _ = req.respond.send(Err(Error::Backend(msg.clone().into())));
        }
    }

    /// Fail staged requests without touching the unit (close-path failure).
    async fn fail_staged(&self, build: GroupBuild, msg: String) {
        for (respond, _, _) in build.staged {
            let _ = respond.send(Err(Error::Backend(msg.clone().into())));
        }
    }

    /// Roll back the unit and fail every staged plus undrained request.
    async fn abort_built(
        &self,
        build: GroupBuild,
        rest: VecDeque<PendingCommit>,
        msg: String,
        tok: UnitToken,
    ) {
        let _ = self.exec.end_unit(tok, false).await;
        for (respond, _, _) in build.staged {
            let _ = respond.send(Err(Error::Backend(msg.clone().into())));
        }
        for req in rest {
            let _ = req.respond.send(Err(Error::Backend(msg.clone().into())));
        }
    }

    /// Drain queued requests through validation plus staging. Returns the
    /// undrained remainder and whether a hard sibling failure aborted the
    /// unit (in which case the current request was already answered).
    async fn drain_requests(
        &self,
        mut rest: VecDeque<PendingCommit>,
        build: &mut GroupBuild,
        tok: UnitToken,
    ) -> (VecDeque<PendingCommit>, bool) {
        while let Some(req) = rest.pop_front() {
            if matches!(self.step_request(req, build, tok).await, GroupStep::Abort) {
                return (rest, true);
            }
        }
        (rest, false)
    }

    /// Validate one request and stage it (or skip it on conflict).
    async fn step_request(
        &self,
        req: PendingCommit,
        build: &mut GroupBuild,
        tok: UnitToken,
    ) -> GroupStep {
        let PendingCommit {
            reads,
            events,
            respond,
        } = req;
        if build.point_conflicted(&reads) {
            Self::answer_conflict(respond);
            return GroupStep::Continue;
        }
        match self.check_ranges(&reads, &build.staged_events, tok).await {
            Ok(false) => {
                Self::stage_validated(events, respond, build);
                GroupStep::Continue
            }
            Ok(true) => {
                Self::answer_conflict(respond);
                GroupStep::Continue
            }
            Err(e) => {
                let _ = respond.send(Err(e));
                GroupStep::Abort
            }
        }
    }

    /// False when every observed range still matches the in-unit state, true
    /// on conflict. Any other read failure is a hard per-request error.
    /// Always called as a unit participant: the token is the unit's own.
    async fn check_ranges(
        &self,
        reads: &ReadSet,
        staged_events: &[Event],
        tok: UnitToken,
    ) -> Result<bool, Error> {
        for range in &reads.ranges {
            match self.check_range_staged(range, staged_events, tok).await {
                Ok(()) => {}
                Err(Error::Conflict) => return Ok(true),
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }

    fn answer_conflict(respond: oneshot::Sender<Result<Revision>>) {
        let _ = respond.send(Err(Error::Conflict));
    }

    /// Stage a validated request (empty requests record the current head).
    fn stage_validated(
        events: Vec<Event>,
        respond: oneshot::Sender<Result<Revision>>,
        build: &mut GroupBuild,
    ) {
        if events.is_empty() {
            build.stage_empty(respond);
        } else {
            build.stage_write::<D>(events, respond);
        }
    }

    /// Write the group's batched statements. The caller rolls back and fails
    /// responders on `Err`.
    async fn flush_statements(&self, build: &mut GroupBuild, tok: UnitToken) -> Result<(), String> {
        if build.statements.is_empty() {
            return Ok(());
        }
        let statements = std::mem::take(&mut build.statements);
        self.exec
            .execute_batch(Some(tok), statements)
            .await
            .map_err(|e| format!("commit group cannot write: {e}"))
    }

    /// Close the unit. On failure the caller fails staged requests; the unit
    /// itself needs no extra rollback here.
    async fn close_unit(&self, build: &GroupBuild, tok: UnitToken) -> Result<(), String> {
        let staged_any = build
            .staged
            .iter()
            .any(|(_, _, rebased)| !rebased.is_empty());
        self.exec
            .end_unit(tok, staged_any)
            .await
            .map_err(|e| format!("commit group cannot close: {e}"))
    }

    /// Revalidate one observed range against the in-unit state: a fresh
    /// backend read (pre-group state, nothing staged to the database yet)
    /// merged with the group's staged writes, so the comparison sees exactly
    /// what sequential execution would see.
    async fn check_range_staged(
        &self,
        observed: &ObservedRange,
        staged: &[Event],
        tok: UnitToken,
    ) -> Result<()> {
        let mut opts = observed.opts.clone();
        opts.limit = 0;
        opts.count_only = false;
        let (_, kvs, _) = self
            .list_inner(
                &observed.prefix,
                observed.range_end.as_deref(),
                &opts,
                Some(tok),
            )
            .await?;
        let mut merged: BTreeMap<Bytes, KeyValue> =
            kvs.into_iter().map(|kv| (kv.key.clone(), kv)).collect();
        for event in staged
            .iter()
            .filter(|e| in_range(&e.key, &observed.prefix, observed.range_end.as_deref()))
        {
            if let Some(kv) = &event.kv {
                merged.insert(event.key.clone(), kv.clone());
            } else {
                merged.remove(&event.key);
            }
        }
        let full: Vec<KeyValue> = merged.into_values().collect();
        if observed.opts.count_only {
            return observed.revalidate(&[], full.len() as i64);
        }
        let mut rows = full;
        let full_count = rows.len() as i64;
        if observed.opts.limit > 0 {
            rows.truncate(observed.opts.limit as usize);
        }
        observed.revalidate(&rows, full_count)
    }

    /// Run `op` inside the cross-node commit unit, pairing `begin_unit`
    /// with `end_unit` on every path (mirrors `commit_inner`). Lease
    /// read-modify-write cycles ride the same writer serialization as
    /// commits, so rival nodes never interleave them. The writes mutex is
    /// held throughout: units share one connection (SQLite) or one table
    /// lock (Oracle), so two open units at once fail or interleave.
    ///
    /// `op` receives the unit's token and must forward it to every
    /// executor call it makes: participation is explicit, so nothing the
    /// closure forgets to tag can silently ride the unit.
    async fn lease_unit<T, F, Fut>(&self, op: F) -> Result<T>
    where
        F: FnOnce(UnitToken) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let _guard = self.writes.lock().await;
        let tok = self.exec.begin_unit().await?;
        match op(tok).await {
            Ok(value) => {
                self.exec.end_unit(tok, true).await?;
                Ok(value)
            }
            Err(e) => {
                let _ = self.exec.end_unit(tok, false).await;
                Err(e)
            }
        }
    }

    async fn lease_row(&self, id: LeaseId, unit: Option<UnitToken>) -> Result<Option<LeaseState>> {
        Ok(
            match self
                .exec
                .query_row(unit, &D::lease_select_sql(), vec![SqlValue::Int(id)])
                .await?
            {
                Some(row) => Some(row_to_lease(&row)?),
                None => None,
            },
        )
    }

    async fn store_lease_row(&self, id: LeaseId, state: &LeaseState, tok: UnitToken) -> Result<()> {
        let blob = SqlValue::Bytes(encode_lease_keys(&state.keys));
        let updated = self
            .exec
            .execute(
                Some(tok),
                &D::lease_update_sql(),
                vec![
                    SqlValue::Int(state.granted_ttl),
                    SqlValue::Int(state.expires_at_ms as i64),
                    blob.clone(),
                    SqlValue::Int(id),
                ],
            )
            .await?;
        if updated == 0 {
            self.exec
                .execute(
                    Some(tok),
                    &D::lease_insert_sql(),
                    vec![
                        SqlValue::Int(id),
                        SqlValue::Int(state.granted_ttl),
                        SqlValue::Int(state.expires_at_ms as i64),
                        blob,
                    ],
                )
                .await?;
        }
        Ok(())
    }
}

fn rebase(mut event: Event, fresh: Revision) -> Event {
    let staged = event.revision;
    event.revision = fresh;
    if let Some(kv) = event.kv.as_mut() {
        kv.mod_revision = fresh;
        if kv.create_revision == staged {
            kv.create_revision = fresh;
        }
    }
    event
}

/// Build UPDATE+INSERT statements staging `events` at revision `fresh`,
/// linking each event onto its predecessor from `latest`. Pure statement
/// building shared by the solo and group paths; it deliberately does not
/// advance `latest`, so duplicate keys inside one request still collide on
/// the `(name, prev_revision)` unique index exactly like before.
fn stage_events<D: Dialect>(
    events: &[Event],
    latest: &HashMap<String, (i64, Option<Revision>)>,
    id: &mut i64,
    fresh: Revision,
    statements: &mut Vec<(String, Vec<SqlValue>)>,
) {
    for event in events {
        let name = key_str(&event.key);
        let previous = latest.get(&name).map_or(0, |(id, _)| *id);
        *id += 1;
        if event.prev_kv.is_some() {
            statements.push((
                D::set_deleted_by_id_sql().into(),
                vec![SqlValue::Int(*id), SqlValue::Int(previous)],
            ));
        }
        let (create, lease, version, value) = match &event.kv {
            Some(kv) => (
                if kv.create_revision == event.revision {
                    fresh
                } else {
                    kv.create_revision
                },
                kv.lease,
                kv.version,
                SqlValue::Bytes(kv.value.to_vec()),
            ),
            None => (0, 0, 0, SqlValue::Null),
        };
        statements.push((
            D::insert_event_sql(),
            vec![
                SqlValue::Int(*id),
                SqlValue::Str(name.clone()),
                SqlValue::Int(fresh),
                SqlValue::Int(i64::from(event.deleted)),
                SqlValue::Int(create),
                SqlValue::Int(previous),
                SqlValue::Int(lease),
                SqlValue::Int(version),
                value,
            ],
        ));
    }
}

fn key_str(key: &[u8]) -> String {
    String::from_utf8_lossy(key).into_owned()
}

/// SQL key space: `rine.name` is `VARCHAR2(630)`. Keys are UTF-8 (apiserver
/// keys always are); anything else would be mangled by the lossy conversion
/// above or fail inside Oracle, so reject it explicitly instead of silently
/// colliding. The in-memory backend keeps raw byte keys and is unaffected.
const MAX_SQL_KEY_BYTES: usize = 630;

pub fn check_sql_key(key: &[u8]) -> Result<()> {
    let s = std::str::from_utf8(key)
        .map_err(|_| Error::InvalidKey("key is not valid UTF-8".to_string()))?;
    if s.len() > MAX_SQL_KEY_BYTES {
        return Err(Error::InvalidKey(format!(
            "key exceeds {MAX_SQL_KEY_BYTES} bytes (got {})",
            s.len()
        )));
    }
    Ok(())
}

fn check_sql_keys<'a>(keys: impl Iterator<Item = &'a [u8]>) -> Result<()> {
    for key in keys {
        check_sql_key(key)?;
    }
    Ok(())
}

fn row_to_kv(row: &Row) -> Result<KeyValue> {
    Ok(KeyValue {
        key: Bytes::from(row.get_str(1)?.into_bytes()),
        value: Bytes::from(row.get_bytes(8)?),
        create_revision: row.get_int(4)?,
        mod_revision: row.get_int(2)?,
        version: row.get_int(7)?,
        lease: row.get_int(6)?,
    })
}

fn row_to_lease(row: &Row) -> Result<LeaseState> {
    let raw_expiry = row.get_int(1)?;
    Ok(LeaseState {
        granted_ttl: row.get_int(0)?,
        expires_at_ms: u64::try_from(raw_expiry)
            .map_err(|_| Error::Backend(format!("negative lease expiry: {raw_expiry}").into()))?,
        keys: decode_lease_keys(&row.get_bytes(2)?)?,
    })
}

/// Length-prefixed key names (`u32 BE length` + bytes, concatenated):
/// one BLOB column holds the attached set on both dialects.
fn encode_lease_keys(keys: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for key in keys {
        out.extend_from_slice(&(key.len() as u32).to_be_bytes());
        out.extend_from_slice(key);
    }
    out
}

fn decode_lease_keys(mut blob: &[u8]) -> Result<Vec<Vec<u8>>> {
    let mut keys = Vec::new();
    while !blob.is_empty() {
        if blob.len() < 4 {
            return Err(Error::Backend("truncated lease keys".into()));
        }
        let len = u32::from_be_bytes(blob[..4].try_into().expect("sliced to 4")) as usize;
        blob = &blob[4..];
        if blob.len() < len {
            return Err(Error::Backend("truncated lease keys".into()));
        }
        keys.push(blob[..len].to_vec());
        blob = &blob[len..];
    }
    Ok(keys)
}

fn row_to_event(row: &Row) -> Result<Event> {
    // Only 1 is a tombstone; larger values link to the superseding row.
    let deleted = row.get_int(3)? == 1;
    let key = Bytes::from(row.get_str(1)?.into_bytes());
    let mut event = Event {
        revision: row.get_int(2)?,
        key,
        deleted,
        kv: if deleted { None } else { Some(row_to_kv(row)?) },
        prev_kv: None,
    };
    // Inline predecessor from the `LEFT JOIN` (columns 9..18 of
    // `events_with_prev_sql`); all NULL when the event has none. A
    // predecessor already superseded (`deleted <> 0`) carries no `prev_kv`.
    if !row.is_null(9) {
        let prev = Row {
            values: row.values[9..18].to_vec(),
        };
        if prev.get_int(3)? != 1 {
            event.prev_kv = Some(row_to_kv(&prev)?);
        }
    }
    Ok(event)
}

#[async_trait]
impl<E: SqlExecutor + 'static, D: Dialect> Backend for SqlBackend<E, D> {
    async fn current_revision(&self) -> Revision {
        self.current_rev_inner(None).await.unwrap_or(1)
    }

    async fn initialize(&self) -> Result<()> {
        self.ensure_schema().await?;
        // One-time backfill for the O(1) metrics counters (one aggregate
        // scan at startup, never per scrape). A failed backfill fails
        // startup loudly: silently starting with zeroed counters would
        // report a healthy-looking empty store over real data. `COUNT(*)`
        // always yields exactly one row; anything else is a backend bug.
        // The live sum is NULL (not 0) on an empty table — that is a
        // legitimate zero, not an error.
        let row = self
            .exec
            .query_row(None, D::stats_backfill_sql(), vec![])
            .await?
            .ok_or_else(|| Error::Backend("stats backfill returned no row".into()))?;
        let total = row.get_int(0)?;
        let live = if row.is_null(1) { 0 } else { row.get_int(1)? };
        self.stats.history.store(total, Ordering::Relaxed);
        self.stats.live.store(live, Ordering::Relaxed);
        Ok(())
    }

    async fn commit(&self, reads: ReadSet, events: Vec<Event>) -> Result<Revision> {
        check_sql_keys(
            reads
                .points
                .iter()
                .map(|(k, _)| k.as_ref())
                .chain(
                    reads.ranges.iter().flat_map(|r| {
                        std::iter::once(r.prefix.as_ref()).chain(r.range_end.as_deref())
                    }),
                )
                .chain(events.iter().flat_map(|e| {
                    std::iter::once(e.key.as_ref())
                        .chain(e.prev_kv.as_ref().map(|kv| kv.key.as_ref()))
                })),
        )?;
        // Run the commit unit detached: dropping this future (e.g. a
        // cancelled RPC) never leaves the database transaction open — the
        // unit always runs to completion with `end_unit` pairing
        // `begin_unit`. `commit` is therefore cancel-safe; callers must not
        // add their own spawn for that purpose.
        let this = self.clone();
        tokio::spawn(async move { this.commit_inner(reads, events).await })
            .await
            .map_err(|error| Error::Backend(error.into()))?
    }

    async fn commit_batch(&self, batches: Vec<(ReadSet, Vec<Event>)>) -> Vec<Result<Revision>> {
        // Key validation is per request: only the request carrying a bad
        // key fails, the rest of the group still commits. (Validating the
        // whole group up front would let one unrelated writer fail every
        // sibling in the batch with `InvalidArgument`.)
        let mut out: Vec<Option<Result<Revision>>> = Vec::with_capacity(batches.len());
        let mut valid: Vec<(usize, ReadSet, Vec<Event>)> = Vec::with_capacity(batches.len());
        for (index, (reads, events)) in batches.into_iter().enumerate() {
            match check_sql_keys(
                reads
                    .points
                    .iter()
                    .map(|(k, _)| k.as_ref())
                    .chain(reads.ranges.iter().flat_map(|r| {
                        std::iter::once(r.prefix.as_ref()).chain(r.range_end.as_deref())
                    }))
                    .chain(events.iter().flat_map(|e| {
                        std::iter::once(e.key.as_ref())
                            .chain(e.prev_kv.as_ref().map(|kv| kv.key.as_ref()))
                    })),
            ) {
                Ok(()) => {
                    out.push(None);
                    valid.push((index, reads, events));
                }
                // `check_sql_keys` only emits `InvalidKey`; keep it as the
                // per-request error.
                Err(e) => out.push(Some(Err(e))),
            }
        }
        if !valid.is_empty() {
            // Same detachment as `commit`: the whole group runs to
            // completion even if the caller drops this future. A join
            // failure (panic or runtime shutdown) yields no per-request
            // results; callers must treat a short return as a hard failure
            // for every request.
            let this = self.clone();
            // `valid` and `out`'s empty slots share the original order, so
            // results zip back positionally.
            let group: Vec<(ReadSet, Vec<Event>)> = valid
                .into_iter()
                .map(|(_, reads, events)| (reads, events))
                .collect();
            let results = tokio::spawn(async move { this.commit_batch_inner(group).await })
                .await
                .unwrap_or_default();
            let mut results = results.into_iter();
            for slot in out.iter_mut() {
                if slot.is_none() {
                    // The group answers every valid request; a short return
                    // (join failure) fails the remainder loudly instead of
                    // silently dropping them.
                    *slot = Some(match results.next() {
                        Some(r) => r,
                        None => Err(Error::Backend("commit group dropped".into())),
                    });
                }
            }
        }
        out.into_iter()
            .map(|slot| slot.expect("every request answered above"))
            .collect()
    }

    /// Whether the KV layer may route solo unary writes here instead of
    /// the normal solo path: true unless this executor's own solo commit
    /// already runs fewer round trips than the one-unit override.
    fn supports_fast_one(&self) -> bool {
        self.exec.supports_fast_one()
    }

    /// Unconditional single-key put in one commit unit: predecessor fetch,
    /// ignore-flag resolution, lease existence check, and the write share
    /// the unit opened here, so this costs one unit instead of
    /// fetch-then-commit. Runs detached (like [`commit`](Self::commit)):
    /// dropping the returned future only drops the join, never the unit
    /// pairing inside. Never conflicts: a moved predecessor links onto
    /// the latest state instead. Stats and watch publication happen at
    /// commit time, before the post-commit lease steps — a lease failure
    /// still surfaces to the caller (like the KV layer's post-commit
    /// lease step) but never unpublishes the write. Watchers receive the
    /// committed event with its in-unit predecessor.
    async fn put_one(&self, req: PutOneRequest) -> Result<PutOneResponse> {
        check_sql_key(&req.key)?;
        let this = self.clone();
        // Detached like `commit`: the unit always pairs `end_unit` with
        // `begin_unit`, even when the caller drops this future.
        tokio::spawn(async move { this.put_one_inner(req).await })
            .await
            .map_err(|error| Error::Backend(error.into()))?
    }

    /// Unconditional single-key delete in one commit unit, mirroring
    /// [`put_one`](Self::put_one): predecessor fetch, tombstone write, and
    /// lease detach share the unit. A missing key is a no-op reporting the
    /// current revision (no tombstone is stored), exactly like the
    /// fetch-then-commit flow. Detached, and published at commit time
    /// before the post-commit detach, like `put_one`.
    async fn delete_one(&self, key: Bytes, want_prev_kv: bool) -> Result<DeleteOneResponse> {
        check_sql_key(&key)?;
        let this = self.clone();
        // Detached like `commit`: the unit always pairs `end_unit` with
        // `begin_unit`, even when the caller drops this future.
        tokio::spawn(async move { this.delete_one_inner(key, want_prev_kv).await })
            .await
            .map_err(|error| Error::Backend(error.into()))?
    }

    async fn list(
        &self,
        prefix: &[u8],
        range_end: Option<&[u8]>,
        opts: ListOptions,
    ) -> Result<(Revision, Vec<KeyValue>, i64)> {
        check_sql_key(prefix)?;
        if let Some(end) = range_end.filter(|end| !end.is_empty() && *end != [0]) {
            check_sql_key(end)?;
        }
        // No exclusion: every path in `list_inner` issues one `query_batch`,
        // which the executor serves from a single snapshot: a read never
        // straddles a concurrent commit, on any number of nodes sharing
        // the database. (On SQLite the reads share one read connection, so
        // they serialize among themselves while staying concurrent with
        // writes.)
        self.list_inner(prefix, range_end, &opts, None).await
    }

    async fn compact(&self, revision: Revision) -> Result<Revision> {
        // Delete bound per statement so writers and readers interleave
        // between chunks instead of stalling on one full-table delete.
        const CHUNK: i64 = 1000;
        let cur = {
            let _guard = self.writes.lock().await;
            let cur = self.current_rev_inner(None).await?;
            if revision > cur {
                return Err(Error::FutureRev {
                    requested: revision,
                    current: cur,
                });
            }
            let compacted = self.compacted_inner(None).await?;
            if revision <= compacted {
                return Err(Error::Compacted {
                    requested: revision,
                    compacted,
                });
            }
            let watermark = if compacted == 0 {
                D::set_compact_rev_insert_sql()
            } else {
                D::set_compact_rev_sql()
            };
            self.exec
                .execute(None, watermark, vec![SqlValue::Int(revision)])
                .await?;
            cur
        };
        // Chunked deletes are idempotent, so a same-revision double simply
        // converges; a newer compact subsumes our range, so we stop.
        let mut deleted = 0i64;
        loop {
            {
                let _guard = self.writes.lock().await;
                if self.compacted_inner(None).await? > revision {
                    break;
                }
            }
            let n = self
                .exec
                .execute(
                    None,
                    D::compact_delete_sql(),
                    vec![
                        SqlValue::Int(revision),
                        SqlValue::Int(revision),
                        SqlValue::Int(CHUNK),
                    ],
                )
                .await?;
            if n == 0 {
                break;
            }
            deleted += n as i64;
        }
        // Rival nodes' rows are invisible to this process's counters, so a
        // shared-DB compact can overshoot: clamp at zero instead of going
        // negative. CAS loop, not load-then-store: a plain store would
        // discard concurrent additions that landed between the two.
        let mut prev = self.stats.history.load(Ordering::Relaxed);
        loop {
            let next = prev.saturating_sub(deleted);
            match self.stats.history.compare_exchange_weak(
                prev,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
        Ok(cur)
    }

    async fn db_size(&self) -> i64 {
        self.exec
            .query_row(None, D::db_size_sql(), vec![])
            .await
            .ok()
            .flatten()
            .and_then(|r| r.get_int(0).ok())
            .unwrap_or(0)
    }

    fn validate_key(&self, key: &[u8]) -> Result<()> {
        check_sql_key(key)
    }

    async fn storage_stats(&self) -> Result<StorageStats> {
        // Counters are O(1); watermarks are single-row lookups; oldest is an
        // indexed MIN (no full scan). History/live are exact for a single
        // node and may drift with a shared DB (see `stats` docs).
        // Every fallible read propagates: a DB failure must surface as an
        // error (the scraper flags it) instead of masquerading as a small
        // healthy store. An empty table's NULL oldest is a legitimate 1.
        let history = self.stats.history.load(Ordering::Relaxed).max(0);
        let live = self.stats.live.load(Ordering::Relaxed).max(0);
        let current = self.current_rev_inner(None).await?.max(1);
        let compacted = self.compacted_inner(None).await?.max(0);
        let oldest = match self
            .exec
            .query_row(None, D::oldest_rev_sql(), vec![])
            .await?
        {
            Some(r) if !r.is_null(0) => r.get_int(0)?,
            _ => 1,
        }
        .max(1);
        Ok(StorageStats {
            history_rows: history,
            live_keys: live,
            current_revision: current,
            compacted_revision: compacted,
            oldest_revision: oldest,
        })
    }

    async fn events(&self, from: Revision, to: Revision) -> Result<Vec<Event>> {
        // Watermark and rows ride one `query_batch`, i.e. one snapshot, and
        // each row already carries its predecessor via the `LEFT JOIN` in
        // `events_with_prev_sql`. A compaction landing around the batch
        // cannot strand the body: it is judged against the same watermark
        // the rows were read under, and no second lookup exists for a rival
        // commit to slip between.
        let mut results = self
            .exec
            .query_batch(
                None,
                vec![
                    (D::compacted_rev_sql().into(), vec![]),
                    (
                        D::events_with_prev_sql(),
                        vec![SqlValue::Int(from), SqlValue::Int(to)],
                    ),
                ],
            )
            .await?
            .into_iter();
        let c = Self::cell(results.next(), 0)?;
        if from <= c {
            return Err(Error::Compacted {
                requested: from,
                compacted: c,
            });
        }
        let rows = results
            .next()
            .ok_or_else(|| Error::Backend("missing events rows".into()))?;
        rows.iter().map(row_to_event).collect()
    }

    fn subscribe(&self) -> broadcast::Receiver<Vec<Event>> {
        self.tx.subscribe()
    }

    async fn lease_grant(&self, ttl: i64, requested: LeaseId, now_ms: u64) -> Result<LeaseId> {
        let expires_at_ms = LeaseState::deadline(ttl, now_ms);
        self.lease_unit(|tok| async move {
            let id = if requested != 0 {
                requested
            } else {
                let row = self
                    .exec
                    .query_row(Some(tok), &D::lease_max_id_sql(), vec![])
                    .await?
                    .ok_or_else(|| Error::Backend("missing lease id".into()))?;
                row.get_int(0)? + 1
            };
            self.store_lease_row(
                id,
                &LeaseState {
                    granted_ttl: ttl,
                    expires_at_ms,
                    keys: Vec::new(),
                },
                tok,
            )
            .await?;
            Ok(id)
        })
        .await
    }

    async fn lease_lookup(&self, id: LeaseId) -> Result<Option<LeaseState>> {
        self.lease_row(id, None).await
    }

    async fn lease_keepalive(&self, id: LeaseId, now_ms: u64) -> Result<Option<i64>> {
        self.lease_unit(|tok| async move {
            let Some(mut state) = self.lease_row(id, Some(tok)).await? else {
                return Ok(None);
            };
            state.expires_at_ms = LeaseState::deadline(state.granted_ttl, now_ms);
            self.store_lease_row(id, &state, tok).await?;
            Ok(Some(state.granted_ttl))
        })
        .await
    }

    async fn lease_attach(&self, id: LeaseId, key: Vec<u8>) -> Result<bool> {
        // Reject unrepresentable keys at attach time: a bad key attached
        // here would later fail the expiry tombstone commit (which
        // validates every key) and stick around forever.
        check_sql_key(&key)?;
        self.lease_unit(|tok| async move {
            let Some(mut state) = self.lease_row(id, Some(tok)).await? else {
                return Ok(false);
            };
            if !state.keys.contains(&key) {
                state.keys.push(key);
                self.store_lease_row(id, &state, tok).await?;
            }
            Ok(true)
        })
        .await
    }

    async fn lease_detach(&self, id: LeaseId, key: &[u8]) -> Result<()> {
        self.lease_unit(|tok| async move {
            let Some(mut state) = self.lease_row(id, Some(tok)).await? else {
                return Ok(());
            };
            if state.keys.iter().any(|k| k == key) {
                state.keys.retain(|k| k != key);
                self.store_lease_row(id, &state, tok).await?;
            }
            Ok(())
        })
        .await
    }

    async fn lease_take_expired(&self, now_ms: u64) -> Result<Vec<(LeaseId, Vec<Vec<u8>>)>> {
        self.lease_unit(|tok| async move {
            let params = vec![SqlValue::Int(now_ms as i64)];
            let rows = self
                .exec
                .query_all(Some(tok), &D::lease_expired_select_sql(), params.clone())
                .await?;
            let mut out = Vec::with_capacity(rows.len());
            for row in &rows {
                out.push((row.get_int(0)?, decode_lease_keys(&row.get_bytes(1)?)?));
            }
            self.exec
                .execute(Some(tok), &D::lease_expired_delete_sql(), params)
                .await?;
            Ok(out)
        })
        .await
    }

    async fn lease_revoke(&self, id: LeaseId) -> Result<Vec<Vec<u8>>> {
        self.lease_unit(|tok| async move {
            let Some(state) = self.lease_row(id, Some(tok)).await? else {
                return Ok(Vec::new());
            };
            self.exec
                .execute(Some(tok), &D::lease_delete_sql(), vec![SqlValue::Int(id)])
                .await?;
            Ok(state.keys)
        })
        .await
    }

    async fn lease_ids(&self) -> Result<Vec<LeaseId>> {
        Ok(self
            .exec
            .query_all(None, &D::lease_ids_sql(), vec![])
            .await?
            .iter()
            .map(|row| row.get_int(0))
            .collect::<Result<_>>()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    /// Minimal dialect: only the schema path is real.
    struct TestDialect;
    impl Dialect for TestDialect {
        fn create_table_sql() -> &'static str {
            "CREATE TABLE rine"
        }
        fn create_indexes_sql() -> &'static [&'static str] {
            &["CREATE INDEX idx_test"]
        }
        fn probe_sql() -> &'static str {
            "PROBE TABLE"
        }
        fn current_revision_sql() -> String {
            String::new()
        }
        fn bind(_index: usize) -> String {
            "?".into()
        }
        fn compacted_rev_sql() -> &'static str {
            ""
        }
        fn row_limit(_: usize) -> String {
            String::new()
        }
        fn revision_scalar_sql() -> &'static str {
            "1"
        }
        fn commit_state_sql(_names: usize) -> String {
            String::new()
        }
        fn commit_point_sql() -> (&'static str, &'static str) {
            ("", "")
        }
        fn set_deleted_by_id_sql() -> &'static str {
            ""
        }
        fn compact_delete_sql() -> &'static str {
            ""
        }
        fn set_compact_rev_sql() -> &'static str {
            ""
        }
        fn set_compact_rev_insert_sql() -> &'static str {
            ""
        }
        fn db_size_sql() -> &'static str {
            ""
        }
        fn create_leases_table_sql() -> &'static str {
            "CREATE TABLE rine_leases"
        }
        fn leases_probe_sql() -> &'static str {
            "PROBE LEASES"
        }
        fn create_meta_table_sql() -> &'static str {
            "CREATE TABLE rine_meta"
        }
        fn meta_probe_sql() -> &'static str {
            "PROBE META"
        }
    }

    /// One configurable fake for every executor failure mode: `drops`
    /// injects transient `TableMissing` on index creation (a parallel DROP
    /// TABLE landing mid-ensure), `deny_ddl` fails all DDL with a privilege
    /// error, and `short_results` truncates `query_batch` to a fixed number
    /// of one-row sets (`Some(0)` = no sets at all).
    struct RacyExec {
        drops: AtomicUsize,
        ddl_calls: AtomicUsize,
        probe_drops: AtomicUsize,
        contention: AtomicUsize,
        deny_ddl: bool,
        short_results: Option<usize>,
        probe_err: bool,
        fast: bool,
        fast_delete: bool,
        fail_fast: bool,
    }

    impl RacyExec {
        fn new(drops: usize) -> Self {
            Self {
                drops: AtomicUsize::new(drops),
                ddl_calls: AtomicUsize::new(0),
                probe_drops: AtomicUsize::new(0),
                contention: AtomicUsize::new(0),
                deny_ddl: false,
                short_results: None,
                probe_err: false,
                fast: false,
                fast_delete: false,
                fail_fast: false,
            }
        }
    }

    #[async_trait]
    impl SqlExecutor for RacyExec {
        async fn try_commit_put(&self, _event: &Event) -> Result<Option<Revision>> {
            if self.fail_fast {
                return Err(Error::Backend("fast path failed".into()));
            }
            Ok(self.fast.then_some(7))
        }
        async fn try_commit_delete(&self, _event: &Event) -> Result<Option<Revision>> {
            if self.fail_fast {
                return Err(Error::Backend("fast path failed".into()));
            }
            Ok(self.fast_delete.then_some(9))
        }
        async fn execute(
            &self,
            _unit: Option<UnitToken>,
            sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<u64> {
            self.ddl_calls.fetch_add(1, Ordering::SeqCst);
            if self.deny_ddl {
                return Err(Error::Backend("ORA-01031: insufficient privileges".into()));
            }
            if self.contention.load(Ordering::SeqCst) > 0 {
                self.contention.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::LockContention("writer raced DDL".into()));
            }
            if sql == "CREATE INDEX idx_test" && self.drops.load(Ordering::SeqCst) > 0 {
                self.drops.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::TableMissing("table dropped mid-ensure".into()));
            }
            Ok(1)
        }
        async fn execute_batch(
            &self,
            _unit: Option<UnitToken>,
            _statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<()> {
            Ok(())
        }
        async fn query_row(
            &self,
            _unit: Option<UnitToken>,
            sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<Option<Row>> {
            if self.probe_err {
                return Err(Error::Backend("boom".into()));
            }
            if sql == "PROBE TABLE" && self.probe_drops.load(Ordering::SeqCst) > 0 {
                self.probe_drops.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::TableMissing("table dropped mid-probe".into()));
            }
            match sql {
                "PROBE TABLE" => Ok(Some(Row {
                    values: vec![SqlValue::Int(1)],
                })),
                // Stats backfill (`COUNT(*)`, NULL live sum on the empty
                // fake table): totals are zero.
                _ if sql.contains("COUNT(*)") => Ok(Some(Row {
                    values: vec![SqlValue::Int(0), SqlValue::Null],
                })),
                // Index never present: forces the CREATE INDEX path.
                _ => Ok(None),
            }
        }
        async fn query_all(
            &self,
            _unit: Option<UnitToken>,
            _sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<Vec<Row>> {
            Ok(Vec::new())
        }
        async fn query_batch(
            &self,
            _unit: Option<UnitToken>,
            statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<Vec<Vec<Row>>> {
            if let Some(n) = self.short_results {
                return Ok((0..n)
                    .map(|_| {
                        vec![Row {
                            values: vec![SqlValue::Int(1)],
                        }]
                    })
                    .collect());
            }
            let mut results = Vec::with_capacity(statements.len());
            for (sql, params) in statements {
                results.push(self.query_all(None, &sql, params).await?);
            }
            Ok(results)
        }
        async fn begin_unit(&self) -> Result<UnitToken> {
            Ok(UnitToken::mint(1))
        }
        async fn end_unit(&self, _unit: UnitToken, _commit: bool) -> Result<()> {
            Ok(())
        }
    }

    /// A parallel DROP TABLE between probe and CREATE INDEX (ORA-00942)
    /// restarts the pass and converges instead of aborting startup.
    #[tokio::test]
    async fn ensure_schema_survives_concurrent_drop() {
        let exec = Arc::new(RacyExec::new(1));
        let backend = SqlBackend::<RacyExec, TestDialect>::new(exec.clone());
        backend
            .initialize()
            .await
            .expect("must converge after concurrent DROP");
        assert!(
            exec.ddl_calls.load(Ordering::SeqCst) >= 2,
            "expected a retried CREATE INDEX"
        );
    }

    /// A persistent privilege failure must still abort instead of being
    /// retried away.
    #[tokio::test]
    async fn ensure_schema_still_aborts_without_ddl_privilege() {
        let mut deny = RacyExec::new(0);
        deny.deny_ddl = true;
        let exec = Arc::new(deny);
        let backend = SqlBackend::<RacyExec, TestDialect>::new(exec.clone());
        let err = backend.initialize().await.unwrap_err();
        assert!(
            err.to_string().contains("insufficient privileges"),
            "{err:?}"
        );
        // Mock helper paths stay covered.
        exec.execute_batch(None, vec![]).await.unwrap();
        exec.query_all(None, "SELECT 1", vec![]).await.unwrap();
    }

    /// A concurrent DROP between probe and DDL restarts the whole pass.
    #[tokio::test]
    async fn ensure_schema_restarts_after_concurrent_drop() {
        let exec = Arc::new(RacyExec::new(0));
        exec.probe_drops.store(1, Ordering::SeqCst);
        let backend = SqlBackend::<RacyExec, TestDialect>::new(exec.clone());
        backend.initialize().await.expect("must converge");
        exec.execute_batch(None, vec![]).await.unwrap();
        exec.query_all(None, "SELECT 1", vec![]).await.unwrap();
    }

    /// A non-retryable probe failure aborts startup immediately.
    #[tokio::test]
    async fn ensure_schema_aborts_on_probe_error() {
        let mut exec = RacyExec::new(0);
        exec.probe_err = true;
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(exec));
        let err = backend.initialize().await.unwrap_err();
        assert!(err.to_string().contains("boom"), "{err:?}");
    }

    /// A transient lock conflict on DDL is retried, then converges.
    #[tokio::test]
    async fn ensure_schema_retries_lock_contention() {
        let exec = Arc::new(RacyExec::new(0));
        exec.contention.store(1, Ordering::SeqCst);
        let backend = SqlBackend::<RacyExec, TestDialect>::new(exec);
        backend.initialize().await.expect("must converge");
    }

    /// The lease key set round-trips through one BLOB column, including
    /// empty and binary names; truncated blobs are rejected, not sliced.
    #[test]
    fn lease_key_codec_round_trips() {
        let keys = vec![b"a".to_vec(), Vec::new(), vec![0, 255, 1, 2, 3]];
        let blob = encode_lease_keys(&keys);
        assert_eq!(decode_lease_keys(&blob).unwrap(), keys);
        assert_eq!(decode_lease_keys(&[]).unwrap(), Vec::<Vec<u8>>::new());
        assert!(decode_lease_keys(&blob[..blob.len() - 1]).is_err());
        assert!(decode_lease_keys(&[0, 0]).is_err());
        assert!(decode_lease_keys(&[0, 0, 0, 5, 1]).is_err());
    }

    /// A short read transaction surfaces a backend error, not a panic.
    #[tokio::test]
    async fn list_latest_rejects_short_results() {
        use crate::SqlExecutor as _;
        for results in [1, 2] {
            let mut short = RacyExec::new(0);
            short.short_results = Some(results);
            let exec = Arc::new(short);
            let backend = SqlBackend::<RacyExec, TestDialect>::new(exec.clone());
            let err = backend
                .list(b"k", None, ListOptions::default())
                .await
                .unwrap_err();
            assert!(matches!(err, Error::Backend(_)), "{err:?}");
            // Remaining executor surface stays covered.
            assert_eq!(exec.execute(None, "SELECT 1", vec![]).await.unwrap(), 1);
            exec.execute_batch(None, vec![]).await.unwrap();
            assert!(
                exec.query_row(None, "SELECT 1", vec![])
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                exec.query_all(None, "SELECT 1", vec![])
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    /// Without a fast delete path the solo delete still commits through the
    /// guarded path: tombstone stored, key gone, revision advances.
    #[tokio::test]
    async fn commit_solo_delete_without_fast_path_uses_guarded_path() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        let r1 = backend
            .commit(ReadSet::default(), vec![put_event("kd")])
            .await
            .unwrap();
        let key = Bytes::from("kd");
        let prev = || KeyValue {
            key: key.clone(),
            value: Bytes::from("v"),
            create_revision: r1,
            mod_revision: r1,
            version: 1,
            lease: 0,
        };
        let r2 = backend
            .commit(
                ReadSet {
                    points: vec![(key.clone(), Some(r1))],
                    ranges: vec![],
                },
                vec![Event {
                    revision: 0,
                    key: key.clone(),
                    deleted: true,
                    kv: None,
                    prev_kv: Some(prev()),
                }],
            )
            .await
            .unwrap();
        assert!(r2 > r1);
        assert!(exec.live_rev("kd").await.is_none());
    }

    /// A commit lookup with no rows surfaces a backend error.
    #[tokio::test]
    async fn commit_rejects_missing_metadata() {
        let mut short = RacyExec::new(0);
        short.short_results = Some(0);
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(short));
        let err = backend
            .commit(ReadSet::default(), vec![])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Backend(_)), "{err:?}");
    }

    /// The single-delete fast path assigns the executor's revision directly,
    /// symmetric with the single-Put one.
    #[tokio::test]
    async fn commit_takes_executor_fast_delete() {
        let mut exec = RacyExec::new(0);
        exec.fast_delete = true;
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(exec));
        let key = Bytes::from("k");
        let rev = backend
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 2,
                    key: key.clone(),
                    deleted: true,
                    kv: None,
                    prev_kv: None,
                }],
            )
            .await
            .unwrap();
        assert_eq!(rev, 9);
    }

    /// Fast-path commits advance the counters exactly like guarded ones:
    /// history on every commit, live only when a key appears or disappears.
    /// A fast-path failure surfaces the error with both counters untouched.
    #[tokio::test]
    async fn commit_solo_fast_paths_advance_stats_after_commit() {
        let stats_of = |backend: &SqlBackend<RacyExec, TestDialect>| {
            (
                backend.stats.history.load(Ordering::SeqCst),
                backend.stats.live.load(Ordering::SeqCst),
            )
        };
        // Fresh put: history and live both advance.
        let mut exec = RacyExec::new(0);
        exec.fast = true;
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(exec));
        backend
            .commit(ReadSet::default(), vec![put_event("m1")])
            .await
            .unwrap();
        assert_eq!(stats_of(&backend), (1, 1));
        // Overwrite with a predecessor: history only, the key was live.
        let mut over = put_event("m1");
        over.prev_kv = over.kv.clone();
        backend
            .commit(ReadSet::default(), vec![over])
            .await
            .unwrap();
        assert_eq!(stats_of(&backend), (2, 1));
        // Delete of a live key: history advances, live retreats.
        let mut exec = RacyExec::new(0);
        exec.fast_delete = true;
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(exec));
        let key = Bytes::from("m1");
        backend
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 3,
                    key: key.clone(),
                    deleted: true,
                    kv: None,
                    prev_kv: Some(KeyValue {
                        key,
                        value: Bytes::from("v"),
                        create_revision: 1,
                        mod_revision: 2,
                        version: 1,
                        lease: 0,
                    }),
                }],
            )
            .await
            .unwrap();
        assert_eq!(stats_of(&backend), (1, -1));
        // Fast-path failure: the error surfaces, counters untouched.
        let mut exec = RacyExec::new(0);
        exec.fast = true;
        exec.fail_fast = true;
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(exec));
        let err = backend
            .commit(ReadSet::default(), vec![put_event("m9")])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Backend(_)), "{err:?}");
        assert_eq!(stats_of(&backend), (0, 0));
        // Delete with no predecessor (absent key): history still advances —
        // the fast path stores a tombstone — while live stays put, since
        // only an existing key's removal decrements it.
        let mut exec = RacyExec::new(0);
        exec.fast_delete = true;
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(exec));
        let absent = Bytes::from("gone");
        backend
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 4,
                    key: absent,
                    deleted: true,
                    kv: None,
                    prev_kv: None,
                }],
            )
            .await
            .unwrap();
        assert_eq!(stats_of(&backend), (1, 0));
    }

    /// Dropping the `delete_one` future mid-unit cannot strand the unit:
    /// same pairing guarantee as `put_one_drop_closes_the_unit` — the
    /// spawned inner task still runs the tombstone unit to completion.
    #[tokio::test]
    async fn delete_one_drop_closes_the_unit() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        backend
            .put_one(PutOneRequest {
                key: Bytes::from("dropped-del"),
                value: Bytes::from("v"),
                lease: 0,
                ignore_value: false,
                ignore_lease: false,
                want_prev_kv: false,
            })
            .await
            .unwrap();
        // Park the commit unit inside `execute_batch`.
        let release = Arc::new(tokio::sync::Notify::new());
        *exec.block_batch.lock().await = Some(release.clone());
        let handle = tokio::spawn({
            let backend = backend.clone();
            async move { backend.delete_one(Bytes::from("dropped-del"), false).await }
        });
        // Wait until the inner task holds the unit open in execute_batch.
        for _ in 0..1000 {
            if exec.entered_batch.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            exec.entered_batch.load(Ordering::SeqCst),
            "inner task never reached the commit unit"
        );
        // Aborting the caller drops its future at the join; the detached
        // unit must still commit and pair end_unit once released.
        handle.abort();
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while exec.end_commit_count.load(Ordering::SeqCst) == 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached delete_one never paired end_unit");
        assert!(exec.live_rev("dropped-del").await.is_none());
        // The unit closed: a follow-up write commits cleanly.
        *exec.block_batch.lock().await = None;
        backend
            .put_one(PutOneRequest {
                key: Bytes::from("after"),
                value: Bytes::from("v"),
                lease: 0,
                ignore_value: false,
                ignore_lease: false,
                want_prev_kv: false,
            })
            .await
            .unwrap();
        assert_eq!(exec.end_commit_count.load(Ordering::SeqCst), 3);
    }

    /// Dropping the `put_one` future mid-unit cannot strand the unit: the
    /// spawned inner task still runs the unit to completion and pairs
    /// `end_unit`, so the next write proceeds instead of blocking on a
    /// leaked lock.
    #[tokio::test]
    async fn put_one_drop_closes_the_unit() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        // Park the commit unit inside `execute_batch`.
        let release = Arc::new(tokio::sync::Notify::new());
        *exec.block_batch.lock().await = Some(release.clone());
        let handle = tokio::spawn({
            let backend = backend.clone();
            async move {
                backend
                    .put_one(PutOneRequest {
                        key: Bytes::from("dropped"),
                        value: Bytes::from("v"),
                        lease: 0,
                        ignore_value: false,
                        ignore_lease: false,
                        want_prev_kv: false,
                    })
                    .await
            }
        });
        // Wait until the inner task holds the unit open in execute_batch.
        for _ in 0..1000 {
            if exec.entered_batch.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            exec.entered_batch.load(Ordering::SeqCst),
            "inner task never reached the commit unit"
        );
        // Aborting the caller drops its future at the join; the detached
        // unit must still commit and pair end_unit once released.
        handle.abort();
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while exec.end_commit_count.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached put_one never paired end_unit");
        assert!(exec.live_rev("dropped").await.is_some());
        // The unit closed: a follow-up write commits cleanly.
        *exec.block_batch.lock().await = None;
        backend
            .put_one(PutOneRequest {
                key: Bytes::from("after"),
                value: Bytes::from("v"),
                lease: 0,
                ignore_value: false,
                ignore_lease: false,
                want_prev_kv: false,
            })
            .await
            .unwrap();
        assert_eq!(exec.end_commit_count.load(Ordering::SeqCst), 2);
    }

    /// A post-commit lease failure surfaces but never unpublishes the
    /// write: watchers get the event and counters advance, exactly like
    /// the KV layer's post-commit lease step.
    #[tokio::test]
    async fn put_one_lease_failure_still_publishes_and_counts() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        let mut rx = backend.subscribe();
        let lease = backend.lease_grant(60, 0, 60_000).await.unwrap();
        exec.fail_lease_write.store(true, Ordering::SeqCst);
        let err = backend
            .put_one(PutOneRequest {
                key: Bytes::from("leased-put"),
                value: Bytes::from("v"),
                lease,
                ignore_value: false,
                ignore_lease: false,
                want_prev_kv: false,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Backend(_)), "{err:?}");
        // Committed first: the event published and the counters advanced.
        let events = rx.try_recv().expect("committed write must publish");
        let event = events
            .iter()
            .find(|e| e.key == Bytes::from_static(b"leased-put"))
            .expect("put event");
        assert_eq!(event.kv.as_ref().unwrap().lease, lease);
        assert_eq!(backend.stats.history.load(Ordering::SeqCst), 1);
        assert_eq!(backend.stats.live.load(Ordering::SeqCst), 1);
        assert!(exec.live_rev("leased-put").await.is_some());
    }

    /// Same ordering for deletes: the tombstone publishes and counts
    /// before a failing detach surfaces.
    #[tokio::test]
    async fn delete_one_lease_failure_still_publishes_and_counts() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        let mut rx = backend.subscribe();
        let lease = backend.lease_grant(60, 0, 60_000).await.unwrap();
        backend
            .put_one(PutOneRequest {
                key: Bytes::from("leased-del"),
                value: Bytes::from("v"),
                lease,
                ignore_value: false,
                ignore_lease: false,
                want_prev_kv: false,
            })
            .await
            .unwrap();
        // Drain the put's publication; only the delete may remain.
        rx.try_recv().unwrap();
        exec.fail_lease_write.store(true, Ordering::SeqCst);
        let err = backend
            .delete_one(Bytes::from("leased-del"), false)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Backend(_)), "{err:?}");
        let events = rx.try_recv().expect("committed tombstone must publish");
        let event = events
            .iter()
            .find(|e| e.key == Bytes::from_static(b"leased-del"))
            .expect("delete event");
        assert!(event.deleted);
        assert_eq!(backend.stats.history.load(Ordering::SeqCst), 2);
        assert_eq!(backend.stats.live.load(Ordering::SeqCst), 0);
        assert!(exec.live_rev("leased-del").await.is_none());
    }

    /// A commit-unit failure publishes nothing and counts nothing: the
    /// reorder keeps stats and watch strictly after the commit.
    #[tokio::test]
    async fn put_one_commit_failure_publishes_nothing() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        let mut rx = backend.subscribe();
        exec.fail_batch.store(true, Ordering::SeqCst);
        let err = backend
            .put_one(PutOneRequest {
                key: Bytes::from("failed-put"),
                value: Bytes::from("v"),
                lease: 0,
                ignore_value: false,
                ignore_lease: false,
                want_prev_kv: false,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Backend(_)), "{err:?}");
        assert!(rx.try_recv().is_err(), "failed commit must not publish");
        assert_eq!(backend.stats.history.load(Ordering::SeqCst), 0);
        assert_eq!(backend.stats.live.load(Ordering::SeqCst), 0);
        assert_eq!(exec.end_rollback_count.load(Ordering::SeqCst), 1);
    }

    /// The single-Put fast path assigns the executor's revision directly.
    #[tokio::test]
    async fn commit_takes_executor_fast_put() {
        let mut exec = RacyExec::new(0);
        exec.fast = true;
        let backend = SqlBackend::<RacyExec, TestDialect>::new(Arc::new(exec));
        let key = Bytes::from("k");
        let rev = backend
            .commit(
                ReadSet::default(),
                vec![Event {
                    revision: 2,
                    key: key.clone(),
                    deleted: false,
                    kv: Some(KeyValue {
                        key,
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
        assert_eq!(rev, 7);
    }

    /// In-memory MVCC fake with real unit semantics: `begin_unit` snapshots
    /// the state, `end_unit(false)` restores it, and staged writes are
    /// visible to later reads in the same unit (like one Oracle session or
    /// the single SQLite connection). Counts units so tests can assert that
    /// a drained batch commits exactly once.
    #[derive(Debug, Default, Clone)]
    struct GroupState {
        rev: Revision,
        next_id: i64,
        live: HashMap<String, (i64, Option<Revision>)>,
        /// Full event rows for `list` serving (point reads only): the
        /// commit-state shape above cannot answer value/version/lease.
        rows: HashMap<String, MockRow>,
    }

    /// One stored event row, mirroring the `rine` table columns `list`
    /// parses (`row_to_kv`): id, name, modification, tombstone flag,
    /// creation, predecessor link, lease, version, value.
    #[derive(Debug, Clone)]
    struct MockRow {
        id: i64,
        modified: i64,
        deleted: bool,
        create: i64,
        prev: i64,
        lease: i64,
        version: i64,
        value: Vec<u8>,
    }

    struct GroupingExec {
        state: Mutex<GroupState>,
        snapshot: Mutex<Option<GroupState>>,
        leases: Mutex<HashMap<LeaseId, LeaseState>>,
        begin_count: AtomicUsize,
        end_commit_count: AtomicUsize,
        end_rollback_count: AtomicUsize,
        snapshot_queries: AtomicUsize,
        fail_batch: std::sync::atomic::AtomicBool,
        /// Fail the lease write statements (`store_lease_row`): the commit
        /// unit itself stays healthy, so post-commit lease steps fail.
        fail_lease_write: std::sync::atomic::AtomicBool,
        /// Block `execute_batch` until released (with `entered_batch` set
        /// while parked): deterministic mid-unit cancellation tests.
        block_batch: Mutex<Option<std::sync::Arc<tokio::sync::Notify>>>,
        entered_batch: std::sync::atomic::AtomicBool,
    }

    impl GroupingExec {
        fn new() -> Self {
            Self {
                state: Mutex::new(GroupState {
                    rev: 1,
                    next_id: 1,
                    live: HashMap::new(),
                    rows: HashMap::new(),
                }),
                snapshot: Mutex::new(None),
                leases: Mutex::new(HashMap::new()),
                begin_count: AtomicUsize::new(0),
                end_commit_count: AtomicUsize::new(0),
                end_rollback_count: AtomicUsize::new(0),
                snapshot_queries: AtomicUsize::new(0),
                fail_batch: std::sync::atomic::AtomicBool::new(false),
                fail_lease_write: std::sync::atomic::AtomicBool::new(false),
                block_batch: Mutex::new(None),
                entered_batch: std::sync::atomic::AtomicBool::new(false),
            }
        }

        async fn live_rev(&self, key: &str) -> Option<Revision> {
            self.state
                .lock()
                .await
                .live
                .get(key)
                .and_then(|(_, live)| *live)
        }

        /// Record a lease row from `store_lease_row` binds: the update
        /// carries (ttl, expiry, keys, id), the insert (id, ttl, expiry,
        /// keys), mirroring the real table.
        async fn store_lease(&self, params: &[SqlValue]) -> Result<()> {
            let (id, ttl, expiry, blob) = match params {
                [
                    SqlValue::Int(ttl),
                    SqlValue::Int(expiry),
                    SqlValue::Bytes(blob),
                    SqlValue::Int(id),
                ] => (*id, *ttl, *expiry, blob),
                [
                    SqlValue::Int(id),
                    SqlValue::Int(ttl),
                    SqlValue::Int(expiry),
                    SqlValue::Bytes(blob),
                ] => (*id, *ttl, *expiry, blob),
                _ => return Err(Error::Backend("bad lease params".into())),
            };
            let expires_at_ms = u64::try_from(expiry)
                .map_err(|_| Error::Backend("negative lease expiry".into()))?;
            self.leases.lock().await.insert(
                id,
                LeaseState {
                    granted_ttl: ttl,
                    expires_at_ms,
                    keys: decode_lease_keys(blob)?,
                },
            );
            Ok(())
        }

        /// Point `list` rows from the stored events: the single live row
        /// for an exact key match, else nothing. Only default-option point
        /// reads reach here (see `query_batch`); range reads are out of
        /// scope for this fake.
        async fn serve_list_rows(&self, params: &[SqlValue]) -> Vec<Row> {
            let Some(SqlValue::Str(name)) = params.first() else {
                return Vec::new();
            };
            let state = self.state.lock().await;
            match state.rows.get(name) {
                Some(row) if !row.deleted => vec![Row {
                    values: vec![
                        SqlValue::Int(row.id),
                        SqlValue::Str(name.clone()),
                        SqlValue::Int(row.modified),
                        SqlValue::Int(0),
                        SqlValue::Int(row.create),
                        SqlValue::Int(row.prev),
                        SqlValue::Int(row.lease),
                        SqlValue::Int(row.version),
                        SqlValue::Bytes(row.value.clone()),
                    ],
                }],
                _ => Vec::new(),
            }
        }
    }

    #[async_trait]
    impl SqlExecutor for GroupingExec {
        async fn execute(
            &self,
            _unit: Option<UnitToken>,
            sql: &str,
            params: Vec<SqlValue>,
        ) -> Result<u64> {
            // Lease rows live in the mock map, keyed like the real table.
            if sql == TestDialect::lease_update_sql() || sql == TestDialect::lease_insert_sql() {
                if self.fail_lease_write.load(Ordering::SeqCst) {
                    return Err(Error::Backend("injected lease write failure".into()));
                }
                self.store_lease(&params).await?;
                return Ok(1);
            }
            if sql == TestDialect::lease_delete_sql() {
                if self.fail_lease_write.load(Ordering::SeqCst) {
                    return Err(Error::Backend("injected lease write failure".into()));
                }
                if let Some(SqlValue::Int(id)) = params.first() {
                    self.leases.lock().await.remove(id);
                }
                return Ok(1);
            }
            Ok(1)
        }

        async fn execute_batch(
            &self,
            _unit: Option<UnitToken>,
            statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<()> {
            if let Some(release) = self.block_batch.lock().await.clone() {
                self.entered_batch.store(true, Ordering::SeqCst);
                release.notified().await;
            }
            if self.fail_batch.load(Ordering::SeqCst) {
                return Err(Error::Backend("injected batch failure".into()));
            }
            let mut state = self.state.lock().await;
            for (sql, params) in &statements {
                if sql.starts_with("INSERT") {
                    let (Some(id), Some(name), Some(created), Some(deleted)) = (
                        as_int(&params[0]),
                        as_str(&params[1]),
                        as_int(&params[2]),
                        as_int(&params[3]),
                    ) else {
                        return Err(Error::Backend("bad insert params".into()));
                    };
                    state.rev = state.rev.max(created);
                    state.next_id = state.next_id.max(id);
                    // Full row for `list` serving (point reads): value,
                    // version, and lease, which the live map does not keep.
                    let row = MockRow {
                        id,
                        modified: created,
                        deleted: deleted == 1,
                        create: as_int(&params[4]).unwrap_or(created),
                        prev: as_int(&params[5]).unwrap_or(0),
                        lease: as_int(&params[6]).unwrap_or(0),
                        version: as_int(&params[7]).unwrap_or(1),
                        value: match params.get(8) {
                            Some(SqlValue::Bytes(b)) => b.clone(),
                            _ => Vec::new(),
                        },
                    };
                    state.rows.insert(name.clone(), row);
                    if deleted == 1 {
                        state.live.remove(&name);
                    } else {
                        state.live.insert(name, (id, Some(created)));
                    }
                } else if sql.starts_with("UPDATE") {
                    let Some(old_id) = as_int(&params[1]) else {
                        return Err(Error::Backend("bad update params".into()));
                    };
                    for (kid, live) in state.live.values_mut() {
                        if *kid == old_id {
                            *live = None;
                        }
                    }
                    for row in state.rows.values_mut() {
                        if row.id == old_id {
                            row.deleted = true;
                        }
                    }
                }
            }
            Ok(())
        }

        async fn query_row(
            &self,
            _unit: Option<UnitToken>,
            sql: &str,
            params: Vec<SqlValue>,
        ) -> Result<Option<Row>> {
            // Lease reads served from the mock map; everything else keeps
            // the old behavior (absent).
            if sql == TestDialect::lease_max_id_sql() {
                let max = self.leases.lock().await.keys().max().copied().unwrap_or(0);
                return Ok(Some(Row {
                    values: vec![SqlValue::Int(max)],
                }));
            }
            if sql == TestDialect::lease_select_sql() {
                let Some(SqlValue::Int(id)) = params.first() else {
                    return Err(Error::Backend("bad lease select params".into()));
                };
                return Ok(self.leases.lock().await.get(id).map(|state| Row {
                    values: vec![
                        SqlValue::Int(state.granted_ttl),
                        SqlValue::Int(state.expires_at_ms as i64),
                        SqlValue::Bytes(encode_lease_keys(&state.keys)),
                    ],
                }));
            }
            Ok(None)
        }

        async fn query_all(
            &self,
            _unit: Option<UnitToken>,
            _sql: &str,
            params: Vec<SqlValue>,
        ) -> Result<Vec<Row>> {
            // Only the commit-state lookup reaches this fake, with the
            // looked-up key names as its binds.
            self.snapshot_queries.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().await;
            let mut rows = vec![Row {
                values: vec![
                    SqlValue::Int(state.rev),
                    SqlValue::Int(state.next_id),
                    SqlValue::Null,
                ],
            }];
            for param in &params {
                let SqlValue::Str(name) = param else {
                    continue;
                };
                if let Some((kid, live)) = state.live.get(name) {
                    rows.push(Row {
                        values: vec![
                            SqlValue::Null,
                            SqlValue::Null,
                            SqlValue::Str(name.clone()),
                            SqlValue::Int(*kid),
                            live.map_or(SqlValue::Null, SqlValue::Int),
                        ],
                    });
                }
            }
            Ok(rows)
        }

        async fn query_batch(
            &self,
            _unit: Option<UnitToken>,
            statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<Vec<Vec<Row>>> {
            // Point `list` reads (default options) are served from the
            // stored rows; everything else keeps the commit-state shape.
            // Exact SQL match: any other option set falls through to the
            // old behavior and fails loudly in row parsing, never silently.
            let (rows_sql, count_sql) =
                TestDialect::live_range_queries(None, &ListOptions::default());
            let point_sql = TestDialect::live_point_sql(false, 0);
            let mut out = Vec::with_capacity(statements.len());
            for (sql, params) in statements {
                if Some(sql.as_str()) == rows_sql.as_deref() {
                    out.push(self.serve_list_rows(&params).await);
                } else if sql == point_sql {
                    // Single-statement point read (default options): header
                    // plus the row in one row, all-NULL row columns when the
                    // key is absent.
                    let rev = self.state.lock().await.rev;
                    let mut values = vec![SqlValue::Int(rev)];
                    match self.serve_list_rows(&params).await.into_iter().next() {
                        Some(row) => values.extend(row.values),
                        None => values.extend((0..9).map(|_| SqlValue::Null)),
                    }
                    out.push(vec![Row { values }]);
                } else if Some(sql.as_str()) == count_sql.as_deref() {
                    let n = self.serve_list_rows(&params).await.len() as i64;
                    out.push(vec![Row {
                        values: vec![SqlValue::Int(n)],
                    }]);
                } else {
                    out.push(self.query_all(None, &sql, params).await?);
                }
            }
            Ok(out)
        }

        async fn begin_unit(&self) -> Result<UnitToken> {
            self.begin_count.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().await.clone();
            *self.snapshot.lock().await = Some(state);
            Ok(UnitToken::mint(1))
        }

        async fn end_unit(&self, _unit: UnitToken, commit: bool) -> Result<()> {
            if commit {
                self.end_commit_count.fetch_add(1, Ordering::SeqCst);
            } else {
                self.end_rollback_count.fetch_add(1, Ordering::SeqCst);
                if let Some(snapshot) = self.snapshot.lock().await.clone() {
                    *self.state.lock().await = snapshot;
                }
            }
            Ok(())
        }
    }

    fn as_int(v: &SqlValue) -> Option<i64> {
        match v {
            SqlValue::Int(i) => Some(*i),
            _ => None,
        }
    }

    fn as_str(v: &SqlValue) -> Option<String> {
        match v {
            SqlValue::Str(s) => Some(s.clone()),
            _ => None,
        }
    }

    fn put_event(key: &str) -> Event {
        let key = Bytes::from(key.to_owned());
        Event {
            revision: 0,
            key: key.clone(),
            deleted: false,
            kv: Some(KeyValue {
                key,
                value: Bytes::from("v"),
                create_revision: 0,
                mod_revision: 0,
                version: 1,
                lease: 0,
            }),
            prev_kv: None,
        }
    }

    /// Enqueue requests directly so they deterministically form one group
    /// with the triggering commit below, whatever the scheduler does.
    async fn enqueue(
        backend: &SqlBackend<GroupingExec, TestDialect>,
        reqs: Vec<(ReadSet, Vec<Event>)>,
    ) -> Vec<oneshot::Receiver<Result<Revision>>> {
        let mut rxs = Vec::new();
        let mut queue = backend.pending.lock().await;
        for (reads, events) in reqs {
            let (tx, rx) = oneshot::channel();
            queue.push_back(PendingCommit {
                reads,
                events,
                respond: tx,
            });
            rxs.push(rx);
        }
        rxs
    }

    /// A drained batch commits in exactly one unit with successive revisions.
    #[tokio::test]
    async fn group_commit_batches_into_one_unit_with_chained_revisions() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        let rxs = enqueue(
            &backend,
            vec![
                (ReadSet::default(), vec![put_event("k1")]),
                (ReadSet::default(), vec![put_event("k2")]),
                (ReadSet::default(), vec![put_event("k3")]),
            ],
        )
        .await;
        let fourth = backend
            .commit(ReadSet::default(), vec![put_event("k4")])
            .await
            .unwrap();
        let mut revs = vec![fourth];
        for rx in rxs {
            revs.push(rx.await.unwrap().unwrap());
        }
        revs.sort_unstable();
        assert_eq!(revs, vec![2, 3, 4, 5]);
        assert_eq!(exec.begin_count.load(Ordering::SeqCst), 1);
        assert_eq!(exec.end_commit_count.load(Ordering::SeqCst), 1);
        assert_eq!(exec.end_rollback_count.load(Ordering::SeqCst), 0);
        // One shared snapshot lookup for the whole group, not one per request.
        assert_eq!(exec.snapshot_queries.load(Ordering::SeqCst), 1);
    }

    /// A conflict skips only its own request; the rest of the group commits.
    #[tokio::test]
    async fn group_commit_isolates_conflicts_per_request() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        backend
            .commit(ReadSet::default(), vec![put_event("ka")])
            .await
            .unwrap();
        assert_eq!(exec.live_rev("ka").await, Some(2));
        let stale = ReadSet {
            points: vec![(Bytes::from("ka"), Some(1))],
            ranges: vec![],
        };
        let rxs = enqueue(
            &backend,
            vec![
                (ReadSet::default(), vec![put_event("kb")]),
                (stale, vec![put_event("kc")]),
            ],
        )
        .await;
        backend
            .commit(ReadSet::default(), vec![put_event("kd")])
            .await
            .unwrap();
        let mut oks = 0;
        let mut conflicts = 0;
        for rx in rxs {
            match rx.await.unwrap() {
                Ok(_) => oks += 1,
                Err(Error::Conflict) => conflicts += 1,
                Err(e) => panic!("unexpected error: {e:?}"),
            }
        }
        assert_eq!(oks, 1);
        assert_eq!(conflicts, 1);
        assert!(exec.live_rev("kb").await.is_some());
        assert!(exec.live_rev("kc").await.is_none());
        assert_eq!(exec.begin_count.load(Ordering::SeqCst), 2);
        assert_eq!(exec.end_commit_count.load(Ordering::SeqCst), 2);
    }

    /// A hard failure rolls the unit back and fails every request in it.
    #[tokio::test]
    async fn group_commit_rolls_back_on_hard_failure() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        exec.fail_batch.store(true, Ordering::SeqCst);
        let rxs = enqueue(
            &backend,
            vec![
                (ReadSet::default(), vec![put_event("kx")]),
                (ReadSet::default(), vec![put_event("ky")]),
            ],
        )
        .await;
        let trigger = backend
            .commit(ReadSet::default(), vec![put_event("kz")])
            .await;
        assert!(trigger.is_err(), "{trigger:?}");
        for rx in rxs {
            assert!(rx.await.unwrap().is_err());
        }
        assert_eq!(exec.end_rollback_count.load(Ordering::SeqCst), 1);
        assert_eq!(exec.end_commit_count.load(Ordering::SeqCst), 0);
        // Nothing staged survived the rollback.
        assert!(exec.live_rev("kx").await.is_none());
        assert!(exec.live_rev("ky").await.is_none());
        assert!(exec.live_rev("kz").await.is_none());
    }

    /// 指摘4: one bad key fails only its own request; the rest of the
    /// group still commits. Old code rejected the whole group, so an
    /// unrelated writer sharing a batch would fail with `InvalidArgument`
    /// because of somebody else's key — this test fails on that code
    /// (every result is `InvalidKey`) and passes on per-request validation.
    #[tokio::test]
    async fn commit_batch_isolates_invalid_keys_per_request() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        let bad_key = Bytes::from(vec![0xff, 0xfe]);
        let bad_long = Bytes::from(vec![b'k'; 631]);
        let results = backend
            .commit_batch(vec![
                (ReadSet::default(), vec![put_event("good1")]),
                // Bad key in a read point (empty write still validates).
                (
                    ReadSet {
                        points: vec![(bad_key.clone(), None)],
                        ranges: vec![],
                    },
                    vec![put_event("good2")],
                ),
                // Bad key in a written event.
                (
                    ReadSet::default(),
                    vec![Event {
                        revision: 0,
                        key: bad_long.clone(),
                        deleted: false,
                        kv: Some(KeyValue {
                            key: bad_long.clone(),
                            value: Bytes::from("v"),
                            create_revision: 0,
                            mod_revision: 0,
                            version: 1,
                            lease: 0,
                        }),
                        prev_kv: None,
                    }],
                ),
            ])
            .await;
        assert_eq!(results.len(), 3);
        assert!(
            results[0].is_ok(),
            "good request must commit: {:?}",
            results[0]
        );
        assert!(
            matches!(results[1], Err(Error::InvalidKey(_))),
            "bad read key fails its own request: {:?}",
            results[1]
        );
        assert!(
            matches!(results[2], Err(Error::InvalidKey(_))),
            "bad event key fails its own request: {:?}",
            results[2]
        );
        // Only the valid request's key landed.
        assert!(exec.live_rev("good1").await.is_some());
        assert!(exec.live_rev("good2").await.is_none());
    }

    /// 指摘5: a backfill failure fails startup loudly instead of starting
    /// with zeroed counters over real data.
    #[tokio::test]
    async fn initialize_fails_loudly_when_backfill_breaks() {
        struct NoBackfill;
        #[async_trait]
        impl SqlExecutor for NoBackfill {
            async fn execute(
                &self,
                _unit: Option<UnitToken>,
                _sql: &str,
                _params: Vec<SqlValue>,
            ) -> Result<u64> {
                Ok(1)
            }
            async fn execute_batch(
                &self,
                _unit: Option<UnitToken>,
                _statements: Vec<(String, Vec<SqlValue>)>,
            ) -> Result<()> {
                Ok(())
            }
            async fn query_row(
                &self,
                _unit: Option<UnitToken>,
                sql: &str,
                _params: Vec<SqlValue>,
            ) -> Result<Option<Row>> {
                if sql.contains("COUNT(*)") {
                    return Err(Error::Backend("backfill boom".into()));
                }
                Ok(Some(Row {
                    values: vec![SqlValue::Int(1)],
                }))
            }
            async fn query_all(
                &self,
                _unit: Option<UnitToken>,
                _sql: &str,
                _params: Vec<SqlValue>,
            ) -> Result<Vec<Row>> {
                Ok(Vec::new())
            }
            async fn query_batch(
                &self,
                _unit: Option<UnitToken>,
                statements: Vec<(String, Vec<SqlValue>)>,
            ) -> Result<Vec<Vec<Row>>> {
                let mut out = Vec::with_capacity(statements.len());
                for _ in statements {
                    out.push(Vec::new());
                }
                Ok(out)
            }
            async fn begin_unit(&self) -> Result<UnitToken> {
                Ok(UnitToken::mint(1))
            }
            async fn end_unit(&self, _unit: UnitToken, _commit: bool) -> Result<()> {
                Ok(())
            }
        }
        let backend = SqlBackend::<NoBackfill, TestDialect>::new(Arc::new(NoBackfill));
        let err = backend.initialize().await.unwrap_err();
        assert!(
            err.to_string().contains("backfill boom"),
            "backfill failure must surface, got: {err:?}"
        );
    }

    /// 指摘5: a rolled-back group leaves the stats counters untouched —
    /// only committed revisions advance them.
    #[tokio::test]
    async fn rolled_back_group_does_not_advance_stats() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        backend
            .commit(ReadSet::default(), vec![put_event("kept")])
            .await
            .unwrap();
        assert_eq!(backend.stats.history.load(Ordering::SeqCst), 1);
        assert_eq!(backend.stats.live.load(Ordering::SeqCst), 1);
        exec.fail_batch.store(true, Ordering::SeqCst);
        let err = backend
            .commit(ReadSet::default(), vec![put_event("lost")])
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Backend(_)),
            "injected batch failure must surface, got: {err:?}"
        );
        assert_eq!(backend.stats.history.load(Ordering::SeqCst), 1);
        assert_eq!(backend.stats.live.load(Ordering::SeqCst), 1);
        assert!(exec.live_rev("lost").await.is_none());
    }

    /// 指摘6: `validate_key` mirrors the commit path (non-UTF-8 and
    /// overlong keys rejected), and `lease_attach` checks before touching
    /// the database, so a bad key can never park in a lease row.
    #[tokio::test]
    async fn sql_backend_rejects_unrepresentable_keys() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        assert!(backend.validate_key(b"registry/pods/default/x").is_ok());
        let err = backend.validate_key(&[0xff, 0xfe]).unwrap_err();
        assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
        let err = backend.validate_key(&vec![b'k'; 631]).unwrap_err();
        assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
        // Attach checks first: no unit opens, no row is written.
        assert_eq!(exec.begin_count.load(Ordering::SeqCst), 0);
        let err = backend.lease_attach(1, vec![0xff, 0xfe]).await.unwrap_err();
        assert!(matches!(err, Error::InvalidKey(_)), "{err:?}");
        assert_eq!(exec.begin_count.load(Ordering::SeqCst), 0);
    }

    /// Contending commits all succeed with distinct revisions, whether they
    /// end up batched or solo.
    #[tokio::test]
    async fn concurrent_commits_all_succeed_with_distinct_revisions() {
        let exec = Arc::new(GroupingExec::new());
        let backend = SqlBackend::<GroupingExec, TestDialect>::new(exec.clone());
        let mut handles = Vec::new();
        for i in 0..16 {
            let backend = backend.clone();
            handles.push(tokio::spawn(async move {
                backend
                    .commit(ReadSet::default(), vec![put_event(&format!("ck{i}"))])
                    .await
                    .unwrap()
            }));
        }
        let mut revs = Vec::new();
        for handle in handles {
            revs.push(handle.await.unwrap());
        }
        revs.sort_unstable();
        revs.dedup();
        assert_eq!(revs.len(), 16);
    }

    /// Fake where a rival commit lands between a history read's bound check
    /// and its body read: the first two-statement batch (old `check_rev`
    /// shape) still reports `cur = 5`, then the rival advances the
    /// database, so a separate body read observes rows at revision 6. A
    /// merged single-batch read observes the post-rival snapshot instead
    /// (header 6, rows 6). Counts `query_batch` calls so the test also
    /// proves the merge (old code issues two, new code one).
    struct RivalAdvanceExec {
        advanced: AtomicBool,
        batches: AtomicUsize,
    }

    impl RivalAdvanceExec {
        fn new() -> Self {
            Self {
                advanced: AtomicBool::new(false),
                batches: AtomicUsize::new(0),
            }
        }

        fn kv_row(rev: Revision) -> Row {
            Row {
                values: vec![
                    SqlValue::Int(1),
                    SqlValue::Str("k".to_string()),
                    SqlValue::Int(rev),
                    SqlValue::Int(0),
                    SqlValue::Int(rev),
                    SqlValue::Int(0),
                    SqlValue::Int(0),
                    SqlValue::Int(1),
                    SqlValue::Bytes(b"v".to_vec()),
                ],
            }
        }
    }

    #[async_trait]
    impl SqlExecutor for RivalAdvanceExec {
        async fn execute(
            &self,
            _unit: Option<UnitToken>,
            _sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<u64> {
            Ok(0)
        }
        async fn execute_batch(
            &self,
            _unit: Option<UnitToken>,
            _statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<()> {
            Ok(())
        }
        async fn query_row(
            &self,
            _unit: Option<UnitToken>,
            _sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<Option<Row>> {
            Ok(None)
        }
        async fn query_all(
            &self,
            _unit: Option<UnitToken>,
            _sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<Vec<Row>> {
            // Separate body read (old code path): the rival already landed.
            Ok(vec![Self::kv_row(6)])
        }
        async fn query_batch(
            &self,
            _unit: Option<UnitToken>,
            statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<Vec<Vec<Row>>> {
            self.batches.fetch_add(1, Ordering::SeqCst);
            if statements.len() == 3 {
                // Merged bounds-plus-rows batch: one snapshot, post-rival.
                self.advanced.store(true, Ordering::SeqCst);
                return Ok(vec![
                    vec![Row {
                        values: vec![SqlValue::Int(6)],
                    }],
                    vec![Row {
                        values: vec![SqlValue::Int(0)],
                    }],
                    vec![Self::kv_row(6)],
                ]);
            }
            // Bounds-only batch (old `check_rev` shape): the first one
            // predates the rival, later ones see it.
            let cur = if self.advanced.swap(true, Ordering::SeqCst) {
                6
            } else {
                5
            };
            Ok(vec![
                vec![Row {
                    values: vec![SqlValue::Int(cur)],
                }],
                vec![Row {
                    values: vec![SqlValue::Int(0)],
                }],
            ])
        }
        async fn begin_unit(&self) -> Result<UnitToken> {
            Ok(UnitToken::mint(1))
        }
        async fn end_unit(&self, _unit: UnitToken, _commit: bool) -> Result<()> {
            Ok(())
        }
    }

    /// 指摘1: bounds and rows must come from one snapshot. A rival commit
    /// between the bound check and the body read must not produce a header
    /// older than a listed row. Old code (bound batch, then separate body
    /// read) returns header 5 with rows at 6 and fails; merged code reads
    /// bounds and rows in one batch and returns a consistent snapshot.
    #[tokio::test]
    async fn history_bounds_and_rows_share_one_snapshot() {
        let exec = Arc::new(RivalAdvanceExec::new());
        let backend = SqlBackend::<RivalAdvanceExec, TestDialect>::new(exec.clone());
        let opts = ListOptions {
            revision: 5,
            ..Default::default()
        };
        let (rev, kvs, count) = backend.list(b"k", None, opts).await.unwrap();
        assert_eq!(
            exec.batches.load(Ordering::SeqCst),
            1,
            "bounds and rows must ride a single batch"
        );
        assert_eq!(rev, 6);
        assert_eq!(count, 1);
        assert_eq!(kvs.len(), 1);
        assert_eq!(kvs[0].mod_revision, 6);
        assert!(
            kvs.iter().all(|kv| kv.mod_revision <= rev),
            "no listed row may be newer than the header"
        );
    }

    /// 指摘1 (store side): latest header/rows/count ride one `query_batch`,
    /// which the executor serves from a single snapshot. A split into
    /// separate round trips could straddle a rival commit. Point reads go
    /// further and ride a single statement inside that one call.
    #[tokio::test]
    async fn latest_batches_header_rows_count_in_one_call() {
        struct CountingExec {
            batches: AtomicUsize,
            alls: AtomicUsize,
        }
        #[async_trait]
        impl SqlExecutor for CountingExec {
            async fn execute(
                &self,
                _unit: Option<UnitToken>,
                _sql: &str,
                _params: Vec<SqlValue>,
            ) -> Result<u64> {
                Ok(0)
            }
            async fn execute_batch(
                &self,
                _unit: Option<UnitToken>,
                _statements: Vec<(String, Vec<SqlValue>)>,
            ) -> Result<()> {
                Ok(())
            }
            async fn query_row(
                &self,
                _unit: Option<UnitToken>,
                _sql: &str,
                _params: Vec<SqlValue>,
            ) -> Result<Option<Row>> {
                Ok(None)
            }
            async fn query_all(
                &self,
                _unit: Option<UnitToken>,
                _sql: &str,
                _params: Vec<SqlValue>,
            ) -> Result<Vec<Row>> {
                self.alls.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            }
            async fn query_batch(
                &self,
                _unit: Option<UnitToken>,
                statements: Vec<(String, Vec<SqlValue>)>,
            ) -> Result<Vec<Vec<Row>>> {
                self.batches.fetch_add(1, Ordering::SeqCst);
                if statements.len() == 1 {
                    // Single-statement point read: header plus the row in
                    // one row.
                    return Ok(vec![vec![Row {
                        values: vec![
                            SqlValue::Int(1),
                            SqlValue::Int(1),
                            SqlValue::Str("k".to_string()),
                            SqlValue::Int(1),
                            SqlValue::Int(0),
                            SqlValue::Int(1),
                            SqlValue::Int(0),
                            SqlValue::Int(0),
                            SqlValue::Int(1),
                            SqlValue::Bytes(b"v".to_vec()),
                        ],
                    }]]);
                }
                // current_revision + rows (+ count when needed).
                assert!(
                    (2..=3).contains(&statements.len()),
                    "unexpected batch size {}",
                    statements.len()
                );
                Ok(statements
                    .iter()
                    .enumerate()
                    .map(|(i, _)| {
                        if i == 0 || (statements.len() == 3 && i == 2) {
                            vec![Row {
                                values: vec![SqlValue::Int(1)],
                            }]
                        } else {
                            vec![Row {
                                values: vec![
                                    SqlValue::Int(1),
                                    SqlValue::Str("k".to_string()),
                                    SqlValue::Int(1),
                                    SqlValue::Int(0),
                                    SqlValue::Int(1),
                                    SqlValue::Int(0),
                                    SqlValue::Int(0),
                                    SqlValue::Int(1),
                                    SqlValue::Bytes(b"v".to_vec()),
                                ],
                            }]
                        }
                    })
                    .collect())
            }
            async fn begin_unit(&self) -> Result<UnitToken> {
                Ok(UnitToken::mint(1))
            }
            async fn end_unit(&self, _unit: UnitToken, _commit: bool) -> Result<()> {
                Ok(())
            }
        }
        let exec = Arc::new(CountingExec {
            batches: AtomicUsize::new(0),
            alls: AtomicUsize::new(0),
        });
        let backend = SqlBackend::<CountingExec, TestDialect>::new(exec.clone());
        let _ = backend
            .list(b"k", None, ListOptions::default())
            .await
            .unwrap();
        assert_eq!(exec.batches.load(Ordering::SeqCst), 1);
        assert_eq!(exec.alls.load(Ordering::SeqCst), 0);
    }

    /// Barrier-instrumented executor: real in-memory state for both reads
    /// and writes, with a gate that suspends a read batch between
    /// statement 0 and statement 1. Lets a test park a concurrent commit
    /// in the worst possible slot deterministically: the commit goes
    /// through the real `Backend::commit` (so it respects the store's
    /// exclusion), while the gate only controls timing.
    /// One stored row version: (id, value, created_rev, create_rev, version).
    type VersionedRow = (i64, Bytes, Revision, Revision, i64);

    #[derive(Clone)]
    struct BarrierDb {
        rev: Revision,
        next_id: i64,
        live: BTreeMap<String, VersionedRow>,
        /// Full per-key history for history-shaped reads.
        hist: BTreeMap<String, Vec<VersionedRow>>,
        compacted: Revision,
    }

    struct BarrierExec {
        state: Mutex<BarrierDb>,
        entered: tokio::sync::mpsc::UnboundedSender<()>,
        proceed: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        /// Counts batches: only the first one ever waits on the gate, so
        /// a second concurrent read cannot steal the one-shot.
        batches: AtomicUsize,
    }

    impl BarrierExec {
        fn new(
            entered: tokio::sync::mpsc::UnboundedSender<()>,
            proceed: tokio::sync::oneshot::Receiver<()>,
        ) -> Self {
            Self {
                state: Mutex::new(BarrierDb {
                    rev: 1,
                    next_id: 0,
                    live: BTreeMap::new(),
                    hist: BTreeMap::new(),
                    compacted: 0,
                }),
                entered,
                proceed: Mutex::new(Some(proceed)),
                batches: AtomicUsize::new(0),
            }
        }

        /// Direct state mutation bypassing `Backend::commit` and the write
        /// exclusion: models a separate node's commit landing mid-batch on
        /// a shared database.
        async fn rival_commit(&self, name: &str) -> Revision {
            let mut state = self.state.lock().await;
            state.rev += 1;
            state.next_id += 1;
            let (rev, id) = (state.rev, state.next_id);
            state
                .live
                .insert(name.to_string(), (id, Bytes::from("w"), rev, rev, 1));
            rev
        }

        /// Rival compaction landing mid-batch: advances the watermark and
        /// drops superseded history exactly like `compact_delete_sql`
        /// (rows below `wm` except the newest at or below `wm` per key).
        async fn rival_compact(&self, wm: Revision) {
            let mut state = self.state.lock().await;
            state.compacted = wm;
            for versions in state.hist.values_mut() {
                let keep = versions
                    .iter()
                    .filter(|(_, _, created, _, _)| *created <= wm)
                    .map(|(id, _, _, _, _)| *id)
                    .max();
                versions.retain(|(id, _, created, _, _)| *created >= wm || Some(*id) == keep);
            }
        }

        /// History-shaped rows from a state: newest version at or below
        /// `rev` per key, in name order (what `snapshot_sql` returns).
        fn history_rows(hist: &BTreeMap<String, Vec<VersionedRow>>, rev: Revision) -> Vec<Row> {
            let mut names: Vec<&String> = hist.keys().collect();
            names.sort();
            let mut out = Vec::new();
            for name in names {
                if let Some((id, value, created, create_rev, version)) = hist[name]
                    .iter()
                    .filter(|(_, _, created, _, _)| *created <= rev)
                    .max_by_key(|(id, _, _, _, _)| *id)
                {
                    out.push(Self::kv_row(
                        *id,
                        name,
                        value,
                        *created,
                        *create_rev,
                        *version,
                    ));
                }
            }
            out
        }

        fn kv_row(
            id: i64,
            name: &str,
            value: &Bytes,
            mod_rev: Revision,
            create_rev: Revision,
            version: i64,
        ) -> Row {
            Row {
                values: vec![
                    SqlValue::Int(id),
                    SqlValue::Str(name.to_string()),
                    SqlValue::Int(mod_rev),
                    SqlValue::Int(0),
                    SqlValue::Int(create_rev),
                    SqlValue::Int(0),
                    SqlValue::Int(0),
                    SqlValue::Int(version),
                    SqlValue::Bytes(value.to_vec()),
                ],
            }
        }
    }

    #[async_trait]
    impl SqlExecutor for BarrierExec {
        async fn execute(
            &self,
            _unit: Option<UnitToken>,
            _sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<u64> {
            Ok(1)
        }
        async fn execute_batch(
            &self,
            _unit: Option<UnitToken>,
            statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<()> {
            let mut state = self.state.lock().await;
            for (sql, params) in &statements {
                if sql.starts_with("INSERT") {
                    let (Some(id), Some(name), Some(created), Some(deleted)) = (
                        as_int(&params[0]),
                        as_str(&params[1]),
                        as_int(&params[2]),
                        as_int(&params[3]),
                    ) else {
                        return Err(Error::Backend("bad insert params".into()));
                    };
                    state.rev = state.rev.max(created);
                    state.next_id = state.next_id.max(id);
                    let version = as_int(&params[7]).unwrap_or(1);
                    let value = match &params[8] {
                        SqlValue::Bytes(b) => Bytes::copy_from_slice(b),
                        _ => Bytes::new(),
                    };
                    let create_rev = as_int(&params[4]).unwrap_or(created);
                    if deleted == 1 {
                        state.live.remove(&name);
                    } else {
                        state.live.insert(
                            name.clone(),
                            (id, value.clone(), created, create_rev, version),
                        );
                    }
                    state
                        .hist
                        .entry(name)
                        .or_default()
                        .push((id, value, created, create_rev, version));
                } else if sql.starts_with("UPDATE") {
                    let Some(old_id) = as_int(&params[1]) else {
                        return Err(Error::Backend("bad update params".into()));
                    };
                    state.live.retain(|_, (kid, _, _, _, _)| *kid != old_id);
                }
            }
            Ok(())
        }
        async fn query_row(
            &self,
            _unit: Option<UnitToken>,
            sql: &str,
            _params: Vec<SqlValue>,
        ) -> Result<Option<Row>> {
            // Watermarks and the commit-state probe; anything else is absent.
            let state = self.state.lock().await;
            if sql.contains("rine_meta") {
                return Ok(Some(Row {
                    values: vec![SqlValue::Int(0)],
                }));
            }
            Ok(Some(Row {
                values: vec![SqlValue::Int(state.rev)],
            }))
        }
        async fn query_all(
            &self,
            _unit: Option<UnitToken>,
            sql: &str,
            params: Vec<SqlValue>,
        ) -> Result<Vec<Row>> {
            let state = self.state.lock().await;
            // History-shaped read (old separate-body path): newest row at
            // or below the requested revision (last bind) per key.
            if sql.contains("snapshot_rank") {
                let rev = params.last().and_then(as_int).unwrap_or(0);
                return Ok(Self::history_rows(&state.hist, rev));
            }
            // Only the commit-state lookup reaches this fake otherwise.
            let mut rows = vec![Row {
                values: vec![
                    SqlValue::Int(state.rev),
                    SqlValue::Int(state.next_id),
                    SqlValue::Null,
                ],
            }];
            for param in &params {
                let SqlValue::Str(name) = param else {
                    continue;
                };
                // Same shape GroupingExec uses: (Null, Null, name, id,
                // live); version comes from prev_kv.
                if let Some((kid, _value, live_rev, _create_rev, _version)) = state.live.get(name) {
                    rows.push(Row {
                        values: vec![
                            SqlValue::Null,
                            SqlValue::Null,
                            SqlValue::Str(name.clone()),
                            SqlValue::Int(*kid),
                            SqlValue::Int(*live_rev),
                        ],
                    });
                }
            }
            Ok(rows)
        }
        async fn query_batch(
            &self,
            _unit: Option<UnitToken>,
            statements: Vec<(String, Vec<SqlValue>)>,
        ) -> Result<Vec<Vec<Row>>> {
            // Pin the whole batch to the state at batch start: the executor
            // contract (one snapshot per batch). A rival commit landing
            // mid-batch mutates the live state, never this clone.
            // Only the first batch waits on the gate (driven by `entered`);
            // later batches pass through, so concurrent reads never steal
            // the one-shot.
            let gate = self.batches.fetch_add(1, Ordering::SeqCst) == 0;
            let snap = self.state.lock().await.clone();
            let mut out = Vec::with_capacity(statements.len());
            for (i, (sql, _params)) in statements.iter().enumerate() {
                if i == 1 && gate {
                    // Suspend the batch with the snapshot pinned (first
                    // statement read, body not yet): the test parks a rival
                    // commit or compaction exactly here.
                    let _ = self.entered.send(());
                    if let Some(rx) = self.proceed.lock().await.take() {
                        let _ = rx.await;
                    }
                }
                if sql.contains("snapshot_rank") {
                    let rev = _params.last().and_then(as_int).unwrap_or(0);
                    out.push(Self::history_rows(&snap.hist, rev));
                    continue;
                }
                if sql.contains("rine_meta") {
                    out.push(vec![Row {
                        values: vec![SqlValue::Int(snap.compacted)],
                    }]);
                    continue;
                }
                if i == 0 {
                    out.push(vec![Row {
                        values: vec![SqlValue::Int(snap.rev)],
                    }]);
                    continue;
                }
                if i == 1 {
                    out.push(
                        snap.live
                            .iter()
                            .map(|(name, (id, value, mod_rev, create_rev, version))| {
                                Self::kv_row(*id, name, value, *mod_rev, *create_rev, *version)
                            })
                            .collect(),
                    );
                } else {
                    out.push(vec![Row {
                        values: vec![SqlValue::Int(snap.live.len() as i64)],
                    }]);
                }
            }
            Ok(out)
        }
        async fn begin_unit(&self) -> Result<UnitToken> {
            Ok(UnitToken::mint(1))
        }
        async fn end_unit(&self, _unit: UnitToken, _commit: bool) -> Result<()> {
            Ok(())
        }
    }

    /// 指摘1: a rival commit (separate node, bypassing the process write
    /// exclusion) landing mid-batch cannot skew a latest read: header,
    /// rows, and count all come from the batch-start snapshot. The gate
    /// (not timing) decides the interleave, so this is deterministic.
    #[tokio::test]
    async fn latest_read_sees_one_snapshot_despite_rival_commit() {
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel();
        let exec = Arc::new(BarrierExec::new(entered_tx, proceed_rx));
        let backend = SqlBackend::<BarrierExec, TestDialect>::new(exec.clone());
        let seed = Bytes::from("p/a");
        backend
            .commit(
                ReadSet {
                    points: vec![(seed.clone(), None)],
                    ranges: vec![],
                },
                vec![put_event("p/a")],
            )
            .await
            .unwrap();

        let reader = tokio::spawn({
            let backend = backend.clone();
            async move { backend.list(b"p", Some(&[0]), ListOptions::default()).await }
        });
        entered_rx
            .recv()
            .await
            .expect("batch suspended after stmt 0");
        // Separate node's commit, bypassing `Backend::commit` and the
        // write exclusion exactly like a cross-node writer would.
        let rival_rev = exec.rival_commit("p/b").await;
        proceed_tx.send(()).unwrap();
        let (header, kvs, count) = reader.await.unwrap().unwrap();
        assert_eq!(header, 2, "the read observes the pre-rival snapshot");
        assert_eq!(rival_rev, 3);
        assert_eq!(exec.state.lock().await.rev, 3);
        assert!(
            kvs.iter().all(|kv| kv.mod_revision <= header),
            "no listed row may be newer than the header"
        );
        assert_eq!(count as usize, kvs.len());
    }

    /// 指摘2: a compaction (watermark advance plus deletes) landing between
    /// a history read's bound check and its body must not strand the body:
    /// bounds and rows come from one snapshot, so the read sees the complete
    /// pre-compact state. Old code (bound batch, then a separate body read
    /// observing the post-compact database) silently drops the requested
    /// row and fails the completeness assertion below.
    #[tokio::test]
    async fn history_read_survives_mid_batch_compaction() {
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel();
        let exec = Arc::new(BarrierExec::new(entered_tx, proceed_rx));
        let backend = SqlBackend::<BarrierExec, TestDialect>::new(exec.clone());
        // One key, two revisions: compacting at 3 keeps rev 3 and drops
        // rev 2, which is exactly what a revision-2 read must still see.
        for _ in 0..2 {
            backend
                .commit(ReadSet::default(), vec![put_event("p/a")])
                .await
                .unwrap();
        }
        let reader = tokio::spawn({
            let backend = backend.clone();
            async move {
                backend
                    .list(
                        b"p",
                        Some(&[0]),
                        ListOptions {
                            revision: 2,
                            ..Default::default()
                        },
                    )
                    .await
            }
        });
        entered_rx
            .recv()
            .await
            .expect("batch suspended before the body");
        exec.rival_compact(3).await;
        proceed_tx.send(()).unwrap();
        let (header, kvs, count) = reader.await.unwrap().unwrap();
        assert_eq!(header, 3);
        assert_eq!(count, 1, "the pre-compact row must not go missing");
        assert_eq!(kvs.len(), 1);
        assert_eq!(kvs[0].mod_revision, 2);
    }

    /// 指摘1: reads never serialize behind writes (or each other). A commit
    /// issued while a read batch is suspended completes without waiting for
    /// the read; a second read issued in the meantime completes too. With
    /// the old read-side write exclusion, the writer would block until the
    /// gate opens, so the timeout below fails the test deterministically
    /// (the timeout only ever fires on a regression).
    #[tokio::test]
    async fn reads_do_not_serialize_behind_writes() {
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel();
        let exec = Arc::new(BarrierExec::new(entered_tx, proceed_rx));
        let backend = SqlBackend::<BarrierExec, TestDialect>::new(exec.clone());
        let seed = Bytes::from("p/a");
        backend
            .commit(
                ReadSet {
                    points: vec![(seed.clone(), None)],
                    ranges: vec![],
                },
                vec![put_event("p/a")],
            )
            .await
            .unwrap();

        let reader = tokio::spawn({
            let backend = backend.clone();
            async move { backend.list(b"p", Some(&[0]), ListOptions::default()).await }
        });
        entered_rx
            .recv()
            .await
            .expect("batch suspended after stmt 0");
        // A same-process commit and a second read both finish while the
        // first read is still suspended: nothing serializes on reads.
        let writer = tokio::spawn({
            let backend = backend.clone();
            async move {
                let key = Bytes::from("p/b");
                backend
                    .commit(
                        ReadSet {
                            points: vec![(key.clone(), None)],
                            ranges: vec![],
                        },
                        vec![put_event("p/b")],
                    )
                    .await
            }
        });
        let reader2 = tokio::spawn({
            let backend = backend.clone();
            async move { backend.list(b"p", Some(&[0]), ListOptions::default()).await }
        });
        tokio::time::timeout(Duration::from_secs(10), writer)
            .await
            .expect("commit must not wait for the suspended read")
            .unwrap()
            .unwrap();
        let (header2, _, _) = tokio::time::timeout(Duration::from_secs(10), reader2)
            .await
            .expect("concurrent reads must not serialize")
            .unwrap()
            .unwrap();
        assert!(header2 >= 2);
        proceed_tx.send(()).unwrap();
        let (header, kvs, count) = reader.await.unwrap().unwrap();
        assert!(kvs.iter().all(|kv| kv.mod_revision <= header));
        assert_eq!(count as usize, kvs.len());
    }
}
