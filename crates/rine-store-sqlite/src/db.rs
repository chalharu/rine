//! Live [`SqlExecutor`] over rusqlite.
//!
//! The driver API is blocking, so every call runs on Tokio's blocking pool
//! via `spawn_blocking`. The connection is acquired asynchronously so queued
//! requests don't occupy blocking threads waiting for it.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use rine_etcd::{
    backend::{BackendFactory, Event, KeyValue, Revision},
    error::{Error, Result},
};
use rine_store_executor::{Dialect as _, PutOneIntent, PutOneOutcome, Row, SqlExecutor, SqlValue};
use rusqlite::{OptionalExtension as _, ToSql, types::ToSqlOutput};
use tokio::sync::Mutex;

use super::dialect::SqliteDialect;

/// Live SQLite connection. `Clone` shares the same underlying connection.
#[derive(Clone)]
pub struct SqliteDb {
    conn: Arc<Mutex<rusqlite::Connection>>,
    /// Serializes transaction scopes on the shared connection: an open
    /// unit and an implicit per-batch transaction must never overlap, or
    /// the second BEGIN fails with "cannot start a transaction within a
    /// transaction". Held across `begin_unit`..`end_unit` (via `unit_guard`)
    /// and across each implicit-transaction batch. Statement-level ops are
    /// already exclusive through `conn`; only scopes need this.
    tx: Arc<tokio::sync::Mutex<()>>,
    /// The open unit's hold on `tx` (`begin_unit` sets it, `end_unit`
    /// releases it). Separate calls, so the guard lives here instead of
    /// on the stack.
    unit_guard: Arc<std::sync::Mutex<Option<tokio::sync::OwnedMutexGuard<()>>>>,
}

impl std::fmt::Debug for SqliteDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteDb")
            .field("in_unit", &self.unit_guard.lock().unwrap().is_some())
            .finish_non_exhaustive()
    }
}

impl SqliteDb {
    fn new(conn: rusqlite::Connection) -> Self {
        Self {
            conn: Arc::new(Mutex::new(conn)),
            tx: Arc::new(tokio::sync::Mutex::new(())),
            unit_guard: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    /// Open (or create) a SQLite database file.
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        // A failover peer may be creating or converting the same file right
        // now — notably the WAL switch, which needs EXCLUSIVE and does not
        // reliably honor the busy timeout. Retry transient locks (10s); a
        // rival startup finishes in milliseconds, so anything else failing
        // here is real and fails fast.
        let mut waits = 0;
        loop {
            let conn = rusqlite::Connection::open(&path)?;
            match Self::tune(&conn) {
                Ok(()) => return Ok(Self::new(conn)),
                Err(e)
                    if matches!(
                        e.sqlite_error_code(),
                        Some(
                            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                        )
                    ) && waits < 100 =>
                {
                    waits += 1;
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Open a private in-memory database (tests).
    pub fn open_in_memory() -> rusqlite::Result<Self> {
        let conn = rusqlite::Connection::open_in_memory()?;
        Self::tune(&conn)?;
        Ok(Self::new(conn))
    }

    /// WAL for multi-process visibility, `FULL` sync per commit, and a busy
    /// timeout so a commit unit waits for a rival writer instead of failing.
    fn tune(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
        // First: a failover peer or rolling restart may be opening the same
        // file right now, and every statement below (including the WAL
        // switch itself, which needs EXCLUSIVE) can block on its locks.
        conn.busy_timeout(Duration::from_secs(30))?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        // Use a single WAL sync per commit without sacrificing crash durability.
        let journal: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
        if journal != "wal" && journal != "memory" {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                Some(format!("failed to enable WAL: journal_mode is {journal}")),
            ));
        }
        Ok(())
    }

    async fn run_blocking<T, F>(&self, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&rusqlite::Connection) -> Result<T, rusqlite::Error> + Send + 'static,
    {
        let guard = self.conn.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || op(&guard).map_err(cvt_error))
            .await
            .map_err(|e| Error::Backend(e.into()))?
    }

    /// Run [`commit_one`] for a single put or tombstone event. Reads the
    /// event's staged fields (value, create revision, lease, version) and
    /// its fetched predecessor; validation under the unit's write lock
    /// decides between the new revision and [`Error::Conflict`].
    /// Returns `None` without touching the database when a commit unit is
    /// already open: the group path stages there instead.
    async fn fast_commit_one(&self, event: &Event) -> Result<Option<Revision>> {
        if self.unit_guard.lock().unwrap().is_some() {
            return Ok(None);
        }
        let commit = match &event.kv {
            Some(kv) => SingleCommit {
                key: String::from_utf8_lossy(&event.key).into_owned(),
                value: Some(kv.value.to_vec()),
                deleted: event.deleted,
                expected: event.prev_kv.as_ref().map(|kv| kv.mod_revision),
                create: (kv.create_revision != event.revision).then_some(kv.create_revision),
                lease: kv.lease,
                version: kv.version,
            },
            None => SingleCommit {
                key: String::from_utf8_lossy(&event.key).into_owned(),
                value: None,
                deleted: event.deleted,
                expected: event.prev_kv.as_ref().map(|kv| kv.mod_revision),
                create: Some(0),
                lease: 0,
                version: 0,
            },
        };
        // Claim the scope first, like the implicit-batch path: a rival unit
        // cannot open between our check above and the unit's BEGIN.
        let _scope = self.tx.clone().lock_owned().await;
        let guard = self.conn.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || commit_one(&guard, &commit).map(Some))
            .await
            .map_err(|e| Error::Backend(e.into()))?
    }
}

/// Classify driver errors at the boundary, where the typed `rusqlite::Error`
/// is still in scope. Generic code above this layer matches the typed
/// [`Error`] variants and never parses messages:
/// - `ConstraintViolation`: another writer committed first → [`Error::Conflict`].
/// - `DatabaseBusy`/`DatabaseLocked`: transient lock conflict.
/// - Missing table / already-exists have no distinct SQLite codes, so the
///   message is inspected here (once, at the boundary) and exposed upwards
///   only as [`Error::TableMissing`] / [`Error::AlreadyExists`].
fn cvt_error(e: rusqlite::Error) -> Error {
    match e.sqlite_error_code() {
        Some(rusqlite::ErrorCode::ConstraintViolation) => return Error::Conflict,
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            return Error::LockContention(e.to_string());
        }
        _ => {}
    }
    let msg = e.to_string();
    if msg.contains("no such table") {
        return Error::TableMissing(msg);
    }
    if msg.contains("already exists") {
        return Error::AlreadyExists(msg);
    }
    // Unknown errors keep the original value verbatim: no re-stringify.
    Error::Backend(e.into())
}

struct Bind<'a>(&'a SqlValue);

impl ToSql for Bind<'_> {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        match self.0 {
            SqlValue::Int(v) => v.to_sql(),
            SqlValue::Str(v) => v.to_sql(),
            SqlValue::Bytes(v) => v.to_sql(),
            SqlValue::Null => Ok(ToSqlOutput::Borrowed(rusqlite::types::ValueRef::Null)),
        }
    }
}

fn apply_batch(
    conn: &rusqlite::Connection,
    statements: Vec<(String, Vec<SqlValue>)>,
) -> rusqlite::Result<()> {
    for (sql, rows) in group_by_sql(statements) {
        if is_rine_insert(&sql) && rows.len() > 1 {
            for chunk in rows.chunks(MAX_ROWS_PER_MULTIVALUE_INSERT) {
                execute_insert_chunk(conn, &sql, chunk)?;
            }
        } else {
            let mut stmt = conn.prepare_cached(&sql)?;
            for params in &rows {
                stmt.execute(rusqlite::params_from_iter(params.iter().map(Bind)))?;
            }
        }
    }
    Ok(())
}

/// Max rows per multi-value INSERT. The event INSERT carries 9 binds per row,
/// so 100 rows stay under even the legacy 999-variable limit (and far under
/// the modern 32766 default).
const MAX_ROWS_PER_MULTIVALUE_INSERT: usize = 100;

/// Group statements by SQL text, preserving first-appearance order, so each
/// distinct statement prepares once. Mirrors the Oracle executor: the
/// mark-deleted UPDATE only stamps the predecessor id and the INSERT carries
/// its own predecessor link, so regrouping within one transaction is
/// equivalent to the original interleaving.
fn group_by_sql(statements: Vec<(String, Vec<SqlValue>)>) -> Vec<(String, Vec<Vec<SqlValue>>)> {
    let mut groups: Vec<(String, Vec<Vec<SqlValue>>)> = Vec::new();
    for (sql, params) in statements {
        match groups.iter_mut().find(|(s, _)| *s == sql) {
            Some((_, rows)) => rows.push(params),
            None => groups.push((sql, vec![params])),
        }
    }
    groups
}

/// True for `INSERT INTO rine (...) VALUES ...`: the only batched shape worth
/// merging. Per-row UPDATEs carry distinct values, and DDL never batches.
fn is_rine_insert(sql: &str) -> bool {
    sql.trim_start()
        .to_ascii_uppercase()
        .starts_with("INSERT INTO RINE (")
}

/// Run one INSERT chunk as a single multi-value statement
/// (`... VALUES (...),(...),...`). Falls back to one execute per row when the
/// SQL shape is unexpected, so an unforeseen dialect change degrades to the
/// old path instead of failing.
fn execute_insert_chunk(
    conn: &rusqlite::Connection,
    sql: &str,
    chunk: &[Vec<SqlValue>],
) -> rusqlite::Result<()> {
    if let Some(merged) = multivalue_sql(sql, chunk) {
        conn.prepare_cached(&merged)?
            .execute(rusqlite::params_from_iter(
                chunk.iter().flat_map(|row| row.iter()).map(Bind),
            ))?;
        return Ok(());
    }
    let mut stmt = conn.prepare_cached(sql)?;
    for params in chunk {
        stmt.execute(rusqlite::params_from_iter(params.iter().map(Bind)))?;
    }
    Ok(())
}

/// Build `INSERT ... VALUES (...),(...),...` for `chunk` by repeating the
/// statement's single values group. Returns `None` unless every row carries
/// exactly the group's placeholder count.
fn multivalue_sql(sql: &str, chunk: &[Vec<SqlValue>]) -> Option<String> {
    if chunk.is_empty() {
        return None;
    }
    let at = sql.rfind("VALUES")?;
    let group = sql[at + "VALUES".len()..].trim();
    if !group.starts_with('(') || !group.ends_with(')') {
        return None;
    }
    let want = group.bytes().filter(|b| *b == b'?').count();
    if want == 0 || chunk.iter().any(|row| row.len() != want) {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + group.len() * chunk.len());
    out.push_str(&sql[..at + "VALUES".len()]);
    out.push(' ');
    for (i, _) in chunk.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(group);
    }
    Some(out)
}

fn query(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[SqlValue],
) -> rusqlite::Result<Vec<Row>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let ncols = stmt.column_count();
    let rows = stmt.query_map(rusqlite::params_from_iter(params.iter().map(Bind)), |row| {
        read_row(row, ncols)
    })?;
    rows.collect()
}

fn read_row(row: &rusqlite::Row, ncols: usize) -> Result<Row, rusqlite::Error> {
    let mut values = Vec::with_capacity(ncols);
    for i in 0..ncols {
        values.push(read_col(row, i)?);
    }
    Ok(Row { values })
}

fn read_col(row: &rusqlite::Row, idx: usize) -> Result<SqlValue, rusqlite::Error> {
    match row.get_ref(idx)? {
        rusqlite::types::ValueRef::Null => Ok(SqlValue::Null),
        rusqlite::types::ValueRef::Integer(i) => Ok(SqlValue::Int(i)),
        rusqlite::types::ValueRef::Real(f) => Err(rusqlite::Error::FromSqlConversionFailure(
            idx,
            rusqlite::types::Type::Real,
            format!("unexpected REAL value {f}").into(),
        )),
        rusqlite::types::ValueRef::Text(t) => {
            Ok(SqlValue::Str(String::from_utf8_lossy(t).into_owned()))
        }
        rusqlite::types::ValueRef::Blob(b) => Ok(SqlValue::Bytes(b.to_vec())),
    }
}

/// One solo-commit event staged for [`commit_one`]: the key, the tombstone
/// flag (deletes carry no value and zeroed bookkeeping), the fetched
/// predecessor revision to validate, and the staged row fields.
struct SingleCommit {
    key: String,
    value: Option<Vec<u8>>,
    deleted: bool,
    expected: Option<i64>,
    create: Option<i64>,
    lease: i64,
    version: i64,
}

/// Full predecessor row: physical id, live created revision (`None` for
/// tombstones), create revision, lease, version, and value (`None` for
/// tombstones).
type FullPrev = (i64, Option<i64>, i64, i64, i64, Option<Vec<u8>>);

/// Single-event commit unit for the solo fast paths: head plus predecessor
/// lookup, expected-revision validation, predecessor link stamp, and the
/// event row — all in one `BEGIN IMMEDIATE` unit (one fsync) instead of the
/// snapshot lookup plus batched write the guarded path needs.
///
/// Validation mirrors the Oracle `COMMIT_PUT` fast path: a predecessor that
/// moved since the caller fetched it is a [`Error::Conflict`], exactly like
/// the guarded path's unique-index backstop. Tombstones (deletes) carry no
/// value and zeroed revision bookkeeping, like `stage_events`.
fn commit_one(conn: &rusqlite::Connection, commit: &SingleCommit) -> Result<Revision> {
    conn.execute_batch("BEGIN IMMEDIATE").map_err(cvt_error)?;
    let r = (|| {
        let (head_rev, head_id): (Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT created, id FROM rine ORDER BY id DESC LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(cvt_error)?
            .unwrap_or((None, None));
        let prev: Option<(i64, Option<i64>)> = conn
            .query_row(
                "SELECT id, CASE WHEN deleted = 0 THEN created END \
                 FROM rine WHERE name = ? ORDER BY id DESC LIMIT 1",
                [&commit.key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(cvt_error)?;
        let live = prev.and_then(|(_, live)| live);
        if live != commit.expected {
            return Err(Error::Conflict);
        }
        let fresh = head_rev.unwrap_or(1).max(1) + 1;
        let new_id = head_id.unwrap_or(1).max(1) + 1;
        let previous = prev.map_or(0, |(id, _)| id);
        if prev.is_some() {
            conn.execute(SqliteDialect::set_deleted_by_id_sql(), (new_id, previous))
                .map_err(cvt_error)?;
        }
        conn.execute(
            SqliteDialect::insert_event_sql().as_str(),
            rusqlite::params![
                new_id,
                commit.key,
                fresh,
                i64::from(commit.deleted),
                commit.create.unwrap_or(fresh),
                previous,
                commit.lease,
                commit.version,
                commit.value.as_deref(),
            ],
        )
        .map_err(cvt_error)?;
        Ok(fresh)
    })();
    match r {
        Ok(fresh) => {
            conn.execute_batch("COMMIT").map_err(cvt_error)?;
            Ok(fresh)
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Read one lease row for in-unit attach/detach. `None` for unknown leases.
fn lease_row_blocking(
    conn: &rusqlite::Connection,
    id: i64,
) -> Result<Option<(i64, i64, Vec<u8>)>, rusqlite::Error> {
    conn.query_row(SqliteDialect::lease_select_sql().as_str(), [id], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    })
    .optional()
}

/// Unconditional single-key write in one `BEGIN IMMEDIATE` unit: full
/// predecessor read, ignore-flag resolution, lease existence check, link
/// stamp, and the event row. Counterpart to [`Backend::put_one`]: one
/// blocking call, one fsync — the fetch-then-commit round trips of the
/// guarded path folded together. Lease attach/detach rides separate units
/// in the caller, exactly like the guarded path.
///
/// A missing key on delete is a no-op reporting the current revision (no
/// tombstone, like the KV layer's empty delete batch). Unconditional writes
/// link onto the latest state under the unit's lock and never conflict.
fn put_one_blocking(conn: &rusqlite::Connection, req: &PutOneIntent) -> Result<PutOneOutcome> {
    conn.execute_batch("BEGIN IMMEDIATE").map_err(cvt_error)?;
    let r = (|| {
        let (head_rev, head_id): (Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT created, id FROM rine ORDER BY id DESC LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(cvt_error)?
            .unwrap_or((None, None));
        let key = String::from_utf8_lossy(&req.key).into_owned();
        let prev: Option<FullPrev> = conn
            .query_row(
                "SELECT id, CASE WHEN deleted = 0 THEN created END, create_revision, \
                 lease, version, value FROM rine WHERE name = ? ORDER BY id DESC LIMIT 1",
                [&key],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(cvt_error)?;
        let live = prev.as_ref().filter(|(_, live, ..)| live.is_some());
        if req.deleted {
            return delete_one_blocking(conn, &key, head_rev, head_id, &prev, live, req);
        }
        let (value, lease) = match (req.ignore_value, req.ignore_lease) {
            (false, false) => (
                req.value.clone().map(|v| v.to_vec()).unwrap_or_default(),
                req.lease,
            ),
            _ => {
                let Some((_, _, _, prev_lease, _, prev_value)) = live else {
                    return Err(Error::InvalidArgument(
                        "etcdserver: ignore_value/ignore_lease on missing key".into(),
                    ));
                };
                (
                    if req.ignore_value {
                        prev_value.clone().unwrap_or_default()
                    } else {
                        req.value.clone().map(|v| v.to_vec()).unwrap_or_default()
                    },
                    if req.ignore_lease {
                        *prev_lease
                    } else {
                        req.lease
                    },
                )
            }
        };
        // Lease attach/detach rides separate units in the caller (same as the
        // guarded path); only existence is validated here.
        if lease != 0
            && lease_row_blocking(conn, lease)
                .map_err(cvt_error)?
                .is_none()
        {
            return Err(Error::LeaseNotFound(lease));
        }
        let fresh = head_rev.unwrap_or(1).max(1) + 1;
        let new_id = head_id.unwrap_or(1).max(1) + 1;
        let previous = prev.as_ref().map_or(0, |(id, ..)| *id);
        let (create_revision, version) = match live {
            Some((_, _, prev_create, _, prev_version, _)) => (*prev_create, prev_version + 1),
            None => (fresh, 1),
        };
        if prev.as_ref().is_some() {
            conn.execute(SqliteDialect::set_deleted_by_id_sql(), (new_id, previous))
                .map_err(cvt_error)?;
        }
        conn.execute(
            SqliteDialect::insert_event_sql().as_str(),
            rusqlite::params![
                new_id,
                key,
                fresh,
                0,
                create_revision,
                previous,
                lease,
                version,
                value,
            ],
        )
        .map_err(cvt_error)?;
        let prev_kv = live.map(
            |(_, _, prev_create, prev_lease, prev_version, prev_value)| {
                prev_kv(
                    &req.key,
                    prev_value.clone().unwrap_or_default(),
                    *prev_create,
                    live_rev(live),
                    *prev_version,
                    *prev_lease,
                )
            },
        );
        Ok(PutOneOutcome {
            revision: fresh,
            prev_kv: req.need_prev_value.then_some(prev_kv).flatten(),
            prev_existed: live.is_some(),
            old_lease: live.map_or(0, |(_, _, _, l, _, _)| *l),
            kv: Some(KeyValue {
                key: Bytes::copy_from_slice(&req.key),
                value: Bytes::from(value),
                create_revision,
                mod_revision: fresh,
                version,
                lease,
            }),
        })
    })();
    match r {
        Ok(outcome) => {
            conn.execute_batch("COMMIT").map_err(cvt_error)?;
            Ok(outcome)
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Live revision of a filtered predecessor row.
fn live_rev(live: Option<&FullPrev>) -> i64 {
    live.and_then(|(_, rev, ..)| *rev).unwrap_or(0)
}

/// Build the predecessor [`KeyValue`] for responses and watch publication.
fn prev_kv(
    key: &[u8],
    value: Vec<u8>,
    create_revision: i64,
    mod_revision: i64,
    version: i64,
    lease: i64,
) -> KeyValue {
    KeyValue {
        key: Bytes::copy_from_slice(key),
        value: Bytes::from(value),
        create_revision,
        mod_revision,
        version,
        lease,
    }
}

/// Missing-key delete no-op, or tombstone write for a live predecessor.
fn delete_one_blocking(
    conn: &rusqlite::Connection,
    key: &str,
    head_rev: Option<i64>,
    head_id: Option<i64>,
    prev: &Option<FullPrev>,
    live: Option<&FullPrev>,
    req: &PutOneIntent,
) -> Result<PutOneOutcome> {
    if live.is_none() {
        return Ok(PutOneOutcome {
            revision: head_rev.unwrap_or(1).max(1),
            prev_kv: None,
            prev_existed: false,
            old_lease: 0,
            kv: None,
        });
    };
    let fresh = head_rev.unwrap_or(1).max(1) + 1;
    let new_id = head_id.unwrap_or(1).max(1) + 1;
    let previous = prev.as_ref().map_or(0, |(id, ..)| *id);
    conn.execute(SqliteDialect::set_deleted_by_id_sql(), (new_id, previous))
        .map_err(cvt_error)?;
    conn.execute(
        SqliteDialect::insert_event_sql().as_str(),
        rusqlite::params![
            new_id,
            key,
            fresh,
            1,
            0,
            previous,
            0,
            0,
            Option::<&[u8]>::None
        ],
    )
    .map_err(cvt_error)?;
    let prev_kv = live.map(|(_, _, prev_create, pl, pv, pval)| {
        prev_kv(
            &req.key,
            pval.clone().unwrap_or_default(),
            *prev_create,
            live_rev(live),
            *pv,
            *pl,
        )
    });
    Ok(PutOneOutcome {
        revision: fresh,
        prev_kv: req.need_prev_value.then_some(prev_kv).flatten(),
        prev_existed: true,
        old_lease: live.map_or(0, |(_, _, _, l, _, _)| *l),
        kv: None,
    })
}

#[async_trait]
impl SqlExecutor for SqliteDb {
    async fn try_commit_put(&self, event: &Event) -> Result<Option<Revision>> {
        if event.deleted || event.kv.is_none() {
            return Ok(None);
        }
        self.fast_commit_one(event).await
    }

    async fn try_commit_delete(&self, event: &Event) -> Result<Option<Revision>> {
        if !event.deleted || event.kv.is_some() {
            return Ok(None);
        }
        self.fast_commit_one(event).await
    }

    async fn put_one(&self, req: PutOneIntent) -> Result<PutOneOutcome> {
        if self.unit_guard.lock().unwrap().is_some() {
            return Err(Error::Backend("put_one inside a commit unit".into()));
        }
        // Serialize against units like the implicit-batch path; the whole
        // predecessor read plus write runs in one blocking unit below.
        let _scope = self.tx.clone().lock_owned().await;
        let guard = self.conn.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || put_one_blocking(&guard, &req))
            .await
            .map_err(|e| Error::Backend(e.into()))?
    }

    async fn execute_batch(&self, statements: Vec<(String, Vec<SqlValue>)>) -> Result<()> {
        // Inside a commit unit the connection already holds BEGIN IMMEDIATE;
        // run the statements directly instead of nesting a second transaction.
        if self.unit_guard.lock().unwrap().is_some() {
            return self
                .run_blocking(move |conn| apply_batch(conn, statements))
                .await;
        }
        // Implicit transaction: claim the scope first, so a rival unit
        // cannot open between our BEGIN and COMMIT.
        let _scope = self.tx.clone().lock_owned().await;
        self.run_blocking(move |conn| {
            let tx = conn.unchecked_transaction()?;
            apply_batch(&tx, statements)?;
            tx.commit()
        })
        .await
    }

    async fn execute(&self, sql: &str, params: Vec<SqlValue>) -> Result<u64> {
        let sql = sql.to_string();
        self.run_blocking(move |conn| {
            let n = conn
                .prepare_cached(&sql)?
                .execute(rusqlite::params_from_iter(params.iter().map(Bind)))?;
            Ok(n as u64)
        })
        .await
    }

    async fn query_row(&self, sql: &str, params: Vec<SqlValue>) -> Result<Option<Row>> {
        let sql = sql.to_string();
        self.run_blocking(move |conn| {
            let mut stmt = conn.prepare_cached(&sql)?;
            let ncols = stmt.column_count();
            let mut rows = stmt.query(rusqlite::params_from_iter(params.iter().map(Bind)))?;
            match rows.next()? {
                Some(row) => Ok(Some(read_row(row, ncols)?)),
                None => Ok(None),
            }
        })
        .await
    }

    async fn query_all(&self, sql: &str, params: Vec<SqlValue>) -> Result<Vec<Row>> {
        let sql = sql.to_string();
        self.run_blocking(move |conn| query(conn, &sql, &params))
            .await
    }

    async fn query_batch(&self, statements: Vec<(String, Vec<SqlValue>)>) -> Result<Vec<Vec<Row>>> {
        if self.unit_guard.lock().unwrap().is_some() {
            return self
                .run_blocking(move |conn| {
                    statements
                        .iter()
                        .map(|(sql, params)| query(conn, sql, params))
                        .collect()
                })
                .await;
        }
        // Implicit read transaction: claim the scope first, so a rival unit
        // cannot open between our BEGIN and COMMIT.
        let _scope = self.tx.clone().lock_owned().await;
        self.run_blocking(move |conn| {
            let tx = conn.unchecked_transaction()?;
            let out = statements
                .iter()
                .map(|(sql, params)| query(&tx, sql, params))
                .collect::<rusqlite::Result<_>>()?;
            tx.commit()?;
            Ok(out)
        })
        .await
    }

    /// Serialize writers across processes: `BEGIN IMMEDIATE` takes the
    /// RESERVED lock up front (waiting up to the busy timeout), so validation
    /// reads and the following writes run atomically. Readers keep working.
    ///
    /// The `tx` scope is claimed before BEGIN and released by `end_unit`,
    /// so an implicit per-batch transaction can never slip in between and
    /// trip on a nested BEGIN.
    async fn begin_unit(&self) -> Result<()> {
        let guard = self.tx.clone().lock_owned().await;
        let r = self
            .run_blocking(|conn| conn.execute_batch("BEGIN IMMEDIATE"))
            .await;
        match r {
            Ok(()) => {
                *self.unit_guard.lock().unwrap() = Some(guard);
                Ok(())
            }
            // The guard drops here: the scope is released on failure.
            Err(e) => Err(e),
        }
    }

    async fn end_unit(&self, commit: bool) -> Result<()> {
        let sql = if commit { "COMMIT" } else { "ROLLBACK" };
        let r = self.run_blocking(move |conn| conn.execute_batch(sql)).await;
        // Release the scope after the transaction is closed.
        self.unit_guard.lock().unwrap().take();
        r
    }
}

/// CLI configuration for the SQLite backend (`--backend sqlite`).
#[derive(clap::Args, Clone, Debug)]
pub struct SqliteConfig {
    /// SQLite database file path.
    #[arg(
        long = "sqlite-path",
        env = "RINE_SQLITE_PATH",
        default_value = "rine.db"
    )]
    pub path: PathBuf,
}

/// Factory that opens the configured SQLite file.
pub struct SqliteFactory {
    config: SqliteConfig,
}

impl SqliteFactory {
    pub fn new(config: SqliteConfig) -> Self {
        Self { config }
    }
}

impl BackendFactory for SqliteFactory {
    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn build(&self) -> anyhow::Result<Arc<dyn rine_etcd::Backend>> {
        let db = SqliteDb::open(&self.config.path)?;
        Ok(Arc::new(crate::SqliteBackend::new(Arc::new(db))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(v: i64) -> SqlValue {
        SqlValue::Int(v)
    }

    const INSERT: &str = "INSERT INTO rine (id, name) VALUES (?, ?)";

    #[test]
    fn group_by_sql_preserves_first_appearance_order() {
        let groups = group_by_sql(vec![
            (
                "UPDATE rine SET deleted = ? WHERE id = ?".into(),
                vec![int(1)],
            ),
            (INSERT.into(), vec![int(2), int(3)]),
            (
                "UPDATE rine SET deleted = ? WHERE id = ?".into(),
                vec![int(4)],
            ),
        ]);
        assert_eq!(groups.len(), 2);
        assert!(groups[0].0.starts_with("UPDATE"));
        assert_eq!(groups[0].1.len(), 2);
        assert_eq!(groups[1].0, INSERT);
        assert_eq!(groups[1].1.len(), 1);
    }

    #[test]
    fn is_rine_insert_matches_only_rine_inserts() {
        assert!(is_rine_insert(INSERT));
        assert!(is_rine_insert("  INSERT INTO rine (id) VALUES (?)"));
        assert!(!is_rine_insert("UPDATE rine SET deleted = ? WHERE id = ?"));
        assert!(!is_rine_insert("INSERT INTO rine_leases (id) VALUES (?)"));
    }

    #[test]
    fn multivalue_sql_repeats_the_values_group() {
        let chunk = vec![vec![int(1), int(2)], vec![int(3), int(4)]];
        assert_eq!(
            multivalue_sql(INSERT, &chunk).as_deref(),
            Some("INSERT INTO rine (id, name) VALUES (?, ?),(?, ?)")
        );
    }

    #[test]
    fn multivalue_sql_rejects_mismatched_shapes() {
        assert!(multivalue_sql(INSERT, &[]).is_none());
        // Row with a missing bind.
        assert!(multivalue_sql(INSERT, &[vec![int(1)]]).is_none());
        // No placeholders, or no VALUES group at all.
        assert!(multivalue_sql("INSERT INTO rine (id) VALUES (1)", &[vec![int(1)]]).is_none());
        assert!(multivalue_sql("UPDATE rine SET deleted = 1", &[vec![int(1)]]).is_none());
    }
}
