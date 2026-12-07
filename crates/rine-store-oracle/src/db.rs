//! Live [`SqlExecutor`] over the official `oracledb` driver.
//!
//! The driver API is blocking, so every call runs on Tokio's blocking pool
//! via `spawn_blocking`. Sessions come from a small checkout pool, so
//! concurrent reads run on concurrent sessions instead of serializing
//! behind one shared connection. A commit unit (`begin_unit`..`end_unit`)
//! pins one session for its whole duration: the table lock, validation
//! reads and batched writes must share it.
//!
//! Sessions are established in parallel, both on demand and at startup.
//! (The bundled `oracledb::Pool` grows strictly serially in one manager
//! thread, so a cold pool under burst load hands out sessions one
//! connect-latency at a time and every waiter exceeds its RPC deadline.)
//!
//! [`SqlValue`] mapping: `Int` -> NUMBER, `Str` -> VARCHAR2,
//! `Bytes` -> BLOB, `Null` -> typed BLOB NULL (the only NULL bind the backend
//! emits is the tombstone `value`).

use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use bytes::Bytes;
use oracledb::ToDbValue;
use rine_etcd::{
    backend::{BackendFactory, Event, KeyValue, Revision},
    error::{Error, Result},
};
use rine_store_executor::{Dialect as _, PutOneIntent, PutOneOutcome, Row, SqlExecutor, SqlValue};

use super::dialect::OracleDialect;

/// At most this many concurrent Oracle sessions (small-XE friendly);
/// extra checkouts wait instead of failing, which backpressures bursts.
const POOL_MAX_SESSIONS: usize = 16;
/// Sessions established in parallel at startup so the first burst never
/// pays serial connect latency.
const POOL_WARM_SESSIONS: usize = 8;
/// Idle sessions older than this are pinged before reuse; a failed ping
/// replaces the session instead of failing the caller.
const POOL_PING_AFTER_IDLE: Duration = Duration::from_secs(60);

/// ORA codes where the session itself is unusable: drop it instead of
/// returning it to the idle queue (killed, logged off, transport lost,
/// idle-timeout reaped).
fn is_session_dead(e: &oracledb::Error) -> bool {
    matches!(
        e.db_error_code(),
        Some(28 | 1012 | 3113 | 3114 | 3135 | 12571 | 2396)
    )
}

/// An idle pooled session. The permit travels with the session for its whole
/// lifetime, so open sessions never exceed the semaphore count.
#[derive(Debug)]
struct IdleSession {
    conn: oracledb::Connection,
    permit: tokio::sync::OwnedSemaphorePermit,
    idle_since: Instant,
}

/// A checkout: either a warm idle session or a fresh growth slot. The permit
/// always travels with the session and is released exactly once, when the
/// session is recycled or dropped.
struct Claim {
    conn: Option<oracledb::Connection>,
    permit: tokio::sync::OwnedSemaphorePermit,
    idle_since: Option<Instant>,
}

/// Checkout-based session pool with parallel establishment. The bundled
/// `oracledb::Pool` grows strictly serially in one manager thread; this pool
/// opens a session per concurrent checkout instead, so a cold pool absorbs a
/// burst in about one connect latency rather than one per session.
#[derive(Debug)]
struct SessionPool {
    config: oracledb::Config,
    idle: Mutex<VecDeque<IdleSession>>,
    permits: Arc<tokio::sync::Semaphore>,
    ping_after: Duration,
}

impl SessionPool {
    fn new(config: oracledb::Config) -> Self {
        Self {
            config,
            idle: Mutex::new(VecDeque::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(POOL_MAX_SESSIONS)),
            ping_after: POOL_PING_AFTER_IDLE,
        }
    }

    fn pop_idle(&self) -> Result<Option<IdleSession>, Error> {
        self.idle
            .lock()
            .map_err(|_| Error::Backend("db pool mutex poisoned".into()))
            .map(|mut queue| queue.pop_front())
    }

    fn push_idle(&self, conn: oracledb::Connection, permit: tokio::sync::OwnedSemaphorePermit) {
        if let Ok(mut queue) = self.idle.lock() {
            queue.push_back(IdleSession {
                conn,
                permit,
                idle_since: Instant::now(),
            });
        }
        // A poisoned queue drops the session and its permit instead of
        // wedging the pool: the next checkout simply opens a new session.
    }

    fn connect_blocking(&self) -> Result<oracledb::Connection, Error> {
        oracledb::connect(self.config.clone()).map_err(cvt_error)
    }

    /// Settle a pooled call: map the driver error, and return the session
    /// to idle unless it died underneath the operation (a dead session is
    /// dropped so the next checkout opens a fresh one instead of failing
    /// the same way). Shared by the fast path and the slow-path fallback
    /// so the recycle policy lives in one place.
    fn settle<T>(
        &self,
        conn: oracledb::Connection,
        permit: tokio::sync::OwnedSemaphorePermit,
        result: std::result::Result<T, oracledb::Error>,
    ) -> Result<T> {
        let dead = result.as_ref().is_err_and(is_session_dead);
        let result = result.map_err(cvt_error);
        if !dead {
            self.push_idle(conn, permit);
        }
        result
    }

    /// Check out a session: a warm idle one when available, otherwise a
    /// growth slot. The permit wait is async and fair; establishment itself
    /// happens on the caller's blocking thread, concurrently with every
    /// other cold checkout.
    async fn claim(&self) -> Result<Claim, Error> {
        if let Some(session) = self.pop_idle()? {
            return Ok(Claim {
                conn: Some(session.conn),
                permit: session.permit,
                idle_since: Some(session.idle_since),
            });
        }
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Backend("db pool shut down".into()))?;
        Ok(Claim {
            conn: None,
            permit,
            idle_since: None,
        })
    }

    /// Turn a claim into a live session: reuse a fresh idle one, ping a
    /// stale one (replacing it on failure), or open a new one. Blocking.
    fn establish(
        &self,
        claim: Claim,
    ) -> Result<(oracledb::Connection, tokio::sync::OwnedSemaphorePermit), Error> {
        let stale = claim
            .idle_since
            .is_some_and(|since| since.elapsed() >= self.ping_after);
        match (claim.conn, stale) {
            (Some(conn), false) => Ok((conn, claim.permit)),
            (Some(conn), true) => match conn.ping() {
                Ok(()) => Ok((conn, claim.permit)),
                Err(_) => Ok((self.connect_blocking()?, claim.permit)),
            },
            (None, _) => Ok((self.connect_blocking()?, claim.permit)),
        }
    }

    /// Best-effort parallel warmup: open up to `n` sessions concurrently
    /// (about one connect latency total). Returns how many were established;
    /// misses are covered by on-demand checkouts.
    fn warm_blocking(&self, n: usize) -> usize {
        let mut handles = Vec::new();
        for _ in 0..n {
            let Ok(permit) = self.permits.clone().try_acquire_owned() else {
                break;
            };
            let config = self.config.clone();
            handles.push(std::thread::spawn(move || {
                oracledb::connect(config).map(|conn| (conn, permit))
            }));
        }
        let mut established = 0;
        for handle in handles {
            if let Ok(Ok((conn, permit))) = handle.join() {
                self.push_idle(conn, permit);
                established += 1;
            }
        }
        established
    }
}

/// Session pinned for the active commit unit, with the permit that accounts
/// for it. Returned to the idle queue by `end_unit`.
#[derive(Debug)]
struct PinnedUnit {
    conn: oracledb::Connection,
    permit: tokio::sync::OwnedSemaphorePermit,
}

/// Live Oracle session pool. `Clone` shares the pool and the pinned unit
/// session.
///
/// Bypass the driver's cursor cache on reads so a DROP/CREATE performed by
/// another node cannot leave this session with an invalid cursor.
#[derive(Debug)]
pub struct OracleDb {
    pool: Arc<SessionPool>,
    /// Session pinned for the active commit unit (`None` outside units).
    /// Only ever locked inside `spawn_blocking`.
    unit: Arc<Mutex<Option<PinnedUnit>>>,
    in_unit: Arc<AtomicBool>,
}

impl Clone for OracleDb {
    fn clone(&self) -> Self {
        Self {
            pool: Arc::clone(&self.pool),
            unit: Arc::clone(&self.unit),
            in_unit: Arc::clone(&self.in_unit),
        }
    }
}

impl OracleDb {
    /// Connect with an Easy Connect string (`host/service`), a full connect
    /// descriptor, or a TNS alias (with `TNS_ADMIN` set or `set_config_dir`).
    pub fn connect(
        user: &str,
        password: &str,
        connect_string: &str,
    ) -> std::result::Result<Self, oracledb::Error> {
        let config = oracledb::Config::default()
            .set_credentials(user, password)
            .set_connect_string(connect_string)?;
        Self::connect_with_config(config)
    }

    /// Connect with a prebuilt [`oracledb::Config`] (wallets, timeouts, ...).
    pub fn connect_with_config(
        config: oracledb::Config,
    ) -> std::result::Result<Self, oracledb::Error> {
        // Fail fast on unreachable DB / bad credentials, exactly as a direct
        // connect would; the pool behind it stays empty until first use.
        let first = oracledb::connect(config.clone())?;
        let pool = Arc::new(SessionPool::new(config));
        // The first session counts against the pool from here on. Permits on
        // a fresh pool cannot be exhausted, so losing this race only means
        // the session is not pooled (it simply drops instead).
        if let Ok(permit) = pool.permits.clone().try_acquire_owned() {
            pool.push_idle(first, permit);
        }
        // Best-effort parallel warmup of the remaining sessions; misses are
        // covered by on-demand checkouts growing concurrently.
        pool.warm_blocking(POOL_WARM_SESSIONS - 1);
        Ok(Self {
            pool,
            unit: Arc::new(Mutex::new(None)),
            in_unit: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Run `op` on a pooled session, or on the unit-pinned session when this
    /// call belongs to an active unit. `pinned` tells `op` whether the unit
    /// boundary will commit (skip per-statement commits then).
    ///
    /// Routing by flag alone would race `end_unit`: an outsider arriving as
    /// the unit commits could observe the flag set with the slot already
    /// taken. The slot lock arbitrates instead — a live slot means a live
    /// unit, an empty one means this call was never part of it and commits
    /// itself — so every interleaving stays correct.
    async fn run_blocking<T, F>(&self, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&oracledb::Connection, bool) -> std::result::Result<T, oracledb::Error>
            + Send
            + 'static,
    {
        if !self.in_unit.load(Ordering::SeqCst) {
            // Fast path: no unit advertised. (A unit beginning concurrently
            // serializes rival writes at the Oracle table lock; unit members
            // always observe the flag set, so they never take this path.)
            let pool = Arc::clone(&self.pool);
            let claim = pool.claim().await?;
            return tokio::task::spawn_blocking(move || {
                let (conn, permit) = pool.establish(claim)?;
                let result = op(&conn, false);
                pool.settle(conn, permit, result)
            })
            .await
            .map_err(|e| Error::Backend(e.into()))?;
        }
        // Slow path: a unit may own the slot. Decide under the slot lock
        // and hold it across a pinned op so `end_unit` cannot take the
        // session mid-operation; fall back to a pooled session (which
        // commits itself) when the unit just ended.
        let pool = Arc::clone(&self.pool);
        let unit = Arc::clone(&self.unit);
        let claim = pool.claim().await?;
        tokio::task::spawn_blocking(move || {
            let guard = unit
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            if guard.as_ref().is_some() {
                // Still pinned: run with the unit (commit rides with it).
                // The backstop claim goes straight back to idle unused.
                let Claim {
                    conn,
                    permit: _permit,
                    ..
                } = claim;
                if let Some(c) = conn {
                    pool.push_idle(c, _permit);
                }
                let pinned = guard.as_ref().expect("slot checked above");
                return op(&pinned.conn, true).map_err(cvt_error);
            }
            drop(guard);
            let (conn, permit) = pool.establish(claim)?;
            let result = op(&conn, false);
            pool.settle(conn, permit, result)
        })
        .await
        .map_err(|e| Error::Backend(e.into()))?
    }

    /// Predecessor row by physical id for [`SqlExecutor::put_one`]
    /// follow-ups (watch `--prev-kv` / `PrevKv` responses). Runs on a pooled
    /// session outside any unit: the row is durable by the time its id is
    /// known, and only its superseded-or-not flag could have moved, which
    /// does not affect the returned content.
    async fn prev_by_id(&self, id: i64) -> Result<Option<KeyValue>> {
        use rine_store_executor::kv_from_row;
        let rows = self
            .query_all(
                &OracleDialect::predecessor_set_sql(1),
                vec![SqlValue::Int(id)],
            )
            .await?;
        rows.into_iter()
            .next()
            .map(|row| kv_from_row(&row))
            .transpose()
    }

    /// Single-statement unconditional put: one `COMMIT_PUT_ONE` round trip
    /// for the whole write. The predecessor value is fetched only when a
    /// response or watcher needs it (`need_prev_value`); its metadata rides
    /// the OUT binds.
    async fn put_one_fast(&self, req: PutOneIntent) -> Result<PutOneOutcome> {
        let key = String::from_utf8_lossy(&req.key).into_owned();
        // Bytes come in as [`bytes::Bytes`]; the RAW bind below takes the
        // plain vector, mirroring the existing `COMMIT_PUT` call shape.
        // Cloned once for the bind; the fast path is limited to small values.
        let value_vec: Vec<u8> = req.value.clone().map(|v| v.to_vec()).unwrap_or_default();
        let value_for_bind = value_vec.clone();
        let lease = req.lease;
        let need_prev = req.need_prev_value;
        let (fresh, prev_id, prev_live, prev_create, prev_version, prev_lease, errcode): (
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
        ) = self
            .run_blocking(move |conn, _| {
                let result = conn
                    .execute(
                        COMMIT_PUT_ONE,
                        &[
                            &key,
                            &value_for_bind,
                            &lease,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                        ],
                    )
                    .and_then(|mut result| {
                        let out = result.out_bind_data();
                        Ok((
                            out.get::<i64>(0)?,
                            out.get::<i64>(1)?,
                            out.get::<i64>(2)?,
                            out.get::<i64>(3)?,
                            out.get::<i64>(4)?,
                            out.get::<i64>(5)?,
                            out.get::<i64>(6)?,
                        ))
                    });
                if result.is_err() {
                    conn.rollback()?;
                }
                result
            })
            .await?;
        if errcode == 1 {
            return Err(Error::LeaseNotFound(lease));
        }
        if errcode != 0 {
            return Err(Error::Backend(
                format!("put_one unexpected errcode: {errcode}").into(),
            ));
        }
        let prev_kv = if need_prev && prev_live != 0 && prev_id != 0 {
            self.prev_by_id(prev_id).await?
        } else {
            None
        };
        let (create_revision, version) = if prev_live != 0 {
            (prev_create, prev_version + 1)
        } else {
            (fresh, 1)
        };
        Ok(PutOneOutcome {
            revision: fresh,
            prev_kv,
            prev_existed: prev_live != 0,
            old_lease: prev_lease,
            kv: Some(KeyValue {
                key: Bytes::copy_from_slice(&req.key),
                value: Bytes::from(value_vec),
                create_revision,
                mod_revision: fresh,
                version,
                lease,
            }),
        })
    }

    /// Single-statement unconditional delete: one `COMMIT_DEL_ONE` round
    /// trip. A missing key is a no-op reporting the current revision.
    async fn put_one_delete(&self, req: PutOneIntent) -> Result<PutOneOutcome> {
        let key = String::from_utf8_lossy(&req.key).into_owned();
        let need_prev = req.need_prev_value;
        // OUT order: fresh, prev_id, prev_live, prev_lease.
        let (fresh, prev_id, prev_live, prev_lease): (i64, i64, i64, i64) = self
            .run_blocking(move |conn, _| {
                let result = conn
                    .execute(
                        COMMIT_DEL_ONE,
                        &[
                            &key,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                            &oracledb::DB_TYPE_NUMBER,
                        ],
                    )
                    .and_then(|mut result| {
                        let out = result.out_bind_data();
                        Ok((
                            out.get::<i64>(0)?,
                            out.get::<i64>(1)?,
                            out.get::<i64>(2)?,
                            out.get::<i64>(3)?,
                        ))
                    });
                if result.is_err() {
                    conn.rollback()?;
                }
                result
            })
            .await?;
        let prev_kv = if need_prev && prev_live != 0 && prev_id != 0 {
            self.prev_by_id(prev_id).await?
        } else {
            None
        };
        Ok(PutOneOutcome {
            revision: fresh,
            prev_kv,
            prev_existed: prev_live != 0,
            old_lease: prev_lease,
            kv: None,
        })
    }

    /// Composed fallback for puts the single-statement shape cannot serve:
    /// ignore flags (need the predecessor value in Rust), empty values, and
    /// values larger than `RAW(2000)`. Same unit discipline as the guarded
    /// path (one `begin_unit`/`end_unit` pair, lease ops left to the caller),
    /// with identical semantics to the SQLite fast path.
    async fn put_one_fallback(&self, req: PutOneIntent) -> Result<PutOneOutcome> {
        self.begin_unit().await?;
        let r = self.put_one_fallback_inner(&req).await;
        match r {
            Ok(outcome) => self.end_unit(true).await.map(|()| outcome),
            Err(e) => {
                let _ = self.end_unit(false).await;
                Err(e)
            }
        }
    }

    async fn put_one_fallback_inner(&self, req: &PutOneIntent) -> Result<PutOneOutcome> {
        let key = String::from_utf8_lossy(&req.key).into_owned();
        let head: Option<Row> = self
            .query_row(
                "SELECT created, id FROM rine ORDER BY id DESC FETCH FIRST 1 ROWS ONLY",
                vec![],
            )
            .await?;
        let (head_rev, head_id) = match head {
            Some(row) => (row.get_int(0)?.max(1), row.get_int(1)?.max(1)),
            None => (1, 1),
        };
        // Full predecessor row, including the value for ignore resolution.
        let prev_sql = format!(
            "SELECT id, CASE WHEN deleted = 0 THEN created END, create_revision, \
             lease, version, value FROM rine WHERE name = {} ORDER BY id DESC \
             FETCH FIRST 1 ROWS ONLY",
            OracleDialect::bind(1),
        );
        let prev: Option<FallbackPrev> = self
            .query_row(&prev_sql, vec![SqlValue::Str(key.clone())])
            .await?
            .map(|row| {
                Ok((
                    row.get_int(0)?,
                    row.get_int(1).ok(),
                    row.get_int(2)?,
                    row.get_int(3)?,
                    row.get_int(4)?,
                    row.get_bytes(5)?,
                ))
            })
            .transpose()?;
        // Tombstones read as missing: only the live row counts, mirroring
        // the KV layer's point reads.
        let live = prev.as_ref().filter(|(_, live, ..)| live.is_some());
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
                        prev_value.clone()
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
        if lease != 0
            && self
                .query_row(
                    &OracleDialect::lease_select_sql(),
                    vec![SqlValue::Int(lease)],
                )
                .await?
                .is_none()
        {
            return Err(Error::LeaseNotFound(lease));
        }
        let fresh = head_rev + 1;
        let new_id = head_id + 1;
        let previous = prev.as_ref().map_or(0, |(id, ..)| *id);
        let (create_revision, version) = match live {
            Some((_, _, prev_create, _, prev_version, _)) => (*prev_create, prev_version + 1),
            None => (fresh, 1),
        };
        let mut statements = Vec::with_capacity(2);
        if prev.is_some() {
            statements.push((
                OracleDialect::set_deleted_by_id_sql().into(),
                vec![SqlValue::Int(new_id), SqlValue::Int(previous)],
            ));
        }
        statements.push((
            OracleDialect::insert_event_sql(),
            vec![
                SqlValue::Int(new_id),
                SqlValue::Str(key),
                SqlValue::Int(fresh),
                SqlValue::Int(0),
                SqlValue::Int(create_revision),
                SqlValue::Int(previous),
                SqlValue::Int(lease),
                SqlValue::Int(version),
                SqlValue::Bytes(value.clone()),
            ],
        ));
        self.execute_batch(statements).await?;
        let prev_kv = live.map(
            |(_, _, prev_create, prev_lease, prev_version, prev_value)| KeyValue {
                key: Bytes::copy_from_slice(&req.key),
                value: Bytes::from(prev_value.clone()),
                create_revision: *prev_create,
                mod_revision: live.and_then(|(_, rev, ..)| *rev).unwrap_or(fresh),
                version: *prev_version,
                lease: *prev_lease,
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
    }
}

/// Classify driver errors at the boundary, where the typed `oracledb::Error`
/// (including its numeric ORA code) is still in scope. Generic code above
/// this layer matches the typed [`Error`] variants and never parses messages:
/// - ORA-00001 (unique violation): another writer committed first →
///   optimistic-concurrency [`Error::Conflict`], never a backend failure.
/// - ORA-00942: fresh database without the `rine` table.
/// - ORA-00955: a concurrent creator already ran the DDL.
/// - ORA-00054: transient lock conflict with a concurrent creator/writer.
fn cvt_error(e: oracledb::Error) -> Error {
    let msg = e.to_string();
    match e.db_error_code() {
        Some(1) => Error::Conflict,
        Some(942) => Error::TableMissing(msg),
        Some(955) => Error::AlreadyExists(msg),
        Some(54) => Error::LockContention(msg),
        // Unknown errors keep the original value verbatim: no re-stringify.
        _ => Error::Backend(e.into()),
    }
}

/// Owned bind values; [`as_bind`] re-exports them as `&dyn ToDbValue`.
enum OwnedParam {
    Int(i64),
    Str(String),
    Bytes(Vec<u8>),
    Null(Option<Vec<u8>>),
}

impl From<&SqlValue> for OwnedParam {
    fn from(v: &SqlValue) -> Self {
        match v {
            SqlValue::Int(i) => Self::Int(*i),
            SqlValue::Str(s) => Self::Str(s.clone()),
            SqlValue::Bytes(b) => Self::Bytes(b.clone()),
            SqlValue::Null => Self::Null(None),
        }
    }
}

fn as_bind(p: &OwnedParam) -> &dyn ToDbValue {
    match p {
        OwnedParam::Int(v) => v,
        OwnedParam::Str(s) => s,
        OwnedParam::Bytes(b) => b,
        OwnedParam::Null(v) => v,
    }
}

/// Build owned binds and project them to `&dyn ToDbValue` for one call.
fn with_binds<T>(
    params: &[SqlValue],
    f: impl FnOnce(&[&dyn ToDbValue]) -> Result<T, oracledb::Error>,
) -> Result<T, oracledb::Error> {
    let owned: Vec<OwnedParam> = params.iter().map(OwnedParam::from).collect();
    let refs: Vec<&dyn ToDbValue> = owned.iter().map(as_bind).collect();
    f(&refs)
}

fn read_col(row: &oracledb::Row, idx: usize) -> Result<SqlValue, oracledb::Error> {
    let db_type = row.columns()[idx].db_type();
    if *db_type == *oracledb::DB_TYPE_NUMBER {
        let v: Option<i64> = row.get(idx)?;
        Ok(v.map(SqlValue::Int).unwrap_or(SqlValue::Null))
    } else if db_type.is_binary_type() {
        let v: Option<Vec<u8>> = row.get(idx)?;
        Ok(v.map(SqlValue::Bytes).unwrap_or(SqlValue::Null))
    } else {
        let v: Option<String> = row.get(idx)?;
        Ok(v.map(SqlValue::Str).unwrap_or(SqlValue::Null))
    }
}

fn read_row(row: &oracledb::Row) -> Result<Row, oracledb::Error> {
    let mut values = Vec::with_capacity(row.columns().len());
    for i in 0..row.columns().len() {
        values.push(read_col(row, i)?);
    }
    Ok(Row { values })
}

fn query_all_on(
    conn: &oracledb::Connection,
    sql: &str,
    params: &[SqlValue],
) -> Result<Vec<Row>, oracledb::Error> {
    let stmt = conn
        .statement(sql)?
        .exclude_from_cache()
        .prefetch_rows(64)
        .build()?;
    let cursor = with_binds(params, |refs| stmt.query(refs))?;
    let mut out = Vec::new();
    for row in cursor {
        out.push(read_row(&row?)?);
    }
    Ok(out)
}

/// Group statements by SQL text, preserving first-appearance order, so each
/// distinct statement runs once with all of its rows. Callers build at most
/// two distinct statements (the mark-deleted UPDATE and the INSERT), and both
/// directions preserve semantics: the UPDATE only stamps the predecessor id
/// and the INSERT carries its own predecessor link, so running all UPDATEs
/// and all INSERTs in one transaction is equivalent to the original
/// interleaving.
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

/// Run one statement for all of its rows: a single row rides `execute`, while
/// several rows share one `execute_batch` round trip instead of one round
/// trip per row.
fn execute_group(
    conn: &oracledb::Connection,
    sql: &str,
    rows: &[Vec<SqlValue>],
) -> std::result::Result<(), oracledb::Error> {
    let Some((first, rest)) = rows.split_first() else {
        return Ok(());
    };
    if rest.is_empty() {
        with_binds(first, |refs| conn.execute(sql, refs))?;
        return Ok(());
    }
    let owned: Vec<Vec<OwnedParam>> = rows
        .iter()
        .map(|params| params.iter().map(OwnedParam::from).collect())
        .collect();
    let refs_per_row: Vec<Vec<&dyn ToDbValue>> = owned
        .iter()
        .map(|row| row.iter().map(as_bind).collect())
        .collect();
    let batch: Vec<&[&dyn ToDbValue]> = refs_per_row.iter().map(Vec::as_slice).collect();
    conn.execute_batch(sql, oracledb::BindParameters::Slice(batch.as_slice()))?;
    Ok(())
}

fn apply_batch(
    conn: &oracledb::Connection,
    statements: Vec<(String, Vec<SqlValue>)>,
) -> std::result::Result<(), oracledb::Error> {
    for (sql, rows) in group_by_sql(statements) {
        execute_group(conn, &sql, &rows)?;
    }
    Ok(())
}

fn is_no_data(e: &oracledb::Error) -> bool {
    e.kind() == &oracledb::ErrorKind::NoDataFound || e.db_error_code() == Some(1403)
}

// RAW binds avoid a temporary LOB round trip for small values (1..=2000
// bytes: empty values stay on the generic path so they are stored as empty
// BLOBs rather than NULL, and larger values exceed RAW(2000)). TO_BLOB runs
// on Oracle and the predecessor revision is checked while holding the table
// lock. Revisions are non-negative, so NVL(..., -1) is a null-safe compare.
const COMMIT_PUT: &str = r"
DECLARE
    k rine.name%TYPE := :key;
    v RAW(2000) := :value;
    expected NUMBER := :expected;
    cr NUMBER := :create_rev;
    lease_id NUMBER := :lease_id;
    ver NUMBER := :version;
    head_id NUMBER := 1;
    head_rev NUMBER := 1;
    prev_id NUMBER := 0;
    live_rev NUMBER;
BEGIN
    LOCK TABLE rine IN EXCLUSIVE MODE;
    BEGIN
        SELECT id, created INTO head_id, head_rev
        FROM rine ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        head_id := 1;
        head_rev := 1;
    END;
    BEGIN
        SELECT id, CASE WHEN deleted = 0 THEN created END
        INTO prev_id, live_rev
        FROM rine WHERE name = k ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        prev_id := 0;
        live_rev := NULL;
    END;
    IF NVL(live_rev, -1) != NVL(expected, -1) THEN
        ROLLBACK;
        :fresh := 0;
    ELSE
        head_id := GREATEST(head_id, 1) + 1;
        head_rev := GREATEST(head_rev, 1) + 1;
        IF live_rev IS NOT NULL THEN
            UPDATE rine SET deleted = head_id WHERE id = prev_id AND deleted = 0;
        END IF;
        INSERT INTO rine (id, name, created, deleted, create_revision, prev_revision,
                          lease, version, value)
        VALUES (head_id, k, head_rev, 0, NVL(cr, head_rev), prev_id, lease_id, ver, TO_BLOB(v));
        :fresh := head_rev;
        COMMIT WRITE IMMEDIATE WAIT;
    END IF;
END;";

// Unconditional single-key put in one unit: same lock and head/predecessor
// lookup as [`COMMIT_PUT`], but the predecessor is linked onto instead of
// validated (last-writer-wins) and an unknown non-zero lease aborts. The
// ignore flags are resolved by the caller selecting the composed fallback
// (they are rare; the fast path stays branch-free). OUT binds are all
// NUMBERs: the predecessor value is only needed for `--prev-kv` responses
// and watching `PrevKv`, which the caller fetches by `prev_id` when it
// asked for it. `errcode` is 0 on write, 1 on unknown lease.
const COMMIT_PUT_ONE: &str = r"
DECLARE
    k rine.name%TYPE := :key;
    v RAW(2000) := :value;
    req_lease NUMBER := :lease;
    head_id NUMBER := 1;
    head_rev NUMBER := 1;
    prev_id NUMBER := 0;
    prev_live_rev NUMBER;
    prev_create NUMBER := 0;
    prev_ver NUMBER := 0;
    prev_lease NUMBER := 0;
    lease_ok NUMBER := 1;
BEGIN
    LOCK TABLE rine IN EXCLUSIVE MODE;
    BEGIN
        SELECT id, created INTO head_id, head_rev
        FROM rine ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        head_id := 1;
        head_rev := 1;
    END;
    BEGIN
        SELECT id, CASE WHEN deleted = 0 THEN created END, create_revision, lease, version
        INTO prev_id, prev_live_rev, prev_create, prev_lease, prev_ver
        FROM rine WHERE name = k ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        prev_id := 0;
        prev_live_rev := NULL;
    END;
    IF req_lease != 0 THEN
        BEGIN
            SELECT 1 INTO lease_ok FROM rine_leases WHERE id = req_lease;
        EXCEPTION WHEN NO_DATA_FOUND THEN
            lease_ok := 0;
        END;
    END IF;
    IF lease_ok = 0 THEN
        ROLLBACK;
        :fresh := 0;
        :prev_id := 0;
        :prev_live := 0;
        :prev_create := 0;
        :prev_version := 0;
        :prev_lease := 0;
        :errcode := 1;
    ELSE
        head_id := GREATEST(head_id, 1) + 1;
        head_rev := GREATEST(head_rev, 1) + 1;
        IF prev_live_rev IS NOT NULL THEN
            UPDATE rine SET deleted = head_id WHERE id = prev_id AND deleted = 0;
        END IF;
        INSERT INTO rine (id, name, created, deleted, create_revision, prev_revision,
                          lease, version, value)
        VALUES (head_id, k, head_rev, 0, CASE WHEN prev_live_rev IS NULL THEN head_rev ELSE prev_create END,
                prev_id, req_lease, CASE WHEN prev_live_rev IS NULL THEN 1 ELSE prev_ver + 1 END, TO_BLOB(v));
        :fresh := head_rev;
        :prev_id := prev_id;
        :prev_live := CASE WHEN prev_live_rev IS NULL THEN 0 ELSE 1 END;
        :prev_create := prev_create;
        :prev_version := prev_ver;
        :prev_lease := prev_lease;
        :errcode := 0;
        COMMIT WRITE IMMEDIATE WAIT;
    END IF;
END;";

// Unconditional single-key delete in one unit: the tombstone twin of
// [`COMMIT_PUT_ONE`]. A missing key is a no-op reporting the current
// revision (no tombstone). No value or lease binds are needed.
const COMMIT_DEL_ONE: &str = r"
DECLARE
    k rine.name%TYPE := :key;
    head_id NUMBER := 1;
    head_rev NUMBER := 1;
    prev_id NUMBER := 0;
    prev_live_rev NUMBER;
    prev_lease NUMBER := 0;
BEGIN
    LOCK TABLE rine IN EXCLUSIVE MODE;
    BEGIN
        SELECT id, created INTO head_id, head_rev
        FROM rine ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        head_id := 1;
        head_rev := 1;
    END;
    BEGIN
        SELECT id, CASE WHEN deleted = 0 THEN created END, lease
        INTO prev_id, prev_live_rev, prev_lease
        FROM rine WHERE name = k ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        prev_id := 0;
        prev_live_rev := NULL;
    END;
    IF prev_live_rev IS NULL THEN
        :fresh := GREATEST(head_rev, 1);
        :prev_id := 0;
        :prev_live := 0;
        :prev_lease := 0;
        ROLLBACK;
    ELSE
        head_id := GREATEST(head_id, 1) + 1;
        head_rev := GREATEST(head_rev, 1) + 1;
        UPDATE rine SET deleted = head_id WHERE id = prev_id AND deleted = 0;
        INSERT INTO rine (id, name, created, deleted, create_revision, prev_revision,
                          lease, version, value)
        VALUES (head_id, k, head_rev, 1, 0, prev_id, 0, 0, NULL);
        :fresh := head_rev;
        :prev_id := prev_id;
        :prev_live := 1;
        :prev_lease := prev_lease;
        COMMIT WRITE IMMEDIATE WAIT;
    END IF;
END;";

// Tombstone twin of [`COMMIT_PUT`]: same lock, same head/predecessor
// lookup, same expected-revision validation, but the event row is a
// tombstone (`deleted = 1`, zeroed create revision, no lease, version 0,
// NULL value) and no value bind is needed.
const COMMIT_DEL: &str = r"
DECLARE
    k rine.name%TYPE := :key;
    expected NUMBER := :expected;
    head_id NUMBER := 1;
    head_rev NUMBER := 1;
    prev_id NUMBER := 0;
    live_rev NUMBER;
BEGIN
    LOCK TABLE rine IN EXCLUSIVE MODE;
    BEGIN
        SELECT id, created INTO head_id, head_rev
        FROM rine ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        head_id := 1;
        head_rev := 1;
    END;
    BEGIN
        SELECT id, CASE WHEN deleted = 0 THEN created END
        INTO prev_id, live_rev
        FROM rine WHERE name = k ORDER BY id DESC FETCH FIRST 1 ROWS ONLY;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        prev_id := 0;
        live_rev := NULL;
    END;
    IF NVL(live_rev, -1) != NVL(expected, -1) THEN
        ROLLBACK;
        :fresh := 0;
    ELSE
        head_id := GREATEST(head_id, 1) + 1;
        head_rev := GREATEST(head_rev, 1) + 1;
        IF live_rev IS NOT NULL THEN
            UPDATE rine SET deleted = head_id WHERE id = prev_id AND deleted = 0;
        END IF;
        INSERT INTO rine (id, name, created, deleted, create_revision, prev_revision,
                          lease, version, value)
        VALUES (head_id, k, head_rev, 1, 0, prev_id, 0, 0, NULL);
        :fresh := head_rev;
        COMMIT WRITE IMMEDIATE WAIT;
    END IF;
END;";

// Full predecessor row for the composed fallback: physical id, live created
// revision (`None` for tombstones), create revision, lease, version, value.
type FallbackPrev = (i64, Option<i64>, i64, i64, i64, Vec<u8>);

#[async_trait]
impl SqlExecutor for OracleDb {
    async fn try_commit_put(&self, event: &Event) -> Result<Option<Revision>> {
        let Some(kv) = event
            .kv
            .as_ref()
            .filter(|kv| (1..=2000).contains(&kv.value.len()))
        else {
            return Ok(None);
        };
        let key = String::from_utf8_lossy(&event.key).into_owned();
        let value = kv.value.clone();
        let expected = event.prev_kv.as_ref().map(|kv| kv.mod_revision);
        let create = (kv.create_revision != event.revision).then_some(kv.create_revision);
        let (lease, version) = (kv.lease, kv.version);
        let fresh = self
            .run_blocking(move |conn, _| {
                let result = conn
                    .execute(
                        COMMIT_PUT,
                        &[
                            &key,
                            &value.as_ref(),
                            &expected,
                            &create,
                            &lease,
                            &version,
                            &oracledb::DB_TYPE_NUMBER,
                        ],
                    )
                    .and_then(|mut result| result.out_bind_data().get::<i64>(0));
                if result.is_err() {
                    conn.rollback()?;
                }
                result
            })
            .await?;
        if fresh == 0 {
            return Err(Error::Conflict);
        }
        Ok(Some(fresh))
    }

    async fn try_commit_delete(&self, event: &Event) -> Result<Option<Revision>> {
        if !event.deleted || event.kv.is_some() {
            return Ok(None);
        }
        let key = String::from_utf8_lossy(&event.key).into_owned();
        let expected = event.prev_kv.as_ref().map(|kv| kv.mod_revision);
        let fresh = self
            .run_blocking(move |conn, _| {
                let result = conn
                    .execute(COMMIT_DEL, &[&key, &expected, &oracledb::DB_TYPE_NUMBER])
                    .and_then(|mut result| result.out_bind_data().get::<i64>(0));
                if result.is_err() {
                    conn.rollback()?;
                }
                result
            })
            .await?;
        if fresh == 0 {
            return Err(Error::Conflict);
        }
        Ok(Some(fresh))
    }

    async fn put_one(&self, req: PutOneIntent) -> Result<PutOneOutcome> {
        if req.deleted {
            return self.put_one_delete(req).await;
        }
        // Single-statement fast path for ordinary small values (mirrors the
        // 1..=2000 RAW bound of `try_commit_put`): the exception paths below
        // run a composed unit instead, with identical semantics.
        let fast = matches!(req.value.as_deref(), Some(v) if (1..=2000).contains(&v.len()))
            && !req.ignore_value
            && !req.ignore_lease;
        if fast {
            return self.put_one_fast(req).await;
        }
        self.put_one_fallback(req).await
    }

    async fn execute_batch(&self, statements: Vec<(String, Vec<SqlValue>)>) -> Result<()> {
        // Inside a commit unit the table lock serializes writers and the unit
        // boundary commits, so statements must not commit one by one.
        // Whether this call joins a unit is decided by routing: `pinned`
        // means the unit commits, otherwise commit (or roll back) here.
        self.run_blocking(move |conn, pinned| {
            let r = (|| {
                apply_batch(conn, statements)?;
                if !pinned {
                    conn.commit()?;
                }
                Ok(())
            })();
            if !pinned && r.is_err() {
                conn.rollback()?;
            }
            r
        })
        .await
    }

    async fn execute(&self, sql: &str, params: Vec<SqlValue>) -> Result<u64> {
        let sql = sql.to_string();
        self.run_blocking(move |conn, pinned| {
            let n = with_binds(&params, |refs| {
                Ok(conn.execute(&sql, refs)?.rows_affected())
            })?;
            if !pinned {
                conn.commit()?;
            }
            Ok(n)
        })
        .await
    }

    async fn query_row(&self, sql: &str, params: Vec<SqlValue>) -> Result<Option<Row>> {
        let sql = sql.to_string();
        self.run_blocking(move |conn, _| {
            let stmt = conn.statement(&sql)?.exclude_from_cache().build()?;
            with_binds(&params, |refs| match stmt.query_row(refs) {
                Ok(row) => read_row(&row).map(Some),
                Err(e) if is_no_data(&e) => Ok(None),
                Err(e) => Err(e),
            })
        })
        .await
    }

    async fn query_all(&self, sql: &str, params: Vec<SqlValue>) -> Result<Vec<Row>> {
        let sql = sql.to_string();
        self.run_blocking(move |conn, _| query_all_on(conn, &sql, &params))
            .await
    }

    /// Run related reads in one blocking call on one connection instead of
    /// one runtime round trip per statement (the default `query_batch`).
    async fn query_batch(&self, statements: Vec<(String, Vec<SqlValue>)>) -> Result<Vec<Vec<Row>>> {
        self.run_blocking(move |conn, _| {
            statements
                .iter()
                .map(|(sql, params)| query_all_on(conn, sql, params))
                .collect()
        })
        .await
    }

    /// Serialize writers across nodes: `LOCK TABLE ... IN EXCLUSIVE MODE`
    /// blocks rival commits (readers keep working) until the unit commits or
    /// rolls back. The flag also suspends per-statement auto-commit above.
    async fn begin_unit(&self) -> Result<()> {
        // Pin a session first, then advertise the unit: `run_blocking`
        // routes on the flag, so the flag must never be set while the slot
        // is empty.
        let pool = Arc::clone(&self.pool);
        let claim = pool.claim().await?;
        let unit = Arc::clone(&self.unit);
        let r = tokio::task::spawn_blocking(move || -> Result<()> {
            let (conn, permit) = pool.establish(claim)?;
            let refs: Vec<&dyn ToDbValue> = Vec::new();
            conn.execute("LOCK TABLE rine IN EXCLUSIVE MODE", &refs)
                .map_err(cvt_error)?;
            *unit
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))? =
                Some(PinnedUnit { conn, permit });
            Ok(())
        })
        .await
        .map_err(|e| Error::Backend(e.into()))?;
        if r.is_ok() {
            self.in_unit.store(true, Ordering::SeqCst);
        }
        r
    }

    async fn end_unit(&self, commit: bool) -> Result<()> {
        // Advertise the end first: stragglers route pooled from here on.
        // The slot stays pinned until the commit below completes, so the
        // session cannot be checked out mid-commit, and routing decides
        // commit behavior atomically -- late arrivals never need a flag.
        self.in_unit.store(false, Ordering::SeqCst);
        let pool = Arc::clone(&self.pool);
        let unit = Arc::clone(&self.unit);
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut guard = unit
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            if let Some(pinned) = guard.take() {
                if commit {
                    pinned.conn.commit().map_err(cvt_error)?;
                } else {
                    pinned.conn.rollback().map_err(cvt_error)?;
                }
                pool.push_idle(pinned.conn, pinned.permit);
            }
            Ok(())
        })
        .await
        .map_err(|e| Error::Backend(e.into()))?
    }
}

/// CLI configuration for the Oracle backend (`--backend oracle`).
#[derive(clap::Args, Clone, Debug)]
pub struct OracleConfig {
    /// Oracle connect string: Easy Connect (`host/service`), a full connect
    /// descriptor, or a TNS alias (resolved via TNS_ADMIN or --wallet-dir).
    #[arg(long = "oracle-connect", env = "RINE_ORACLE_CONNECT")]
    pub connect: Option<String>,
    /// Wallet directory (`tnsnames.ora` + `ewallet.pem`): used as the Oracle
    /// Net configuration directory and wallet location.
    #[arg(long = "wallet-dir", env = "RINE_WALLET_DIR")]
    pub wallet_dir: Option<PathBuf>,
    /// Wallet password for decrypting the private key in `ewallet.pem`
    /// (the password set when the wallet was downloaded).
    /// Leave empty when the key is unencrypted.
    #[arg(
        long = "wallet-password",
        default_value = "",
        env = "RINE_WALLET_PASSWORD"
    )]
    pub wallet_password: String,
    #[arg(long = "user", default_value = "", env = "RINE_ORACLE_USER")]
    pub user: String,
    #[arg(long = "password", default_value = "", env = "RINE_ORACLE_PASSWORD")]
    pub password: String,
}

/// Factory that connects with the configured credentials.
pub struct OracleFactory {
    config: OracleConfig,
}

impl OracleFactory {
    pub fn new(config: OracleConfig) -> Self {
        Self { config }
    }
}

impl BackendFactory for OracleFactory {
    fn name(&self) -> &'static str {
        "oracle"
    }

    fn build(&self) -> anyhow::Result<Arc<dyn rine_etcd::Backend>> {
        let connect = self.config.connect.clone().ok_or_else(|| {
            anyhow::anyhow!("oracle backend needs --oracle-connect (or RINE_ORACLE_CONNECT)")
        })?;
        let mut config = oracledb::Config::default()
            .set_credentials(&self.config.user, &self.config.password)
            .set_wallet_password(&self.config.wallet_password);
        if let Some(dir) = &self.config.wallet_dir {
            let dir = dir
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("wallet dir is not UTF-8"))?;
            config = config.set_config_dir(dir).set_wallet_location(dir);
        }
        let config = config.set_connect_string(&connect)?;
        let db = OracleDb::connect_with_config(config)?;
        Ok(Arc::new(crate::OracleBackend::new(Arc::new(db))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rine_store_executor::SqlValue;

    fn int(v: i64) -> SqlValue {
        SqlValue::Int(v)
    }

    #[test]
    fn group_by_sql_preserves_first_appearance_order() {
        let groups = group_by_sql(vec![
            ("UPDATE t SET a = :1".into(), vec![int(1)]),
            ("INSERT INTO t VALUES (:1)".into(), vec![int(2)]),
            ("UPDATE t SET a = :1".into(), vec![int(3)]),
        ]);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].0, "UPDATE t SET a = :1");
        assert_eq!(groups[0].1.len(), 2);
        assert_eq!(groups[1].0, "INSERT INTO t VALUES (:1)");
        assert_eq!(groups[1].1.len(), 1);
    }

    #[test]
    fn group_by_sql_handles_empty_and_singleton() {
        assert!(group_by_sql(Vec::new()).is_empty());
        let groups = group_by_sql(vec![("SELECT 1".into(), vec![int(7)])]);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].1.len(), 1);
    }
}
