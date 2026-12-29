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
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use oracledb::ToDbValue;
use rine_etcd::{
    backend::{BackendFactory, Event, Revision},
    error::{Error, Result},
};
use rine_store_executor::{Row, SqlExecutor, SqlValue, UnitToken, check_sql_key};

/// At most this many concurrent Oracle sessions (small-XE friendly);
/// extra checkouts wait instead of failing, which backpressures bursts.
const POOL_MAX_SESSIONS: usize = 16;
/// Hard ceiling for the `RINE_POOL_MAX_SESSIONS` measurement knob. Permits
/// bound open sessions, so an unbounded value lets a typo'd env flood XE
/// with hundreds of concurrent sessions. The default (16) and the sweep
/// point (32) sit far below this ceiling, so hitting it is operator error,
/// not tuning — hence loud refusal in [`parse_pool_max_sessions`] instead
/// of a silent clamp that would hide the typo.
const MAX_POOL_SESSIONS: usize = 64;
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

/// Parse the `RINE_POOL_MAX_SESSIONS` override: a positive integer wins,
/// anything else (unset, unparsable, zero) keeps `default`. Values above
/// [`MAX_POOL_SESSIONS`] are an error instead of flooding Oracle with
/// unbounded sessions. Pure for unit tests; the env read lives in
/// [`OracleDb::connect_with_config`], so an over-ceiling value refuses the
/// startup before any session is opened — even when the DB itself is down.
fn parse_pool_max_sessions(raw: Option<&str>, default: usize) -> Result<usize, String> {
    let parsed = raw
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(default);
    if parsed <= MAX_POOL_SESSIONS {
        Ok(parsed)
    } else {
        Err(format!(
            "RINE_POOL_MAX_SESSIONS={parsed} exceeds maximum {MAX_POOL_SESSIONS} \
             (measurement knob: default {default}; values above the ceiling are rejected, not clamped)"
        ))
    }
}

impl SessionPool {
    fn new(config: oracledb::Config, max_sessions: usize) -> Self {
        // The pool size arrives already validated (see
        // [`OracleDb::connect_with_config`]): a sweep needs no rebuild,
        // the default stays 16 (small-XE friendly), and a typo'd env falls
        // back instead of wedging the pool at zero permits — while a value
        // above 64 never reaches this constructor (see MAX_POOL_SESSIONS).
        Self {
            config,
            idle: Mutex::new(VecDeque::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(max_sessions)),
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
        // Byte-ordered key comparison must not depend on the database's
        // NLS defaults: a linguistic `NLS_SORT` would reorder `ORDER BY
        // name` versus byte order and silently scramble Range results.
        // Pinned per session (pooled sessions keep their settings), so
        // `ORDER BY name` stays a byte-order index scan on every checkout.
        // (`NLSSORT()` per query would be immune to later `ALTER SESSION`
        // too, but it defeats the index; nothing in this backend changes
        // NLS after establishment.)
        let conn = oracledb::connect(self.config.clone()).map_err(cvt_error)?;
        conn.execute(
            "ALTER SESSION SET NLS_SORT=BINARY NLS_COMP=BINARY",
            &[] as &[&dyn ToDbValue],
        )
        .map_err(cvt_error)?;
        Ok(conn)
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
/// for it and the generation its token was minted for. Returned to the idle
/// queue by `end_unit`.
#[derive(Debug)]
struct PinnedUnit {
    conn: oracledb::Connection,
    permit: tokio::sync::OwnedSemaphorePermit,
    generation: u64,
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
    /// Generation minted for the next unit. A call joins the pinned session
    /// only when it presents the token minted for the currently open unit;
    /// anything else is a stale or foreign token and fails loudly.
    next_generation: Arc<AtomicU64>,
}

impl Clone for OracleDb {
    fn clone(&self) -> Self {
        Self {
            pool: Arc::clone(&self.pool),
            unit: Arc::clone(&self.unit),
            next_generation: Arc::clone(&self.next_generation),
        }
    }
}

impl OracleDb {
    /// Connect with an Easy Connect string (`host/service`), a full connect
    /// descriptor, or a TNS alias (with `TNS_ADMIN` set or `set_config_dir`).
    pub fn connect(user: &str, password: &str, connect_string: &str) -> anyhow::Result<Self> {
        let config = oracledb::Config::default()
            .set_credentials(user, password)
            .set_connect_string(connect_string)?;
        Self::connect_with_config(config)
    }

    /// Connect with a prebuilt [`oracledb::Config`] (wallets, timeouts, ...).
    pub fn connect_with_config(config: oracledb::Config) -> anyhow::Result<Self> {
        // Measurement-knob validation first: an over-ceiling pool size
        // refuses the startup before touching the network, so the failure
        // names the operator error even when the DB itself is down.
        let max = parse_pool_max_sessions(
            std::env::var("RINE_POOL_MAX_SESSIONS").ok().as_deref(),
            POOL_MAX_SESSIONS,
        )
        .map_err(|msg| anyhow::anyhow!("{msg}"))?;
        // Fail fast on unreachable DB / bad credentials, exactly as a direct
        // connect would; the pool behind it stays empty until first use.
        let first = oracledb::connect(config.clone())?;
        let pool = Arc::new(SessionPool::new(config, max));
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
            next_generation: Arc::new(AtomicU64::new(1)),
        })
    }

    /// Pooled read-only snapshot with ORA-01466 backoff (shared by the fast
    /// path and the slow-path fallback of `query_batch`).
    async fn query_batch_snapshot(
        &self,
        statements: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<Vec<Vec<Row>>> {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let pool = Arc::clone(&self.pool);
            let claim = pool.claim().await?;
            let attempt_statements = statements.clone();
            let outcome = tokio::task::spawn_blocking(move || {
                query_batch_snapshot_once(&pool, claim, &attempt_statements)
            })
            .await
            .map_err(|e| Error::Backend(e.into()))?;
            match outcome {
                Ok(rows) => return Ok(rows),
                Err(SnapshotAttempt::Fatal(e)) => return Err(e),
                Err(SnapshotAttempt::Retry) => match snapshot_backoff(attempt) {
                    Some(delay) => {
                        tracing::warn!(
                            attempt,
                            ?delay,
                            "oracle read snapshot hit ORA-01466; retrying on a fresh snapshot"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    None => {
                        return Err(Error::Backend(
                            format!(
                                "oracle read snapshot unavailable after {MAX_SNAPSHOT_ATTEMPTS} \
                                 attempts (ORA-01466: DDL committed inside the snapshot window)"
                            )
                            .into(),
                        ));
                    }
                },
            }
        }
    }

    /// Run `op` on the unit-pinned session (`Some` token minted by this
    /// unit's `begin_unit`), or on a pooled session with its own transaction
    /// (`None`). `pinned` tells `op` whether the unit boundary will commit
    /// (skip per-statement commits then).
    ///
    /// Participation is explicit, never inferred: a call with `None` always
    /// takes a pooled session even while a unit is open, so an outsider can
    /// neither observe staged rows nor be absorbed into a unit that later
    /// rolls back — and a pooled checkout never blocks the unit's commit.
    /// A `Some` token must match the currently open unit's generation;
    /// stale or foreign tokens (including reuse after `end_unit`) fail
    /// loudly instead of silently joining the wrong transaction.
    async fn run_blocking<T, F>(&self, unit: Option<UnitToken>, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&oracledb::Connection, bool) -> std::result::Result<T, oracledb::Error>
            + Send
            + 'static,
    {
        // Outsider: always a pooled session with its own transaction, even
        // while a unit is open.
        let Some(token) = unit else {
            let pool = Arc::clone(&self.pool);
            let claim = pool.claim().await?;
            return tokio::task::spawn_blocking(move || {
                let (conn, permit) = pool.establish(claim)?;
                let result = op(&conn, false);
                pool.settle(conn, permit, result)
            })
            .await
            .map_err(|e| Error::Backend(e.into()))?;
        };
        // Participant: the pinned session, validated under the slot lock
        // and held across the op so `end_unit` cannot take the session
        // mid-operation.
        let unit_slot = Arc::clone(&self.unit);
        tokio::task::spawn_blocking(move || {
            let guard = unit_slot
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            match guard.as_ref() {
                Some(pinned) if pinned.generation == token.generation() => {
                    op(&pinned.conn, true).map_err(cvt_error)
                }
                Some(_) => Err(Error::Backend(
                    "stale unit token: the open unit is not the one that minted it".into(),
                )),
                None => Err(Error::Backend(
                    "unit token presented with no commit unit open".into(),
                )),
            }
        })
        .await
        .map_err(|e| Error::Backend(e.into()))?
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

/// Read-only snapshot attempts before giving up: DDL commits carry
/// second-granularity timestamps, so a fresh snapshot can still collide with
/// a DDL from the same second — spacing retries past one second lets the DDL
/// age out. Worst case a read stalls ~6.5s after neighbouring DDL
/// (steady-state apiserver traffic never DDLs, so this only bites schema
/// converges and upgrades); exhaustion is a loud backend error, never a
/// silently inconsistent read.
const MAX_SNAPSHOT_ATTEMPTS: u32 = 4;

/// Backoff between snapshot attempts (1-based): every sleep exceeds one
/// second so a same-second DDL timestamp cannot collide twice in a row.
/// `None` past the last attempt: the caller fails loudly instead of
/// retrying forever.
fn snapshot_backoff(attempt: u32) -> Option<Duration> {
    match attempt {
        1 => Some(Duration::from_millis(1500)),
        2 => Some(Duration::from_secs(2)),
        3 => Some(Duration::from_secs(3)),
        _ => None,
    }
}

/// Outcome of one snapshot attempt: success, a retryable ORA-01466
/// collision (DDL committed inside the snapshot window), or a hard failure.
/// The distinction is made here, where the driver error code is still in
/// scope — generic code above never parses messages.
enum SnapshotAttempt {
    Retry,
    Fatal(Error),
}

/// Recycle decision for a session whose read attempt failed: reuse it only
/// when the session is alive *and* its transaction closed cleanly. A failed
/// close leaves the transaction state unknown (the rollback may have died
/// mid-flight), so the session — with its permit — drops instead of
/// returning to the pool. Every failed-read settle path funnels through
/// this decision so a future edit cannot silently reintroduce
/// reuse-on-dirty-close.
fn reuse_after_failed_read(session_dead: bool, close_ok: bool) -> bool {
    !session_dead && close_ok
}

/// Recycle decision for a session whose commit-unit `COMMIT` failed: reuse
/// it only when the session is alive *and* the follow-up `ROLLBACK` closed
/// the transaction cleanly. A failed rollback leaves the transaction state
/// unknown, so the session — with its permit — drops instead of returning
/// to the pool, exactly like the failed-read path. Pinned separately from
/// [`reuse_after_failed_read`] so a future edit to one path cannot silently
/// change the other's contract. The original commit error is always
/// reported loudly; the rollback outcome only decides reuse, never success.
fn reuse_after_failed_commit(session_dead: bool, rollback_ok: bool) -> bool {
    !session_dead && rollback_ok
}

/// One read-only snapshot (blocking): `SET TRANSACTION READ ONLY`, then
/// every statement on the same session, so the whole batch observes one SCN
/// no matter how many rival nodes commit in between. ORA-01466 means a DDL
/// committed inside the snapshot window — roll back and let the caller retry
/// on a fresh snapshot. Any other failure ends the attempt; the session
/// returns to the pool only when the transaction closed cleanly, otherwise
/// it is dropped so no dirty session is ever reused.
fn query_batch_snapshot_once(
    pool: &SessionPool,
    claim: Claim,
    statements: &[(String, Vec<SqlValue>)],
) -> Result<Vec<Vec<Row>>, SnapshotAttempt> {
    let (conn, permit) = pool.establish(claim).map_err(SnapshotAttempt::Fatal)?;
    let empty: Vec<&dyn ToDbValue> = Vec::new();
    match conn.execute("SET TRANSACTION READ ONLY", &empty) {
        Ok(_) => {}
        Err(e) if e.db_error_code() == Some(1466) => {
            // No transaction started; the session is clean.
            pool.push_idle(conn, permit);
            return Err(SnapshotAttempt::Retry);
        }
        Err(e) => {
            let dead = is_session_dead(&e);
            let err = cvt_error(e);
            if !dead {
                pool.push_idle(conn, permit);
            }
            return Err(SnapshotAttempt::Fatal(err));
        }
    }
    let mut out = Vec::with_capacity(statements.len());
    for (sql, params) in statements {
        match query_all_on(&conn, sql, params) {
            Ok(rows) => out.push(rows),
            Err(e) if e.db_error_code() == Some(1466) => {
                // End the poisoned snapshot, then retry fresh. A failed
                // rollback leaves the session unusable: drop it with the
                // connection instead of returning it to the pool.
                if conn.rollback().is_err() {
                    return Err(SnapshotAttempt::Retry);
                }
                pool.push_idle(conn, permit);
                return Err(SnapshotAttempt::Retry);
            }
            Err(e) => {
                let dead = is_session_dead(&e);
                let err = cvt_error(e);
                let closed = conn.rollback().is_ok();
                if reuse_after_failed_read(dead, closed) {
                    pool.push_idle(conn, permit);
                }
                // Otherwise the session (with its permit) drops here: a
                // failed close leaves the transaction state unknown, so the
                // session is never reused.
                return Err(SnapshotAttempt::Fatal(err));
            }
        }
    }
    // Success: the read-only transaction must end before the session is
    // reused (a leftover open transaction would break the next
    // `SET TRANSACTION`). A failed close drops the session.
    if conn.rollback().is_err() {
        return Err(SnapshotAttempt::Fatal(Error::Backend(
            "read snapshot close failed; session dropped".into(),
        )));
    }
    pool.push_idle(conn, permit);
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

// Tombstone twin of `COMMIT_PUT`: same lock, head/predecessor lookup,
// expected-revision validation, link stamp, and event row — but a delete
// carries no value and zeroed bookkeeping, exactly like the guarded path's
// `stage_events` for `kv: None`. An absent key (no predecessor, none
// expected) stores the tombstone against `prev_id = 0`, again like the
// guarded path; callers that need a no-op check existence first.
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

#[async_trait]
impl SqlExecutor for OracleDb {
    /// No fast lane on Oracle (TASK-14, conclusion (c): undecided in XE,
    /// 2-roundtrip kept provisionally). The shared one-unit override
    /// costs a fetch plus a commit unit (four or more pooled-session
    /// round trips), while the normal solo path serves the same write
    /// in two round trips by count (KV prefetch list read plus one
    /// `COMMIT_PUT`/`COMMIT_DEL` round trip, which revalidates the
    /// predecessor inside the same PL/SQL). The fetch's *time* share,
    /// however, is unmeasured — only the 1-of-2 roundtrip-count ratio is
    /// known — and XE perf-compare (end-to-end ops/s only, XE single-run
    /// noise up to ±50%) cannot separate it: three same-code XE runs
    /// moved Oracle DeleteSeq by +5.5% / +4.9% / -0.3%, wider than any
    /// fetch-elimination signal a 1-roundtrip path could claim (upper
    /// bound: removing 1 of 2 round trips, i.e. at most ~2x on the write
    /// path, less any PL/SQL growth). A second unconditional PL/SQL path
    /// (`COMMIT_PUT_ONE` shape) would duplicate the
    /// predecessor/lease/conflict semantics and dual-manage the solo
    /// route for a gain XE cannot resolve, so the KV layer keeps the
    /// existing route for now — a provisional hold, not a decided
    /// optimum. Retrigger with (i) a production-representative Oracle
    /// measurement showing fetch dominance beyond the XE noise band, or
    /// — without production Oracle — (ii) instrumented fetch-vs-commit
    /// timing, or (iii) a round-trip calibration run bounding the
    /// per-round cost against the noise floor.
    fn supports_fast_one(&self) -> bool {
        false
    }

    async fn try_commit_put(&self, event: &Event) -> Result<Option<Revision>> {
        // Unit driver, not participant: the PL/SQL block opens, commits, and
        // rolls back its own transaction, so it always rides a pooled
        // session (`None`) even when another unit is open elsewhere.
        let Some(kv) = event
            .kv
            .as_ref()
            .filter(|kv| (1..=2000).contains(&kv.value.len()))
        else {
            return Ok(None);
        };
        // Defensive: the commit entry validates first, but a direct call
        // must still refuse keys the VARCHAR2(630) column cannot store.
        check_sql_key(&event.key)?;
        let key = std::str::from_utf8(&event.key)
            .map_err(|_| Error::InvalidKey("key is not valid UTF-8".to_string()))?
            .to_owned();
        let value = kv.value.clone();
        let expected = event.prev_kv.as_ref().map(|kv| kv.mod_revision);
        let create = (kv.create_revision != event.revision).then_some(kv.create_revision);
        let (lease, version) = (kv.lease, kv.version);
        let fresh = self
            .run_blocking(None, move |conn, _| {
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
        // Unit driver, not participant: like `COMMIT_PUT`, the PL/SQL block
        // opens, commits, and rolls back its own transaction, so it always
        // rides a pooled session (`None`) even when another unit is open
        // elsewhere. The commit entry point validates keys first, and the
        // conversion below re-checks explicitly instead of mangling them.
        if !event.deleted || event.kv.is_some() {
            return Ok(None);
        }
        // Defensive, like `try_commit_put`: the commit entry validates
        // first, but a direct call must still refuse unrepresentable keys.
        check_sql_key(&event.key)?;
        let key = std::str::from_utf8(&event.key)
            .map_err(|_| Error::InvalidKey("key is not valid UTF-8".to_string()))?;
        let key = key.to_owned();
        let expected = event.prev_kv.as_ref().map(|kv| kv.mod_revision);
        let fresh = self
            .run_blocking(None, move |conn, _| {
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

    async fn execute_batch(
        &self,
        unit: Option<UnitToken>,
        statements: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<()> {
        // `Some` rides the unit (the boundary commits); `None` commits (or
        // rolls back) its own transaction here, even while a unit is open.
        self.run_blocking(unit, move |conn, pinned| {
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

    async fn execute(
        &self,
        unit: Option<UnitToken>,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<u64> {
        let sql = sql.to_string();
        self.run_blocking(unit, move |conn, pinned| {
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

    async fn query_row(
        &self,
        unit: Option<UnitToken>,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Option<Row>> {
        let sql = sql.to_string();
        self.run_blocking(unit, move |conn, _| {
            let stmt = conn.statement(&sql)?.exclude_from_cache().build()?;
            with_binds(&params, |refs| match stmt.query_row(refs) {
                Ok(row) => read_row(&row).map(Some),
                Err(e) if is_no_data(&e) => Ok(None),
                Err(e) => Err(e),
            })
        })
        .await
    }

    async fn query_all(
        &self,
        unit: Option<UnitToken>,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<Row>> {
        let sql = sql.to_string();
        self.run_blocking(unit, move |conn, _| query_all_on(conn, &sql, &params))
            .await
    }

    /// Run related reads under one read-only snapshot on a pooled session.
    ///
    /// `SET TRANSACTION READ ONLY` pins one SCN for the whole batch, so
    /// rival nodes committing mid-batch cannot skew header/rows/count — no
    /// caller-side exclusion needed. ORA-01466 (DDL committed inside the
    /// snapshot window) retries on a fresh snapshot with second-plus
    /// backoff; exhaustion is a loud backend error (gRPC Internal), never a
    /// silently inconsistent read. A call carrying this unit's token rides
    /// the unit-pinned session instead: the unit holds
    /// `LOCK TABLE rine IN EXCLUSIVE MODE`, so no rival writer exists at
    /// all and no separate snapshot is needed.
    async fn query_batch(
        &self,
        unit: Option<UnitToken>,
        statements: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<Vec<Vec<Row>>> {
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        // Outsider: always a fresh pooled snapshot, even while a unit is
        // open — staged rows stay invisible until the unit commits.
        let Some(token) = unit else {
            return self.query_batch_snapshot(statements).await;
        };
        // Participant: the pinned session, validated under the slot lock
        // and held across the batch so `end_unit` cannot take the session
        // mid-operation. A stale or foreign token fails loudly instead of
        // silently reading the wrong transaction.
        let unit_slot = Arc::clone(&self.unit);
        tokio::task::spawn_blocking(move || {
            let guard = unit_slot
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            let Some(pinned) = guard.as_ref() else {
                return Err(Error::Backend(
                    "unit token presented with no commit unit open".into(),
                ));
            };
            if pinned.generation != token.generation() {
                return Err(Error::Backend(
                    "stale unit token: the open unit is not the one that minted it".into(),
                ));
            }
            // The table lock excludes rival commits, so no separate
            // snapshot is needed; a DDL landing exactly here surfaces as a
            // loud 01466 instead of risking the unit's staged writes with a
            // rollback.
            statements
                .iter()
                .map(|(sql, params)| query_all_on(&pinned.conn, sql, params))
                .collect::<std::result::Result<_, _>>()
                .map_err(cvt_error)
        })
        .await
        .map_err(|e| Error::Backend(e.into()))?
    }

    /// Serialize writers across nodes: `LOCK TABLE ... IN EXCLUSIVE MODE`
    /// blocks rival commits (readers keep working) until the unit commits or
    /// rolls back. Units never nest: opening a second unit while one is open
    /// is a logic bug and fails loudly instead of orphaning the pinned
    /// session.
    async fn begin_unit(&self) -> Result<UnitToken> {
        let generation = self.next_generation.fetch_add(1, Ordering::SeqCst);
        let pool = Arc::clone(&self.pool);
        let claim = pool.claim().await?;
        let unit = Arc::clone(&self.unit);
        tokio::task::spawn_blocking(move || -> Result<UnitToken> {
            let (conn, permit) = pool.establish(claim)?;
            let mut guard = unit
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            if guard.is_some() {
                return Err(Error::Backend("commit unit already open".into()));
            }
            let refs: Vec<&dyn ToDbValue> = Vec::new();
            conn.execute("LOCK TABLE rine IN EXCLUSIVE MODE", &refs)
                .map_err(cvt_error)?;
            *guard = Some(PinnedUnit {
                conn,
                permit,
                generation,
            });
            Ok(UnitToken::mint(generation))
        })
        .await
        .map_err(|e| Error::Backend(e.into()))?
    }

    async fn end_unit(&self, unit: UnitToken, commit: bool) -> Result<()> {
        let pool = Arc::clone(&self.pool);
        let unit_slot = Arc::clone(&self.unit);
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut guard = unit_slot
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            let Some(pinned) = guard.take() else {
                return Err(Error::Backend(
                    "commit unit not open: end_unit without a matching begin_unit".into(),
                ));
            };
            if pinned.generation != unit.generation() {
                // Wrong unit: the session belongs to a different unit, so
                // put it back and fail loudly instead of committing or
                // rolling back someone else's staged writes.
                *guard = Some(pinned);
                return Err(Error::Backend(
                    "stale unit token: the open unit is not the one that minted it".into(),
                ));
            }
            if commit {
                match pinned.conn.commit() {
                    Ok(()) => {
                        pool.push_idle(pinned.conn, pinned.permit);
                        Ok(())
                    }
                    Err(commit_db_err) => {
                        // The commit did not land: roll back so a live
                        // session returns to the pool in a reusable state
                        // instead of holding the failed transaction open.
                        // The dead flag comes from the driver error before
                        // conversion (cvt_error drops the ORA code).
                        let dead = is_session_dead(&commit_db_err);
                        let commit_err = cvt_error(commit_db_err);
                        let rollback_ok = pinned.conn.rollback().is_ok();
                        if reuse_after_failed_commit(dead, rollback_ok) {
                            pool.push_idle(pinned.conn, pinned.permit);
                        }
                        // Otherwise the session (with its permit) drops
                        // here and the next checkout opens a fresh one.
                        // Either way the original commit failure is loud.
                        Err(commit_err)
                    }
                }
            } else {
                pinned.conn.rollback().map_err(cvt_error)?;
                pool.push_idle(pinned.conn, pinned.permit);
                Ok(())
            }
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
    fn snapshot_retry_uses_second_plus_backoff_then_gives_up() {
        // DDL timestamps are second-granular: every sleep must exceed one
        // second, and the attempts must be bounded.
        assert_eq!(MAX_SNAPSHOT_ATTEMPTS, 4);
        for attempt in 1..=3u32 {
            let delay = snapshot_backoff(attempt).expect("attempts 1-3 retry");
            assert!(
                delay > Duration::from_secs(1),
                "attempt {attempt} sleeps {delay:?}, must exceed 1s"
            );
        }
        assert_eq!(snapshot_backoff(4), None);
        assert_eq!(snapshot_backoff(99), None);
    }

    #[test]
    fn pool_max_sessions_override_parses_positive_ints_only() {
        // The measurement knob: a positive integer wins, anything else
        // keeps the default — a typo'd env must never wedge the pool at
        // zero permits.
        assert_eq!(parse_pool_max_sessions(None, 16), Ok(16));
        assert_eq!(parse_pool_max_sessions(Some("32"), 16), Ok(32));
        assert_eq!(parse_pool_max_sessions(Some("1"), 16), Ok(1));
        assert_eq!(parse_pool_max_sessions(Some("64"), 16), Ok(64));
        assert_eq!(parse_pool_max_sessions(Some("0"), 16), Ok(16));
        assert_eq!(parse_pool_max_sessions(Some("lots"), 16), Ok(16));
        assert_eq!(parse_pool_max_sessions(Some(""), 16), Ok(16));
    }

    #[test]
    fn pool_max_sessions_override_rejects_values_above_the_ceiling() {
        // Loud refusal, not a silent clamp: hundreds of sessions would
        // flood small XE, so operator error must surface as an error the
        // startup propagates — even before any DB round trip.
        // (Before the fix this panicked via assert! after connecting.)
        let err = parse_pool_max_sessions(Some("65"), 16).expect_err("65 must exceed the ceiling");
        assert!(err.contains("exceeds maximum"), "unexpected: {err}");
    }

    #[test]
    fn pool_max_sessions_override_rejects_huge_values() {
        // The unbounded-knob failure mode from the review: a typo with
        // several zeros must not widen the pool without bound.
        let err = parse_pool_max_sessions(Some("1000000"), 16)
            .expect_err("1000000 must exceed the ceiling");
        assert!(err.contains("exceeds maximum"), "unexpected: {err}");
    }

    #[test]
    fn failed_commit_session_reused_only_on_clean_rollback() {
        // The recycle decision behind the failed-COMMIT path in `end_unit`:
        // a live session whose follow-up ROLLBACK closed the transaction is
        // the only reusable case. A failed rollback drops the session even
        // when it looks alive — the regression pin for reuse-on-dirty-close
        // after a failed commit (a dead session drops either way).
        assert!(reuse_after_failed_commit(false, true));
        assert!(!reuse_after_failed_commit(false, false));
        assert!(!reuse_after_failed_commit(true, true));
        assert!(!reuse_after_failed_commit(true, false));
    }

    #[test]
    fn failed_read_session_reused_only_on_clean_close() {
        // The recycle decision behind every failed-read settle path: a live
        // session whose transaction closed cleanly is the only reusable
        // case. A failed close drops the session even when it looks alive —
        // this is the regression pin for reuse-on-dirty-close (rollback
        // failures used to be ignored and the session returned to the pool).
        assert!(reuse_after_failed_read(false, true));
        assert!(!reuse_after_failed_read(false, false));
        assert!(!reuse_after_failed_read(true, true));
        assert!(!reuse_after_failed_read(true, false));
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
