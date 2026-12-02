//! Live [`SqlExecutor`] over the official `oracledb` driver.
//!
//! The driver API is blocking, so every call runs on Tokio's blocking pool
//! via `spawn_blocking`. Sessions come from the bundled `oracledb::Pool`,
//! so concurrent reads run on concurrent sessions instead of serializing
//! behind one shared connection. A commit unit (`begin_unit`..`end_unit`)
//! pins one session for its whole duration: the table lock, validation
//! reads and batched writes must share it.
//!
//! [`SqlValue`] mapping: `Int` -> NUMBER, `Str` -> VARCHAR2,
//! `Bytes` -> BLOB, `Null` -> typed BLOB NULL (the only NULL bind the backend
//! emits is the tombstone `value`).

use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use oracledb::ToDbValue;
use rine_etcd::{
    backend::{BackendFactory, Event, Revision},
    error::{Error, Result},
};
use rine_store_executor::{Row, SqlExecutor, SqlValue};

/// Pooled sessions kept warm for concurrent reads. 16 caps concurrent
/// Oracle sessions on small (XE) databases; pool exhaustion backpressures by
/// blocking checkout instead of failing. Idle sessions are pinged by the
/// driver before reuse, so a stale session is recycled instead of failing
/// the caller.
const POOL_MIN_CONNECTIONS: usize = 2;
const POOL_MAX_CONNECTIONS: usize = 16;
const POOL_PING_INTERVAL: Duration = Duration::from_secs(60);

/// Live Oracle session pool. `Clone` shares the pool and the pinned unit
/// session.
///
/// Bypass the driver's cursor cache on reads so a DROP/CREATE performed by
/// another node cannot leave this session with an invalid cursor.
#[derive(Debug)]
pub struct OracleDb {
    pool: Arc<Mutex<oracledb::Pool>>,
    /// Session pinned for the active commit unit (`None` outside units).
    /// Only ever locked inside `spawn_blocking`.
    unit: Arc<Mutex<Option<oracledb::Connection>>>,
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
        Self::connect_with_pool_config(
            oracledb::PoolConfig::default()
                .set_credentials(user, password)
                .set_connect_string(connect_string)?,
        )
    }

    /// Connect with a prebuilt pool configuration (wallets, timeouts, ...).
    /// Pool bounds and the idle ping are backend policy and always apply.
    pub fn connect_with_pool_config(
        config: oracledb::PoolConfig,
    ) -> std::result::Result<Self, oracledb::Error> {
        let this = Self::from_pool(oracledb::create_pool(
            config
                .set_min_connections(POOL_MIN_CONNECTIONS)
                .set_max_connections(POOL_MAX_CONNECTIONS)
                .set_ping_interval(Some(POOL_PING_INTERVAL)),
        )?);
        // Fail fast on unreachable DB / bad credentials, and leave one warm
        // session behind. (The mutex is fresh and unshared here: poisoning
        // is impossible.)
        drop(this.pool.lock().expect("fresh pool").acquire()?);
        // Best-effort serial warmup of the rest, like the pool's own
        // on-demand growth; misses are covered by concurrent checkouts, so
        // failures here are simply ignored.
        for _ in 1..POOL_MIN_CONNECTIONS {
            let _ = this.pool.lock().expect("fresh pool").acquire();
        }
        Ok(this)
    }

    fn from_pool(pool: oracledb::Pool) -> Self {
        Self {
            pool: Arc::new(Mutex::new(pool)),
            unit: Arc::new(Mutex::new(None)),
            in_unit: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Check out one pooled session. The pool lock is released before
    /// returning so checkouts never serialize the sessions themselves; the
    /// session returns to the pool when the caller drops it. Blocks (on a
    /// blocking thread) while the pool is exhausted or still growing.
    fn acquire(pool: &Mutex<oracledb::Pool>) -> Result<oracledb::Connection> {
        let guard = pool
            .lock()
            .map_err(|_| Error::Backend("db pool mutex poisoned".into()))?;
        guard.acquire().map_err(cvt_error)
    }

    /// Run `op` on a freshly checked-out pooled session. Shared by the fast
    /// path and the slow-path fallback so there is exactly one place that
    /// checks out, runs, and maps errors.
    fn pooled<T, F>(pool: &Arc<Mutex<oracledb::Pool>>, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&oracledb::Connection) -> std::result::Result<T, oracledb::Error>
            + Send
            + 'static,
    {
        let conn = Self::acquire(pool)?;
        op(&conn).map_err(cvt_error)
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
            return tokio::task::spawn_blocking(move || {
                Self::pooled(&pool, |conn| op(conn, false))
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
        tokio::task::spawn_blocking(move || {
            let guard = unit
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            if let Some(pinned) = guard.as_ref() {
                return op(pinned, true).map_err(cvt_error);
            }
            drop(guard);
            Self::pooled(&pool, |conn| op(conn, false))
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

fn apply_batch(
    conn: &oracledb::Connection,
    statements: Vec<(String, Vec<SqlValue>)>,
) -> std::result::Result<(), oracledb::Error> {
    for (sql, params) in statements {
        with_binds(&params, |refs| conn.execute(&sql, refs))?;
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

    async fn execute_batch(&self, statements: Vec<(String, Vec<SqlValue>)>) -> Result<()> {
        // Inside a commit unit the table lock serializes writers and the unit
        // boundary commits, so statements must not commit one by one.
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
        let unit = Arc::clone(&self.unit);
        let r = tokio::task::spawn_blocking(move || -> Result<()> {
            let conn = Self::acquire(&pool)?;
            let refs: Vec<&dyn ToDbValue> = Vec::new();
            conn.execute("LOCK TABLE rine IN EXCLUSIVE MODE", &refs)
                .map_err(cvt_error)?;
            *unit
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))? = Some(conn);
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
        // session cannot be checked out mid-commit; dropping it afterwards
        // returns it to the driver pool.
        self.in_unit.store(false, Ordering::SeqCst);
        let unit = Arc::clone(&self.unit);
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut guard = unit
                .lock()
                .map_err(|_| Error::Backend("db mutex poisoned".into()))?;
            if let Some(pinned) = guard.take() {
                if commit {
                    pinned.commit().map_err(cvt_error)?;
                } else {
                    pinned.rollback().map_err(cvt_error)?;
                }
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
        let mut config = oracledb::PoolConfig::default()
            .set_credentials(&self.config.user, &self.config.password)
            .set_wallet_password(&self.config.wallet_password);
        if let Some(dir) = &self.config.wallet_dir {
            let dir = dir
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("wallet dir is not UTF-8"))?;
            config = config.set_config_dir(dir).set_wallet_location(dir);
        }
        let config = config.set_connect_string(&connect)?;
        let db = OracleDb::connect_with_pool_config(config)?;
        Ok(Arc::new(crate::OracleBackend::new(Arc::new(db))))
    }
}
