//! Live [`SqlExecutor`] over rusqlite.
//!
//! The driver API is blocking, so every call runs on Tokio's blocking pool
//! via `spawn_blocking`. The connection is acquired asynchronously so queued
//! requests don't occupy blocking threads waiting for it.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use rine_etcd::{
    backend::{BackendFactory, Event, Revision},
    error::{Error, Result},
};
use rine_store_executor::{Dialect as _, Row, SqlExecutor, SqlValue, UnitToken, check_sql_key};
use rusqlite::{OptionalExtension as _, ToSql, types::ToSqlOutput};

use super::dialect::SqliteDialect;
use tokio::sync::Mutex;

/// The open commit unit's hold on `tx` plus the generation its token was
/// minted for. Separate calls (`begin_unit` sets it, `end_unit` clears it),
/// so it lives here instead of on the stack.
struct ActiveUnit {
    _guard: tokio::sync::OwnedMutexGuard<()>,
    token: UnitToken,
}

/// Live SQLite connection. `Clone` shares the same underlying connections.
#[derive(Clone)]
pub struct SqliteDb {
    conn: Arc<Mutex<rusqlite::Connection>>,
    /// Read-only connection for out-of-unit reads (file DBs only: plain
    /// paths and real-file `file:` URIs, the latter with the URI flag and
    /// `mode=ro`). Opened `SQLITE_OPEN_READ_ONLY` against the same file,
    /// after the write connection has run `tune` (so WAL recovery, if any,
    /// already happened on the writable handle). Reads ride this connection
    /// without claiming the `tx` scope, so they never wait out a writer's
    /// hold (`BEGIN`..`COMMIT` including fsync). WAL lets these reads run
    /// concurrently with the write transaction; each batch still reads
    /// inside one read transaction, so header/rows/count stay mutually
    /// consistent on committed state. Each connection has its own mutex, so
    /// reads serialize only because they share this single read connection.
    /// `None` for in-memory DBs, memory `file:` URIs, `""`, and non-UTF-8
    /// paths, where a second connection would be a second database (or a
    /// mismatched one): those keep the single-connection behavior, i.e.
    /// out-of-unit reads wait out the `tx` scope like before.
    read: Option<Arc<Mutex<rusqlite::Connection>>>,
    /// Serializes transaction scopes on the write connection: an open
    /// unit and an implicit per-batch write transaction must never overlap,
    /// or the second BEGIN fails with "cannot start a transaction within a
    /// transaction". Held across `begin_unit`..`end_unit` (via the open
    /// `ActiveUnit`) and across each implicit-transaction write batch.
    /// Statement-level ops are already exclusive through `conn`; only
    /// scopes need this. A call that carries the open unit's token skips
    /// the scope (the unit already holds it); every other *write* claims
    /// the scope, so it runs in its own transaction after the unit closes
    /// instead of joining the unit's. Out-of-unit *reads* on file DBs skip
    /// the scope and use `read` instead; on in-memory DBs they still claim
    /// it (no second connection exists).
    tx: Arc<tokio::sync::Mutex<()>>,
    /// The currently open commit unit (`None` outside units). A call joins
    /// the unit's transaction only when it presents the token minted for
    /// this unit; stale or foreign tokens fail loudly.
    unit: Arc<std::sync::Mutex<Option<ActiveUnit>>>,
    /// Generation minted for the next unit.
    next_generation: Arc<AtomicU64>,
    /// Discarded write connection: set when a unit close fails *and* the
    /// follow-up rollback fails while a transaction is still open. The
    /// single shared connection cannot be dropped-and-reopened without
    /// losing an in-memory database, so it is fenced instead — every later
    /// write/entry fails loudly and the dirty transaction is never
    /// successfully reused. The Oracle analogue drops the session instead
    /// of returning it to the pool.
    poisoned: Arc<AtomicBool>,
}

/// Percent-decode one URI component (`%XX` → byte). SQLite decodes URI
/// keys, values, and the path before interpreting them, so classification
/// must decode too — otherwise `file:y?mode=%6demory` would look like a
/// real file while the write handle opens a memory database. `+` is kept
/// literal (SQLite URI syntax has no `+`-means-space rule). `None` on a
/// malformed sequence or non-UTF-8 bytes: callers take the safe side
/// (single connection) instead of guessing.
fn percent_decode(s: &str) -> Option<String> {
    if !s.contains('%') {
        return Some(s.to_string());
    }
    fn hex_val(c: u8) -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            b'A'..=b'F' => Some(c - b'A' + 10),
            _ => None,
        }
    }
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let (Some(h), Some(l)) = (
                b.get(i + 1).copied().and_then(hex_val),
                b.get(i + 2).copied().and_then(hex_val),
            ) else {
                return None;
            };
            out.push(h << 4 | l);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The path part of a `file:` URI: text before `?` and before any `#`
/// fragment (SQLite drops the fragment, so `file:#junk` has the empty
/// path), minus an optional `//authority` prefix (an authority with no
/// `/` after it leaves an empty path — `file://`, `file://localhost`).
/// A leading `/` surviving the authority strip is kept; classification
/// only compares against `:memory:` and emptiness, so the exact absolute
/// form does not matter.
fn file_uri_path_part(rest: &str) -> &str {
    let before_frag = match rest.split_once('#') {
        Some((p, _)) => p,
        None => rest,
    };
    let before_q = match before_frag.split_once('?') {
        Some((p, _)) => p,
        None => before_frag,
    };
    match before_q.strip_prefix("//") {
        Some(h) => h.split_once('/').map(|(_, p)| p).unwrap_or(""),
        None => before_q,
    }
}

/// Classify a `file:` URI as memory (`Some(true)`) or real-file
/// (`Some(false)`); `None` when `s` is not a `file:` URI. Memory means a
/// `:memory:` path part (`file::memory:`, `file::memory:?cache=shared`,
/// also percent-encoded like `file:%3Amemory%3A`) or a `mode=memory`
/// query parameter (`file:name?mode=memory`, keys and values decoded —
/// `file:y?mode=%6demory` and `file:y?mo%64e=memory` are memory too);
/// everything else with the prefix names a real file
/// (`file:/tmp/rine.db?mode=rwc`, also `cache=shared` on a file — still
/// a file). Anything undecodable takes the safe side (single connection):
/// never a silent wrong database. The same safe side applies to URIs
/// carrying a literal `#` or `%00`: SQLite cuts the URI at a fragment
/// (`#junk` is dropped) and at a NUL byte (`%00` decodes to NUL inside
/// its component and truncates the name), and the classifier does not
/// reproduce either cut — so `file:y?mode=memory#junk` and friends take
/// the single connection instead of risking the split's file landing on
/// a different database than the write handle's. The write handle
/// (rusqlite sets `SQLITE_OPEN_URI`) interprets all of this, so the read
/// handle must either carry the URI flag too or not exist (memory kinds).
fn file_uri_is_memory(s: &str) -> Option<bool> {
    let rest = s.strip_prefix("file:")?;
    // `%00` has no cased hex digits, so one literal covers every case
    // variant; a raw NUL byte in the path string truncates the same way.
    if rest.contains('#') || rest.contains("%00") || rest.contains('\0') {
        return Some(true);
    }
    let query = match rest.split_once('?') {
        Some((_, q)) => q,
        None => "",
    };
    let path = file_uri_path_part(rest);
    let Some(path) = percent_decode(path) else {
        return Some(true);
    };
    if path == ":memory:" {
        return Some(true);
    }
    let mut memory_mode = false;
    for param in query.split('&') {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        let (Some(k), Some(v)) = (percent_decode(k), percent_decode(v)) else {
            return Some(true);
        };
        if k.eq_ignore_ascii_case("mode") && v.eq_ignore_ascii_case("memory") {
            memory_mode = true;
        }
    }
    Some(memory_mode)
}

/// Read-handle variant of a real-file `file:` URI: the access mode is
/// forced to `ro`. SQLite checks the URI mode against the open flags, so
/// a read-only open of `...?mode=rwc` (or `rw`) fails with "access mode
/// not allowed" — the write side already proved the mode works by
/// creating the file. Other parameters pass through byte-identical; the
/// mode key is compared percent-decoded (an encoded `mo%64e` is still a
/// mode and must be rewritten, or the read open would fail loudly). A URI
/// without a mode gets `mode=ro` appended.
fn read_uri_for(s: &str) -> String {
    fn is_mode_param(param: &str) -> bool {
        matches!(param.split_once('='), Some((k, _)) if percent_decode(k).is_some_and(|k| k.eq_ignore_ascii_case("mode")))
    }
    match s.split_once('?') {
        Some((head, query)) if !query.is_empty() => {
            let mut out = String::with_capacity(s.len() + 8);
            out.push_str(head);
            out.push('?');
            let mut first = true;
            let mut seen_mode = false;
            for param in query.split('&') {
                if !first {
                    out.push('&');
                }
                first = false;
                if is_mode_param(param) {
                    seen_mode = true;
                    out.push_str("mode=ro");
                } else {
                    out.push_str(param);
                }
            }
            if !seen_mode {
                out.push_str("&mode=ro");
            }
            out
        }
        _ => format!("{s}?mode=ro"),
    }
}

/// Whether a `file:` URI names the empty path once SQLite interprets
/// it: the path part (see `file_uri_path_part`), percent-decoded and cut
/// at the first NUL (SQLite truncates names there, so `file:%00junk` is
/// the empty path too). Empty-path URIs — `file:?mode=rwc`,
/// `file:?cache=shared`, `file://`, `file://localhost`, `file:%00junk`,
/// `file:#junk` — are private temporary databases like `file:`.
/// `classify_open` checks this before the raw-`#`/`%00`
/// single-connection rule, because the WAL tune would fail on a temp
/// database under Single. `false` when `s` is not a `file:` URI.
fn file_uri_path_is_empty(s: &str) -> bool {
    let Some(rest) = s.strip_prefix("file:") else {
        return false;
    };
    let path = file_uri_path_part(rest);
    let Some(decoded) = percent_decode(path) else {
        return false;
    };
    decoded.split('\0').next().is_some_and(str::is_empty)
}

/// How `open` serves a path: private temp DB (`""`, `file:`, empty-path
/// `file:` URIs), one connection with the normal `tune` (memory kinds,
/// `#`/`%00` URIs, non-UTF-8 paths), or the split (real files; `uri`
/// selects the URI flag for the read handle). Non-UTF-8 paths take the
/// single connection by mechanism, not by claim: one handle can never
/// read a different database than it writes, while a literal read handle
/// could mismatch a URI-interpreting write handle. Single-connection
/// branches wait out the `tx` scope on out-of-unit reads, like the
/// in-memory case.
enum OpenKind {
    /// Private temporary database: WAL is impossible (`journal_mode`
    /// stays `delete`), so only busy_timeout and FULL sync apply.
    Temp,
    /// One connection with the normal `tune`: `:memory:`, memory `file:`
    /// URIs, and non-UTF-8 paths (safe side).
    Single,
    /// Real database file, plain path or `file:` URI: the split.
    Split { uri: bool },
}

fn classify_open(raw: &std::ffi::OsStr) -> OpenKind {
    if raw.is_empty() {
        return OpenKind::Temp;
    }
    let Some(s) = raw.to_str() else {
        return OpenKind::Single;
    };
    match s {
        // `file:` alone is the empty path (a private temporary database);
        // `:memory:` is the shared-name memory database.
        "file:" => OpenKind::Temp,
        ":memory:" => OpenKind::Single,
        _ => {
            // An empty decoded path is a private temporary database in
            // SQLite (`file:?mode=rwc`, `file://`, `file:%00junk` whose
            // name NUL-truncates to empty, ...) — Temp before anything
            // else. The split's WAL switch would fail the open loudly
            // here, and so would Single's WAL tune on a temp database.
            if file_uri_path_is_empty(s) {
                return OpenKind::Temp;
            }
            match file_uri_is_memory(s) {
                Some(true) => OpenKind::Single,
                Some(false) => OpenKind::Split { uri: true },
                None => OpenKind::Split { uri: false },
            }
        }
    }
}

impl std::fmt::Debug for SqliteDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteDb")
            .field("in_unit", &self.unit.lock().unwrap().is_some())
            .finish_non_exhaustive()
    }
}

impl SqliteDb {
    fn new(conn: rusqlite::Connection, read: Option<rusqlite::Connection>) -> Self {
        Self {
            conn: Arc::new(Mutex::new(conn)),
            read: read.map(|c| Arc::new(Mutex::new(c))),
            tx: Arc::new(tokio::sync::Mutex::new(())),
            unit: Arc::new(std::sync::Mutex::new(None)),
            next_generation: Arc::new(AtomicU64::new(1)),
            poisoned: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Open (or create) a SQLite database. Plain paths and real-file `file:`
    /// URIs get the split (one write connection plus one read-only
    /// connection); memory databases (`:memory:`, memory `file:` URIs),
    /// `file:` URIs carrying `#` or `%00`, and non-UTF-8 paths fall back
    /// to the single connection, where out-of-unit reads wait out the
    /// `tx` scope like the in-memory case below. The empty path and
    /// empty-path `file:` URIs are private temporary databases.
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        let raw = path.as_ref().as_os_str();
        let uri = match classify_open(raw) {
            OpenKind::Temp => {
                let conn = rusqlite::Connection::open(&path)?;
                conn.busy_timeout(Duration::from_secs(30))?;
                conn.pragma_update(None, "synchronous", "FULL")?;
                return Ok(Self::new(conn, None));
            }
            OpenKind::Single => {
                let conn = rusqlite::Connection::open(&path)?;
                Self::tune(&conn)?;
                return Ok(Self::new(conn, None));
            }
            OpenKind::Split { uri } => uri,
        };
        // A failover peer may be creating or converting the same file right
        // now — notably the WAL switch, which needs EXCLUSIVE and does not
        // reliably honor the busy timeout. Retry transient locks (10s); a
        // rival startup finishes in milliseconds, so anything else failing
        // here is real and fails fast.
        //
        // For real-file `file:` URIs the read handle opens the URI with the
        // URI flag and the mode forced to `ro` (`read_uri_for`): without
        // the flag SQLite would open the URI as a literal filename —
        // failing when absent, or silently reading a different file when
        // one happens to exist — and without the `ro` rewrite its own
        // `mode=rwc`/`rw` would reject the read-only open.
        let read_uri = match (uri, raw.to_str()) {
            (true, Some(s)) => Some(read_uri_for(s)),
            _ => None,
        };
        let mut waits = 0;
        loop {
            let conn = rusqlite::Connection::open(&path)?;
            match Self::tune(&conn).and_then(|()| {
                // The read connection opens read-only, after the writable
                // handle has run `tune` (WAL recovery, if any, happens
                // there — a read-only handle cannot recover a hot WAL and
                // would fail to open until the writer has). Same PRAGMAs
                // as the write connection: busy_timeout, synchronous FULL,
                // WAL (already enabled — this only verifies the mode).
                let mut flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
                if uri {
                    flags |= rusqlite::OpenFlags::SQLITE_OPEN_URI;
                }
                let read = match read_uri.as_deref() {
                    Some(read_uri) => rusqlite::Connection::open_with_flags(read_uri, flags)?,
                    None => rusqlite::Connection::open_with_flags(&path, flags)?,
                };
                Self::tune(&read)?;
                Ok(read)
            }) {
                Ok(read) => return Ok(Self::new(conn, Some(read))),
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

    /// Open a private in-memory database (tests). Single connection: a
    /// second connection would be a second, empty database (unless both
    /// ends moved to a shared-cache URI, which would trade this wait for
    /// new shared-cache/WAL failure modes), so out-of-unit reads still
    /// wait out the `tx` scope here — documented, not fixed.
    pub fn open_in_memory() -> rusqlite::Result<Self> {
        let conn = rusqlite::Connection::open_in_memory()?;
        Self::tune(&conn)?;
        Ok(Self::new(conn, None))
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

    /// Loud refusal once the write connection has been discarded (see
    /// `end_unit`): the dirty transaction is never successfully reused.
    /// `end_unit`'s own closes run through `run_blocking` too, but they
    /// always pass: poisoning clears the unit and no new unit opens while
    /// poisoned, so a poisoned database never has an open unit to close.
    fn check_live(&self) -> Result<()> {
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(Error::Backend(
                "sqlite write connection discarded after a failed unit close; restart the process"
                    .into(),
            ));
        }
        Ok(())
    }

    async fn run_blocking<T, F>(&self, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&rusqlite::Connection) -> Result<T, rusqlite::Error> + Send + 'static,
    {
        self.check_live()?;
        Self::run_on(&self.conn, op).await
    }

    /// Whether the write connection holds no open transaction. Read after a
    /// failed `ROLLBACK` to decide reuse vs discard: autocommit means clean
    /// (nothing staged) even though the rollback errored. A failed check
    /// reads as dirty (fail closed, never reuse on doubt).
    async fn is_autocommit(&self) -> bool {
        Self::run_on(&self.conn, |conn| Ok(conn.is_autocommit()))
            .await
            .unwrap_or(false)
    }

    /// Run `op` on an arbitrary held connection (write or read).
    async fn run_on<T, F>(conn: &Arc<Mutex<rusqlite::Connection>>, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&rusqlite::Connection) -> Result<T, rusqlite::Error> + Send + 'static,
    {
        let guard = conn.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || op(&guard).map_err(cvt_error))
            .await
            .map_err(|e| Error::Backend(e.into()))?
    }

    /// Run an out-of-unit read. On file DBs this rides the read-only
    /// connection with no `tx` scope, so an open unit (or a solo fast-path
    /// hold) never delays it; on in-memory DBs there is no second
    /// connection and the read falls back to the write connection behind
    /// the caller-held scope, exactly like before.
    async fn run_read<T, F>(&self, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&rusqlite::Connection) -> Result<T, rusqlite::Error> + Send + 'static,
    {
        match &self.read {
            Some(read) => Self::run_on(read, op).await,
            None => self.run_blocking(op).await,
        }
    }

    /// Run [`commit_one`] for a single put or tombstone event. Reads the
    /// staged fields (value, create revision, lease, version) and the
    /// fetched predecessor; validation under the write scope decides
    /// between the new revision and [`Error::Conflict`]. Returns `None`
    /// without touching the database when a commit unit is already open:
    /// the group path stages there instead.
    async fn fast_commit_one(&self, event: &Event) -> Result<Option<Revision>> {
        self.check_live()?;
        // Validate before the unit check: the commit entry validates first
        // and a direct call must still refuse keys the column cannot store,
        // even when a unit is open (no silent `None` for unrepresentable
        // keys — the group path would reject them anyway).
        check_sql_key(&event.key)?;
        if self.unit.lock().unwrap().is_some() {
            return Ok(None);
        }
        let key = std::str::from_utf8(&event.key)
            .map_err(|_| Error::InvalidKey("key is not valid UTF-8".to_string()))?
            .to_owned();
        let commit = match &event.kv {
            Some(kv) => SingleCommit {
                key,
                value: Some(kv.value.to_vec()),
                deleted: event.deleted,
                expected: event.prev_kv.as_ref().map(|kv| kv.mod_revision),
                create: (kv.create_revision != event.revision).then_some(kv.create_revision),
                lease: kv.lease,
                version: kv.version,
            },
            None => SingleCommit {
                key,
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

    /// Validate unit participation: `None` never joins the unit, `Some`
    /// must be the token minted for the currently open unit.
    fn check_token(&self, unit: Option<UnitToken>) -> Result<Option<UnitToken>> {
        let Some(token) = unit else {
            return Ok(None);
        };
        let open = self.unit.lock().unwrap().as_ref().map(|u| u.token);
        match open {
            Some(open_token) if open_token == token => Ok(Some(token)),
            Some(_) => Err(Error::Backend(
                "stale unit token: the open unit is not the one that minted it".into(),
            )),
            None => Err(Error::Backend(
                "unit token presented with no commit unit open".into(),
            )),
        }
    }
}

/// True for uniqueness violations (UNIQUE or PRIMARY KEY extended codes):
/// another writer committed first → [`Error::Conflict`]. Every other
/// `SQLITE_CONSTRAINT` (foreign key, check, not null) is a caller/data bug,
/// never a writer race — mirroring Oracle, where only ORA-00001 is a
/// conflict (ORA-02290 check, ORA-02291 foreign key, ORA-01400 not null are
/// backend failures). Unknown extended codes fail closed to non-unique
/// (loud backend failure, never a retried-as-conflict write).
fn is_unique_violation(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_extended_error_code(),
        Some(code)
            if code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
                || code == rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
    )
}

/// Classify driver errors at the boundary, where the typed `rusqlite::Error`
/// is still in scope. Generic code above this layer matches the typed
/// [`Error`] variants and never parses messages:
/// - Unique `ConstraintViolation`: another writer committed first →
///   [`Error::Conflict`]; other constraints are loud [`Error::Backend`].
/// - `DatabaseBusy`/`DatabaseLocked`: transient lock conflict.
/// - Missing table / already-exists have no distinct SQLite codes, so the
///   message is inspected here (once, at the boundary) and exposed upwards
///   only as [`Error::TableMissing`] / [`Error::AlreadyExists`].
fn cvt_error(e: rusqlite::Error) -> Error {
    match e.sqlite_error_code() {
        Some(rusqlite::ErrorCode::ConstraintViolation) if is_unique_violation(&e) => {
            return Error::Conflict;
        }
        Some(rusqlite::ErrorCode::ConstraintViolation) => {
            return Error::Backend(e.to_string().into());
        }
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

/// Single-event commit unit for the solo fast paths: head plus predecessor
/// lookup, expected-revision validation, predecessor link stamp, and the
/// event row — all in one `BEGIN IMMEDIATE` unit (one fsync) instead of the
/// snapshot lookup plus batched write the guarded path needs. Out-of-unit
/// reads never join this unit's scope: on file DBs they ride the read-only
/// connection (a WAL snapshot of committed state), while on
/// single-connection DBs (in-memory, `:memory:`, empty path) they wait out
/// the hold, like before. The hold is two point lookups plus one
/// fsync — strictly shorter than the history-sized snapshot plus batched
/// write the guarded path holds the scope for, so solo latency never grows
/// with history.
///
/// Validation mirrors the Oracle `COMMIT_PUT` fast path: a predecessor that
/// moved since the caller fetched it is an [`Error::Conflict`], exactly like
/// the guarded path's unique-index backstop. Tombstones (deletes) carry no
/// value and zeroed revision bookkeeping, like `stage_events`. Point
/// lookups only — the history-sized `GROUP BY` snapshot stays on the
/// guarded path, so solo latency never grows with history.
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
        if commit.expected.is_some() {
            conn.execute(SqliteDialect::set_deleted_by_id_sql(), (new_id, previous))
                .map_err(cvt_error)?;
        }
        conn.execute(
            &SqliteDialect::insert_event_sql(),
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
            if let Err(e) = conn.execute_batch("COMMIT").map_err(cvt_error) {
                rollback_loud(conn);
                return Err(e);
            }
            Ok(fresh)
        }
        Err(e) => {
            rollback_loud(conn);
            Err(e)
        }
    }
}

/// Reuse decision after a failed unit `COMMIT` (or explicit `ROLLBACK`):
/// reuse when the follow-up rollback closed the transaction, or when the
/// connection is already back in autocommit (the commit failed with no open
/// transaction, so the follow-up rollback errors too but nothing is
/// staged). A still-open transaction on a failed rollback discards the
/// single shared connection (poisoned, never successfully reused) — the
/// SQLite analogue of dropping an Oracle session instead of returning it
/// to the pool. Pinned separately from the solo-path `rollback_loud` below
/// so a future edit to one path cannot silently change the other's
/// contract: solo callers keep best-effort cleanup with a loud stderr, unit
/// closes fence a dirty connection loudly through the API.
fn sqlite_reuse_after_failed_close(rollback_ok: bool, autocommit: bool) -> bool {
    rollback_ok || autocommit
}

/// Best-effort ROLLBACK after a failed solo `COMMIT` (or a failed solo
/// body): without it the transaction stays open and every later write
/// fails or piles onto it. A failed ROLLBACK means the connection may be
/// stuck — that is loud (stderr; this crate has no logger), while the
/// caller still reports the original failure: the write is not durable,
/// so it must not read as success.
fn rollback_loud(conn: &rusqlite::Connection) {
    if let Err(rb) = conn.execute_batch("ROLLBACK").map_err(cvt_error) {
        eprintln!(
            "rine sqlite: ROLLBACK failed ({rb:?}); the connection may hold an open transaction"
        );
    }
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

    async fn execute_batch(
        &self,
        unit: Option<UnitToken>,
        statements: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<()> {
        // Participant: the connection already holds BEGIN IMMEDIATE; run
        // the statements directly instead of nesting a second transaction.
        if self.check_token(unit)?.is_some() {
            return self
                .run_blocking(move |conn| apply_batch(conn, statements))
                .await;
        }
        // Outsider: its own transaction. The scope is claimed first, so an
        // open unit finishes (commits or rolls back) before our BEGIN, and
        // our writes are never absorbed into it.
        let _scope = self.tx.clone().lock_owned().await;
        self.run_blocking(move |conn| {
            let tx = conn.unchecked_transaction()?;
            apply_batch(&tx, statements)?;
            tx.commit()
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
        // Outsider: claim the scope first so the statement runs autocommit
        // outside any unit transaction instead of joining it (a compaction
        // delete racing a unit must survive the unit's rollback).
        let _scope = if self.check_token(unit)?.is_none() {
            Some(self.tx.clone().lock_owned().await)
        } else {
            None
        };
        self.run_blocking(move |conn| {
            let n = conn
                .prepare_cached(&sql)?
                .execute(rusqlite::params_from_iter(params.iter().map(Bind)))?;
            Ok(n as u64)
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
        // Outsider: file DBs read on the read-only connection with no
        // scope, so the read observes committed state only, never the
        // unit's staged rows, and never waits out the unit's hold. The
        // single statement is its own snapshot. In-memory DBs have no read
        // connection: claim the scope first, exactly like before.
        let outsider = self.check_token(unit)?.is_none();
        if outsider && self.read.is_some() {
            return self
                .run_read(move |conn| {
                    let mut stmt = conn.prepare_cached(&sql)?;
                    let ncols = stmt.column_count();
                    let mut rows =
                        stmt.query(rusqlite::params_from_iter(params.iter().map(Bind)))?;
                    match rows.next()? {
                        Some(row) => Ok(Some(read_row(row, ncols)?)),
                        None => Ok(None),
                    }
                })
                .await;
        }
        let _scope = if outsider {
            Some(self.tx.clone().lock_owned().await)
        } else {
            None
        };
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

    async fn query_all(
        &self,
        unit: Option<UnitToken>,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<Row>> {
        let sql = sql.to_string();
        // Outsider: file DBs read on the read-only connection with no
        // scope (see `query_row`); in-memory DBs keep the scope claim.
        let outsider = self.check_token(unit)?.is_none();
        if outsider && self.read.is_some() {
            return self.run_read(move |conn| query(conn, &sql, &params)).await;
        }
        let _scope = if outsider {
            Some(self.tx.clone().lock_owned().await)
        } else {
            None
        };
        self.run_blocking(move |conn| query(conn, &sql, &params))
            .await
    }

    async fn query_batch(
        &self,
        unit: Option<UnitToken>,
        statements: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<Vec<Vec<Row>>> {
        if self.check_token(unit)?.is_some() {
            return self
                .run_blocking(move |conn| {
                    statements
                        .iter()
                        .map(|(sql, params)| query(conn, sql, params))
                        .collect()
                })
                .await;
        }
        // Outsider: file DBs run the batch in one read transaction on the
        // read-only connection with no scope — header, rows, and count
        // stay mutually consistent on committed state (WAL snapshot), and
        // a rival unit's hold never delays them. In-memory DBs have no read
        // connection: claim the scope first, exactly like before.
        if self.read.is_some() {
            return self
                .run_read(move |conn| {
                    let tx = conn.unchecked_transaction()?;
                    let out = statements
                        .iter()
                        .map(|(sql, params)| query(&tx, sql, params))
                        .collect::<rusqlite::Result<_>>()?;
                    tx.commit()?;
                    Ok(out)
                })
                .await;
        }
        // Implicit read transaction: claim the scope first, so a rival unit
        // cannot open between our BEGIN and COMMIT, and staged rows stay
        // invisible until the unit commits.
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
    /// reads and the following writes run atomically. Readers keep working:
    /// on file DBs out-of-unit reads ride the read-only connection and
    /// never wait for this hold; on in-memory DBs they wait out the `tx`
    /// scope below like before.
    ///
    /// The `tx` scope is claimed before BEGIN and released by `end_unit`,
    /// so an implicit per-batch transaction can never slip in between and
    /// trip on a nested BEGIN. Units never nest: opening a second unit
    /// while one is open is a logic bug and fails loudly.
    async fn begin_unit(&self) -> Result<UnitToken> {
        self.check_live()?;
        let generation = self.next_generation.fetch_add(1, Ordering::SeqCst);
        let guard = self.tx.clone().lock_owned().await;
        let r = self
            .run_blocking(|conn| conn.execute_batch("BEGIN IMMEDIATE"))
            .await;
        match r {
            Ok(()) => {
                let already_open = self.unit.lock().unwrap().is_some();
                if already_open {
                    // Never happens through the store (units are driven
                    // serially), but silently orphaning the pinned unit
                    // would be worse: roll back and fail loudly.
                    let _ = self
                        .run_blocking(|conn| conn.execute_batch("ROLLBACK"))
                        .await;
                    return Err(Error::Backend("commit unit already open".into()));
                }
                let token = UnitToken::mint(generation);
                *self.unit.lock().unwrap() = Some(ActiveUnit {
                    _guard: guard,
                    token,
                });
                Ok(token)
            }
            // The guard drops here: the scope is released on failure.
            Err(e) => Err(e),
        }
    }

    async fn end_unit(&self, unit: UnitToken, commit: bool) -> Result<()> {
        let open = self.unit.lock().unwrap().as_ref().map(|u| u.token);
        match open {
            Some(open_token) if open_token == unit => {}
            Some(_) => {
                return Err(Error::Backend(
                    "stale unit token: the open unit is not the one that minted it".into(),
                ));
            }
            None => {
                return Err(Error::Backend(
                    "commit unit not open: end_unit without a matching begin_unit".into(),
                ));
            }
        }
        let sql = if commit { "COMMIT" } else { "ROLLBACK" };
        let r = self.run_blocking(move |conn| conn.execute_batch(sql)).await;
        match (commit, r) {
            (_, Ok(())) => {
                // Release the scope after the transaction is closed.
                self.unit.lock().unwrap().take();
                Ok(())
            }
            (true, Err(commit_err)) => {
                // The commit did not land: the transaction is still open,
                // and every later write would fail or pile onto it. Roll
                // back so a clean close leaves the connection reusable
                // instead of holding the failed transaction open.
                let rollback_ok = Self::run_on(&self.conn, |conn| conn.execute_batch("ROLLBACK"))
                    .await
                    .is_ok();
                // Reusable when the rollback closed the transaction, or
                // when the connection is already back in autocommit (the
                // commit failed with no open transaction, so the follow-up
                // rollback errors too but nothing is staged). Otherwise the
                // connection is discarded (poisoned): the single shared
                // connection cannot be dropped-and-reopened without losing
                // an in-memory database, and a still-open transaction must
                // never be silently reused. Either way the original commit
                // failure is loud, never a silent success.
                let clean =
                    sqlite_reuse_after_failed_close(rollback_ok, self.is_autocommit().await);
                // Release the scope after the transaction is closed.
                self.unit.lock().unwrap().take();
                if !clean {
                    self.poisoned.store(true, Ordering::SeqCst);
                }
                Err(commit_err)
            }
            (false, Err(rb_err)) => {
                // Explicit rollback failed: the same discard rule applies —
                // a still-open transaction must never be silently reused.
                let clean = self.is_autocommit().await;
                self.unit.lock().unwrap().take();
                if !clean {
                    self.poisoned.store(true, Ordering::SeqCst);
                }
                Err(rb_err)
            }
        }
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
    fn file_uri_classification_matches_sqlite_semantics() {
        assert_eq!(file_uri_is_memory("file::memory:"), Some(true));
        assert_eq!(file_uri_is_memory("file::memory:?cache=shared"), Some(true));
        assert_eq!(file_uri_is_memory("file:memdb1?mode=memory"), Some(true));
        assert_eq!(file_uri_is_memory("file:memdb1?mode=MEMORY"), Some(true));
        // Percent-encoded keys, values, and paths decode before the
        // comparison — the write handle sees the decoded database.
        assert_eq!(file_uri_is_memory("file:y?mode=%6demory"), Some(true));
        assert_eq!(file_uri_is_memory("file:y?mo%64e=memory"), Some(true));
        assert_eq!(file_uri_is_memory("file:%3Amemory%3A"), Some(true));
        // Undecodable sequences take the safe side (single connection).
        assert_eq!(file_uri_is_memory("file:y?mode=%zz"), Some(true));
        assert_eq!(file_uri_is_memory("file:%ff"), Some(true));
        assert_eq!(
            file_uri_is_memory("file:/tmp/rine.db?mode=rwc"),
            Some(false)
        );
        assert_eq!(file_uri_is_memory("file:rine.db"), Some(false));
        assert_eq!(file_uri_is_memory("file:rine.db?cache=shared"), Some(false));
        // An encoded real-file name with a real mode stays a real file.
        assert_eq!(
            file_uri_is_memory("file:/tmp/a%20b.db?mode=rwc"),
            Some(false)
        );
        assert_eq!(file_uri_is_memory("/tmp/rine.db"), None);
        assert_eq!(file_uri_is_memory(":memory:"), None);
        assert_eq!(file_uri_is_memory(""), None);
        // Fragment and NUL cuts are not reproduced: any literal `#` or
        // `%00` takes the safe side (single connection).
        assert_eq!(file_uri_is_memory("file:y?mode=memory#junk"), Some(true));
        assert_eq!(file_uri_is_memory("file:y?mode=memory%00junk"), Some(true));
        assert_eq!(file_uri_is_memory("file:y?mode%00=memory"), Some(true));
        assert_eq!(file_uri_is_memory("file::memory:#x"), Some(true));
        assert_eq!(file_uri_is_memory("file::memory:%00junk"), Some(true));
        assert_eq!(file_uri_is_memory("file:/tmp/a.db#frag"), Some(true));
        // Encoded `#` is data, not a fragment — still a real file.
        assert_eq!(
            file_uri_is_memory("file:/tmp/a%23b.db?mode=rwc"),
            Some(false)
        );
    }

    #[test]
    fn open_kind_splits_only_shared_files() {
        fn kind(s: &str) -> String {
            match classify_open(std::ffi::OsStr::new(s)) {
                OpenKind::Temp => "temp".into(),
                OpenKind::Single => "single".into(),
                OpenKind::Split { uri } => format!("split:{uri}"),
            }
        }
        assert_eq!(kind(""), "temp");
        assert_eq!(kind("file:"), "temp");
        assert_eq!(kind(":memory:"), "single");
        assert_eq!(kind("file::memory:?cache=shared"), "single");
        assert_eq!(kind("file:y?mode=%6demory"), "single");
        assert_eq!(kind("file:%3Amemory%3A"), "single");
        assert_eq!(kind("file:/tmp/rine.db?mode=rwc"), "split:true");
        assert_eq!(kind("/tmp/rine.db"), "split:false");
        // Fragment/NUL URIs take the safe side (single connection).
        assert_eq!(kind("file:y?mode=memory#junk"), "single");
        assert_eq!(kind("file:y?mode=memory%00junk"), "single");
        assert_eq!(kind("file::memory:#x"), "single");
        assert_eq!(kind("file:/tmp/a.db#frag"), "single");
        // Empty-path `file:` URIs are private temporary databases —
        // including `file:%00junk`, whose name NUL-truncates to empty
        // (Temp, not Single: the WAL tune would fail on a temp database).
        assert_eq!(kind("file:?mode=rwc"), "temp");
        assert_eq!(kind("file:?cache=shared"), "temp");
        assert_eq!(kind("file://"), "temp");
        assert_eq!(kind("file://localhost"), "temp");
        assert_eq!(kind("file:%00junk"), "temp");
        // A fragment is dropped before the path comparison: `file:#junk`
        // names the empty path (Temp), not a real file.
        assert_eq!(kind("file:#junk"), "temp");
        // Non-UTF-8 takes the single connection by mechanism (one handle
        // can never read a different database than it writes).
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            assert!(matches!(
                classify_open(std::ffi::OsStr::from_bytes(b"file:\xff")),
                OpenKind::Single
            ));
            assert!(matches!(
                classify_open(std::ffi::OsStr::from_bytes(b"/tmp/\xff.db")),
                OpenKind::Single
            ));
        }
    }

    #[test]
    fn read_uri_forces_ro_and_decodes_mode_keys() {
        assert_eq!(
            read_uri_for("file:/tmp/x.db?mode=rwc"),
            "file:/tmp/x.db?mode=ro"
        );
        assert_eq!(
            read_uri_for("file:/tmp/x.db?mo%64e=rwc&cache=private"),
            "file:/tmp/x.db?mode=ro&cache=private"
        );
        assert_eq!(
            read_uri_for("file:/tmp/x.db?cache=private"),
            "file:/tmp/x.db?cache=private&mode=ro"
        );
        assert_eq!(read_uri_for("file:/tmp/x.db"), "file:/tmp/x.db?mode=ro");
    }

    #[test]
    fn failed_close_reused_only_on_clean_rollback_or_autocommit() {
        // The reuse decision behind the failed-COMMIT path in `end_unit`:
        // a closed transaction (rollback ok) is reusable, and so is an
        // already-autocommit connection (COMMIT failed with no open
        // transaction, so the follow-up ROLLBACK errors too but nothing is
        // staged). A still-open transaction on a failed rollback discards
        // the connection — the regression pin for reuse-on-dirty-close.
        assert!(sqlite_reuse_after_failed_close(true, true));
        assert!(sqlite_reuse_after_failed_close(true, false));
        assert!(sqlite_reuse_after_failed_close(false, true));
        assert!(!sqlite_reuse_after_failed_close(false, false));
    }

    /// A discarded connection refuses new work loudly: once `end_unit` has
    /// poisoned the shared connection (failed close plus failed rollback
    /// with a transaction still open), `begin_unit` and every write entry
    /// fail instead of silently reusing the dirty transaction.
    #[tokio::test]
    async fn discarded_connection_refuses_new_work_loudly() {
        use rine_store_executor::SqlExecutor;

        let db = SqliteDb::open_in_memory().unwrap();
        db.poisoned.store(true, Ordering::SeqCst);
        for err in [
            db.begin_unit().await.unwrap_err(),
            db.execute(None, "SELECT 1", vec![]).await.unwrap_err(),
        ] {
            assert!(
                err.to_string().contains("discarded"),
                "expected the discard to surface loudly, got {err:?}"
            );
        }
    }

    /// A failed solo `COMMIT` (or body) must leave a usable connection:
    /// `rollback_loud` runs ROLLBACK best-effort and the next `BEGIN`
    /// succeeds. This pins the helper both `commit_one` arms call — not
    /// the call sites themselves (removing the call from an arm still
    /// passes this test). A real I/O `COMMIT` failure (disk full
    /// mid-fsync) is not reproduced here either.
    #[test]
    fn failed_solo_txn_leaves_a_usable_connection() {
        // Body failure: the failed statement aborts the transaction body,
        // ROLLBACK clears it, and a fresh BEGIN works.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(
            conn.execute_batch("INSERT INTO missing VALUES (1)")
                .is_err()
        );
        rollback_loud(&conn);
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        conn.execute_batch("COMMIT").unwrap();
        // COMMIT failure: with no open transaction COMMIT errors
        // deterministically; the ROLLBACK attempt (also failing, loudly)
        // must not break the connection for the next BEGIN.
        assert!(conn.execute_batch("COMMIT").is_err());
        rollback_loud(&conn);
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        conn.execute_batch("COMMIT").unwrap();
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
