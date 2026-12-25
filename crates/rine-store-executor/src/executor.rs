//! SQL execution abstraction for one database session.

use async_trait::async_trait;
use rine_etcd::{
    backend::{Event, Revision},
    error::{Error, Result},
};

/// Bound parameter values. Oracle NUMBER maps to `Int`, VARCHAR2 to `Str`,
/// BLOB/RAW to `Bytes`.
#[derive(Debug, Clone)]
pub enum SqlValue {
    Int(i64),
    Str(String),
    Bytes(Vec<u8>),
    Null,
}

/// A result row: positional column values in SELECT order.
#[derive(Debug, Clone)]
pub struct Row {
    pub values: Vec<SqlValue>,
}

impl Row {
    pub fn get_int(&self, i: usize) -> Result<i64> {
        match self.values.get(i) {
            Some(SqlValue::Int(v)) => Ok(*v),
            Some(v) => Err(Error::Backend(
                format!("column {i} is not a number: {v:?}").into(),
            )),
            None => Err(Error::Backend(format!("missing column {i}").into())),
        }
    }

    pub fn get_str(&self, i: usize) -> Result<String> {
        match self.values.get(i) {
            Some(SqlValue::Str(s)) => Ok(s.clone()),
            Some(v) => Err(Error::Backend(
                format!("column {i} is not a string: {v:?}").into(),
            )),
            None => Err(Error::Backend(format!("missing column {i}").into())),
        }
    }

    pub fn get_bytes(&self, i: usize) -> Result<Vec<u8>> {
        match self.values.get(i) {
            Some(SqlValue::Bytes(b)) => Ok(b.clone()),
            Some(SqlValue::Null) => Ok(Vec::new()),
            Some(v) => Err(Error::Backend(
                format!("column {i} is not bytes: {v:?}").into(),
            )),
            None => Err(Error::Backend(format!("missing column {i}").into())),
        }
    }

    pub fn is_null(&self, i: usize) -> bool {
        matches!(self.values.get(i), Some(SqlValue::Null))
    }
}

/// Proof of commit-unit participation, minted by
/// [`begin_unit`](SqlExecutor::begin_unit).
///
/// Every executor call that belongs to an open commit unit carries the token
/// the unit's driver received; every other call passes `None`. The executor
/// validates the token against the currently open unit and rejects stale or
/// foreign tokens loudly instead of silently joining the wrong transaction.
/// A call with `None` never touches the unit's session or transaction — even
/// while the unit is open — so a concurrent List, event read, or compaction
/// delete can neither observe uncommitted staged rows nor be absorbed into a
/// unit that later rolls back. `end_unit` consumes the unit; the token must
/// not be reused afterwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnitToken {
    generation: u64,
}

impl UnitToken {
    /// Mint a token for `generation`. Executors only: the generation must
    /// be the one stored alongside the currently open unit.
    pub fn mint(generation: u64) -> Self {
        Self { generation }
    }

    /// The generation this token was minted for. Executors only.
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

#[async_trait]
pub trait SqlExecutor: Send + Sync {
    /// Optional durable single-Put path. Defaults to `None` (unsupported):
    /// an implementation must validate the predecessor under the same
    /// cross-node lock used by normal commits. A stale predecessor (live
    /// revision moved since the caller fetched it) is an
    /// [`crate::error::Error::Conflict`], exactly like the guarded path's
    /// unique-index backstop. The commit entry validates keys first, but
    /// implementations re-validate defensively so direct calls stay safe.
    async fn try_commit_put(&self, _event: &Event) -> Result<Option<Revision>> {
        Ok(None)
    }

    /// Optional durable single-delete path, mirroring
    /// [`try_commit_put`](Self::try_commit_put): one commit unit that
    /// validates the predecessor, stamps the live row deleted, and appends
    /// the tombstone. A stale predecessor is an
    /// [`crate::error::Error::Conflict`], exactly like the guarded path.
    /// Defaults to `None` (unsupported); the guarded path covers deletes
    /// then. Key validation mirrors `try_commit_put`: the commit entry
    /// validates first, implementations re-validate defensively.
    async fn try_commit_delete(&self, _event: &Event) -> Result<Option<Revision>> {
        Ok(None)
    }

    /// Whether the backend's unary fast lane (`put_one`/`delete_one`)
    /// beats its own solo path. The shared one-unit override costs one
    /// fetch plus one commit unit; backends whose solo commit already
    /// runs in one server round trip (Oracle's `COMMIT_PUT`/`COMMIT_DEL`,
    /// reached through the normal solo path) lose round trips through
    /// the override and must return `false` so the KV layer keeps the
    /// existing route. Defaults to `true`.
    fn supports_fast_one(&self) -> bool {
        true
    }

    /// Run INSERT/UPDATE/DELETE/MERGE. Returns affected rows.
    ///
    /// `unit` is `Some` only for calls participating in the open commit
    /// unit; anything else (including compaction deletes racing a unit)
    /// passes `None` and runs in its own session/transaction, so it is
    /// never absorbed into a unit that may roll back.
    async fn execute(
        &self,
        unit: Option<UnitToken>,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<u64>;
    /// Execute all statements in one database transaction.
    ///
    /// Same participation rule as [`execute`](Self::execute): `Some` joins
    /// the open unit, `None` commits in its own transaction.
    async fn execute_batch(
        &self,
        unit: Option<UnitToken>,
        statements: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<()>;
    /// Run SELECT expecting zero or one row.
    ///
    /// Same participation rule as [`execute`](Self::execute): `Some`
    /// observes the unit's staged writes, `None` observes only committed
    /// state and never blocks the unit's commit.
    async fn query_row(
        &self,
        unit: Option<UnitToken>,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Option<Row>>;
    /// Run SELECT returning all rows.
    ///
    /// Same participation rule as [`execute`](Self::execute).
    async fn query_all(
        &self,
        unit: Option<UnitToken>,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<Row>>;
    /// Run related reads together under one read snapshot.
    ///
    /// The contract is read-only *and* snapshot-consistent: every statement
    /// in the batch must observe the same committed state, so header,
    /// rows, and count (or watermarks and body) can never straddle a rival
    /// commit — on any node, with any number of readers. Implementations
    /// must not accept writes through this path. Oracle pins one SCN with
    /// `SET TRANSACTION READ ONLY` (plus ORA-01466 backoff); SQLite wraps
    /// the batch in one read transaction.
    ///
    /// Same participation rule as [`execute`](Self::execute): `Some`
    /// observes the unit's staged writes (the unit's table lock already
    /// excludes rival writers, so no separate snapshot is needed); `None`
    /// always takes a fresh snapshot and never touches the unit's session.
    async fn query_batch(
        &self,
        unit: Option<UnitToken>,
        statements: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<Vec<Vec<Row>>>;

    /// Open a commit unit: serialize writers across nodes until
    /// [`end_unit`](Self::end_unit). Validation reads and batched writes
    /// issued between the two — all carrying the returned token — run
    /// atomically. Opening a second unit while one is open is a logic bug
    /// and fails loudly; units never nest.
    async fn begin_unit(&self) -> Result<UnitToken>;

    /// Close the commit unit opened by [`begin_unit`](Self::begin_unit).
    /// `commit == true` makes the unit's writes durable, `false` rolls back
    /// everything (including nothing, when validation rejected the batch).
    /// The token must be the one `begin_unit` returned; anything else
    /// (including a token from an already-closed unit) fails loudly.
    async fn end_unit(&self, unit: UnitToken, _commit: bool) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_getters() {
        let r = Row {
            values: vec![
                SqlValue::Int(7),
                SqlValue::Str("k".into()),
                SqlValue::Bytes(vec![1, 2]),
                SqlValue::Null,
            ],
        };
        assert_eq!(r.get_int(0).unwrap(), 7);
        assert_eq!(r.get_str(1).unwrap(), "k");
        assert_eq!(r.get_bytes(2).unwrap(), vec![1, 2]);
        assert!(r.is_null(3));
        assert!(!r.is_null(9));
        assert!(r.get_int(1).is_err());
        assert!(r.get_int(9).is_err());
        assert!(r.get_str(0).is_err());
        assert!(r.get_str(9).is_err());
        assert!(r.get_bytes(0).is_err());
        assert!(r.get_bytes(9).is_err());
    }
}
