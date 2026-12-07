//! SQL execution abstraction for one database session.

use async_trait::async_trait;
use bytes::Bytes;
use rine_etcd::{
    backend::{Event, KeyValue, Revision},
    error::{Error, Result},
};

/// Length-prefixed key names (`u32 BE length` + bytes, concatenated):
/// one BLOB column holds the attached set on both dialects. Shared by the
/// executor backends (lease attach/detach inside commit units included).
pub fn encode_lease_keys(keys: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for key in keys {
        out.extend_from_slice(&(key.len() as u32).to_be_bytes());
        out.extend_from_slice(key);
    }
    out
}

/// Decode [`encode_lease_keys`]. A truncated blob is a backend error, never
/// silently accepted.
pub fn decode_lease_keys(mut blob: &[u8]) -> Result<Vec<Vec<u8>>> {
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

/// Bound parameter values. Oracle NUMBER maps to `Int`, VARCHAR2 to `Str`,
/// BLOB/RAW to `Bytes`.
#[derive(Debug, Clone)]
pub enum SqlValue {
    Int(i64),
    Str(String),
    Bytes(Vec<u8>),
    Null,
}

/// Unconditional single-key write for [`SqlExecutor::put_one`]: puts carry
/// `Some(value)`, deletes carry `None` with `deleted` set. The lease and
/// ignore flags resolve against the in-unit predecessor; `need_prev_value`
/// asks for the full predecessor row (response `--prev-kv` or live watchers
/// needing `PrevKv`).
#[derive(Debug, Clone)]
pub struct PutOneIntent {
    pub key: Bytes,
    pub value: Option<Bytes>,
    pub deleted: bool,
    pub lease: i64,
    pub ignore_value: bool,
    pub ignore_lease: bool,
    pub want_prev: bool,
    pub need_prev_value: bool,
}

/// Outcome of [`SqlExecutor::put_one`]: the assigned revision (or the
/// current one for a missing-key delete no-op), the full predecessor when it
/// existed and its value was requested, whether it existed, its lease (for
/// detach bookkeeping even when the value was not fetched), and the new row
/// state (absent for tombstones).
#[derive(Debug, Clone)]
pub struct PutOneOutcome {
    pub revision: Revision,
    pub prev_kv: Option<KeyValue>,
    pub prev_existed: bool,
    pub old_lease: i64,
    pub kv: Option<KeyValue>,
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

/// Shared column mapping for the `rine` row layout (id, name, created,
/// deleted, create_revision, prev_revision, lease, version, value): used by
/// backends converting predecessor/event rows without duplicating the
/// layout. Only live rows (deleted = 0) convert; tombstones carry no `kv`.
pub fn kv_from_row(row: &Row) -> Result<KeyValue> {
    Ok(KeyValue {
        key: Bytes::from(row.get_str(1)?.into_bytes()),
        value: Bytes::from(row.get_bytes(8)?),
        create_revision: row.get_int(4)?,
        mod_revision: row.get_int(2)?,
        version: row.get_int(7)?,
        lease: row.get_int(6)?,
    })
}

#[async_trait]
pub trait SqlExecutor: Send + Sync {
    /// Optional durable single-Put path. Defaults to `None` (unsupported):
    /// an implementation must validate the predecessor under the same
    /// cross-node lock used by normal commits. A stale predecessor
    /// (live revision moved since the caller fetched it) is a
    /// [`crate::error::Error::Conflict`], exactly like the guarded path's
    /// unique-index backstop.
    async fn try_commit_put(&self, _event: &Event) -> Result<Option<Revision>> {
        Ok(None)
    }

    /// Optional durable single-delete path, mirroring
    /// [`try_commit_put`](Self::try_commit_put): one commit unit that
    /// validates the predecessor, marks the live row deleted, and appends
    /// the tombstone. Defaults to `None` (unsupported); the guarded path
    /// covers deletes then.
    async fn try_commit_delete(&self, _event: &Event) -> Result<Option<Revision>> {
        Ok(None)
    }

    /// Durable unconditional single-key write in one commit unit: predecessor
    /// lookup, ignore-flag resolution, lease existence check, link stamp, and
    /// event row all resolve inside the unit. Backs
    /// [`Backend::put_one`](rine_etcd::backend::Backend::put_one) /
    /// [`delete_one`](rine_etcd::backend::Backend::delete_one) for SQL
    /// backends (one `BEGIN..COMMIT`, one fsync). Lease attach/detach rides
    /// separate units in the caller, like the guarded path. Deletes of
    /// missing keys are no-ops reporting the current revision. Unconditional
    /// writes never conflict: they link onto the latest state under the
    /// unit's lock.
    async fn put_one(&self, req: PutOneIntent) -> Result<PutOneOutcome>;

    /// Run INSERT/UPDATE/DELETE/MERGE. Returns affected rows.
    async fn execute(&self, sql: &str, params: Vec<SqlValue>) -> Result<u64>;
    /// Execute all statements in one database transaction.
    async fn execute_batch(&self, statements: Vec<(String, Vec<SqlValue>)>) -> Result<()>;
    /// Run SELECT expecting zero or one row.
    async fn query_row(&self, sql: &str, params: Vec<SqlValue>) -> Result<Option<Row>>;
    /// Run SELECT returning all rows.
    async fn query_all(&self, sql: &str, params: Vec<SqlValue>) -> Result<Vec<Row>>;
    /// Run related reads together. Executors can use one connection and snapshot.
    async fn query_batch(&self, statements: Vec<(String, Vec<SqlValue>)>) -> Result<Vec<Vec<Row>>>;

    /// Open a commit unit: serialize writers across nodes until
    /// [`end_unit`](Self::end_unit). Validation reads and batched writes issued
    /// between the two run atomically.
    async fn begin_unit(&self) -> Result<()>;

    /// Close the commit unit opened by [`begin_unit`](Self::begin_unit).
    /// `commit == true` makes the unit's writes durable, `false` rolls back
    /// everything (including nothing, when validation rejected the batch).
    async fn end_unit(&self, _commit: bool) -> Result<()>;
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
