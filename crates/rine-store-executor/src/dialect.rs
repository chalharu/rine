//! SQL dialects for `rine` backends.
//!
//! [`Dialect`] abstracts the per-database SQL (`:1` vs `?` placeholders,
//! DDL, a few functions); the MVCC logic in `SqlBackend` is shared.

use rine_etcd::backend::ListOptions;

/// SQL dialect for one database.
pub trait Dialect: Send + Sync + 'static {
    fn create_table_sql() -> &'static str;
    fn create_indexes_sql() -> &'static [&'static str];

    /// Schema probe for `ensure_schema`.
    fn probe_sql() -> &'static str;

    fn current_revision_sql() -> String;
    fn bind(index: usize) -> String;

    fn insert_event_sql() -> String {
        let binds = (1..=9).map(Self::bind).collect::<Vec<_>>().join(", ");
        format!("INSERT INTO rine ({}) VALUES ({binds})", Self::cols())
    }

    /// `WHERE` predicate for the end-of-range convention (`None`/`[]` = single
    /// key, `[0]` = `>= key`, else `[key, end)`), with bind placeholders.
    /// Returns the predicate and the number of key binds (2 for `[key, end)`).
    fn range_predicate(end: Option<&[u8]>) -> (String, usize) {
        let (first, second) = (Self::bind(1), Self::bind(2));
        match end {
            None | Some([]) => (format!("name = {first}"), 1),
            Some([0]) => (format!("name >= {first}"), 1),
            Some(_) => (format!("name >= {first} AND name < {second}"), 2),
        }
    }

    /// Whether a range read needs a separate full-count query: point lookups
    /// and unlimited ranges derive the count from the returned rows
    /// (points always return their row now, even for count_only, so the
    /// caller can record the observation before dropping it).
    fn needs_count(end: Option<&[u8]>, opts: &ListOptions) -> bool {
        !matches!(end, None | Some([])) && (opts.count_only || opts.limit > 0)
    }

    fn snapshot_sql(end: Option<&[u8]>) -> String {
        let (predicate, binds) = Self::range_predicate(end);
        let revision = Self::bind(binds + 1);
        let cols = Self::cols();
        format!(
            "SELECT {cols} FROM (SELECT {cols}, ROW_NUMBER() OVER (PARTITION BY name ORDER BY id DESC) AS snapshot_rank \
             FROM rine WHERE {predicate} AND created <= {revision}) \
             WHERE snapshot_rank = 1 AND deleted <> 1 ORDER BY name"
        )
    }
    fn compacted_rev_sql() -> &'static str {
        "SELECT val FROM rine_meta WHERE name = 'compact_rev'"
    }

    /// DDL/probe for the single-row compaction-watermark table (`rine_meta`),
    /// kept outside the user keyspace so no user key is ever reserved.
    fn create_meta_table_sql() -> &'static str;
    fn meta_probe_sql() -> &'static str;

    /// Event log slice with inline predecessors for watch replay: one
    /// statement returns each event plus its predecessor row (all NULL when
    /// there is none), so event and `prev_kv` come from the same snapshot —
    /// no second lookup that a rival commit could slip between. Column
    /// layout is [`cols`](Self::cols) twice: event at 0..9, predecessor at
    /// 9..18 (`row_to_event` in the backend relies on this).
    fn events_with_prev_sql() -> String {
        let (first, second) = (Self::bind(1), Self::bind(2));
        let qualify = |alias: &str| {
            Self::cols()
                .split(", ")
                .map(|c| format!("{alias}.{c}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let (events, prevs) = (qualify("e"), qualify("p"));
        format!(
            "SELECT {events}, {prevs} FROM rine e LEFT JOIN rine p ON p.id = e.prev_revision \
             WHERE e.created >= {first} AND e.created <= {second} ORDER BY e.id"
        )
    }

    /// Historical range read: live rows at `revision == cur` semantics are
    /// handled by the caller; this covers point lookups, `>= key`, and
    /// `[key, end)` with the end-of-range convention above.
    fn list_history_sql(end: Option<&[u8]>) -> String {
        let (predicate, _) = Self::range_predicate(end);
        format!(
            "SELECT {COLS} FROM rine WHERE {predicate} AND deleted = 0 ORDER BY name, id",
            COLS = Self::cols(),
        )
    }

    /// Latest-range pushdown: split value and count retrieval so a limited
    /// range can serve rows in index order with a limit while the count uses
    /// a covering index (a single-statement `COUNT(*) OVER ()` forces an
    /// ORDER BY sort over the full range into a temp B-tree). The first
    /// element is the rows query (`None` for range `count_only`; point
    /// lookups always fetch the row, even for `count_only`), the second
    /// the full-range count (`None` when the count is derived from the
    /// rows: point lookups and unlimited ranges). Both run in one
    /// `query_batch`, i.e. one read transaction.
    fn live_range_queries(
        end: Option<&[u8]>,
        opts: &ListOptions,
    ) -> (Option<String>, Option<String>) {
        let (predicate, binds) = Self::range_predicate(end);
        let filter = format!("{predicate} AND deleted = 0");
        // Point reads always fetch the row, even for count_only: the caller
        // records the point observation from it, then drops the rows. Range
        // count_only keeps skipping the row fetch (count comes from the
        // covering index).
        let point = matches!(end, None | Some([]));
        let rows = (!opts.count_only || point).then(|| {
            let cols = if opts.keys_only {
                "id, name, created, deleted, create_revision, prev_revision, lease, version, NULL AS value"
            } else {
                Self::cols()
            };
            let limit = if opts.limit > 0 {
                Self::row_limit(binds + 1)
            } else {
                String::new()
            };
            format!("SELECT {cols} FROM rine WHERE {filter} ORDER BY name, id{limit}")
        });
        // Point lookups and unlimited ranges derive the count from the rows.
        let count = Self::needs_count(end, opts)
            .then(|| format!("SELECT COUNT(*) FROM rine WHERE {filter}"));
        (rows, count)
    }

    /// Whether point reads ride [`live_point_sql`](Self::live_point_sql)
    /// (one statement) instead of the header + rows `query_batch`. The
    /// observable contract is identical either way — same snapshot
    /// guarantees, same header, same rows — only the physical plan differs,
    /// like every other method on this trait. Backends with a network round
    /// trip per statement (Oracle) opt in: one statement saves a round
    /// trip. Backends that execute locally (SQLite) stay on the batch path:
    /// with no round trip to save, the extra join work measured slower
    /// (-21% Get on SQLite, same conditions), so each backend keeps its
    /// fastest plan under the one semantic.
    fn point_single_statement() -> bool;

    /// Single-statement point read: header plus the live row in one result
    /// row, so a point Get costs one statement (one server round trip on
    /// backends that opt in via
    /// [`point_single_statement`](Self::point_single_statement)) instead of
    /// header + rows. The single statement observes one snapshot by
    /// construction, so header and row can never straddle a rival commit —
    /// the same contract as the multi-statement `query_batch` path, with no
    /// process-side exclusion. Always yields exactly one row: the header
    /// aggregate never goes empty, and the row side is a `LEFT JOIN`
    /// (all-NULL when the key is absent — the caller checks the id).
    /// `limit` mirrors [`live_range_queries`](Self::live_range_queries): a
    /// bind is appended after the key when positive. Range reads keep the
    /// split rows/count shape: a single-statement `COUNT(*) OVER ()` would
    /// force a sort over the full range into a temp B-tree.
    fn live_point_sql(keys_only: bool, limit: i64) -> String {
        let cols = if keys_only {
            "id, name, created, deleted, create_revision, prev_revision, lease, version, NULL AS value"
        } else {
            Self::cols()
        };
        let rcols = cols
            .split(", ")
            .map(|c| {
                if c == "NULL AS value" {
                    c.to_string()
                } else {
                    format!("r.{c}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let bind = Self::bind(1);
        let lim = if limit > 0 {
            Self::row_limit(2)
        } else {
            String::new()
        };
        format!(
            "SELECT h.rev, {rcols} FROM (SELECT {rev} AS rev FROM rine) h \
             LEFT JOIN (SELECT {cols} FROM rine WHERE name = {bind} AND deleted = 0 \
             ORDER BY name, id{lim}) r ON 1=1",
            rev = Self::revision_scalar_sql()
        )
    }

    /// Scalar current-revision expression for the single-statement point
    /// read: the head revision, or 1 on an empty table. An aggregate, so it
    /// yields exactly one row even on an empty table — the point query's
    /// `LEFT JOIN` against it always produces its header row.
    fn revision_scalar_sql() -> &'static str;

    /// Row-limit suffix for [`live_range_queries`](Self::live_range_queries):
    /// `bind` is the 1-based placeholder index following the key binds
    /// (positional `?` dialects ignore it).
    fn row_limit(bind: usize) -> String;

    /// Commit lookup: current revision, highest physical id, key,
    /// latest physical id for that key, and its live revision (or NULL).
    fn commit_state_sql(names: usize) -> String;

    /// Head `(id, created)` plus one key's `(latest id, live created)`,
    /// both as point lookups (index order, one row each). The unary
    /// one-unit paths' snapshot: unlike [`commit_state_sql`](Self::commit_state_sql)
    /// there is no history-sized `GROUP BY`, so the cost never grows with
    /// the key's history length.
    fn commit_point_sql() -> (&'static str, &'static str);

    /// Delete marks the live row deleted and appends a tombstone revision.
    fn set_deleted_by_id_sql() -> &'static str;

    /// Drop history below `rev`, keeping the newest row at or below `rev`
    /// per key (that row is the historical read base).
    fn compact_delete_sql() -> &'static str;
    /// Upsert of the compaction watermark, expressed as update ...
    fn set_compact_rev_sql() -> &'static str;
    /// ... followed by insert-if-missing (for dialects without `MERGE`).
    fn set_compact_rev_insert_sql() -> &'static str;

    /// Approximate database size in bytes for `Maintenance::status`.
    /// Etcd itself reports the backend file size, so dialects do the same
    /// with an O(1) engine-local query (page accounting / segment bytes)
    /// instead of scanning the table per status call. Never a hardcoded zero.
    fn db_size_sql() -> &'static str;

    /// One-time startup backfill for the in-process row counters:
    /// total rows, live rows, oldest `created`. Runs once in `initialize`,
    /// never per metrics scrape. Standard SQL on both dialects.
    fn stats_backfill_sql() -> &'static str {
        "SELECT COUNT(*), SUM(CASE WHEN deleted = 0 THEN 1 ELSE 0 END), MIN(created) FROM rine"
    }

    /// Oldest retained `created` for `/metrics`. Uses the `created` index
    /// (`MIN` is an index seek, not a scan).
    fn oldest_rev_sql() -> &'static str {
        "SELECT MIN(created) FROM rine"
    }

    /// DDL for the durable lease table: one row per lease
    /// (`id`, granted TTL seconds, wall-clock expiry millis, attached keys).
    fn create_leases_table_sql() -> &'static str;

    /// Schema probe for `ensure_schema`.
    fn leases_probe_sql() -> &'static str;

    /// Next auto-allocated lease id (no binds).
    fn lease_max_id_sql() -> String {
        "SELECT COALESCE(MAX(id), 0) FROM rine_leases".into()
    }

    /// Overwrite one lease row; the caller inserts when this matches no row.
    fn lease_update_sql() -> String {
        let (ttl, exp, keys, id) = (Self::bind(1), Self::bind(2), Self::bind(3), Self::bind(4));
        format!(
            "UPDATE rine_leases SET granted_ttl = {ttl}, expires_at_ms = {exp}, keys = {keys} WHERE id = {id}"
        )
    }

    fn lease_insert_sql() -> String {
        let binds = (1..=4).map(Self::bind).collect::<Vec<_>>().join(", ");
        format!("INSERT INTO rine_leases (id, granted_ttl, expires_at_ms, keys) VALUES ({binds})")
    }

    fn lease_select_sql() -> String {
        format!(
            "SELECT granted_ttl, expires_at_ms, keys FROM rine_leases WHERE id = {}",
            Self::bind(1)
        )
    }

    fn lease_delete_sql() -> String {
        format!("DELETE FROM rine_leases WHERE id = {}", Self::bind(1))
    }

    fn lease_expired_select_sql() -> String {
        format!(
            "SELECT id, keys FROM rine_leases WHERE expires_at_ms <= {}",
            Self::bind(1)
        )
    }

    fn lease_expired_delete_sql() -> String {
        format!(
            "DELETE FROM rine_leases WHERE expires_at_ms <= {}",
            Self::bind(1)
        )
    }

    fn lease_ids_sql() -> String {
        "SELECT id FROM rine_leases".into()
    }

    /// Shared column list: id, name, created, deleted, create_revision,
    /// prev_revision, lease, version, value.
    fn cols() -> &'static str {
        "id, name, created, deleted, create_revision, prev_revision, lease, version, value"
    }
}
