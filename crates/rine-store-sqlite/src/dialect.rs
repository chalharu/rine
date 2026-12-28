//! SQLite SQL dialect for `rine` table.
//!
//! Positional `?` binds; `AUTOINCREMENT` ids; `COALESCE` instead of `NVL`;
//! `LIMIT 1` instead of `ROWNUM = 1`. The compact-revision bookkeeping is an
//! update-then-insert pair (SQLite has no `MERGE`).

use rine_store_executor::Dialect;

/// SQLite SQL dialect.
pub struct SqliteDialect;

impl Dialect for SqliteDialect {
    fn create_table_sql() -> &'static str {
        "CREATE TABLE rine (\
            id INTEGER PRIMARY KEY AUTOINCREMENT, \
            name VARCHAR(630), \
            created INTEGER DEFAULT 0, \
            deleted INTEGER DEFAULT 0, \
            create_revision INTEGER DEFAULT 0, \
            prev_revision INTEGER DEFAULT 0, \
            lease INTEGER DEFAULT 0, \
            version INTEGER DEFAULT 1, \
            value BLOB\
        )"
    }

    fn create_indexes_sql() -> &'static [&'static str] {
        &[
            "CREATE INDEX rine_name_index ON rine(name)",
            "CREATE INDEX rine_name_id_index ON rine(name, id)",
            "CREATE INDEX rine_id_deleted_index ON rine(id, deleted)",
            "CREATE UNIQUE INDEX rine_name_prev_revision_uindex ON rine(name, prev_revision)",
            // Partial live index: pre-existing tables converge here since a
            // concurrent creator's `AlreadyExists` is tolerated.
            "CREATE INDEX rine_live_name_index ON rine(name) \
            WHERE deleted = 0",
            // Revision-ordered scan for watch replay and compaction deletes:
            // history grows unboundedly, so range on `created` must not scan.
            "CREATE INDEX rine_created_index ON rine(created)",
        ]
    }

    fn create_meta_table_sql() -> &'static str {
        "CREATE TABLE rine_meta (name VARCHAR(64) PRIMARY KEY, val INTEGER)"
    }

    fn meta_probe_sql() -> &'static str {
        "SELECT 1 FROM rine_meta LIMIT 1"
    }

    fn probe_sql() -> &'static str {
        "SELECT 1 FROM rine LIMIT 1"
    }

    fn current_revision_sql() -> String {
        "SELECT created FROM rine ORDER BY id DESC LIMIT 1".into()
    }

    fn row_limit(_: usize) -> String {
        " LIMIT ?".into()
    }

    fn revision_scalar_sql() -> &'static str {
        "COALESCE(MAX(created), 1)"
    }

    fn point_single_statement() -> bool {
        false
    }

    fn bind(_: usize) -> String {
        "?".into()
    }

    /// Commit lookup in one statement, mirroring the Oracle fast path:
    /// current revision, highest physical id, then one row per matched key
    /// (latest physical id plus its live revision, NULL when deleted/absent).
    /// Head plus one key's latest row, both as indexed point lookups
    /// (no history-sized `GROUP BY`).
    fn commit_point_sql() -> (&'static str, &'static str) {
        (
            "SELECT id, created FROM rine ORDER BY id DESC LIMIT 1",
            "SELECT id, CASE WHEN deleted = 0 THEN created END \
             FROM rine WHERE name = ? ORDER BY id DESC LIMIT 1",
        )
    }

    fn commit_state_sql(names: usize) -> String {
        let meta = "(SELECT created, id FROM rine ORDER BY id DESC LIMIT 1)";
        let header = "MAX(COALESCE(m.created, 1), 1), MAX(COALESCE(m.id, 1), 1)";
        if names == 0 {
            return format!("SELECT {header}, NULL FROM (SELECT 1) LEFT JOIN {meta} AS m ON 1=1");
        }
        let binds = (0..names).map(|_| "?").collect::<Vec<_>>().join(", ");
        format!(
            "SELECT {header}, k.name, k.key_id, k.live_revision FROM (SELECT 1) \
             LEFT JOIN {meta} AS m ON 1=1 \
             LEFT JOIN (SELECT name, COALESCE(MAX(CASE WHEN deleted = 0 THEN id END), MAX(id)) AS key_id, \
                  MAX(CASE WHEN deleted = 0 THEN created END) AS live_revision \
                  FROM rine WHERE name IN ({binds}) GROUP BY name) AS k ON 1=1"
        )
    }

    fn set_deleted_by_id_sql() -> &'static str {
        "UPDATE rine SET deleted = ? WHERE id = ? AND deleted = 0"
    }

    fn compact_delete_sql() -> &'static str {
        "DELETE FROM rine WHERE id IN (SELECT id FROM rine WHERE created < ? \
         AND id NOT IN (SELECT MAX(id) FROM rine WHERE created <= ? GROUP BY name) LIMIT ?)"
    }

    fn set_compact_rev_sql() -> &'static str {
        "UPDATE rine_meta SET val = ? WHERE name = 'compact_rev'"
    }

    fn set_compact_rev_insert_sql() -> &'static str {
        "INSERT INTO rine_meta (name, val) VALUES ('compact_rev', ?)"
    }

    /// Database file size in bytes: page accounting is O(1) no matter how
    /// large the table grows, unlike a SUM over every row. Includes
    /// freelist space, exactly like etcd's own backend-size reporting.
    fn db_size_sql() -> &'static str {
        "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()"
    }

    fn create_leases_table_sql() -> &'static str {
        "CREATE TABLE rine_leases (\
            id INTEGER PRIMARY KEY, \
            granted_ttl INTEGER DEFAULT 0, \
            expires_at_ms INTEGER DEFAULT 0, \
            keys BLOB\
        )"
    }

    fn leases_probe_sql() -> &'static str {
        "SELECT 1 FROM rine_leases LIMIT 1"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rine_etcd::backend::ListOptions;

    #[test]
    fn binds_are_positional_qmark() {
        let (rows, count) = SqliteDialect::live_range_queries(
            Some(b"x"),
            &ListOptions {
                limit: 10,
                ..Default::default()
            },
        );
        let owned = [
            SqliteDialect::list_history_sql(Some(b"x")),
            SqliteDialect::commit_state_sql(2),
            SqliteDialect::events_with_prev_sql(),
            rows.unwrap(),
            count.unwrap(),
            SqliteDialect::lease_update_sql(),
            SqliteDialect::lease_insert_sql(),
            SqliteDialect::lease_select_sql(),
            SqliteDialect::lease_delete_sql(),
            SqliteDialect::lease_expired_select_sql(),
            SqliteDialect::lease_expired_delete_sql(),
        ];
        for sql in owned.iter().map(String::as_str).chain([
            SqliteDialect::set_compact_rev_sql(),
            SqliteDialect::set_compact_rev_insert_sql(),
            SqliteDialect::compact_delete_sql(),
            SqliteDialect::set_deleted_by_id_sql(),
        ]) {
            assert!(sql.contains('?'), "{sql}");
            assert!(!sql.contains(":1"), "{sql}");
        }
        // Point count_only still fetches the row (the caller records the
        // point observation from it, then drops the rows); range
        // count_only skips the row fetch.
        let (point_rows, point_count) = SqliteDialect::live_range_queries(
            None,
            &ListOptions {
                count_only: true,
                ..Default::default()
            },
        );
        assert!(point_rows.is_some());
        assert!(point_count.is_none());
        let (range_rows, range_count) = SqliteDialect::live_range_queries(
            Some(b"x"),
            &ListOptions {
                count_only: true,
                ..Default::default()
            },
        );
        assert!(range_rows.is_none());
        assert!(range_count.is_some());
        // The single-statement point read binds its key (plus the limit
        // when positive) positionally, and carries header plus row in one
        // query; keys-only still blanks the value.
        let point_sql = SqliteDialect::live_point_sql(false, 0);
        assert!(point_sql.contains('?'), "{point_sql}");
        assert!(!point_sql.contains(":1"), "{point_sql}");
        assert!(point_sql.contains("LEFT JOIN"), "{point_sql}");
        let point_limited = SqliteDialect::live_point_sql(true, 5);
        assert!(point_limited.contains("NULL AS value"), "{point_limited}");
        // The point snapshot binds its single key positionally.
        let (point_head, point_prev) = SqliteDialect::commit_point_sql();
        assert!(!point_head.contains(":1"), "{point_head}");
        assert!(point_prev.contains('?'), "{point_prev}");
        assert!(!point_prev.contains(":1"), "{point_prev}");
        // Both statements return the head id/revision or the key's
        // (latest id, live revision) as exactly two columns.
        for sql in [point_head, point_prev] {
            assert!(sql.to_ascii_uppercase().contains("SELECT ID,"), "{sql}");
        }
    }
}
