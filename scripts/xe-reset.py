#!/usr/bin/env python3
"""Reset Oracle XE tables between perf-compare runs.

Truncating (not deleting) resets the high-water mark, so every run starts
from the same empty-table shape and history from earlier runs cannot bias
later ones. The only tolerated failure is a missing table (ORA-00942, first
run before the server creates the schema): anything else — locks,
privileges, connection loss — exits nonzero so the job fails loudly
instead of benchmarking on a stale database. After truncating, the row
count is read back and must be zero.
"""

import os
import sys


def is_table_missing(error):
    """True only for ORA-00942 (table or view does not exist)."""
    if getattr(error, "code", None) == 942:
        return True
    return "ORA-00942" in str(error)


def main() -> int:
    try:
        import oracledb
    except ImportError:
        print("xe-reset: oracledb module missing (pip install oracledb)", flush=True)
        return 1
    user = os.environ["RINE_ORACLE_USER"]
    password = os.environ["RINE_ORACLE_PASSWORD"]
    dsn = os.environ["RINE_ORACLE_CONNECT"]
    conn = oracledb.connect(user=user, password=password, dsn=dsn)
    cur = conn.cursor()
    # Fixed literal statements (never formatted): the only tables this
    # script may touch, so no input can reach the SQL.
    statements = {
        "rine": ("TRUNCATE TABLE rine", "SELECT COUNT(*) FROM rine"),
        "rine_meta": ("TRUNCATE TABLE rine_meta", "SELECT COUNT(*) FROM rine_meta"),
        "rine_leases": (
            "TRUNCATE TABLE rine_leases",
            "SELECT COUNT(*) FROM rine_leases",
        ),
    }
    failures = 0
    for table, (truncate, count) in statements.items():
        try:
            cur.execute(truncate)
        except Exception as e:  # noqa: BLE001 - classified below
            if is_table_missing(e):
                print(f"xe-reset: {table} missing, will be created on startup", flush=True)
                continue
            print(f"xe-reset: {table}: FAILED to truncate: {e}", flush=True)
            failures += 1
            continue
        rows = cur.execute(count).fetchone()[0]
        print(f"xe-reset: truncated {table}, rows after reset: {rows}", flush=True)
        if rows != 0:
            print(f"xe-reset: {table}: expected 0 rows after reset", flush=True)
            failures += 1
    conn.close()
    if failures:
        print(f"xe-reset: {failures} table(s) failed to reset", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
