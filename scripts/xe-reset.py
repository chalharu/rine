#!/usr/bin/env python3
"""Reset Oracle XE tables between perf-compare runs.

Truncating (not deleting) resets the high-water mark, so every run starts
from the same empty-table shape and history from earlier runs cannot bias
later ones. Missing tables (first run) are fine: the server recreates them
on startup. Connection parameters come from the same environment the CI job
uses for the live tests (RINE_ORACLE_USER/PASSWORD/CONNECT). Only a failed
*connection* is fatal — that fails the run loudly instead of benchmarking
against a stale database.
"""

import os
import sys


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
        "rine": "TRUNCATE TABLE rine",
        "rine_meta": "TRUNCATE TABLE rine_meta",
        "rine_leases": "TRUNCATE TABLE rine_leases",
    }
    for table, stmt in statements.items():
        try:
            cur.execute(stmt)
            print(f"xe-reset: truncated {table}", flush=True)
        except Exception as e:  # noqa: BLE001 - table may not exist yet
            print(f"xe-reset: {table}: {e}", flush=True)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
