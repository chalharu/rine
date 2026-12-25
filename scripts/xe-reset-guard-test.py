#!/usr/bin/env python3
"""Negative/positive test for scripts/xe-reset.py on CI Oracle XE.

Proves three behaviors against a real database (all SQL below is fixed
and literal — table names are constants, never formatted):

1. A TRUNCATE blocked by a rival lock (ORA-00054, not ORA-00942) makes
   xe-reset exit nonzero instead of silently benchmarking stale data.
2. Missing tables (first run) exit zero with an explicit note per table.
3. A normal reset exits zero with a zero-row read-back per table.

xe_reset is imported in-process (not spawned) so `coverage run` measures
both this file and xe-reset.py for the Sonar Python coverage report;
exit codes are xe_reset.main() return values, stdout is captured. Leaves
no tables behind: everything created here is dropped in a finally block,
so the benchmark server that runs afterwards recreates the real schema.
Usage: RINE_ORACLE_USER/PASSWORD/CONNECT set (the CI job environment),
then `coverage run scripts/xe-reset-guard-test.py`.
"""

import contextlib
import importlib.util
import io
import os
import sys
from pathlib import Path

TABLES = ("rine", "rine_meta", "rine_leases")

# All SQL in this file is fixed and literal (constants, never formatted),
# so no input can reach the database except the connection credentials.
CREATE_RINE = "CREATE TABLE rine (id NUMBER)"
CREATE_RINE_META = "CREATE TABLE rine_meta (val NUMBER)"
CREATE_RINE_LEASES = "CREATE TABLE rine_leases (id NUMBER)"
DROP_RINE = "DROP TABLE rine"
DROP_RINE_META = "DROP TABLE rine_meta"
DROP_RINE_LEASES = "DROP TABLE rine_leases"
LOCK_RINE = "LOCK TABLE rine IN EXCLUSIVE MODE"

RESET_PY = str(Path(__file__).with_name("xe-reset.py"))


def load_reset():
    spec = importlib.util.spec_from_file_location("xe_reset", RESET_PY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main() -> int:
    import oracledb

    user = os.environ["RINE_ORACLE_USER"]
    password = os.environ["RINE_ORACLE_PASSWORD"]
    dsn = os.environ["RINE_ORACLE_CONNECT"]
    conn = oracledb.connect(user=user, password=password, dsn=dsn)
    cur = conn.cursor()
    reset = load_reset()
    failures = []

    def run_reset():
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = reset.main()
        return code, buf.getvalue()

    def check(name, cond, detail=""):
        print(f"guard: {'ok' if cond else 'FAIL'}: {name} {detail}".rstrip(), flush=True)
        if not cond:
            failures.append(name)

    def drop_all():
        for stmt in (DROP_RINE, DROP_RINE_META, DROP_RINE_LEASES):
            try:
                cur.execute(stmt)
            except Exception as e:  # noqa: BLE001 - best-effort cleanup
                print(f"guard: cleanup ignored ({stmt}): {e}", flush=True)

    try:
        drop_all()

        # 1. Rival lock: TRUNCATE must fail with ORA-00054 and the reset
        # must exit nonzero (tolerating only ORA-00942 is the whole point).
        cur.execute(CREATE_RINE)
        cur.execute(LOCK_RINE)
        try:
            code, out = run_reset()
        finally:
            conn.rollback()
        check("locked truncate exits nonzero", code != 0, f"(exit={code})")
        check("locked truncate names rine", "rine" in out and "FAILED" in out, "")
        drop_all()

        # 2. Missing tables: tolerated, exit zero, explicit note per table.
        code, out = run_reset()
        check("missing tables exit zero", code == 0, f"(exit={code})")
        check(
            "missing tables noted",
            all(f"{t} missing" in out for t in TABLES),
            "",
        )

        # 3. Normal reset: exit zero with a zero-row read-back per table.
        cur.execute(CREATE_RINE)
        cur.execute(CREATE_RINE_META)
        cur.execute(CREATE_RINE_LEASES)
        code, out = run_reset()
        check("normal reset exits zero", code == 0, f"(exit={code})")
        for table in TABLES:
            check(
                f"{table} reads back 0 rows",
                f"truncated {table}, rows after reset: 0" in out,
                "",
            )
    finally:
        try:
            conn.rollback()
        except Exception as e:  # noqa: BLE001 - best-effort cleanup
            print(f"guard: cleanup rollback ignored: {e}", flush=True)
        drop_all()
        conn.close()

    if failures:
        print(f"guard: {len(failures)} check(s) failed", flush=True)
        return 1
    print("guard: all xe-reset checks passed", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
