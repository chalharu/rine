#!/usr/bin/env python3
"""Shared harness for the aggregation guard tests (not a test itself).

Both aggregation guard tests (`perf-compare-aggregate-guard-test.py`
and `perf-sweep-aggregate-guard-test.py`) drive their helper
in-process — stdin and environ swapped per case — so one `coverage
run` measures helper, harness, and test. The mechanics are written
once here; the TSV builders and the pins stay in the test files. The
underscore name is deliberate: test files import this module, and
hyphens are not importable.
"""

import contextlib
import importlib.util
import io
import os
import sys
from pathlib import Path


def load_helper(filename):
    """Import scripts/<filename> by path (never by spawned process)."""
    path = str(Path(__file__).with_name(filename))
    spec = importlib.util.spec_from_file_location("perf_helper_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run_main(helper, tsv, env, clear_keys):
    """Run helper.main() with swapped stdin/environ.

    Returns (exit code, stdout, stderr). `clear_keys` names the env
    vars each case fully controls, so a leftover from an earlier case
    can never leak into the next one.
    """
    old_stdin, old_environ = sys.stdin, dict(os.environ)
    sys.stdin = io.StringIO(tsv)
    os.environ.update(env)
    for key in clear_keys:
        if key not in env:
            os.environ.pop(key, None)
    buf_out, buf_err = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            code = helper.main()
    finally:
        sys.stdin = old_stdin
        os.environ.clear()
        os.environ.update(old_environ)
    return code, buf_out.getvalue(), buf_err.getvalue()


def make_checker():
    """An (ok/FAIL printer, failures list) pair for the pins.

    `check(name, cond, detail)` prints one `guard:` line per pin and
    records failures; the caller returns nonzero when the list is
    non-empty.
    """
    failures = []

    def check(name, cond, detail=""):
        print(
            f"guard: {'ok' if cond else 'FAIL'}: {name} {detail}".rstrip(), flush=True
        )
        if not cond:
            failures.append(name)

    return check, failures
