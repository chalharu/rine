#!/usr/bin/env python3
"""Shared harness for the aggregation guard tests (not a test itself).

Both aggregation guard tests (`perf-compare-aggregate-guard-test.py`
and `perf-sweep-aggregate-guard-test.py`) drive their helper
in-process — stdin and environ swapped per case, each run bounded by
an in-process timeout — so one `coverage run` measures helper,
harness, and test. The mechanics are written once here; the TSV
builders and the pins stay in the test files. The underscore name is
deliberate: test files import this module, and hyphens are not
importable.
"""

import contextlib
import importlib.util
import io
import os
import signal
import sys
import time
from pathlib import Path

#: Delay for refiring a caller-owned timer that expired while a run
#: owned ITIMER_REAL (one-shot or periodic). Any positive value fires
#: on a near-immediate tick; zero would disarm instead of firing, which
#: is the silent-drop bug this constant exists to prevent. A periodic
#: caller keeps its interval: the refire is immediate, the period is
#: not postponed by the time the run took.
_OUTER_EXPIRED_REARM_SECS = 0.01


class HelperTimeout(Exception):
    """In-process guard timeout: the helper hung instead of failing."""


def load_helper(filename):
    """Import scripts/<filename> by path (never by spawned process)."""
    path = str(Path(__file__).with_name(filename))
    spec = importlib.util.spec_from_file_location("perf_helper_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run_main(helper, tsv, env, clear_keys, timeout=10):
    """Run helper.main() with swapped stdin/environ.

    Returns (exit code, stdout, stderr). `clear_keys` names the env
    vars each case fully controls, so a leftover from an earlier case
    can never leak into the next one.

    `timeout` bounds each in-process run in seconds: a helper that
    hangs returns 124 (the `timeout(1)` convention the shell tests
    already use) with the hang named on stderr, instead of hanging
    the guard test and the CI job. POSIX-only (`SIGALRM`): where the
    signal is unavailable the run is unbounded, as before — the CI
    runners are Linux, so the pin always holds there.
    """
    old_stdin, old_environ = sys.stdin, dict(os.environ)
    sys.stdin = io.StringIO(tsv)
    os.environ.update(env)
    for key in clear_keys:
        if key not in env:
            os.environ.pop(key, None)
    buf_out, buf_err = io.StringIO(), io.StringIO()
    use_alarm = hasattr(signal, "SIGALRM")
    old_timer = (0.0, 0.0)
    if use_alarm:

        def _on_alarm(signum, frame):
            raise HelperTimeout(
                f"helper timed out after {timeout}s (hung instead of failing loudly)"
            )

        old_handler = signal.signal(signal.SIGALRM, _on_alarm)
        # A caller may already own an alarm (an outer timeout): save its
        # remaining delay/interval and give back what is left of it
        # afterwards, instead of dropping it with a bare alarm(0) or
        # postponing it by the time this run took.
        old_timer = signal.getitimer(signal.ITIMER_REAL)
        started = time.monotonic()
        signal.alarm(timeout)
    try:
        try:
            with (
                contextlib.redirect_stdout(buf_out),
                contextlib.redirect_stderr(buf_err),
            ):
                code = helper.main()
        except HelperTimeout as e:
            buf_err.write(f"ERROR: {e}\n")
            code = 124
    finally:
        if use_alarm:
            signal.alarm(0)
            delay, interval = old_timer
            restore = delay - (time.monotonic() - started)
            # The caller's handler goes back before any timer is armed:
            # a refired outer timer must reach the caller, never this
            # run's (now stale) _on_alarm.
            signal.signal(signal.SIGALRM, old_handler)
            if restore > 0.0:
                signal.setitimer(
                    signal.ITIMER_REAL,
                    restore,
                    interval,
                )
            elif delay > 0.0 and interval > 0.0:
                # The caller's periodic timer expired while this run
                # owned the timer: refire it immediately with the
                # interval kept, instead of postponing the next tick by
                # a full interval (the pre-fix shape armed `interval`
                # here, so the caller silently lost one period).
                signal.setitimer(
                    signal.ITIMER_REAL, _OUTER_EXPIRED_REARM_SECS, interval
                )
            elif delay > 0.0:
                # The caller's one-shot expired while this run owned the
                # timer: refire it immediately instead of dropping it
                # silently (the pre-fix shape disarmed it with 0.0 and
                # the caller never learned its deadline had passed).
                signal.setitimer(signal.ITIMER_REAL, _OUTER_EXPIRED_REARM_SECS, 0.0)
            else:
                signal.setitimer(signal.ITIMER_REAL, 0.0, 0.0)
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
