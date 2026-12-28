#!/usr/bin/env bash
# Guard against meaningless base-vs-head self-comparisons (push to main).
#
# usage: perf-compare-guard.sh --base <sha> --head <sha>
#        [--event-name <name> --ref <ref>]
#
# Prints `RUN` or `SKIP` on the first stdout line and a human
# `reason: ...` on the second; exit status is 0 on a decision. A flag
# without its value is a malformed invocation, not a decision: it prints
# `ERROR: ...` to stderr and exits 2 loudly instead of looping forever on
# an unshifted argument or degrading to a silent decision.
#
# Contract with the caller (CI perf-compare job): on a push to main the base
# (`origin/main`) IS the new head, so comparing them measures nothing but
# noise. That case skips loudly with the reason below — the performance
# proof stays on the PR runs, it never moves to the post-merge run. An
# undeterminable input (a present-but-empty base or head) fails open to
# RUN, matching the perf-gate fail-open semantics: an unknown comparison
# must run, never silently skip.
set -uo pipefail

BASE=""
HEAD=""
EVENT=""
REF=""
# require_value <flag>: the flag consumes the next argument; a missing one
# is a loud error (exit 2), never a silent empty or an infinite loop.
require_value() {
  if [[ $# -lt 2 ]]; then
    echo "ERROR: $1 needs a value (got end of arguments)" >&2
    exit 2
  fi
}
while [[ $# -gt 0 ]]; do
  case "$1" in
  --base)
    require_value "$@"
    BASE="$2"
    shift 2
    ;;
  --head)
    require_value "$@"
    HEAD="$2"
    shift 2
    ;;
  --event-name)
    require_value "$@"
    EVENT="$2"
    shift 2
    ;;
  --ref)
    require_value "$@"
    REF="$2"
    shift 2
    ;;
  --)
    shift
    break
    ;;
  -*)
    echo "RUN"
    echo "reason: unknown option $1; failing open"
    exit 0
    ;;
  *)
    echo "RUN"
    echo "reason: unexpected positional argument $1; failing open"
    exit 0
    ;;
  esac
done

if [[ -z $BASE || -z $HEAD ]]; then
  echo "RUN"
  echo "reason: undeterminable base/head (base='${BASE:-missing}' head='${HEAD:-missing}'); failing open to RUN"
  exit 0
fi

if [[ $BASE == "$HEAD" ]]; then
  where=""
  if [[ -n $EVENT || -n $REF ]]; then
    where=" (${EVENT:-event} ${REF:-ref})"
  fi
  echo "SKIP"
  echo "reason: base==head at $HEAD$where; self-comparison is meaningless — proof stays on PR runs"
  exit 0
fi

echo "RUN"
echo "reason: base $BASE vs head $HEAD differ; comparison is meaningful"
