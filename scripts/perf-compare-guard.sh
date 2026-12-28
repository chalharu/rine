#!/usr/bin/env bash
# Guard against meaningless base-vs-head self-comparisons (push to main).
#
# usage: perf-compare-guard.sh --base <sha> --head <sha>
#        [--event-name <name> --ref <ref>]
#
# Prints `RUN` or `SKIP` on the first stdout line and a human
# `reason: ...` on the second; exit status is always 0 so a broken
# invocation degrades to an explicit decision, never to a silent CI error.
#
# Contract with the caller (CI perf-compare job): on a push to main the base
# (`origin/main`) IS the new head, so comparing them measures nothing but
# noise. That case skips loudly with the reason below — the performance
# proof stays on the PR runs, it never moves to the post-merge run. An
# undeterminable input (missing base or head) fails open to RUN, matching
# the perf-gate fail-open semantics: an unknown comparison must run, never
# silently skip.
set -uo pipefail

BASE=""
HEAD=""
EVENT=""
REF=""
while [[ $# -gt 0 ]]; do
  case "$1" in
  --base)
    BASE="${2:-}"
    shift 2
    ;;
  --head)
    HEAD="${2:-}"
    shift 2
    ;;
  --event-name)
    EVENT="${2:-}"
    shift 2
    ;;
  --ref)
    REF="${2:-}"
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
