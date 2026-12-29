#!/usr/bin/env bash
# Decide whether the TxnWide tail sweep (scripts/perf-sweep-xe.sh) must run.
#
# usage: perf-sweep-gate.sh --labels "perf,sweep"
#
# Prints `RUN` or `SKIP` on the first stdout line and a human
# `reason: ...` on the second; exit status is 0 on a decision. A flag
# without its value is a malformed invocation: it prints `ERROR: ...` to
# stderr and exits 2 loudly instead of looping forever on an unshifted
# argument or degrading to a silent decision.
#
# Contract: the sweep is opt-in via the `sweep` label — it no longer rides
# along every perf-compare run (about two minutes per PR for no detection
# value). A `perf` label alone does NOT imply a sweep. An undeterminable
# input (unknown option, stray positional) fails open to RUN, matching the
# perf-gate fail-open semantics: an unknown comparison must run, never
# silently skip. The performance proof itself stays on the PR perf-compare
# runs; this gate only moves the optional tail sweep, never the proof.
set -uo pipefail

LABELS=""
# A flag without its value is a malformed invocation: loud error (exit 2),
# never a silent empty or an infinite loop on an unshifted argument.
require_value() {
  if [[ $# -lt 2 ]]; then
    echo "ERROR: $1 needs a value (got end of arguments)" >&2
    exit 2
  fi
}
while [[ $# -gt 0 ]]; do
  case "$1" in
  --labels)
    require_value "$@"
    LABELS="$2"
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

# A `sweep` label opts the PR into the tail sweep, whatever else is set.
if [[ ",$LABELS," == *",sweep,"* ]]; then
  echo "RUN"
  echo "reason: sweep label present"
  exit 0
fi

echo "SKIP"
if [[ -z ${LABELS//[[:space:]]/} ]]; then
  echo "reason: no sweep label (labels: none); tail sweep is opt-in"
else
  echo "reason: no sweep label (labels: $LABELS); tail sweep is opt-in"
fi
