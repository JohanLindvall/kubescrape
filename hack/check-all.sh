#!/usr/bin/env bash
# SPDX-License-Identifier: MIT

# `make check-all`: `make check` plus the race, tag-less, lint-variant and vulnerability runs,
# side by side and in two stages. The second stage repeats the first
# one's tests in slower forms, so it starts only once the first has passed.
# Prints one line per check, and the relevant part of the log for a failure.
set -uo pipefail
cd "$(dirname "$0")/.."

logs=$(mktemp -d -t kubescrape-check.XXXXXX)
trap 'kill $(jobs -p) 2>/dev/null; exit 130' INT TERM

# check <name> <make arguments...>
check() {
  local name=$1 start=$SECONDS
  shift
  if make --no-print-directory "$@" >"$logs/$name.log" 2>&1; then
    echo "ok    $name ($((SECONDS - start))s)"
    return
  fi
  touch "$logs/$name.failed"
  # One write, so failures of concurrent checks do not interleave.
  printf '%s\n' "FAIL  $name ($((SECONDS - start))s), full log: $logs/$name.log
$(grep -vE '^time=|^[0-9]{4}/[0-9]{2}/[0-9]{2} |\[no test files\]|^ok |^go: downloading ' "$logs/$name.log" | cut -c1-400 | head -n 60)"
}

# Ends the run if any check so far failed.
gate() {
  wait
  if compgen -G "$logs/*.failed" >/dev/null; then
    echo "check-all FAILED${1:+; not run: $1}"
    exit 1
  fi
}

# First and alone: it installs the pinned helm the chart tests in `test` use.
check helm-lint helm-lint
check fmt-check fmt-check &
check vet vet &
check lint lint &
check test test &
gate "race, test-no-tags, lint-variants, vulncheck, verify-tags"

# Two suites at once: -p keeps their timing-sensitive tests from starving.
half=$((($(getconf _NPROCESSORS_ONLN) + 1) / 2))
check race race PKG= TESTFLAGS="-p=$half" &
check test-no-tags test TAGS= TESTFLAGS="-p=$(((half + 1) / 2))" &
check lint-variants lint-variants &
check vulncheck vulncheck &
check verify-tags verify-tags &
gate

rm -rf "$logs"
echo "check-all passed"
