#!/usr/bin/env bash
# SPDX-License-Identifier: MIT

# Runs govulncheck and prints each advisory without its call traces, which run
# to dozens of lines apiece and bury the list: hack/vulncheck.sh [go flags].
# Findings keep the full output in a log whose path is printed; CI, where that
# file would be lost with the runner, gets everything.
set -uo pipefail

log=$(mktemp -t kubescrape-vulncheck.XXXXXX)
go run golang.org/x/vuln/cmd/govulncheck@latest "$@" ./... >"$log" 2>&1
rc=$?
if [ -n "${CI:-}" ]; then
  cat "$log"
else
  # Drops only what is known to be noise, so an error or a new line still shows.
  grep -vE '^ +#[0-9]+: |^ +Example traces found:|^ +More info: |^go: downloading |^$' "$log"
fi
if [ "$rc" -eq 0 ]; then rm -f "$log"; else echo "full output, with call traces: $log"; fi
exit "$rc"
