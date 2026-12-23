#!/usr/bin/env bash
# SPDX-License-Identifier: MIT

# `make flake`: runs each package's tests over and over, in several processes at
# once, and reports every test that failed with its count and one failure's
# output: hack/flake.sh <test regexp, or ""> <go build flags...> --
# <packages...>.
# FLAKE_SECONDS is how long new runs keep starting, per package.
set -uo pipefail
cd "$(dirname "$0")/.."

run=$1
shift
seconds=${FLAKE_SECONDS:-60}
# Two CPUs each, so together they fill the machine and no more.
workers=$((($(getconf _NPROCESSORS_ONLN) + 1) / 2))
# A worker stops here: the test is flaky, and its rate is known well enough.
max_failures=20

dir=$(mktemp -d -t kubescrape-flake.XXXXXX)
trap 'kill $(jobs -p) 2>/dev/null; wait; rm -rf "$dir"' EXIT
trap 'exit 130' INT TERM

# failed_tests <log>: the tests that failed, or for a crash or a timeout, which
# print no FAIL line, the ones that were running.
failed_tests() {
  local names
  names=$(sed -nE 's/^--- FAIL: (\S+) .*/\1/p' "$1")
  [ -n "$names" ] || names=$(sed -nE 's/^\t+(Test\S+) \(.*/\1/p' "$1")
  [ -n "$names" ] || names=$(grep -oE '\.(Test|Fuzz|Example)\w*\(' "$1" | tr -d '.(')
  sort -u <<<"${names:-(no test named)}"
}

# worker <id> <binary>: one test process at a time until the deadline.
worker() {
  local pid log=$dir/$1.log runs=0 failures=0 name
  trap 'kill $pid 2>/dev/null; exit' TERM
  while [ "$runs" -eq 0 ] || { [ "$SECONDS" -lt "$deadline" ] && [ "$failures" -lt "$max_failures" ]; }; do
    GOMAXPROCS=2 GOTRACEBACK=all nice "$2" -test.run="$run" -test.timeout=5m >"$log" 2>&1 &
    pid=$!
    runs=$((runs + 1))
    wait "$pid" && continue
    failures=$((failures + 1))
    while read -r name; do
      echo "$name" >>"$dir/$1.failed"
      cp -n "$log" "$dir/$name.example" 2>/dev/null
    done < <(failed_tests "$log")
  done
  echo "$runs" >"$dir/$1.runs"
}

flags=()
while [ "$1" != -- ]; do
  flags+=("$1")
  shift
done
shift
packages=$(go list "${flags[@]}" -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}} {{.Dir}}{{end}}' "$@") || exit 1

summary=()
while read -r pkg pkgdir; do
  [ -n "$pkg" ] || continue
  rm -rf "${dir:?}"/*
  if ! go test -c "${flags[@]}" -o "$dir/pkg.test" "$pkg"; then
    summary+=("FAIL  $pkg does not build")
    continue
  fi
  start=$SECONDS
  deadline=$((SECONDS + seconds))
  cd "$pkgdir" || exit 1 # where `go test` runs a package's tests
  for ((w = 0; w < workers; w++)); do worker "$w" "$dir/pkg.test" & done
  wait
  cd "$OLDPWD" || exit 1
  runs=$(cat "$dir"/*.runs | awk '{n += $1} END {print n}')
  if ! compgen -G "$dir/*.failed" >/dev/null; then
    echo "ok    $pkg: $runs runs ($((SECONDS - start))s)"
    continue
  fi
  while read -r count name; do
    line="FAIL  $pkg $name: failed $count of $runs runs"
    summary+=("$line")
    echo "$line, one of them:"
    grep -vE '^time=|^[0-9]{4}/[0-9]{2}/[0-9]{2} ' "$dir/$name.example" | cut -c1-400 | head -n 60
  done < <(cat "$dir"/*.failed | sort | uniq -c | sort -rn)
done <<<"$packages"

[ ${#summary[@]} -gt 0 ] || exit 0
printf '%s\n' "" "flaky or failing tests:" "${summary[@]}"
exit 1
