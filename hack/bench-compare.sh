#!/usr/bin/env bash
# SPDX-License-Identifier: MIT

# `make bench-compare`: benchmarks of the working tree against those of a base
# ref: hack/bench-compare.sh <base ref> <bench regexp> <go build flags...> --
# <packages...>. Each of the ROUNDS runs both binaries, in alternating order.
set -euo pipefail
cd "$(dirname "$0")/.."

base=$1
bench=$2
shift 2
flags=()
while [ "$1" != -- ]; do
  flags+=("$1")
  shift
done
shift

root=$PWD
dir=$(mktemp -d -t kubescrape-bench.XXXXXX)
cleanup() {
  git -C "$root" worktree remove --force "$dir/tree" 2>/dev/null || true
  rm -rf "$dir"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
git rev-parse --verify --quiet "$base^{commit}" >/dev/null || { echo "no such ref: $base"; exit 2; }
git worktree add --quiet --detach "$dir/tree" "$base"

# measure <base|new> <tree> <package>: appends one run to that side's results.
measure() {
  [ -x "$dir/$1.test" ] || return 0
  (cd "$2/$3" && "$dir/$1.test" -test.run='^$' -test.bench="$bench" -test.benchmem) \
    >>"$dir/$1.txt" 2>"$dir/stderr" || { tail -n 40 "$dir/$1.txt" "$dir/stderr"; exit 1; }
}

names() { awk '/^Benchmark/ {print $1}' "$1" | sort -u; }

# Relative to the module, which is the same in both trees.
packages=$(go list "${flags[@]}" -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' "$@")
module=$(go list -m)
found=
for pkg in $packages; do
  rel=.${pkg#"$module"}
  rm -f "$dir"/*.test "$dir"/*.txt
  touch "$dir/base.txt" "$dir/new.txt"
  go test -c "${flags[@]}" -o "$dir/new.test" "$rel"
  if [ -d "$dir/tree/$rel" ]; then
    (cd "$dir/tree" && go test -c "${flags[@]}" -o "$dir/base.test" "$rel")
  fi
  for ((i = 0; i < ${ROUNDS:-10}; i++)); do
    if ((i % 2)); then
      measure new "$root" "$rel"
      measure base "$dir/tree" "$rel"
    else
      measure base "$dir/tree" "$rel"
      measure new "$root" "$rel"
    fi
    # Nothing in this package matches: do not repeat that.
    [ -n "$(names "$dir/new.txt")$(names "$dir/base.txt")" ] || break
  done
  [ -n "$(names "$dir/new.txt")$(names "$dir/base.txt")" ] || continue
  found=1
  comm -13 <(names "$dir/base.txt") <(names "$dir/new.txt") | sed "s|^|not in $base: |"
  comm -23 <(names "$dir/base.txt") <(names "$dir/new.txt") | sed "s|^|only in $base: |"
  (cd "$dir" && "$root/hack/bin/benchstat" "$base=base.txt" "working tree=new.txt")
done
[ -n "$found" ] || { echo "no benchmark matches $bench in: $*"; exit 1; }
