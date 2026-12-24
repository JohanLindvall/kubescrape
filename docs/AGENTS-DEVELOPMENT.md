# Development and verification

[Repository guidance](../AGENTS.md) · [Contributor setup](../CONTRIBUTING.md)

## Commands and coverage

The comments in the [Makefile](../Makefile) describe every target. `make check` tests
the default tags and only compiles the other variants' stubs. `make check-all` adds the
race, tag-less, lint-variant and vulnerability runs. CI also runs
`hack/check-image.sh` on both images: it starts both binaries and checks their version.

`make e2e` does not deploy the events singleton or the trace tier, and kind's journal is
volatile, so test those changes another way; `hack/chaos/events-restart.sh` covers the
events singleton. It leaves the cluster running for `make chaos`; `make cluster-down`
removes it.

## Toolchain and optional builds

- `go.mod` states the Go version; other documents point at it. When you raise it, move
  both Dockerfiles, record the fixed advisories in
  [the build floor](CONFIGURATION-RUNTIME.md#toolchain-and-build-floor), read the new
  toolchain's `doc/godebug.md` and run `make vulncheck`.
- Container base tags float, so a current Go binary does not prove that the native
  libraries in a cached image layer are current.
- Every config-file section must decode on every build variant, because workloads share
  one ConfigMap. So a pipeline behind a build tag is configured by flags only.

## Source and documentation rules

- Update operator documentation, `deploy/` and the chart with every flag or behavior
  change. The tests that fail on stale `docs/FLAGS.md`, `docs/METRICS.md` and chart
  goldens print the command that regenerates them.
- Agent guides live directly under `docs/`, where the documentation tests find them.
- Use `t.Parallel` only in a package without shared mutable state: command flags and the
  metrics test clock are global.
- In code comments and guides, quote allocation counts for performance, not timings or
  warm-path B/op. Commit messages and the verdicts in `docs/audit/` carry the timings.
- Charge trailing work inside the benchmark: `b.Loop()` stops the timer when it returns
  false.

## Benchmark verdicts

Compare each change with its parent on an idle machine: `make bench-compare BASE=HEAD~1`,
at least 10 rounds. Unless the spec sets other limits, a change fails when it

- adds an allocation, or
- is slower by a statistically significant 3% or more **and** 2 ns or more per operation.

Report a smaller significant slowdown with its numbers, and keep the change.

## Releases

Release notes are the tag message; there is no changelog. Put the note for a change that
operators or library users notice in its PR body, under "Release notes".

Tag a commit with green CI as `.github/workflows/release.yml` describes. `main` stays on
`latest` (chart `appVersion` and the `deploy/` images); packaging stamps the version.
Afterwards bump the install URLs in the README.
