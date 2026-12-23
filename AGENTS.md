# Repository guidance

kubescrape has two binaries in one image. `cmd/kubescrape` serves Kubernetes
metadata from informer caches. `cmd/kubescrape-agent` collects and exports
telemetry; it runs as a per-node DaemonSet, a singleton Deployment (Kubernetes
events, Azure diagnostics) and the trace tier's StatefulSet.

Read before you change:

- any code: [CODING_STANDARDS.md](CODING_STANDARDS.md), the comments on the symbols you
  touch (constraints are stated there), and your subsystem's section of
  [the invariants](docs/AGENTS-INVARIANTS.md);
- build tags, dependencies, generated files, flags, benchmarks, e2e or a release:
  [development](docs/AGENTS-DEVELOPMENT.md);
- a flag, config key or operator-visible behavior: its page in
  [the configuration index](docs/CONFIGURATION.md).

## Rules that apply everywhere

- Preserve attribution and delivery contracts. Explain and count refusals,
  degradation and data loss; a failed dependency must never look like success.
- Run `make race` for concurrency changes, and verify informer, store or HTTP API
  changes against a real cluster (`make e2e`).
- Document accepted security residuals at the code and, when an operator can act on
  them, in [the roster](docs/CONFIGURATION.md#accepted-security-residuals).

## Commands

Use `make`, which passes the build tags; bare `go build` and `go test` leave out the
optional agent pipelines. Loop on `make quick PKG=./internal/server`, finish with
`make check`, and run `make check-all` before a merge.

## Agent skills

- Issues and specs are GitHub issues: [issue tracker](docs/agents/issue-tracker.md).
- Glossary and ADRs: [domain docs](docs/agents/domain.md).
