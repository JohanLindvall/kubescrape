# Security policy

## Reporting a vulnerability

Please **do not open a public issue** for a security problem. Report it
privately through GitHub's
[private vulnerability reporting](https://github.com/JohanLindvall/kubescrape/security/advisories/new):
the repository's **Security** tab → **Report a vulnerability**. The report is
visible only to you and the repository's maintainers until an advisory is
published.

A useful report says:

- which component is affected — the `kubescrape` metadata service, the
  `kubescrape-agent` DaemonSet, the events/Azure singleton, the trace tier,
  the Helm chart, or one of the importable `pkg/` packages — and the commit it
  was found on;
- what can reach it: which listener, route or input, and whether it needs a
  credential (several listeners are unauthenticated by design, see below);
- how to reproduce it, and what it lets an attacker do.

## Known, accepted residuals

Some holes are deliberately left open, each with its reason and what an
operator can do about it — the unauthenticated OTLP ingest listeners among
them. They are listed in
[Accepted security residuals](docs/CONFIGURATION.md#accepted-security-residuals).
A report showing that one of them is worse than that section says is welcome.

## Supported versions

Only the [latest release](https://github.com/JohanLindvall/kubescrape/releases/latest)
is supported. Fixes land on `main` and ship in the next release; there are no
backports to older ones.

## Dependencies

CI runs [`govulncheck`](https://go.dev/doc/security/vuln/) over the shipped
build tags (`make vulncheck`) daily and on every change to `go.mod` or `go.sum`,
and the Go toolchain floor in `go.mod` is set by the standard-library
advisories that check found
([Toolchain and build floor](docs/CONFIGURATION-RUNTIME.md#toolchain-and-build-floor)).
