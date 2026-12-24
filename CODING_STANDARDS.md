# Coding standards

For writing and reviewing code in this repository. Formatting, lint and license
headers are enforced by `make check`.

## Comments

- Restructure or rename code until it needs no comment.
- Comment only what the code cannot show, such as a constraint and what breaks
  without it, and keep it very brief.
- State a constraint once, at the code it governs. The agent guides hold only rules that
  span packages or have no single code site.
- Describe the current contract. Change history belongs in the commit message.
- Delete comments that restate the code, or its history, in code you touch.

## Simplicity

- Prefer the simplest code that meets the contract, above all on cold paths:
  startup, configuration, validation and error handling.
- Complexity needs a measured cost or a concrete failure it prevents. On a cold
  path, accept slower code or a coarser check instead, and document any valid
  input it refuses.

## Structure

- Reuse the [shared primitives](docs/AGENTS-INVARIANTS.md#shared-primitives)
  instead of adding another implementation of the same decision.
- Public packages under `pkg/` must never import `internal/`.
- Do not add `recover()`. Fix panics at the parsing or conversion boundary.

## Concurrent tests

- Wait for the last state the test asserts, not an earlier sign of it, or run
  the test in a `testing/synctest` bubble. When the code under test can still
  act after that state, the assertions must allow for it.
- Drive time-dependent code with an injectable clock or a `synctest` bubble, not sleeps.

## Performance

- Keep hot paths allocation-disciplined.
- Avoid `reflect` in production code, above all on hot paths. Use concrete types,
  generics or a type switch. Tests may use it.
- Benchmarks use `b.Loop()`. Allocation budgets also need
  `testing.AllocsPerRun` tests, which skip under `-race` through
  `internal/testrace.Enabled`.
