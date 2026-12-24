# Issue tracker: GitHub

Issues, specs and tickets are GitHub issues in this repo; use `gh` (2.94+ for the flags below).

- **Before the first create** of a session, check the target with
  `gh repo view --json nameWithOwner`: in a fork `gh` can pick the upstream. Never file into
  `mattpocock/skills`, where these skills come from.
- **Read a ticket**: `gh issue view <n> --json number,title,body,labels,comments`.
  A bare `#42` may be a PR: `gh pr view 42`.
- **Sub-issue**: `gh issue create --parent <parent> ...`, or
  `gh issue edit <parent> --add-sub-issue <child>`.
- **Blocking**: native dependencies, with `gh issue create --blocked-by <n>,<n> ...` or
  `gh issue edit <child> --add-blocked-by <blocker>`. A ticket can start when
  `gh api repos/{owner}/{repo}/issues/<n> --jq .issue_dependencies_summary.blocked_by`
  is 0; `gh issue view --json blockedBy` also lists closed blockers.
- **Close**: `gh issue comment <n> --body "..."`, then `gh issue close <n>`. On an
  already-closed issue, `gh issue close --comment` drops the comment and still exits 0.
- **PRs as a request surface: no.** `/triage` reads this flag.

## Wayfinding (`/wayfinder`)

- **Map**: one issue labelled `wayfinder:map`. Tickets are its sub-issues, labelled
  `wayfinder:research`, `:prototype`, `:grilling` or `:task`.
- **Frontier**: open, unassigned, unblocked sub-issues in map order; the first wins.
  `gh api --paginate repos/{owner}/{repo}/issues/<map>/sub_issues --jq '.[] | select(.state == "open" and (.assignees | length) == 0 and .issue_dependencies_summary.blocked_by == 0) | "#\(.number) \(.title)"'`
- **Claim** first: `gh issue edit <n> --add-assignee @me`. **Resolve**: comment, close, then
  add the gist and a link under the map's `## Decisions so far`.
