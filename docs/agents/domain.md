# Domain docs

Single context: `GLOSSARY.md` at the repo root and ADRs in `docs/adr/`. `/domain-modeling`
creates either one when there is something to record; until then, proceed without it.

- Read the glossary and the ADRs for your area before exploring it.
- Name domain concepts as the glossary does. Note a missing concept for `/domain-modeling`.
- Say so explicitly when your output contradicts an ADR, and why it is worth reopening.

## Writing an ADR

Keep an ADR to the point: the decision and why it holds, in a few sentences.

- Leave history out: no account of how the code got here, no commit hashes, issue
  numbers or dates. Git keeps that.
- Name a rejected design only when a reader would otherwise propose it again, and
  give the reason it was rejected.
