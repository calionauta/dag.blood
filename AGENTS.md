This is a 3-member Blood workspace (`workspace.blood` + member `package.blood` manifests and `.blood` files): `pkg/dagblood`, `pkg/stategraph`, and `cmd/dagblood`.
Run `blood guide` for syntax/laws, `blood guide std` for typed stdlib signatures, and `blood guide list` for all topics.
Run `blood pkg fetch` once if workspace dependencies are not cached, then run `blood check`, `blood test`, and `bandage --fail-on warn` after edits (both `blood` commands auto-sync disk). Verify all three members (`pkg/dagblood`, `cmd/dagblood`, and standalone `(cd pkg/stategraph && blood check && blood test)`) plus `./scripts/check-readme-surfaces.sh`.
Run `blood lint` on edited files and resolve warnings and applicable advice; keep touched functions within `bandage` complexity limits (`bandage complexity`). Never silence real findings with `blood-lint.json` allow lists or unjustified `bandage-ignore-next-line` comments.

## Workspace Modularity & Language

- Keep `pkg/stategraph` standalone and embeddable (`deps: [bsqlite]` only, with zero HTTP/console/DAG dependencies).
- Keep all code, identifiers, filenames, comments, and documentation in **English**.

## Testing Standards (High-Value Only)

- **What makes a test valuable**: A test must prove real runtime behavior, durable SQLite state transitions, typed error contracts, security/containment boundaries, or real integration wiring end-to-end.
- **Forbidden anti-patterns**:
  - Boilerplate or tautological checks.
  - Raw-SQL seeding that pretends to verify runtime emission (e.g., manual `INSERT` into `events` or fabricating `task_queue` statuses).
  - Loose assertions such as `status == 403 || status == 400 || status == 404` that mask bypasses.
  - HTML/CSS substring-only smoke checks where DB mutation or protocol semantics matter.
  - Testing dead helpers with zero production callers.
  - Duplicating tests already owned by external packages (e.g., `datastar.blood`) or asserting brittle magic byte lengths.
  - Hardcoded `/tmp` paths without `TempDir`/`defer` cleanup.
- **Cost-benefit discipline (when NOT to write a test)**: Weigh compile, runtime, and maintenance cost against real regression risk. Do NOT add tests for trivial constructors or getters, redundant duplicates of already-proven invariants, or cosmetic formatting/ASCII/CSS details that churn without catching real bugs. Prefer consolidated scenario or table-driven behavioral tests over dozens of shallow micro-tests.

## Where Docs Live

- `README.md` = setup, usage, architecture overview, and `pkg/stategraph` embedding (only existing doc page)

Use the repo's exact filename and only pages that exist. Update the page that already owns the fact; create a new page only when no existing page can own it.
