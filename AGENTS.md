This is a 6-member Blood workspace (`workspace.blood` + member `package.blood` manifests and `.blood` files): `pkg/dagblood`, `pkg/dagblood-console`, `pkg/dagblood-http`, `cmd/dagblood`, `bench`, and `examples/durable-ai-agent`, consuming standalone [`calionauta/stategraph.blood`](https://github.com/calionauta/stategraph.blood) (`path: "pkg/stategraph"`, `caps: []`), [`calionauta/datastar.blood`](https://github.com/calionauta/datastar.blood) (`path: "pkg/datastar"`, `pkg/lint` in `test_deps`), [`calionauta/web.blood`](https://github.com/calionauta/web.blood) (`web.assets`), [`calionauta/live.blood`](https://github.com/calionauta/live.blood), and [`calionauta/aiconnect.blood`](https://github.com/calionauta/aiconnect.blood) via `.Git`, plus Blood's official `html` package (`caps: []`) for escaping and safe URLs.
Run `blood guide` for syntax/laws, `blood guide std` for typed stdlib signatures, and `blood guide list` for all topics.
Run `blood pkg fetch` once if workspace dependencies are not cached, then run `blood --frozen check`, `blood test`, `blood bench`, and `bandage --fail-on warn` after edits (both `blood` commands auto-sync disk), plus `./scripts/check-readme-surfaces.sh`.
Run `blood lint` on edited files and resolve warnings and applicable advice; keep touched functions within `bandage` complexity limits (`bandage complexity`). Never silence real findings with `blood-lint.json` allow lists or unjustified `bandage-ignore-next-line` comments.

## Workspace Modularity & Language

- Reuse `stategraph`'s pure Sans-I/O core (`SCHEMA_SQL`, `Graph`, `step`, `plan_time_travel`, `build_lineage`, `build_revision_chain`) over `dag.blood`'s single SQLite database (`sql.Db`) — never instantiate `stategraph.sqlite.SqliteStore`.
- Keep all code, identifiers, filenames, comments, and documentation in **English**.
- **Scope & stdlib first:** Check `blood guide packages`, `std.sig`, and `pkg.sig` before writing helpers — never duplicate official Blood primitives (`html`, `std.Redacted`, `std.enc`, `std.url`, `std.bytes` SIMD), and keep test-only or optional tooling in separate `pkg/*` workspace members (`test_deps`).
- **Orthogonal, immediate-mode APIs:** Keep one primary verb per operation — let Blood carry the semantics (`mut buf`, defaulted `options = ...` with struct labels, `Vec.push`, `linear` frame tokens) instead of adding single-field wrappers, preset variants, or intermediate trees/buffers that force double passes.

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

- `README.md` = setup, usage, architecture overview, and `pkg/dagblood` embedding (only existing doc page)

Use the repo's exact filename and only pages that exist. Update the page that already owns the fact; create a new page only when no existing page can own it.
