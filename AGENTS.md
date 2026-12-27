This is a Blood package (`package.blood` + `.blood` files).
Run `blood guide` for syntax/laws, `blood guide std` for typed stdlib signatures, and `blood guide list` for all topics.
Run `blood check`, `blood test`, and `bandage --fail-on warn` after edits (both `blood` commands auto-sync disk; do not add `bandage-ignore-next-line` without a concrete reason).

## Workspace Modularity & Language

- Keep `pkg/stategraph` standalone and embeddable (depending only on `bsqlite`, with zero HTTP/console/DAG dependencies).
- Keep all code, identifiers, filenames, comments, and documentation in **English**.

## Where Docs Live

- `README.md` = setup, usage, architecture overview, and `pkg/stategraph` embedding (only existing doc page)

Use the repo's exact filename and only pages that exist. Update the page that already owns the fact; create a new page only when no existing page can own it.
