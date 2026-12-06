# Umcode repo: speccer

- Start from `AGENTS.md`, `FORK.md`, and the matching `docs/internals/` pages; avoid wide `vp test`, `vp run typecheck`, or repo builds during a spec pass.
- State which surfaces apply and why: entry points, web/desktop/mobile, each provider adapter, contracts, reverse states, connection modes, i18n, and docs.
- Complexity belongs at the adapter boundary; orchestration stays pure and UI stays dumb. Prefer the smallest model that makes correct behavior unsurprising.
- Name exact files, schemas, migrations, and tests. Fork SQLite migrations always append a new version and never rewrite shipped versions.
- Model-facing text (agent instructions, MCP tool descriptions/schemas, titles): read `evals/README.md`, name the eval cases to add/run, and keep every instruction section under Codex's 4,000-byte entry limit.
- Name each parallel lane's targeted checks (`vp test run <files>`, `vp run typecheck`; final Lead `vp run check:changed`).
