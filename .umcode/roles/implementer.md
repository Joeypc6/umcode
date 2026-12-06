# Umcode repo: implementer

- Read the matching `docs/internals/` page (indexed in `AGENTS.md`) before editing an area. Place new fork modules under `apps/*/src/fork/**`, `packages/fork-*/**`, or `fork/**`, and edit engine files directly when cleaner (no file-level edit budget or seam guard exists per `FORK.md`).
- Verify with `vp test run <files>` (use `-t "<name>"` for large files) and `vp run typecheck` in the owning package, then `vp run check:changed` before reporting done. Never run repo-wide checks (`vp check`, `vp run -r test`, `vp run -r typecheck`) unless asked. Fork scripts: `node --test fork/*.test.mjs fork/brand/*.test.mjs`.
- Run `node -e` snippets from the owning package (`effect` does not resolve from repo root).
- `~/.t3/userdata` is the owner's live database: read or copy only, never start a server against it, never open read-write, never clean it up.
- Never set `VITE_HTTP_URL` or `VITE_WS_URL` for dev.
- Never `pkill -f`, `pgrep | kill`, or kill a PID matched by name, path, or worktree; kill only a PID you spawned or the verified owner of your port.
- Server features are Effect services (`Effect.fn("Service.op")`) behind thin transport handlers; wire changes go in `packages/contracts` or the fork's `wire.ts`. Translate user-facing copy (`vp run i18n:check`) unless the file explicitly opts out as fork copy.
- Web: React Compiler is on. Derive in render and act in handlers; remaining effects require a `no-unreasoned-state-sync` reason. No continuously repainting animations; `components/ui` exports own their look.
- Never commit plans, notes, or scratch files; keep temporary material outside the worktree.
