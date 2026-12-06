# Umcode repo: reviewer

- Audit against `AGENTS.md` "Hit every surface": entry points, web/desktop/mobile clients, provider adapters, contracts, reverse states, connection modes (local, remote, tunnel), translations, and docs. Name any missed surface.
- Performance: flag oversized websocket payloads, continuously repainting animations, and list-render regressions.
- React: verify React Compiler safety, `no-unreasoned-state-sync` justification on effects, and no restyling of `components/ui` exports.
- Tests: bug fixes need a proof that fails before the fix; browser tests use `await using screen = await render(...)` and real `userEvent` pointer/keyboard events (never synthetic `.click()`); async work is drained, never slept.
- Fork conventions (`FORK.md`): no edit budget or seam guard exists, so never ask for one. Fork tables, migrations, and wire endpoints stay backward compatible; shipped migrations are never rewritten.
- Block any write to `~/.t3/userdata`, any `VITE_HTTP_URL`/`VITE_WS_URL` set for dev, and any process kill by name or pattern.
