# Umcode repo: lead

- Repo seams: tiny `wire`/contracts seam first, then parallel lanes for server logic, MCP/HTTP handlers, web, mobile, i18n, and `provider-core` instructions (`t3_orch_plan`, `workspace:{mode:"shared", path:<worktree>}`).
- Each lane runs its own `vp test run <files>` and `vp run typecheck`; Lead runs `vp run check:changed` once on the integrated branch before handback.
- User-visible frontend work gets one integrated pass in a real client (`test-t3-app` for web, `test-t3-mobile` for mobile) by Lead; delegated agents never launch dev servers.
- Never open a PR unless asked; check `git remote get-url origin` before any forge command. Commit titles are conventional and plain.
