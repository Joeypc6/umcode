# Umcode repo: lead

- Slice along this repo's seams: contracts/wire, server services + MCP/HTTP handlers, web, mobile, and `provider-core` instructions. One owner per file; lanes in one worktree use `t3_orch_plan` with `workspace:{mode:"shared", path:<worktree>}`.
- Each lane runs its own `vp test run <files>` and `vp run typecheck`; Lead runs `vp run check:changed` once on the integrated branch before handback.
- User-visible frontend work gets one integrated pass in a real client (`test-t3-app` for web, `test-t3-mobile` for mobile) by Lead; delegated agents never launch dev servers.
- Never open a PR unless asked; check `git remote get-url origin` before any forge command. Commit titles are conventional and plain.
