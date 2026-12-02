# Fork Seams

Every modification to an upstream-owned file must be listed in the table below.
Keep each seam as small as possible (typically 1 line calling into fork-owned code).
Verified by `node fork/check-seams.mjs`.

| File                                                                | Max +/- lines | Owner             | Purpose                                                                                                                      |
| ------------------------------------------------------------------- | ------------- | ----------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `AGENTS.md`                                                         | 1             | core              | Point agents at `FORK.md` conflict-area rules                                                                                |
| `apps/server/src/cli/update.ts`                                     | 3             | update            | Import `forkUpdate` and wrap `runUpdate` so `umcode update` also updates the desktop AppImage from the install receipt       |
| `apps/server/src/mcp/McpHttpServer.ts`                              | 4             | fronts, workflows | Add fork MCP toolkits (`t3_fronts`, `t3_workflow_script`) and their stores outside `layerTools` via `withForkTools`          |
| `apps/server/src/orchestration-v2/Adapters/AntigravityAdapterV2.ts` | 16            | G-acp             | Antigravity runtime tracking, steer guard, real prompt errors, held-turn settlement hook                                     |
| `apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts`      | 2             | workflows         | Register live session reader so `t3_workflow_script` positively verifies Claude `bypassPermissions`                          |
| `packages/provider-acp/src/server/adapter.ts`                       | 59            | G-acp             | Flavor hook that hands held-turn settlement operations to fork code                                                          |
| `apps/server/src/mcp/toolkits/orchestrator/handlers.ts`             | 3             | fronts            | Append open-fronts note to `delegate_task` result `next`                                                                     |
| `apps/server/src/workflows/WorkflowRuntime.ts`                      | 3             | workflows         | Host the `umcode-script`/`umcode-agent` definitions and the script driver by wrapping the engine factory with `hosted(make)` |
| `apps/server/src/server.ts`                                         | 4             | fronts, workflows | Mount fork HTTP routes `/api/fork/fronts*` and `/api/fork/workflows/runs/*`                                                  |
| `apps/web/src/routes/_chat.tsx`                                     | 4             | fronts, workflows | Mount per-thread Fronts drawer and Scripts panel                                                                             |
