# Fork Seams

Every modification to an upstream-owned file must be listed in the table below.
Keep each seam as small as possible (typically 1 line calling into fork-owned code).
Verified by `node fork/check-seams.mjs`.

| File                                                                | Max +/- lines | Owner                                   | Purpose                                                                                                                      |
| ------------------------------------------------------------------- | ------------- | --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `AGENTS.md`                                                         | 1             | core                                    | Point agents at `FORK.md` conflict-area rules                                                                                |
| `apps/server/src/cli/update.ts`                                     | 3             | update                                  | Import `forkUpdate` and wrap `runUpdate` so `umcode update` also updates the desktop AppImage from the install receipt       |
| `apps/server/src/mcp/McpHttpServer.ts`                              | 2             | fronts, workflows, orchestration, achat | Register every fork MCP toolkit via `ForkMcp.withForkTools`                                                                  |
| `apps/server/src/mcp/McpToolAccess.ts`                              | 2             | orchestration                           | Register fork thread-only visibility predicates by identity via `forkThreadOnlyPredicates`                                   |
| `apps/server/src/mcpApps/McpAppModelContext.ts`                     | 4             | orchestration                           | Append Orchestration Mode standing notes to `appContext` via `forkOrchestrationNotes`                                        |
| `apps/server/src/orchestration-v2/Adapters/AntigravityAdapterV2.ts` | 16            | G-acp                                   | Antigravity runtime tracking, steer guard, real prompt errors, held-turn settlement hook                                     |
| `apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts`      | 2             | workflows                               | Register live session reader so `t3_workflow_script` positively verifies Claude `bypassPermissions`                          |
| `packages/provider-acp/src/server/adapter.ts`                       | 59            | G-acp                                   | Flavor hook that hands held-turn settlement operations to fork code                                                          |
| `apps/server/src/mcp/toolkits/orchestrator/handlers.ts`             | 5             | fronts, orchestration                   | `forkDelegate` (depth/breadth guard, brief line, open-fronts note) and `forkCancelTask` (ancestor cancel)                    |
| `apps/server/src/workflows/WorkflowRuntime.ts`                      | 3             | workflows                               | Host the `umcode-script`/`umcode-agent` definitions and the script driver by wrapping the engine factory with `hosted(make)` |
| `apps/server/src/server.ts`                                         | 2             | fronts, workflows, orchestration, achat | Mount every `/api/fork/*` route and fork daemon via `ForkHttp.routeLayer`                                                    |
| `apps/web/src/routes/_chat.tsx`                                     | 5             | orchestration                           | Wrap thread route with `ForkThreadChrome` for full-bleed Orchestrator Workspace                                              |
| `apps/web/src/components/Sidebar.tsx`                               | 3             | orchestration                           | Thread context menu item to switch Orchestration Mode                                                                        |
| `apps/web/src/components/sidebar/SidebarThreadRow.tsx`              | 3             | orchestration                           | Coordinator mark and live summary badge on orchestration root rows                                                           |
| `apps/web/src/components/chat/ThreadRelationshipsControl.tsx`       | 4             | orchestration                           | Swap subagent provider logo for role glyph in Lineage for orchestration members                                              |
