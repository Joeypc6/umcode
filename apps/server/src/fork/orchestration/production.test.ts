import * as NodeSqlite from "node:sqlite";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthAdministrativeClientScopes,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  EnvironmentId,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import { HttpBody, HttpClient, HttpClientRequest, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as McpOAuth from "../../auth/McpOAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpSessionRegistry from "../../mcp/McpSessionRegistry.ts";
import * as McpAppModelContext from "../../mcpApps/McpAppModelContext.ts";
import * as McpToolAccessTestkit from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as MilestoneHub from "../../milestones/MilestoneHub.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { routeLayer } from "../http.ts";
import { handlerServices, scopeFor } from "../fronts/testkit.ts";
import { issueGuestShareTokens } from "./guestShare.testkit.ts";
import { NOTE_KEY } from "./instructions.ts";
import { reconcile, reserveSlot, resetBarriers } from "./admission.ts";
import { applyMode, refreshCache } from "./membership.ts";
import {
  cachedMembership,
  drainFallbackUpserts,
  openFallback,
  putMember,
  resetForTests,
} from "./membershipCache.ts";
import { layerFile, OrchStore, storeLayer as orchStoreLayer } from "./store.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { FakeRouting, FakeWorld, fakeProvider, layerWithRoots } from "./testkit.ts";
import { layerFile as workflowsLayerFile, WorkflowsJobStore } from "../workflows/store.ts";

const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadShell: (id) => {
    const base = McpToolAccessTestkit.liveThreadShell(id as never);
    return Effect.succeed(
      id === "thread-deep"
        ? {
            ...base,
            lineage: {
              rootThreadId: ThreadId.make("thread-lead"),
              parentThreadId: ThreadId.make("thread-lead"),
              relationshipToParent: "subagent",
            },
          }
        : base,
    );
  },
  getThreadRecords: () =>
    Effect.succeed({
      subagents: [{ origin: "app_owned", status: "running", completedAt: null }],
    } as never),
});

const TOKENS = ["lead", "deep", "outsider"];

const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: () =>
    Effect.succeed({
      scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    } as never),
});

const sessions = Layer.mock(McpSessionRegistry.McpSessionRegistry)({
  resolve: (token) => Effect.succeed(TOKENS.includes(token) ? scopeFor(token) : undefined),
});

const jsonLines = (text: string) =>
  text
    .split("\n")
    .filter((line) => line.startsWith("data: ") || line.startsWith("{"))
    .map((line) => JSON.parse(line.replace(/^data: /u, "")) as { id?: number });

const environment = Layer.mergeAll(
  NodeHttpServer.layerTest,
  ServerConfig.layerTest(process.cwd(), { prefix: "orch-prod-" }).pipe(
    Layer.provide(NodeServices.layer),
  ),
  NodeServices.layer,
  NodeCrypto.layer,
);

const mcpSession = (httpClient: HttpClient.HttpClient, token: string, exposure?: string) =>
  Effect.gen(function* () {
    const headers = {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${token}`,
      ...(exposure === undefined ? {} : { "t3-tool-exposure": exposure }),
    };
    const initialize = yield* httpClient.post("/mcp", {
      headers,
      body: HttpBody.text(
        `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
        "application/json",
      ),
    });
    const rpc = (method: string, params: object) =>
      httpClient
        .post("/mcp", {
          headers: {
            ...headers,
            "mcp-session-id": initialize.headers["mcp-session-id"]!,
            "mcp-protocol-version": "2025-06-18",
          },
          body: HttpBody.text(
            JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
            "application/json",
          ),
        })
        .pipe(
          Effect.flatMap((response) => response.text),
          Effect.map((text): any => jsonLines(text).find((message) => message.id === 2)),
        );
    return {
      tools: rpc("tools/list", {}).pipe(
        Effect.map((body) =>
          (body.result.tools as ReadonlyArray<{ name: string }>).map((t) => t.name),
        ),
      ),
      call: (name: string, args: object) => rpc("tools/call", { name, arguments: args }),
    };
  });

it.live(
  "serves the orchestration tools from a cold cache and enforces the depth guard through MCP",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode(
            "thread-lead",
            { enabled: true, maxDepth: 1, source: "owner" },
            null,
          );
          yield* store.upsertMember({
            threadId: "thread-deep",
            rootThreadId: "thread-lead",
            parentThreadId: "thread-lead",
            depth: 1,
            kind: "subagent",
            source: "delegate",
          });
        }).pipe(Effect.provide(orchStoreLayer));
        yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              threads,
              auth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              sessions,
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;

        const lead = yield* mcpSession(httpClient, "lead");
        expect(yield* lead.tools).toContain("t3_orch_tree");
        const outsider = yield* mcpSession(httpClient, "outsider");
        const outsiderTools = yield* outsider.tools;
        expect(outsiderTools).not.toContain("t3_orch_tree");
        expect(outsiderTools).toContain("delegate_task");

        const deferring = yield* mcpSession(httpClient, "lead", "deferred");
        expect(yield* deferring.tools).not.toContain("t3_orch_tree");
        const found = yield* deferring.call("tool_search", { query: "orchestration tree" });
        expect(found.result.structuredContent.tools.map((tool: any) => tool.name)).toContain(
          "t3_orch_tree",
        );
        expect(yield* deferring.tools).toContain("t3_orch_tree");
        const proxying = yield* mcpSession(httpClient, "lead", "deferred-proxy");
        const viaProxy = yield* proxying.call("tool_call", { name: "t3_orch_tree", arguments: {} });
        expect(viaProxy.result.structuredContent).toMatchObject({
          rootThreadId: "thread-lead",
          maxDepth: 1,
        });
        const outsiderProxy = yield* (yield* mcpSession(
          httpClient,
          "outsider",
          "deferred-proxy",
        )).call("tool_call", { name: "t3_orch_tree", arguments: {} });
        expect(JSON.stringify(outsiderProxy)).toContain("not found");

        const deep = yield* mcpSession(httpClient, "deep");
        const refused = yield* deep.call("delegate_task", { task: "Go deeper" });
        expect(refused.result.isError).toBe(true);
        expect(JSON.stringify(refused)).toContain("depth limit 1");
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          expect(yield* store.activeCount("thread-lead")).toBe(1);
          expect(yield* store.liveReservations("thread-lead")).toEqual([]);
        }).pipe(Effect.provide(orchStoreLayer));
      }).pipe(Effect.provide(environment)),
    ),
);

it.live(
  "enforces same-session mode switch-on and switch-off across tools/list, tool_search, and cached calls",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        const leadOn = yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const mode = yield* store.putMode(
            "thread-lead",
            { enabled: true, maxDepth: 2, source: "owner" },
            null,
          );
          yield* store.upsertMember({
            threadId: "thread-deep",
            rootThreadId: "thread-lead",
            parentThreadId: "thread-lead",
            depth: 1,
            kind: "subagent",
            source: "delegate",
          });
          return mode;
        }).pipe(Effect.provide(orchStoreLayer));
        applyMode(leadOn);
        putMember("thread-deep", {
          rootThreadId: "thread-lead",
          depth: 1,
          kind: "subagent",
          parentThreadId: "thread-lead",
        });
        yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              threads,
              auth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              sessions,
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;

        const outsiderEager = yield* mcpSession(httpClient, "outsider");
        const outsiderDeferred = yield* mcpSession(httpClient, "outsider", "deferred");
        const outsiderProxy = yield* mcpSession(httpClient, "outsider", "deferred-proxy");
        expect(yield* outsiderEager.tools).not.toContain("t3_orch_tree");
        expect(yield* outsiderEager.tools).not.toContain("t3_fronts");
        expect(yield* outsiderEager.tools).not.toContain("t3_workflow_script");
        const beforeDeferred = yield* outsiderDeferred.call("tool_search", {
          query: "orchestration tree",
        });
        expect(
          beforeDeferred.result.structuredContent.tools.map((tool: any) => tool.name),
        ).not.toContain("t3_orch_tree");
        const beforeProxy = yield* outsiderProxy.call("tool_search", {
          query: "orchestration tree",
        });
        expect(
          beforeProxy.result.structuredContent.tools.map((tool: any) => tool.name),
        ).not.toContain("t3_orch_tree");

        const switchedOn = yield* OrchStore.use((store) =>
          store.putMode("thread-outsider", { enabled: true, source: "owner" }, null),
        ).pipe(Effect.provide(orchStoreLayer));
        applyMode(switchedOn);
        const afterEager = yield* outsiderEager.tools;
        expect(afterEager).toContain("t3_orch_tree");
        expect(afterEager).toContain("t3_fronts");
        expect(afterEager).toContain("t3_workflow_script");
        const afterDeferred = yield* outsiderDeferred.call("tool_search", {
          query: "orchestration tree",
        });
        expect(
          afterDeferred.result.structuredContent.tools.map((tool: any) => tool.name),
        ).toContain("t3_orch_tree");
        expect(yield* outsiderDeferred.tools).toContain("t3_orch_tree");
        const afterProxy = yield* outsiderProxy.call("tool_search", {
          query: "orchestration tree",
        });
        expect(afterProxy.result.structuredContent.tools.map((tool: any) => tool.name)).toContain(
          "t3_orch_tree",
        );
        const proxyCall = yield* outsiderProxy.call("tool_call", {
          name: "t3_orch_tree",
          arguments: {},
        });
        expect(proxyCall.result.structuredContent).toMatchObject({
          rootThreadId: "thread-outsider",
        });

        const leadSession = yield* mcpSession(httpClient, "lead");
        const deepSession = yield* mcpSession(httpClient, "deep");
        const leadDeferred = yield* mcpSession(httpClient, "lead", "deferred");
        const leadProxy = yield* mcpSession(httpClient, "lead", "deferred-proxy");
        expect(yield* leadSession.tools).toContain("t3_orch_tree");
        expect(yield* deepSession.tools).toContain("t3_orch_tree");
        expect(yield* deepSession.tools).toContain("t3_fronts");
        expect(
          (yield* leadDeferred.call("tool_search", {
            query: "orchestration tree",
          })).result.structuredContent.tools.map((tool: any) => tool.name),
        ).toContain("t3_orch_tree");
        expect(
          (yield* leadProxy.call("tool_search", {
            query: "orchestration tree",
          })).result.structuredContent.tools.map((tool: any) => tool.name),
        ).toContain("t3_orch_tree");
        expect(
          (yield* leadSession.call("t3_orch_tree", {})).result.structuredContent,
        ).toMatchObject({ rootThreadId: "thread-lead" });

        const switchedOff = yield* OrchStore.use((store) =>
          store.putMode("thread-lead", { enabled: false, source: "owner" }, leadOn.revision),
        ).pipe(Effect.provide(orchStoreLayer));
        applyMode(switchedOff);
        for (const call of [
          yield* leadSession.call("t3_orch_tree", {}),
          yield* deepSession.call("t3_orch_tree", {}),
          yield* deepSession.call("t3_fronts", { action: "list" }),
          yield* leadSession.call("t3_workflow_script", { action: "list" }),
          yield* leadProxy.call("tool_call", { name: "t3_orch_tree", arguments: {} }),
        ]) {
          expect(call.error !== undefined || call.result?.isError === true).toBe(true);
          expect(JSON.stringify(call)).toMatch(/not found|Orchestration Mode/i);
        }
        for (const search of [
          yield* leadDeferred.call("tool_search", { query: "orchestration tree" }),
          yield* leadProxy.call("tool_search", { query: "orchestration tree" }),
        ]) {
          expect(search.result.structuredContent.tools.map((tool: any) => tool.name)).not.toContain(
            "t3_orch_tree",
          );
        }
        for (const tools of [yield* leadSession.tools, yield* deepSession.tools]) {
          expect(tools).not.toContain("t3_orch_tree");
          expect(tools).not.toContain("t3_fronts");
          expect(tools).not.toContain("t3_workflow_script");
        }
      }).pipe(Effect.provide(environment)),
    ),
);

const withModelContext = <A, E>(
  body: (context: McpAppModelContext.McpAppModelContext["Service"]) => Effect.Effect<A, E, never>,
) =>
  Effect.gen(function* () {
    yield* (yield* SqlClient.SqlClient).unsafe(
      "CREATE TABLE mcp_app_model_context (thread_id TEXT, item_id TEXT, server TEXT, tool TEXT, text TEXT, updated_at TEXT, PRIMARY KEY (thread_id, item_id))",
    );
    return yield* body(yield* McpAppModelContext.McpAppModelContext);
  }).pipe(
    Effect.provide(
      McpAppModelContext.layer.pipe(
        Layer.provideMerge(NodeSqliteClient.layer({ filename: ":memory:" })),
      ),
    ),
  );

it.effect("hands the standing note to the provider through the real model context", () =>
  Effect.gen(function* () {
    resetForTests();
    applyMode(
      yield* OrchStore.use((store) =>
        store.putMode("thread-lead", { enabled: true, source: "owner" }, null),
      ),
    );
    putMember("thread-deep", {
      rootThreadId: "thread-lead",
      depth: 1,
      kind: "subagent",
      parentThreadId: "thread-lead",
    });
    yield* withModelContext((context) =>
      Effect.gen(function* () {
        const root = yield* McpAppModelContext.forProvider(context, ThreadId.make("thread-lead"));
        const member = yield* McpAppModelContext.forProvider(context, ThreadId.make("thread-deep"));
        const plain = yield* McpAppModelContext.forProvider(context, ThreadId.make("thread-plain"));
        expect(root.map((note) => note.key)).toContain(NOTE_KEY);
        expect(member.map((note) => note.key)).toContain(NOTE_KEY);
        expect(member[0]!.text).not.toBe(root[0]!.text);
        expect(plain).toEqual([]);
      }),
    );
  }).pipe(Effect.provide(orchStoreLayer.pipe(Layer.provideMerge(environment)))),
);

const readRepoFile = (path: string) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const joined = yield* Path.Path;
    return yield* fileSystem.readFileString(
      joined.resolve(import.meta.dirname, "../../../../..", path),
    );
  });

it.effect("keeps every provider turn and steer path on the notes hook", () =>
  Effect.gen(function* () {
    for (const path of [
      "apps/server/src/orchestration-v2/RunExecutionService.ts",
      "apps/server/src/orchestration-v2/ProviderTurnControlService.ts",
    ]) {
      expect(yield* readRepoFile(path)).toContain("McpAppModelContext.forProvider(");
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);

const SEAMS: ReadonlyArray<readonly [string, ReadonlyArray<string>]> = [
  [
    "apps/server/src/mcp/McpHttpServer.ts",
    ["../fork/mcp.ts", "ForkMcp.withForkTools(toolkitRegistration)"],
  ],
  [
    "apps/server/src/mcp/McpToolAccess.ts",
    ["fork/orchestration/visibility.ts", "...forkThreadOnlyPredicates"],
  ],
  [
    "apps/server/src/mcpApps/McpAppModelContext.ts",
    ["fork/orchestration/context.ts", "forkOrchestrationNotes(threadId)"],
  ],
  [
    "apps/server/src/mcp/toolkits/orchestrator/handlers.ts",
    ["forkDelegate(scope, input", "forkCancelTask(scope, input"],
  ],
  [
    "apps/server/src/workflows/WorkflowRuntime.ts",
    ["fork/workflows/host.ts", "ForkScripts.hosted(make)"],
  ],
  ["apps/server/src/server.ts", ["./fork/http.ts", "ForkHttp.routeLayer"]],
  [
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts",
    ["registerClaudePermissionReader"],
  ],
  ["apps/web/src/routes/_chat.tsx", ["ForkThreadChrome"]],
  ["apps/web/src/components/Sidebar.tsx", ["orchestrationMenuApi"]],
  ["apps/web/src/components/sidebar/SidebarThreadRow.tsx", ["OrchestrationRowMark"]],
  ["apps/web/src/components/chat/ThreadRelationshipsControl.tsx", ["ForkRoleRelationshipIcon"]],
];

it.effect("keeps every Phase 1 seam wired into the fork and listed in SEAMS.md", () =>
  Effect.gen(function* () {
    const seams = yield* readRepoFile("fork/SEAMS.md");
    for (const [path, markers] of SEAMS) {
      expect(seams, path).toContain(`\`${path}\``);
      const source = yield* readRepoFile(path);
      for (const marker of markers) expect(source, `${path}: ${marker}`).toContain(marker);
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);

const GUEST_CALLS = [
  ["t3_orch_tree", {}],
  ["t3_orch_roles", {}],
  ["t3_fronts", { action: "list" }],
  ["t3_todos", { action: "list" }],
  ["t3_workflow_script", { action: "status", runId: "script-run" }],
] as const;

const ORCH = "/api/fork/orchestration";

const FORK_ROUTES: ReadonlyArray<
  readonly [method: "GET" | "PUT" | "POST" | "DELETE", path: string, owner: number]
> = [
  ["GET", `${ORCH}/modes`, 200],
  ["GET", `${ORCH}/modes/events`, 200],
  ["GET", `${ORCH}/members/thread-lead`, 200],
  ["GET", `${ORCH}/threads/thread-lead/ops`, 200],
  ["GET", `${ORCH}/threads/thread-lead/ops/events`, 200],
  ["PUT", `${ORCH}/threads/thread-lead/mode`, 400],
  ["PUT", `${ORCH}/roles/db-expert`, 400],
  ["DELETE", `${ORCH}/roles/db-expert`, 404],
  ["POST", `${ORCH}/roles/order`, 400],
  ["PUT", `${ORCH}/threads/thread-lead/roles/reviewer`, 400],
  ["PUT", `${ORCH}/cooldowns`, 400],
  ["DELETE", `${ORCH}/cooldowns/codex/gpt-5`, 200],
  ["POST", `${ORCH}/threads/thread-lead/todos/a/actions`, 400],
  ["POST", `${ORCH}/threads/thread-lead/flags/quiet/1/dismiss`, 200],
  ["GET", "/api/fork/fronts?threadId=thread-lead", 200],
  ["GET", "/api/fork/fronts/events?threadId=thread-lead", 200],
  ["POST", "/api/fork/fronts/retire", 400],
  ["POST", "/api/fork/fronts/unpark", 400],
  ["GET", "/api/fork/workflows/runs/script-run/events?threadId=thread-lead", 200],
  ["GET", "/api/fork/workflows/threads/thread-lead/runs", 200],
  ["GET", "/api/fork/workflows/threads/thread-lead/events/stream", 200],
  ["POST", "/api/fork/workflows/runs/script-run/pause", 400],
  ["POST", "/api/fork/workflows/runs/script-run/resume", 400],
  ["POST", "/api/fork/workflows/runs/script-run/steer", 400],
  ["GET", "/api/fork/workflows/runs/script-run/timeline?threadId=thread-lead", 200],
  ["GET", "/api/fork/achat/identities", 403],
  ["PUT", "/api/fork/orchestration/threads/thread-lead/achat", 403],
  ["GET", "/api/fork/achat/threads/thread-lead/channels", 404],
  ["GET", "/api/fork/achat/threads/thread-lead/history", 404],
  ["GET", "/api/fork/achat/threads/thread-lead/events", 404],
  ["GET", "/api/fork/achat/threads/thread-lead/files/f1", 404],
];

const authEnvironmentId = EnvironmentId.make("environment-orch-prod");

const realAuth = McpOAuth.layerMcpClientAuthenticator.pipe(
  Layer.provideMerge(Layer.mergeAll(EnvironmentAuth.layer, McpSessionRegistry.layer)),
  Layer.provideMerge(
    Layer.mock(ServerEnvironment.ServerEnvironment)({
      getEnvironmentId: Effect.succeed(authEnvironmentId),
    }),
  ),
  Layer.provideMerge(SqlitePersistence.layerMemory),
  Layer.provide(ServerSecretStore.layer),
  Layer.provide(ManagedPolicy.layerTest()),
  Layer.provideMerge(ServerEnvironment.layerIdentity),
);

const runningScript = Layer.mock(Workflows.Workflows)({
  get: () =>
    Effect.succeed({
      run: {
        status: "running",
        detail: null,
        result: null,
        startedAt: "2026-01-01T00:00:00.000Z",
        updatedAt: "2026-01-01T00:00:00.000Z",
        endedAt: null,
      },
      steps: [],
      references: [],
    } as never),
});

const rawMcp = (httpClient: HttpClient.HttpClient, token: string, method: string, params: object) =>
  httpClient.post("/mcp", {
    headers: {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${token}`,
      "mcp-protocol-version": "2025-06-18",
    },
    body: HttpBody.text(
      JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
      "application/json",
    ),
  });

const sendRoute = (
  httpClient: HttpClient.HttpClient,
  method: "GET" | "PUT" | "POST" | "DELETE",
  path: string,
  authorization: string | undefined,
) =>
  HttpClient.withScope(httpClient)
    .execute(
      HttpClientRequest.make(method)(path).pipe(
        HttpClientRequest.setHeaders(authorization === undefined ? {} : { authorization }),
        method === "GET" || method === "DELETE"
          ? (request) => request
          : HttpClientRequest.bodyJsonUnsafe({}),
      ),
    )
    .pipe(
      Effect.map((response) => response.status),
      Effect.scoped,
    );

it.live("rejects an issued guest share token at /mcp and with 401 on every fork HTTP route", () =>
  Effect.scoped(
    Effect.gen(function* () {
      resetForTests();
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
        yield* refreshCache();
      }).pipe(Effect.provide(orchStoreLayer));
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const forkDirectory = `${config.stateDir}/fork`;
      yield* fileSystem.makeDirectory(forkDirectory, { recursive: true });
      yield* Effect.gen(function* () {
        const jobs = yield* WorkflowsJobStore;
        yield* jobs.admit({
          startKey: "key",
          hostVersion: 1,
          callerThreadId: "thread-lead",
          projectId: "p",
          payloadJson: JSON.stringify({ meta: { name: "review" } }),
        });
        yield* jobs.started("key", "script-run");
      }).pipe(Effect.provide(workflowsLayerFile(`${forkDirectory}/workflows.sqlite`)));
      const guest = yield* issueGuestShareTokens;
      yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(
        Layer.provide(Layer.mergeAll(handlerServices, MilestoneHub.layer, threads, runningScript)),
        Layer.provide(ServerSettings.layerTest()),
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const auth = yield* EnvironmentAuth.EnvironmentAuth;
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const owner = yield* auth.issueSession({ label: "owner" });
      const issue = (threadId: string) =>
        registry
          .issue({ threadId: ThreadId.make(threadId), providerInstanceId: "codex" as never })
          .pipe(Effect.map((issued) => issued.config.authorizationHeader.slice(7)));

      const lead = yield* mcpSession(httpClient, yield* issue("thread-lead"));
      const leadTools = yield* lead.tools;
      for (const [tool, args] of GUEST_CALLS) {
        expect(leadTools, `the lead lists ${tool}`).toContain(tool);
        expect((yield* lead.call(tool, args)).error, `the lead calls ${tool}`).toBeUndefined();
      }
      const outsider = yield* mcpSession(httpClient, yield* issue("thread-outsider"));
      const outsiderTools = yield* outsider.tools;
      for (const [tool, args] of GUEST_CALLS) {
        expect(outsiderTools, `the outsider lists ${tool}`).not.toContain(tool);
        expect(JSON.stringify(yield* outsider.call(tool, args))).not.toContain("rootThreadId");
      }

      for (const [kind, token] of [
        ["invite", guest.invite],
        ["session", guest.session],
      ] as const) {
        const messages: ReadonlyArray<readonly [string, object]> = [
          [
            "initialize",
            {
              protocolVersion: "2025-06-18",
              capabilities: {},
              clientInfo: { name: "guest", version: "1.0.0" },
            },
          ],
          ["tools/list", {}],
          ...GUEST_CALLS.map(
            ([tool, args]) => ["tools/call", { name: tool, arguments: args }] as const,
          ),
        ];
        for (const [method, params] of messages) {
          const response = yield* rawMcp(httpClient, token, method, params);
          const label = `guest ${kind} ${method} ${JSON.stringify(params).slice(0, 40)}`;
          expect(response.status, label).toBe(401);
          expect(response.headers["www-authenticate"], label).toContain('error="invalid_token"');
          expect(yield* response.json, label).toEqual({
            error: "invalid_mcp_credential",
            message: "A valid T3 Code MCP credential is required.",
          });
        }
      }

      for (const [method, path, ownerStatus] of FORK_ROUTES) {
        for (const [who, authorization] of [
          ["anonymous", undefined],
          ["guest invite", `Bearer ${guest.invite}`],
          ["guest session", `Bearer ${guest.session}`],
        ] as const) {
          expect(
            yield* sendRoute(httpClient, method, path, authorization),
            `${who} ${method} ${path}`,
          ).toBe(401);
        }
        expect(
          yield* sendRoute(httpClient, method, path, `Bearer ${owner.token}`),
          `owner ${method} ${path}`,
        ).toBe(ownerStatus);
      }

      const admin = yield* auth.issueSession({
        label: "admin",
        scopes: AuthAdministrativeClientScopes,
      });
      const stdIds = yield* HttpClient.withScope(httpClient)
        .get("/api/fork/achat/identities", { headers: { authorization: `Bearer ${owner.token}` } })
        .pipe(
          Effect.flatMap((response) =>
            Effect.map(response.json, (body) => ({ status: response.status, body })),
          ),
          Effect.scoped,
        );
      expect(stdIds).toMatchObject({ status: 403, body: { error: "insufficient_scope" } });
      const stdBind = yield* HttpClient.withScope(httpClient)
        .execute(
          HttpClientRequest.put("/api/fork/orchestration/threads/thread-lead/achat").pipe(
            HttpClientRequest.setHeaders({ authorization: `Bearer ${owner.token}` }),
            HttpClientRequest.bodyJsonUnsafe({
              identity: null,
              listenerEnabled: false,
              storageHosts: [],
              expectedRevision: 0,
            }),
          ),
        )
        .pipe(
          Effect.flatMap((response) =>
            Effect.map(response.json, (body) => ({ status: response.status, body })),
          ),
          Effect.scoped,
        );
      expect(stdBind).toMatchObject({ status: 403, body: { error: "insufficient_scope" } });

      expect(
        yield* sendRoute(httpClient, "GET", "/api/fork/achat/identities", `Bearer ${admin.token}`),
      ).toBe(200);
      const adminUnbind = yield* HttpClient.withScope(httpClient)
        .execute(
          HttpClientRequest.put("/api/fork/orchestration/threads/thread-lead/achat").pipe(
            HttpClientRequest.setHeaders({ authorization: `Bearer ${admin.token}` }),
            HttpClientRequest.bodyJsonUnsafe({
              identity: null,
              listenerEnabled: false,
              storageHosts: [],
              expectedRevision: 0,
            }),
          ),
        )
        .pipe(
          Effect.flatMap((response) =>
            Effect.map(response.json, (body) => ({ status: response.status, body })),
          ),
          Effect.scoped,
        );
      expect(adminUnbind).toMatchObject({ status: 200, body: { version: 1, achat: null } });

      const deep = yield* mcpSession(httpClient, yield* issue("thread-deep"));
      expect(yield* lead.tools).not.toContain("t3_achat");
      expect(yield* outsider.tools).not.toContain("t3_achat");
      expect(yield* deep.tools).not.toContain("t3_achat");
      const bound = yield* OrchStore.use((store) =>
        store.putAChatBinding({
          rootThreadId: "thread-lead",
          identity: "@alice/bot",
          listenerEnabled: false,
          storageHosts: [],
          boundBySession: "admin-1",
          expectedRevision: 0,
        }),
      ).pipe(Effect.provide(orchStoreLayer));
      expect(yield* lead.tools).toContain("t3_achat");
      expect(yield* outsider.tools).not.toContain("t3_achat");
      expect(yield* deep.tools).not.toContain("t3_achat");
      yield* OrchStore.use((store) =>
        store.deleteAChatBinding("thread-lead", bound.revision, "unbound"),
      ).pipe(Effect.provide(orchStoreLayer));
      expect(yield* lead.tools).not.toContain("t3_achat");
    }).pipe(Effect.provide(realAuth.pipe(Layer.provideMerge(environment)))),
  ),
);

it.live(
  "lists the orchestration tools to a script worker on its very first tools/list, cache cold",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const forkDirectory = path.join(config.stateDir, "fork");
        yield* fileSystem.makeDirectory(forkDirectory, { recursive: true });
        const workflowsPath = path.join(forkDirectory, "workflows.sqlite");
        const projectionPath = path.join(forkDirectory, "projection.sqlite");
        resetForTests();
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
          yield* refreshCache();
        }).pipe(Effect.provide(orchStoreLayer));
        yield* Effect.gen(function* () {
          const jobs = yield* WorkflowsJobStore;
          yield* jobs.admit({
            startKey: "key",
            hostVersion: 1,
            callerThreadId: "thread-lead",
            projectId: "p",
            payloadJson: "{}",
          });
          yield* jobs.started("key", "script-run");
          yield* jobs.appendCall("script-run", "a", { callHash: "a", call: {} });
          yield* jobs.journalAttempt({
            runId: "script-run",
            callName: "a",
            payloadJson: "{}",
            payloadHash: "a",
            reservationId: "res-a",
          });
          yield* jobs.bindAttemptChild("script-run", "a", "child-run");
        }).pipe(Effect.provide(workflowsLayerFile(workflowsPath)));
        const projection = new NodeSqlite.DatabaseSync(projectionPath);
        projection.exec(
          "CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, payload_json TEXT, deleted_at TEXT)",
        );
        projection.exec("CREATE TABLE orchestration_v2_events (sequence INTEGER PRIMARY KEY)");
        const insert = projection.prepare(
          "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, NULL)",
        );
        insert.run("thread-lead", JSON.stringify({}));
        insert.run(
          "thread-sw",
          JSON.stringify({
            lineage: {
              parentThreadId: "thread-lead",
              relationshipToParent: null,
              workflowStep: true,
            },
            workflowRun: { runId: "child-run" },
          }),
        );
        projection.close();
        const close = openFallback({ projectionPath, workflowsPath });
        yield* Effect.addFinalizer(() => Effect.sync(close));
        yield* HttpRouter.serve(McpHttpServer.layer, {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              threads,
              auth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              Layer.mock(McpSessionRegistry.McpSessionRegistry)({
                resolve: (token) => Effect.succeed(token === "sw" ? scopeFor("sw") : undefined),
              }),
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        expect(cachedMembership("thread-sw")).toBeUndefined();
        const worker = yield* mcpSession(httpClient, "sw");
        const listed = yield* worker.tools;
        expect(listed).toContain("t3_orch_tree");
        expect(listed).toContain("t3_fronts");
        expect(cachedMembership("thread-sw")).toMatchObject({
          rootThreadId: "thread-lead",
          kind: "script_worker",
          depth: 1,
        });
        expect(drainFallbackUpserts().map((upsert) => upsert.threadId)).toContain("thread-sw");
      }).pipe(Effect.provide(environment)),
    ),
);

it.effect(
  "binds a reservation whose dispatch landed before a crash, without counting it twice",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    const key = "command:mcp:ns:delegate-task:dispatched";
    fake.receipts.add(key);
    const slot = reserveSlot({
      rootThreadId: "root",
      parentThreadId: "root",
      kind: "local_delegate",
      requestKey: key,
      requestNamespace: "ns",
      clientRequestId: "dispatched",
    });
    return Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "orch-crash-bind-" });
      const filename = path.join(directory, "orchestration.sqlite");
      const firstId = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const first = yield* slot;
        expect(first._tag).toBe("Reserved");
        expect(yield* store.activeCount("root")).toBe(1);
        return first._tag === "Reserved" ? first.row.id : undefined;
      }).pipe(
        Effect.provide(Layer.mergeAll(layerWithRoots(["root"], layerFile(filename)), fake.layer)),
      );
      resetForTests();
      resetBarriers();
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* refreshCache();
        expect(yield* store.reservationByKey("local_delegate", key)).toMatchObject({
          id: firstId,
          state: "reserved",
        });
        yield* reconcile();
        const row = yield* store.reservationByKey("local_delegate", key);
        expect(row).toMatchObject({ id: firstId, state: "bound" });
        expect(yield* store.activeCount("root")).toBe(1);
        const replay = yield* slot;
        expect(replay._tag === "Reserved" && replay.row.id === firstId).toBe(true);
        expect(yield* store.activeCount("root")).toBe(1);
      }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer));
  },
);

it.live("t3_orch_delegate starts a task that upstream task_status reads through one service", () =>
  Effect.scoped(
    Effect.gen(function* () {
      resetForTests();
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const lead = ThreadId.make("thread-lead");
      const child = ThreadId.make("thread-reviewer");
      const commands: Array<{ readonly modelSelection?: { readonly model: string } }> = [];
      const task = () => ({
        id: "node:review-task",
        threadId: lead,
        origin: "app_owned",
        childThreadId: child,
        providerInstanceId: "codex",
        model: "gpt-5",
        status: "running",
        result: null,
      });
      const delegating = Layer.mock(ThreadManagement.ThreadManagementService)({
        hasReceipt: () => Effect.succeed(false),
        getThreadShell: (id) =>
          Effect.succeed({
            ...McpToolAccessTestkit.liveThreadShell(id as never),
            modelSelection: { instanceId: "codex", model: "gpt-5" },
          } as never),
        getThreadRecords: (id) =>
          Effect.sync(
            () =>
              (id === lead
                ? {
                    thread: {
                      id: lead,
                      projectId: "project-lead",
                      modelSelection: { instanceId: "codex", model: "gpt-5" },
                      runtimeMode: "full-access",
                      interactionMode: "default",
                    },
                    runs: [
                      {
                        id: "run-lead",
                        ordinal: 1,
                        status: "running",
                        rootNodeId: "node-lead",
                        providerInstanceId: "codex",
                        modelSelection: { instanceId: "codex", model: "gpt-5" },
                      },
                    ],
                    contextTransfers: [],
                    subagents: commands.length > 0 ? [task()] : [],
                  }
                : {
                    thread: { id, title: "Reviewer" },
                    runs: [],
                    contextTransfers: [],
                    messages: [],
                    subagents: [],
                    providerThreads: [],
                    providerTurns: [],
                    runtimeRequests: [],
                    turnItems: [],
                  }) as never,
          ),
        dispatch: (command) =>
          Effect.sync(() => {
            commands.push(command as never);
            return {
              sequence: commands.length,
              storedEvents: [{ event: { type: "subagent.updated", payload: task() } }],
            } as never;
          }),
      });
      const routing = new FakeRouting([
        fakeProvider({ instanceId: "codex", driver: "codex", models: ["gpt-5"] }),
      ]);
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        applyMode(yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null));
        yield* saveRole("reviewer", {
          chain: [{ providerInstanceId: "codex", model: "gpt-5" }],
          expectedRevision: 1,
        });
      }).pipe(Effect.provide(orchStoreLayer));
      yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(
        Layer.provide(
          Layer.mergeAll(
            handlerServices,
            MilestoneHub.layer,
            delegating,
            routing.layer(),
            auth,
            Layer.succeed(SessionStore.SessionStore, {} as never),
            sessions,
          ),
        ),
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const session = yield* mcpSession(httpClient, "lead");
      expect(yield* session.tools).toEqual(
        expect.arrayContaining(["t3_orch_delegate", "t3_orch_roles", "task_status"]),
      );
      const roles = yield* session.call("t3_orch_roles", {});
      expect(roles.result.structuredContent.roles).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            slug: "reviewer",
            route: expect.objectContaining({
              via: "reviewer",
              target: { providerInstanceId: "codex", model: "gpt-5", effort: null },
            }),
          }),
        ]),
      );
      const unknown = yield* session.call("t3_orch_delegate", { role: "nobody", task: "Review" });
      expect(unknown.result.isError).toBe(true);
      expect(JSON.stringify(unknown)).toContain("Unknown role nobody");
      const delegated = yield* session.call("t3_orch_delegate", {
        role: "reviewer",
        task: "Review the change.",
      });
      expect(delegated.result.isError).not.toBe(true);
      const started = delegated.result.structuredContent;
      expect(started).toMatchObject({
        taskId: "node:review-task",
        childThreadId: child,
        route: { roleSlug: "reviewer", via: "reviewer", entryIndex: 0 },
      });
      expect(commands[0]?.modelSelection).toMatchObject({ model: "gpt-5" });
      const status = yield* session.call("task_status", { taskId: started.taskId });
      expect(status.result.structuredContent).toMatchObject({
        taskId: "node:review-task",
        childThreadId: child,
      });
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        expect(yield* store.getMember(child)).toMatchObject({
          roleSlug: "reviewer",
          roleSource: "orch_delegate",
        });
      }).pipe(Effect.provide(orchStoreLayer));
    }).pipe(Effect.provide(environment)),
  ),
);
