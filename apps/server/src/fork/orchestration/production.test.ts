import * as NodeSqlite from "node:sqlite";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpSessionRegistry from "../../mcp/McpSessionRegistry.ts";
import * as McpAppModelContext from "../../mcpApps/McpAppModelContext.ts";
import * as McpToolAccessTestkit from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as MilestoneHub from "../../milestones/MilestoneHub.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { routeLayer } from "../http.ts";
import { handlerServices, scopeFor } from "../fronts/testkit.ts";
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
import { FakeWorld, layerWithRoots } from "./testkit.ts";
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

const guestScope = () => ({
  ...scopeFor("guest"),
  thread: undefined,
  client: { sessionId: "guest", label: "Guest", access: "approval-required" as const },
});

const GUEST_CALLS = [
  ["t3_orch_tree", {}],
  ["t3_fronts", { action: "list" }],
  ["t3_workflow_script", { action: "status", runId: "script-run" }],
] as const;

const headerAuth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: (request) =>
    request.headers.authorization === undefined
      ? Effect.fail(new EnvironmentAuth.ServerAuthMissingCredentialError({}))
      : Effect.succeed({
          scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
        } as never),
});

it.live(
  "hides and refuses the orchestration tools for a guest client and a non-member thread",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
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
              headerAuth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              Layer.mock(McpSessionRegistry.McpSessionRegistry)({
                resolve: (token) =>
                  Effect.succeed(
                    token === "guest"
                      ? (guestScope() as never)
                      : TOKENS.includes(token)
                        ? scopeFor(token)
                        : undefined,
                  ),
              }),
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        const gated = (tool: string, response: any) =>
          response.error?.message === `Tool '${tool}' not found` ||
          JSON.stringify(response).includes("works only in Umcode Orchestration Mode threads");

        const lead = yield* mcpSession(httpClient, "lead");
        for (const [tool] of GUEST_CALLS) expect(yield* lead.tools).toContain(tool);
        for (const [tool, args] of GUEST_CALLS) {
          expect((yield* lead.call(tool, args)).error, `lead calls ${tool}`).toBeUndefined();
        }
        for (const token of ["guest", "outsider"]) {
          const session = yield* mcpSession(httpClient, token);
          const listed = yield* session.tools;
          for (const [tool, args] of GUEST_CALLS) {
            expect(listed, `${token} lists ${tool}`).not.toContain(tool);
            const response = yield* session.call(tool, args);
            expect(gated(tool, response), `${token} calls ${tool}`).toBe(true);
            expect(JSON.stringify(response), `${token} calls ${tool}`).not.toContain(
              "rootThreadId",
            );
          }
        }
        const anonymous = yield* httpClient.get("/api/fork/orchestration/modes");
        expect(anonymous.status).toBe(401);
        const signedIn = yield* httpClient.get("/api/fork/orchestration/modes", {
          headers: { authorization: "Bearer lead" },
        });
        expect(signedIn.status).toBe(200);
      }).pipe(Effect.provide(environment)),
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
