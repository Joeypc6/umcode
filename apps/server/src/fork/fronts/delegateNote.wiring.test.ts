import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ORCHESTRATOR_MCP_RUNNING_TASK_NEXT,
  type OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { McpSchema, McpServer } from "effect/ai";

import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import * as OrchestratorHandlers from "../../mcp/toolkits/orchestrator/handlers.ts";
import { OrchestratorToolkit } from "../../mcp/toolkits/orchestrator/tools.ts";
import * as ServerConfig from "../../config.ts";
import * as ForkFrontsMcp from "./mcp.ts";
import * as Store from "./store.ts";
import { handlerServices, scopeFor, threads } from "./testkit.ts";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as ThreadMetadataMcpService from "../../mcp/ThreadMetadataMcpService.ts";

const scope = scopeFor("note");
const running = {
  taskId: "task",
  childThreadId: "thread-child",
  childRunId: "run-child",
  childNodeId: "node-child",
  status: "running",
  workState: "working",
  hasPendingChildRuns: false,
  latestTerminalRunId: null,
  latestTerminalStatus: null,
  latestTerminalSummary: null,
  latestTerminalResultContextTransferId: null,
  providerInstanceId: "codex",
  model: null,
  summary: null,
  resultContextTransferId: null,
  hasPendingQuestion: false,
  pendingApproval: null,
  waitTimedOut: false,
  next: ORCHESTRATOR_MCP_RUNNING_TASK_NEXT,
} as unknown as OrchestratorMcpDelegateTaskResult;
const client = McpSchema.McpServerClient.of({
  clientId: 1,
  clientCapabilities: {},
  clientInfo: { name: "fronts-test", version: "1.0.0" },
  protocolVersion: "2025-06-18",
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "fronts-test", version: "1.0.0" },
  },
  getClient: Effect.die("unused"),
});

const orchestrator = Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({
  delegateTask: () => Effect.succeed(running),
});

const registration = (withFork: boolean) => {
  const upstream = McpHttpServer.toolkitRegistration(
    OrchestratorToolkit,
    OrchestratorHandlers.layer,
  );
  return withFork
    ? upstream.pipe(ForkFrontsMcp.withForkTools(McpHttpServer.toolkitRegistration))
    : upstream;
};

const seedLegacy = (seed: boolean) =>
  Effect.gen(function* () {
    if (seed) {
      const { stateDir } = yield* ServerConfig.ServerConfig;
      yield* (yield* FileSystem.FileSystem).makeDirectory(`${stateDir}/fork`, { recursive: true });
      yield* Effect.gen(function* () {
        const store = yield* Store.FrontsStore;
        yield* store.upsert(scope.thread.threadId, {
          id: "bench",
          title: "Bench rerun after #1331",
          state: "parked",
          why: "w",
          unparkCondition: "c",
          ref: undefined,
        });
      }).pipe(Effect.provide(Store.layerFile(`${stateDir}/fork/fronts.sqlite`)));
    }
  });

const delegate = (withFork: boolean, seed: boolean) =>
  seedLegacy(seed).pipe(Effect.andThen(callDelegate(withFork)));

const callDelegate = (withFork: boolean) =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({ name: "delegate_task", arguments: { task: "Inspect", target: {} } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    return (result.structuredContent as { readonly next: string }).next;
  }).pipe(
    Effect.provide(
      registration(withFork).pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provideMerge(
          Layer.mergeAll(
            handlerServices,
            orchestrator,
            threads,
            Layer.mock(ThreadMetadataMcpService.ThreadMetadataMcpService)({}),
          ),
        ),
      ),
    ),
  );

it.effect("the S1 step makes delegate_task carry the open fronts note", () =>
  delegate(true, true).pipe(
    Effect.map((next) => {
      expect(next.startsWith(ORCHESTRATOR_MCP_RUNNING_TASK_NEXT)).toBe(true);
      expect(next).toContain('Parked: "Bench rerun after #1331"');
    }),
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "fronts-wiring-" }).pipe(
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  ),
);

it.effect("without the step, next is exactly upstream's", () =>
  delegate(false, false).pipe(
    Effect.map((next) => expect(next).toBe(ORCHESTRATOR_MCP_RUNNING_TASK_NEXT)),
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "fronts-wiring-" }).pipe(
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  ),
);
