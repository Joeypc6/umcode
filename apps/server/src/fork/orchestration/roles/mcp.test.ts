import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type ServerProvider,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Tool } from "effect/ai";

import type { McpInvocationScope } from "../../../mcp/McpInvocationContext.ts";
import { liveThreadShell } from "../../../mcp/McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "../../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../../../secrets/SecretRequests.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as GitVcsDriver from "../../../vcs/GitVcsDriver.ts";
import { delegateRouted } from "../delegate.ts";
import { layerWithRoots } from "../testkit.ts";
import type { RoleChainEntry } from "../wire.ts";
import { resetLiveRolesForTests } from "./cache.ts";
import { OrchRolesToolkit } from "./mcp.ts";
import { resetRolesSnapshotForTests, saveRole } from "./store.ts";

const parentThreadId = ThreadId.make("thread:roles-parent");
const childThreadId = ThreadId.make("thread:roles-child");
const taskId = NodeId.make("node:roles-task");
const projectId = ProjectId.make("project:roles");

const scope: McpInvocationScope = {
  environmentId: EnvironmentId.make("environment:roles"),
  requestNamespace: "provider-session:roles",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:roles",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

const select = (id: string, choices: ReadonlyArray<string>, extra: object = {}) => ({
  id,
  label: id,
  type: "select",
  options: choices.map((choice) => ({ id: choice, label: choice })),
  ...extra,
});

const provider = (
  instanceId: string,
  driver: string,
  models: ReadonlyArray<{
    readonly slug: string;
    readonly aliases?: ReadonlyArray<string>;
    readonly optionDescriptors?: ReadonlyArray<object>;
  }>,
): ServerProvider =>
  ({
    instanceId: ProviderInstanceId.make(instanceId),
    driver,
    enabled: true,
    installed: true,
    version: "test",
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-12-01T00:00:00.000Z",
    models: models.map((model) => ({
      slug: model.slug,
      name: model.slug,
      isCustom: false,
      ...(model.aliases === undefined ? {} : { aliases: model.aliases }),
      capabilities:
        model.optionDescriptors === undefined
          ? null
          : { optionDescriptors: model.optionDescriptors },
    })),
    slashCommands: [],
    skills: [],
  }) as never;

const providers: ReadonlyArray<ServerProvider> = [
  provider("claudeAgent", "claudeAgent", [
    {
      slug: "claude-opus-4",
      aliases: ["opus"],
      optionDescriptors: [select("effort", ["low", "high"], { role: "reasoning" })],
    },
  ]),
  provider("antigravity", "antigravity", [
    {
      slug: "gemini-3-pro",
      optionDescriptors: [select("thinking", ["low", "high"], { role: "reasoning" })],
    },
  ]),
  provider("acpRegistry", "acpRegistry", [
    {
      slug: "agent-default",
      optionDescriptors: [
        select("model", ["agent-default", "agent-fast"], { currentValue: "agent-default" }),
      ],
    },
  ]),
  provider("codex", "codex", []),
];

const settings = {
  providerInstances: {
    antigravity: { driver: "antigravity", enabled: true },
    acpRegistry: { driver: "acpRegistry", enabled: true },
  },
} as never;

const harness = () => {
  const commands: Array<{ readonly modelSelection?: unknown; readonly type?: string }> = [];
  const task = () => ({
    id: taskId,
    threadId: parentThreadId,
    origin: "app_owned",
    childThreadId,
    providerInstanceId: (commands.at(-1)?.modelSelection as { instanceId?: string })?.instanceId,
    model: (commands.at(-1)?.modelSelection as { model?: string })?.model ?? null,
    status: "running",
    result: null,
  });
  const parent = () => ({
    thread: {
      id: parentThreadId,
      projectId,
      title: "Parent",
      createdBy: "user",
      creationSource: "web",
      modelSelection: { instanceId: "codex", model: "gpt-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
    },
    runs: [
      {
        id: RunId.make("run:roles-parent"),
        ordinal: 1,
        status: "running",
        rootNodeId: NodeId.make("node:roles-root"),
        providerInstanceId: "codex",
        modelSelection: { instanceId: "codex", model: "gpt-5" },
      },
    ],
    contextTransfers: [],
    subagents: commands.length > 0 ? [task()] : [],
  });
  const child = {
    thread: { id: childThreadId, title: "Child" },
    runs: [],
    contextTransfers: [],
    messages: [],
    subagents: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: [],
    turnItems: [],
  };
  const dependencies = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    layerWithRoots([parentThreadId]),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      hasReceipt: () => Effect.succeed(false),
      getThreadShell: (id) =>
        Effect.succeed({
          ...liveThreadShell(id),
          projectId,
          modelSelection: { instanceId: "codex", model: "gpt-5" },
          runtimeMode: "full-access",
        } as never),
      getThreadRecords: (threadId) =>
        Effect.sync(() => (threadId === parentThreadId ? parent() : child) as never),
      dispatch: (command) =>
        Effect.sync(() => {
          commands.push(command as never);
          return {
            sequence: commands.length,
            storedEvents: [{ event: { type: "subagent.updated", payload: task() } }],
          } as never;
        }),
    }),
    ServerSettings.layerTest(settings),
    Layer.mock(ProviderRegistry.ProviderRegistry)({
      getProviders: Effect.succeed(providers),
      refreshInstance: () => Effect.succeed(providers),
      refreshWorkspaceSnapshot: () => Effect.succeed(providers),
    }),
    Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
      list: () => Effect.succeed(providers.map((entry) => entry.instanceId)),
      get: (instanceId) => Effect.succeed({ instanceId } as never),
    }),
    Layer.mock(ProjectService.ProjectService)({
      getById: () => Effect.succeedSome({ id: projectId, workspaceRoot: "/work" } as never),
      workspaceScanDirectory: (cwd) => Effect.succeed(cwd),
    }),
    Layer.mock(SecretRequests.SecretRequests)({}),
    Layer.mock(RemoteDelegation.RemoteDelegation)({}),
    Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
  );
  const service = OrchestratorMcpService.layer.pipe(
    Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
  );
  return { commands, layer: Layer.provideMerge(service, dependencies) };
};

describe("t3_orch_delegate through the real OrchestratorMcpService", () => {
  it.effect.each([
    ["an exact slug", { providerInstanceId: "claudeAgent", model: "claude-opus-4" }, true],
    ["an alias in another case", { providerInstanceId: "claudeAgent", model: "OPUS" }, true],
    [
      "an alias in another case with an effort",
      {
        providerInstanceId: "claudeAgent",
        model: "Opus",
        options: [{ id: "effort", value: "high" }],
      },
      true,
    ],
    [
      "an Antigravity suffixed id",
      { providerInstanceId: "antigravity", model: "gemini-3-pro-high" },
      true,
    ],
    [
      "an ACP option-switched catalog",
      {
        providerInstanceId: "acpRegistry",
        model: "agent-fast",
        options: [{ id: "model", value: "agent-fast" }],
      },
      true,
    ],
    ["an instance with an empty catalog", { providerInstanceId: "codex", model: "gpt-9" }, true],
    ["an unadvertised model", { providerInstanceId: "claudeAgent", model: "claude-nope" }, false],
  ] as const)("launches what upstream launches for the same target: %s", ([, entry, accepted]) => {
    const { commands, layer } = harness();
    return Effect.gen(function* () {
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      yield* saveRole("reviewer", { chain: [entry as RoleChainEntry], expectedRevision: 1 });
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      const direct = yield* Effect.exit(
        service.delegateTask(scope, {
          task: "Review the change.",
          clientRequestId: "direct",
          target: entry,
        } as never),
      );
      const launched = (from: number) =>
        commands.slice(from).find((command) => command.modelSelection !== undefined);
      const upstream = launched(0);
      const before = commands.length;
      const routed = yield* Effect.exit(
        delegateRouted(
          scope,
          { task: "Review the change.", clientRequestId: "routed" } as never,
          (next) => service.delegateTask(scope, next),
          { roleSlug: "reviewer" },
        ),
      );
      const fork = launched(before);
      expect(Exit.isSuccess(direct)).toBe(accepted);
      expect(Exit.isSuccess(routed)).toBe(accepted);
      expect(fork?.modelSelection).toEqual(upstream?.modelSelection);
      if (!accepted || Exit.isFailure(routed)) return;
      const status = yield* service.taskStatus(scope, routed.value.result.taskId);
      expect(status.childThreadId).toBe(childThreadId);
    }).pipe(Effect.provide(layer));
  });
});

describe("tool schemas", () => {
  const tools = OrchRolesToolkit.tools;

  it("narrows the task to the brief-line budget, caps excludeModels and has no target", () => {
    const parameters = tools.t3_orch_delegate.parametersSchema;
    const decode = Schema.decodeUnknownExit(parameters as never);
    expect(decode({ role: "reviewer", task: "x".repeat(119_744) })._tag).toBe("Success");
    expect(decode({ role: "reviewer", task: "x".repeat(119_745) })._tag).toBe("Failure");
    expect(decode({ role: "Reviewer!", task: "x" })._tag).toBe("Failure");
    expect(
      decode({ role: "reviewer", task: "x", excludeModels: Array.from({ length: 9 }, () => "m") })
        ._tag,
    ).toBe("Failure");
    expect(Object.keys((parameters as unknown as { fields: object }).fields)).not.toContain(
      "target",
    );
  });

  it("keeps t3_orch_roles read-only and t3_orch_delegate destructive like delegate_task", () => {
    expect(Context.get(tools.t3_orch_roles.annotations, Tool.Readonly)).toBe(true);
    expect(Context.get(tools.t3_orch_delegate.annotations, Tool.Destructive)).toBe(true);
  });
});
