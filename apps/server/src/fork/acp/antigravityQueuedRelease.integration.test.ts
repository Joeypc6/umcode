// @effect-diagnostics nodeBuiltinImport:off -- the wire log is a plain file the agent appends to.
import * as NodeFS from "node:fs";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type ModelSelection,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { makeAcpAdapterV2 } from "@t3tools/provider-acp/server/adapter";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import { derivePendingBackgroundWork } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/process";
import * as TestClock from "effect/testing/TestClock";

import {
  makeAntigravityAcpAdapterFlavor,
  type AntigravityAdapterV2Options,
} from "../../orchestration-v2/Adapters/AntigravityAdapterV2.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProviderReplayHarness from "../../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import { makeAntigravityAcpRuntime } from "../../provider/acp/AntigravityAcpSupport.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { guardAntigravitySteers } from "./antigravityHardening.ts";
import {
  makeAntigravityQueuedRelease,
  type AntigravityQueuedReleaseTestHooks,
  type QueuedReleaseOutcome,
  type QueuedReleasePassInfo,
} from "./antigravityQueuedRelease.ts";

const INSTANCE_ID = ProviderInstanceId.make("antigravity-wedge-test");
const OTHER_INSTANCE_ID = ProviderInstanceId.make("antigravity-wedge-other");
const MODEL_LOW: ModelSelection = { instanceId: INSTANCE_ID, model: "gemini-test-low" };
const MODEL_HIGH: ModelSelection = { instanceId: INSTANCE_ID, model: "gemini-test-high" };
const MODEL_OTHER_INSTANCE: ModelSelection = {
  instanceId: OTHER_INSTANCE_ID,
  model: "gemini-test-low",
};
const PROJECT_ID = ProjectId.make("project-ag-queued-release");

type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];

function readWire(logPath: string): {
  readonly labels: ReadonlyArray<string>;
  readonly pids: ReadonlyArray<number>;
} {
  let raw = "";
  try {
    raw = NodeFS.readFileSync(logPath, "utf8");
  } catch {
    return { labels: [], pids: [] };
  }
  const labels: Array<string> = [];
  const pids: Array<number> = [];
  const promptIds = new Map<string, number>();
  let prompts = 0;
  for (const line of raw.split("\n")) {
    if (line.trim() === "") continue;
    const entry = JSON.parse(line) as {
      direction?: string;
      line?: string;
      event?: string;
      pid?: number;
    };
    if (entry.event !== undefined) {
      labels.push(`event:${entry.event}`);
      if (entry.event === "spawn" && typeof entry.pid === "number") pids.push(entry.pid);
      continue;
    }
    const message = JSON.parse(entry.line ?? "{}") as {
      id?: string | number;
      method?: string;
      error?: { message?: string };
    };
    const id = message.id === undefined ? undefined : String(message.id);
    if (entry.direction === "incoming") {
      if (message.method === "session/prompt" && id !== undefined) {
        prompts += 1;
        promptIds.set(id, prompts);
        labels.push(`prompt#${prompts}`);
      } else if (message.method === "session/cancel") {
        labels.push("cancel");
      }
    } else if (id !== undefined && promptIds.has(id)) {
      const ordinal = promptIds.get(id);
      labels.push(
        message.error === undefined
          ? `prompt#${ordinal}:response`
          : `prompt#${ordinal}:error:${message.error.message}`,
      );
    }
  }
  return { labels, pids };
}

const layerBaseTest = Layer.mergeAll(
  NodeServices.layer,
  NodeCrypto.layer,
  IdAllocator.layer,
  McpProviderSessions.layer,
  TestProviderHost.layer().pipe(
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  ),
);

let scenarioCounter = 0;

interface ScenarioOptions {
  readonly env?: Record<string, string>;
  readonly includeOtherInstance?: boolean;
  readonly reactorHooks?: AntigravityQueuedReleaseTestHooks;
}

const withScenario = <A, E>(
  options: ScenarioOptions,
  run: (ctx: {
    readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
    readonly threadManagement: ThreadManagementService.ThreadManagementService["Service"];
    readonly sessions: ProviderSessionManager.ProviderSessionManagerV2["Service"];
    readonly live: { runtime: RuntimeService | undefined };
    readonly scheduledMs: ReadonlyArray<number>;
    readonly settledWithBackgroundWork: { count: number };
    readonly releaseOutcomes: ReadonlyArray<QueuedReleaseOutcome>;
    readonly passCompletions: ReadonlyArray<QueuedReleasePassInfo>;
    readonly domainEvents: ReadonlyArray<OrchestrationV2DomainEvent>;
    readonly wire: () => ReturnType<typeof readWire>;
    readonly waitFor: (done: () => boolean) => Effect.Effect<void>;
    readonly settle: Effect.Effect<void>;
    readonly createThread: (overrides?: {
      readonly threadId?: ThreadId;
      readonly delegatedFrom?: {
        readonly environmentId: EnvironmentId;
        readonly threadId: ThreadId;
        readonly title: string;
      };
    }) => Effect.Effect<ThreadId>;
    readonly dispatchMessage: (input: {
      readonly threadId: ThreadId;
      readonly text: string;
      readonly mode: "start" | "queue" | "steer";
      readonly targetRunId?: OrchestrationV2ThreadProjection["runs"][number]["id"];
      readonly freshContext?: boolean;
      readonly modelSelection?: ModelSelection;
      readonly creationSource?: "web" | "mobile" | "mcp";
    }) => Effect.Effect<void>;
    readonly wedgeRequest: (
      method: string,
      params?: Record<string, unknown>,
    ) => Effect.Effect<void>;
  }) => Effect.Effect<A, E, Scope.Scope>,
) =>
  Effect.gen(function* () {
    scenarioCounter += 1;
    const scenarioId = scenarioCounter;
    const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const crypto = yield* SecureRandom.SecureRandom;
    const host = yield* ProviderHost.ProviderHost;
    const selfInvocation = yield* resolveSelfInvocation();
    const agentPath = yield* path.fromFileUrl(
      new URL("./testing/antigravityWedgeAgent.ts", import.meta.url),
    );
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-ag-qr-" });
    const logPath = path.join(directory, "wire.ndjson");
    const sessionId = `ag-qr-${scenarioId}`;

    const changes = yield* Queue.sliding<void>(1);
    const signal = Effect.sync(() => void Queue.offerUnsafe(changes, undefined));
    const watcher = NodeFS.watch(directory, () => Queue.offerUnsafe(changes, undefined));
    yield* Effect.addFinalizer(() => Effect.sync(() => watcher.close()));
    const waitFor = (done: () => boolean): Effect.Effect<void> =>
      Effect.suspend(() =>
        done() ? Effect.void : Queue.take(changes).pipe(Effect.andThen(waitFor(done))),
      );

    const live: { runtime: RuntimeService | undefined } = { runtime: undefined };
    const scheduledMs: Array<number> = [];
    const settledWithBackgroundWork = { count: 0 };
    const releaseOutcomes: Array<QueuedReleaseOutcome> = [];
    const passCompletions: Array<QueuedReleasePassInfo> = [];
    const domainEvents: Array<OrchestrationV2DomainEvent> = [];

    const makeAdapterFor = (instanceId: ProviderInstanceId) =>
      Effect.gen(function* () {
        const adapterOptions: AntigravityAdapterV2Options = {
          instanceId,
          selfInvocation,
          makeRuntime: (input) =>
            Effect.gen(function* () {
              const runtime = yield* makeAntigravityAcpRuntime({
                ...input,
                childProcessSpawner,
                spawn: {
                  command: process.execPath,
                  args: [agentPath],
                  cwd: input.cwd,
                  env: { ...options.env, WEDGE_LOG: logPath, WEDGE_SESSION_ID: sessionId },
                },
              }).pipe(Effect.provideService(SecureRandom.SecureRandom, crypto));
              live.runtime = runtime;
              return runtime;
            }),
          withProcess: (_stop, task) => task,
          defaultModel: Effect.undefined,
        };
        const base = yield* makeAcpAdapterV2({
          instanceId,
          flavor: makeAntigravityAcpAdapterFlavor({
            ...adapterOptions,
            random: crypto,
            fileSystem,
            path,
            host,
          }),
          selfInvocation,
          continuationRequests: { offer: () => Effect.void },
          testHooks: {
            onDeferredFinalizeScheduled: (debounce) =>
              Effect.sync(() => {
                scheduledMs.push(Duration.toMillis(Duration.fromInputUnsafe(debounce)));
              }).pipe(Effect.andThen(signal)),
            afterPromptSettledWithBackgroundWork: () =>
              Effect.sync(() => {
                settledWithBackgroundWork.count += 1;
              }).pipe(Effect.andThen(signal)),
          },
        });
        return guardAntigravitySteers(base);
      });

    const registryLayer = ProviderAdapterRegistry.layerFromAdaptersEffect(
      Effect.gen(function* () {
        const primary = yield* makeAdapterFor(INSTANCE_ID);
        if (options.includeOtherInstance !== true) return [primary];
        const secondary = yield* makeAdapterFor(OTHER_INSTANCE_ID);
        return [primary, secondary];
      }),
    ).pipe(Layer.provide(layerBaseTest));

    const replayLayer = ProviderReplayHarness.layerWithRegistry(
      { name: `ag-queued-release-${scenarioId}` },
      registryLayer,
    );
    const settingsLayer = ServerSettings.layerTest();
    const stackLayer = ThreadManagementService.layer.pipe(
      Layer.provideMerge(replayLayer),
      Layer.provideMerge(settingsLayer),
      Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
    );

    return yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadManagement = yield* ThreadManagementService.ThreadManagementService;
      const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const executor = yield* ThreadCommandExecutor.ThreadCommandExecutor;
      const serverSettings = yield* ServerSettings.ServerSettingsService;

      const domainEventsSubscribed = yield* Deferred.make<void>();
      yield* orchestrator.streamDomainEvents.pipe(
        Stream.onStart(Deferred.succeed(domainEventsSubscribed, undefined).pipe(Effect.asVoid)),
        Stream.runForEach((event) =>
          Effect.sync(() => {
            domainEvents.push(event);
          }).pipe(Effect.andThen(signal)),
        ),
        Effect.forkScoped,
      );

      const reactorSubscribed = yield* Deferred.make<void>();
      yield* makeAntigravityQueuedRelease({
        streamDomainEvents: threadManagement.streamDomainEvents,
        getThreadRecords: (threadId, fields, filter) =>
          orchestrator.getThreadRecords(threadId, fields, filter),
        awaitBackgroundTasks: (input) => threadManagement.awaitBackgroundTasks(input),
        withThreadLock: (threadId, effect) => executor.withLock(threadId, effect),
        getSettings: serverSettings.getSettings,
        runtimeModeCeiling: serverSettings.managedPolicy?.limits?.maxRuntimeMode,
        testHooks: {
          ...options.reactorHooks,
          onSubscribed: () =>
            Effect.andThen(
              options.reactorHooks?.onSubscribed?.() ?? Effect.void,
              Deferred.succeed(reactorSubscribed, undefined).pipe(Effect.asVoid),
            ),
          onReleaseOutcome: (outcome) =>
            Effect.andThen(
              options.reactorHooks?.onReleaseOutcome?.(outcome) ?? Effect.void,
              Effect.sync(() => {
                releaseOutcomes.push(outcome);
              }).pipe(Effect.andThen(signal)),
            ),
          onPassComplete: (info) =>
            Effect.andThen(
              options.reactorHooks?.onPassComplete?.(info) ?? Effect.void,
              Effect.sync(() => {
                passCompletions.push(info);
              }).pipe(Effect.andThen(signal)),
            ),
        },
      });

      yield* Deferred.await(domainEventsSubscribed);
      yield* Deferred.await(reactorSubscribed);
      const settle = Effect.yieldNow;

      let commandSeq = 0;
      const nextCommandId = (prefix: string) => {
        commandSeq += 1;
        return CommandId.make(`cmd:${scenarioId}:${prefix}:${commandSeq}`);
      };
      const nextMessageId = (prefix: string) => {
        commandSeq += 1;
        return MessageId.make(`msg:${scenarioId}:${prefix}:${commandSeq}`);
      };

      const createThread = (overrides?: {
        readonly threadId?: ThreadId;
        readonly delegatedFrom?: {
          readonly environmentId: EnvironmentId;
          readonly threadId: ThreadId;
          readonly title: string;
        };
      }) =>
        Effect.gen(function* () {
          const threadId =
            overrides?.threadId ?? ThreadId.make(`thread-ag-qr-${scenarioId}-${commandSeq + 1}`);
          yield* orchestrator
            .dispatch({
              type: "thread.create",
              commandId: nextCommandId("create"),
              threadId,
              projectId: PROJECT_ID,
              title: "AG queued release test",
              modelSelection: MODEL_LOW,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              createdBy: "user",
              creationSource: "web",
              ...(overrides?.delegatedFrom === undefined
                ? {}
                : {
                    linkOrigin: { sessionId: "link-session-1", label: "Remote host" },
                    delegatedFrom: overrides.delegatedFrom,
                  }),
            })
            .pipe(Effect.orDie);
          return threadId;
        });

      const dispatchMessage = (input: {
        readonly threadId: ThreadId;
        readonly text: string;
        readonly mode: "start" | "queue" | "steer";
        readonly targetRunId?: OrchestrationV2ThreadProjection["runs"][number]["id"];
        readonly freshContext?: boolean;
        readonly modelSelection?: ModelSelection;
        readonly creationSource?: "web" | "mobile" | "mcp";
      }) =>
        orchestrator
          .dispatch({
            type: "message.dispatch",
            commandId: nextCommandId(input.mode),
            threadId: input.threadId,
            messageId: nextMessageId(input.mode),
            text: input.text,
            attachments: [],
            dispatchMode:
              input.mode === "start"
                ? { type: "start_immediately" }
                : input.mode === "queue"
                  ? { type: "queue_after_active" }
                  : { type: "steer_active", targetRunId: input.targetRunId! },
            createdBy: "user",
            creationSource: input.creationSource ?? "web",
            ...(input.freshContext === undefined ? {} : { freshContext: input.freshContext }),
            ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
          })
          .pipe(Effect.asVoid, Effect.orDie);

      const wedgeRequest = (method: string, params: Record<string, unknown> = {}) =>
        Effect.suspend(() =>
          live.runtime === undefined
            ? Effect.die("wedge runtime not started")
            : live.runtime.request(method, params).pipe(Effect.asVoid, Effect.orDie),
        );

      return yield* run({
        orchestrator,
        threadManagement,
        sessions,
        live,
        scheduledMs,
        settledWithBackgroundWork,
        releaseOutcomes,
        passCompletions,
        domainEvents,
        wire: () => readWire(logPath),
        waitFor,
        settle,
        createThread,
        dispatchMessage,
        wedgeRequest,
      });
    }).pipe(Effect.provide(stackLayer));
  }).pipe(Effect.provide(layerBaseTest));

const hasRunStatus = (
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  threadId: ThreadId,
  ordinal: number,
  status: string,
) =>
  events.some(
    (event) =>
      event.threadId === threadId &&
      (event.type === "run.created" || event.type === "run.updated") &&
      event.payload.ordinal === ordinal &&
      event.payload.status === status,
  );

const hasCommandStatus = (
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  threadId: ThreadId,
  nativeId: string,
  status: string,
) =>
  events.some(
    (event) =>
      event.threadId === threadId &&
      event.type === "turn-item.updated" &&
      event.payload.type === "command_execution" &&
      event.payload.nativeItemRef?.nativeId === nativeId &&
      event.payload.status === status,
  );

describe("antigravity queued release integration", () => {
  it.effect(
    "Scenario 1: releases held command while prompt 1 is open, preserves web mid-B and mobile idle visibility, then completes original row",
    () =>
      withScenario({ env: { WEDGE_COMMAND_ON_PROMPTS: "1", WEDGE_HOLD_PROMPTS: "1,2" } }, (ctx) =>
        Effect.gen(function* () {
          const threadId = yield* ctx.createThread();
          yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
          yield* ctx.waitFor(() =>
            hasCommandStatus(ctx.domainEvents, threadId, "call_wedge_command_1", "running"),
          );

          yield* ctx.dispatchMessage({ threadId, text: "follow up", mode: "queue" });
          yield* ctx.waitFor(() => ctx.releaseOutcomes.length >= 1);
          const firstOutcome = ctx.releaseOutcomes[0];
          assert.isDefined(firstOutcome);
          assert.equal(firstOutcome?.status, "ok");
          if (firstOutcome?.status === "ok") {
            assert.deepEqual(firstOutcome.matched, ["call_wedge_command_1"]);
          }
          const beforeSettle = yield* ctx.orchestrator.getThreadProjection(threadId);
          assert.equal(beforeSettle.runs[0]?.status, "running");

          yield* ctx.wedgeRequest("_wedge/settle-prompt", { n: 1 });
          yield* ctx.waitFor(
            () =>
              hasRunStatus(ctx.domainEvents, threadId, 1, "completed") &&
              hasRunStatus(ctx.domainEvents, threadId, 2, "running") &&
              ctx.wire().labels.includes("prompt#2"),
          );

          const midB = yield* ctx.orchestrator.getThreadProjection(threadId);
          const runA = midB.runs.find((run) => run.ordinal === 1)!;
          const runB = midB.runs.find((run) => run.ordinal === 2)!;
          assert.equal(runA.status, "completed");
          assert.equal(runB.status, "running");
          const cmd1MidB = midB.turnItems.find(
            (item) =>
              item.runId === runA.id && item.nativeItemRef?.nativeId === "call_wedge_command_1",
          );
          assert.equal(cmd1MidB?.status, "running");
          assert.isFalse(ctx.wire().labels.includes("cancel"));

          const webMidB = derivePendingBackgroundWork({
            latestRun: runA,
            providerThreads: midB.providerThreads,
            turnItems: midB.turnItems.filter((item) => item.runId !== runB.id),
            activeProviderThreadId: midB.thread.activeProviderThreadId,
            hasActiveRun: false,
            runs: midB.runs,
            pullRequests: midB.thread.pullRequests,
          });
          assert.isTrue(
            webMidB.some(
              (task) =>
                task.taskId === "call_wedge_command_1" &&
                task.kind === "command" &&
                task.awaited === undefined,
            ),
          );
          const shellMidB = yield* ctx.orchestrator.getThreadShell(threadId);
          assert.lengthOf(shellMidB?.pendingBackgroundTasks ?? [], 0);

          yield* ctx.wedgeRequest("_wedge/settle-prompt", { n: 2 });
          yield* ctx.waitFor(() => hasRunStatus(ctx.domainEvents, threadId, 2, "completed"));

          const idleProj = yield* ctx.orchestrator.getThreadProjection(threadId);
          const idleRunB = idleProj.runs.find((run) => run.ordinal === 2)!;
          const webIdle = derivePendingBackgroundWork({
            latestRun: idleRunB,
            providerThreads: idleProj.providerThreads,
            turnItems: idleProj.turnItems,
            activeProviderThreadId: idleProj.thread.activeProviderThreadId,
            runs: idleProj.runs,
            pullRequests: idleProj.thread.pullRequests,
          });
          assert.isTrue(
            webIdle.some(
              (task) =>
                task.taskId === "call_wedge_command_1" &&
                task.kind === "command" &&
                task.awaited === undefined,
            ),
          );
          const shellIdle = yield* ctx.orchestrator.getThreadShell(threadId);
          assert.isTrue(
            (shellIdle?.pendingBackgroundTasks ?? []).some(
              (task) =>
                task.taskId === "call_wedge_command_1" &&
                task.kind === "command" &&
                task.awaited === undefined,
            ),
          );

          yield* ctx.wedgeRequest("_wedge/complete-command", { n: 1 });
          yield* ctx.waitFor(() =>
            hasCommandStatus(ctx.domainEvents, threadId, "call_wedge_command_1", "completed"),
          );

          const doneProj = yield* ctx.orchestrator.getThreadProjection(threadId);
          const doneRunB = doneProj.runs.find((run) => run.ordinal === 2)!;
          const cmd1Done = doneProj.turnItems.find(
            (item) =>
              item.runId === runA.id && item.nativeItemRef?.nativeId === "call_wedge_command_1",
          );
          assert.equal(cmd1Done?.status, "completed");
          assert.lengthOf(
            derivePendingBackgroundWork({
              latestRun: doneRunB,
              providerThreads: doneProj.providerThreads,
              turnItems: doneProj.turnItems,
              activeProviderThreadId: doneProj.thread.activeProviderThreadId,
              runs: doneProj.runs,
              pullRequests: doneProj.thread.pullRequests,
            }),
            0,
          );
          const shellDone = yield* ctx.orchestrator.getThreadShell(threadId);
          assert.lengthOf(shellDone?.pendingBackgroundTasks ?? [], 0);
        }),
      ),
  );

  it.effect(
    "Scenario 2: held after settle stays held for 1 minute, then releases within 3 s on queued send",
    () =>
      withScenario({ env: { WEDGE_COMMAND_ON_PROMPTS: "1" } }, (ctx) =>
        Effect.gen(function* () {
          const threadId = yield* ctx.createThread();
          yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
          yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);
          yield* ctx.settle;
          yield* TestClock.adjust("1 minute");
          yield* ctx.settle;
          const held = yield* ctx.orchestrator.getThreadProjection(threadId);
          assert.equal(held.runs[0]?.status, "running");

          yield* ctx.dispatchMessage({ threadId, text: "follow up", mode: "queue" });
          yield* ctx.waitFor(
            () =>
              ctx.releaseOutcomes.length >= 1 && ctx.scheduledMs.some((millis) => millis === 3_000),
          );
          yield* ctx.settle;
          yield* TestClock.adjust("3 seconds");
          yield* ctx.waitFor(
            () =>
              hasRunStatus(ctx.domainEvents, threadId, 1, "completed") &&
              hasRunStatus(ctx.domainEvents, threadId, 2, "completed"),
          );
          const after = yield* ctx.orchestrator.getThreadProjection(threadId);
          const runA = after.runs.find((run) => run.ordinal === 1)!;
          const cmd1 = after.turnItems.find(
            (item) =>
              item.runId === runA.id && item.nativeItemRef?.nativeId === "call_wedge_command_1",
          );
          assert.equal(cmd1?.status, "running");
        }),
      ),
  );

  it.effect(
    "Scenario 3: pending command does not release until pending to running transition while prompt 1 stays open",
    () =>
      withScenario(
        {
          env: {
            WEDGE_COMMAND_ON_PROMPTS: "1",
            WEDGE_COMMAND_PENDING_FIRST: "1",
            WEDGE_HOLD_FIRST_PROMPT: "1",
          },
        },
        (ctx) =>
          Effect.gen(function* () {
            const threadId = yield* ctx.createThread();
            yield* ctx.dispatchMessage({ threadId, text: "pending cmd", mode: "start" });
            yield* ctx.waitFor(() =>
              hasCommandStatus(ctx.domainEvents, threadId, "call_wedge_command_1", "pending"),
            );

            yield* ctx.dispatchMessage({ threadId, text: "follow up", mode: "queue" });
            const queuedRunId = (yield* ctx.orchestrator.getThreadProjection(threadId)).runs.find(
              (run) => run.ordinal === 2,
            )!.id;
            yield* ctx.waitFor(() =>
              ctx.passCompletions.some(
                (pass) =>
                  pass.threadId === threadId &&
                  pass.observedHeadRunId === queuedRunId &&
                  !pass.released,
              ),
            );
            assert.lengthOf(ctx.releaseOutcomes, 0);
            assert.equal(
              (yield* ctx.orchestrator.getThreadProjection(threadId)).runs[0]?.status,
              "running",
            );

            yield* ctx.wedgeRequest("_wedge/start-command", { n: 1 });
            yield* ctx.waitFor(() => ctx.releaseOutcomes.length >= 1);
            const outcome = ctx.releaseOutcomes[0];
            assert.equal(outcome?.status, "ok");
            if (outcome?.status === "ok") {
              assert.deepEqual(outcome.matched, ["call_wedge_command_1"]);
            }

            yield* ctx.wedgeRequest("_wedge/settle-prompt", { n: 1 });
            yield* ctx.waitFor(
              () =>
                hasRunStatus(ctx.domainEvents, threadId, 1, "completed") &&
                hasRunStatus(ctx.domainEvents, threadId, 2, "completed"),
            );
            const after = yield* ctx.orchestrator.getThreadProjection(threadId);
            const runA = after.runs.find((run) => run.ordinal === 1)!;
            const cmd1 = after.turnItems.find(
              (item) =>
                item.runId === runA.id && item.nativeItemRef?.nativeId === "call_wedge_command_1",
            );
            assert.equal(cmd1?.status, "running");
          }),
      ),
  );

  it.effect.each([
    {
      name: "freshContext: true",
      freshContext: true,
      modelSelection: undefined,
      includeOtherInstance: false,
    },
    {
      name: "another provider instance",
      freshContext: undefined,
      modelSelection: MODEL_OTHER_INSTANCE,
      includeOtherInstance: true,
    },
    {
      name: "another model",
      freshContext: undefined,
      modelSelection: MODEL_HIGH,
      includeOtherInstance: false,
    },
  ])(
    "Scenario 4 (I4): does not release when queued head has $name",
    ({ freshContext, modelSelection, includeOtherInstance }) =>
      withScenario({ env: { WEDGE_COMMAND_ON_PROMPTS: "1" }, includeOtherInstance }, (ctx) =>
        Effect.gen(function* () {
          const threadId = yield* ctx.createThread();
          yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
          yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

          yield* ctx.dispatchMessage({
            threadId,
            text: "session replacing",
            mode: "queue",
            ...(freshContext === undefined ? {} : { freshContext }),
            ...(modelSelection === undefined ? {} : { modelSelection }),
          });
          const queuedRunId = (yield* ctx.orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.ordinal === 2,
          )!.id;
          yield* ctx.waitFor(() =>
            ctx.passCompletions.some(
              (pass) =>
                pass.threadId === threadId &&
                pass.observedHeadRunId === queuedRunId &&
                !pass.released,
            ),
          );
          yield* ctx.settle;
          yield* TestClock.adjust("1 minute");
          yield* ctx.settle;

          assert.lengthOf(ctx.releaseOutcomes, 0);
          const proj = yield* ctx.orchestrator.getThreadProjection(threadId);
          assert.equal(proj.runs[0]?.status, "running");
          assert.equal(proj.runs[1]?.status, "queued");
        }),
      ),
  );

  it.effect("Scenario 5a: releases schedule alongside a running command and lets B run", () =>
    withScenario(
      { env: { WEDGE_COMMAND_ON_PROMPTS: "1", WEDGE_SCHEDULE_ON_FIRST_PROMPT: "1" } },
      (ctx) =>
        Effect.gen(function* () {
          const threadId = yield* ctx.createThread();
          yield* ctx.dispatchMessage({ threadId, text: "cmd and schedule", mode: "start" });
          yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

          yield* ctx.dispatchMessage({ threadId, text: "follow up", mode: "queue" });
          yield* ctx.waitFor(
            () =>
              ctx.releaseOutcomes.length >= 1 && ctx.scheduledMs.some((millis) => millis === 3_000),
          );
          yield* ctx.settle;
          yield* TestClock.adjust("3 seconds");
          yield* ctx.waitFor(
            () =>
              hasRunStatus(ctx.domainEvents, threadId, 1, "completed") &&
              hasRunStatus(ctx.domainEvents, threadId, 2, "completed"),
          );
          assert.equal(ctx.releaseOutcomes[0]?.status, "ok");
        }),
    ),
  );

  it.effect("Scenario 5b: schedule alone without a command does not trigger release", () =>
    withScenario({ env: { WEDGE_SCHEDULE_ON_FIRST_PROMPT: "1" } }, (ctx) =>
      Effect.gen(function* () {
        const threadId = yield* ctx.createThread();
        yield* ctx.dispatchMessage({ threadId, text: "schedule only", mode: "start" });
        yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

        yield* ctx.dispatchMessage({ threadId, text: "follow up", mode: "queue" });
        const queuedRunId = (yield* ctx.orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.ordinal === 2,
        )!.id;
        yield* ctx.waitFor(() =>
          ctx.passCompletions.some(
            (pass) =>
              pass.threadId === threadId &&
              pass.observedHeadRunId === queuedRunId &&
              !pass.released,
          ),
        );
        yield* ctx.settle;
        yield* TestClock.adjust("1 minute");
        yield* ctx.settle;

        assert.lengthOf(ctx.releaseOutcomes, 0);
        const proj = yield* ctx.orchestrator.getThreadProjection(threadId);
        assert.equal(proj.runs[0]?.status, "running");
        assert.equal(proj.runs[1]?.status, "queued");
      }),
    ),
  );

  it.effect("Scenario 6a: excludes local delegate_task child threads", () =>
    withScenario({ env: { WEDGE_COMMAND_ON_PROMPTS: "1", WEDGE_HOLD_PROMPTS: "1" } }, (ctx) =>
      Effect.gen(function* () {
        const parentThreadId = yield* ctx.createThread();
        yield* ctx.dispatchMessage({ threadId: parentThreadId, text: "parent", mode: "start" });
        yield* ctx.waitFor(() =>
          hasCommandStatus(ctx.domainEvents, parentThreadId, "call_wedge_command_1", "running"),
        );

        const parentProj = yield* ctx.orchestrator.getThreadProjection(parentThreadId);
        const parentRun = parentProj.runs[0]!;
        yield* ctx.orchestrator.dispatch({
          type: "delegated_task.request",
          commandId: CommandId.make("cmd:delegate-child"),
          parentThreadId,
          parentRunId: parentRun.id,
          parentNodeId: parentRun.rootNodeId!,
          task: "child task",
          modelSelection: MODEL_LOW,
          runtimeMode: "full-access",
          interactionMode: "default",
          completionWake: "always",
          createdBy: "agent",
          creationSource: "mcp",
        });
        const updatedParent = yield* ctx.orchestrator.getThreadProjection(parentThreadId);
        const childThreadId = updatedParent.subagents[0]!.childThreadId!;

        yield* ctx.waitFor(() =>
          hasCommandStatus(ctx.domainEvents, childThreadId, "call_wedge_command_1", "running"),
        );
        yield* ctx.dispatchMessage({ threadId: childThreadId, text: "child queue", mode: "queue" });
        const childQueuedRunId = (yield* ctx.orchestrator.getThreadProjection(
          childThreadId,
        )).runs.find((run) => run.ordinal === 2)!.id;
        yield* ctx.waitFor(() =>
          ctx.passCompletions.some(
            (pass) =>
              pass.threadId === childThreadId &&
              pass.observedHeadRunId === childQueuedRunId &&
              !pass.released,
          ),
        );
        yield* ctx.settle;
        yield* TestClock.adjust("1 minute");
        yield* ctx.settle;

        assert.lengthOf(
          ctx.releaseOutcomes.filter((outcome) => outcome.threadId === childThreadId),
          0,
        );
        const childProj = yield* ctx.orchestrator.getThreadProjection(childThreadId);
        assert.equal(childProj.runs[0]?.status, "running");
        assert.equal(childProj.runs[1]?.status, "queued");
      }),
    ),
  );

  it.effect("Scenario 6b: excludes linked delegate threads with delegatedFrom set", () =>
    withScenario({ env: { WEDGE_COMMAND_ON_PROMPTS: "1" } }, (ctx) =>
      Effect.gen(function* () {
        const threadId = yield* ctx.createThread({
          delegatedFrom: {
            environmentId: EnvironmentId.make("env-remote"),
            threadId: ThreadId.make("remote-parent"),
            title: "Remote parent",
          },
        });
        yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
        yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

        yield* ctx.dispatchMessage({ threadId, text: "follow up", mode: "queue" });
        const queuedRunId = (yield* ctx.orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.ordinal === 2,
        )!.id;
        yield* ctx.waitFor(() =>
          ctx.passCompletions.some(
            (pass) =>
              pass.threadId === threadId &&
              pass.observedHeadRunId === queuedRunId &&
              !pass.released,
          ),
        );
        yield* ctx.settle;
        yield* TestClock.adjust("1 minute");
        yield* ctx.settle;

        assert.lengthOf(ctx.releaseOutcomes, 0);
        const proj = yield* ctx.orchestrator.getThreadProjection(threadId);
        assert.isDefined(proj.thread.delegatedFrom);
        assert.equal(proj.runs[0]?.status, "running");
        assert.equal(proj.runs[1]?.status, "queued");
      }),
    ),
  );

  it.effect("Scenario 7: agent death after release marks released row failed", () =>
    withScenario({ env: { WEDGE_COMMAND_ON_PROMPTS: "1" } }, (ctx) =>
      Effect.gen(function* () {
        const threadId = yield* ctx.createThread();
        yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
        yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

        yield* ctx.dispatchMessage({ threadId, text: "follow up", mode: "queue" });
        yield* ctx.waitFor(
          () =>
            ctx.releaseOutcomes.length >= 1 && ctx.scheduledMs.some((millis) => millis === 3_000),
        );
        yield* ctx.settle;
        yield* TestClock.adjust("3 seconds");
        yield* ctx.waitFor(
          () =>
            hasRunStatus(ctx.domainEvents, threadId, 1, "completed") &&
            hasRunStatus(ctx.domainEvents, threadId, 2, "completed"),
        );

        const pid = ctx.wire().pids[0];
        assert.isDefined(pid);
        process.kill(pid!, "SIGKILL");

        yield* ctx.waitFor(() =>
          hasCommandStatus(ctx.domainEvents, threadId, "call_wedge_command_1", "failed"),
        );
        const after = yield* ctx.orchestrator.getThreadProjection(threadId);
        const runA = after.runs.find((run) => run.ordinal === 1)!;
        const cmd1 = after.turnItems.find(
          (item) =>
            item.runId === runA.id && item.nativeItemRef?.nativeId === "call_wedge_command_1",
        );
        assert.equal(cmd1?.status, "failed");
      }),
    ),
  );

  it.effect("Scenario 8 (I6): steer revives a held turn with no queue and no release", () =>
    withScenario({ env: { WEDGE_COMMAND_ON_PROMPTS: "1" } }, (ctx) =>
      Effect.gen(function* () {
        const threadId = yield* ctx.createThread();
        yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
        yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

        const proj = yield* ctx.orchestrator.getThreadProjection(threadId);
        yield* ctx.dispatchMessage({
          threadId,
          text: "steer held turn",
          mode: "steer",
          targetRunId: proj.runs[0]!.id,
        });
        yield* ctx.waitFor(() => ctx.wire().labels.includes("prompt#2:response"));

        assert.lengthOf(ctx.releaseOutcomes, 0);
        const revived = yield* ctx.orchestrator.getThreadProjection(threadId);
        assert.lengthOf(revived.runs, 1);
        assert.equal(revived.runs[0]?.status, "running");

        yield* ctx.wedgeRequest("_wedge/complete-command", { n: 1, endReply: true });
        yield* ctx.waitFor(() => ctx.scheduledMs.some((millis) => millis === 3_000));
        yield* ctx.settle;
        yield* TestClock.adjust("3 seconds");
        yield* ctx.waitFor(() => hasRunStatus(ctx.domainEvents, threadId, 1, "completed"));
        assert.lengthOf(ctx.releaseOutcomes, 0);
      }),
    ),
  );

  it.effect(
    "Race 1: A settles and B starts before the reactor takes the lock, leaving B held",
    () =>
      Effect.gen(function* () {
        const reachedBeforeLock = yield* Deferred.make<void>();
        const releaseBeforeLock = yield* Deferred.make<void>();
        let parkedOnce = false;

        yield* withScenario(
          {
            env: { WEDGE_COMMAND_ON_PROMPTS: "1,2" },
            reactorHooks: {
              beforeLock: () =>
                Effect.gen(function* () {
                  if (parkedOnce) return;
                  parkedOnce = true;
                  yield* Deferred.succeed(reachedBeforeLock, undefined);
                  yield* Deferred.await(releaseBeforeLock);
                }),
            },
          },
          (ctx) =>
            Effect.gen(function* () {
              const threadId = yield* ctx.createThread();
              yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
              yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

              yield* ctx.dispatchMessage({ threadId, text: "run cmd 2", mode: "queue" });
              yield* Deferred.await(reachedBeforeLock);

              yield* ctx.wedgeRequest("_wedge/complete-command", { n: 1, endReply: true });
              yield* ctx.waitFor(() => ctx.scheduledMs.some((millis) => millis === 3_000));
              yield* ctx.settle;
              yield* TestClock.adjust("3 seconds");

              yield* ctx.waitFor(
                () =>
                  hasRunStatus(ctx.domainEvents, threadId, 1, "completed") &&
                  hasRunStatus(ctx.domainEvents, threadId, 2, "running") &&
                  hasCommandStatus(ctx.domainEvents, threadId, "call_wedge_command_2", "running") &&
                  ctx.settledWithBackgroundWork.count >= 2,
              );

              const passesBefore = ctx.passCompletions.length;
              yield* Deferred.succeed(releaseBeforeLock, undefined);
              yield* ctx.waitFor(() => ctx.passCompletions.length > passesBefore);
              assert.equal(ctx.passCompletions[passesBefore]?.observedHeadRunId, null);
              assert.equal(ctx.passCompletions[passesBefore]?.released, false);

              assert.lengthOf(ctx.releaseOutcomes, 0);
              yield* ctx.settle;
              yield* TestClock.adjust("1 minute");
              yield* ctx.settle;

              const after = yield* ctx.orchestrator.getThreadProjection(threadId);
              const runB = after.runs.find((run) => run.ordinal === 2)!;
              assert.equal(runB.status, "running");
            }),
        );
      }),
  );

  it.effect(
    "Race 2: A settles in the adapter while the reactor holds the thread lock; release returns matched: [] and B stays held",
    () =>
      Effect.gen(function* () {
        const reachedBeforeRelease = yield* Deferred.make<void>();
        const releaseBeforeRelease = yield* Deferred.make<void>();
        let parkedOnce = false;

        yield* withScenario(
          {
            env: { WEDGE_COMMAND_ON_PROMPTS: "1,2" },
            reactorHooks: {
              beforeRelease: () =>
                Effect.gen(function* () {
                  if (parkedOnce) return;
                  parkedOnce = true;
                  yield* Deferred.succeed(reachedBeforeRelease, undefined);
                  yield* Deferred.await(releaseBeforeRelease);
                }),
            },
          },
          (ctx) =>
            Effect.gen(function* () {
              const threadId = yield* ctx.createThread();
              yield* ctx.dispatchMessage({ threadId, text: "run cmd 1", mode: "start" });
              yield* ctx.waitFor(() => ctx.settledWithBackgroundWork.count >= 1);

              const projA = yield* ctx.orchestrator.getThreadProjection(threadId);
              const providerSessionId = projA.providerThreads[0]!.providerSessionId!;
              const runtimeOpt = yield* ctx.sessions.get(providerSessionId);
              if (Option.isNone(runtimeOpt)) {
                assert.fail("expected live provider session");
              }
              const exposedRuntime =
                runtimeOpt.value as ProviderAdapter.ProviderAdapterV2SessionRuntime & {
                  readonly subscribeEvents: Effect.Effect<
                    {
                      readonly events: Stream.Stream<
                        ProviderAdapter.ProviderAdapterV2Event,
                        ProviderAdapter.ProviderAdapterEventStreamError
                      >;
                    },
                    never,
                    Scope.Scope
                  >;
                };
              const subscription = yield* exposedRuntime.subscribeEvents;
              const adapterTerminalSeen = yield* Deferred.make<void>();
              const adapterSubscribed = yield* Deferred.make<void>();
              yield* subscription.events.pipe(
                Stream.onStart(Deferred.succeed(adapterSubscribed, undefined).pipe(Effect.asVoid)),
                Stream.runForEach((event) =>
                  event.type === "turn.terminal"
                    ? Deferred.succeed(adapterTerminalSeen, undefined).pipe(Effect.asVoid)
                    : Effect.void,
                ),
                Effect.ignore,
                Effect.forkScoped,
              );
              yield* Deferred.await(adapterSubscribed);

              yield* ctx.dispatchMessage({ threadId, text: "run cmd 2", mode: "queue" });
              yield* Deferred.await(reachedBeforeRelease);

              yield* ctx.wedgeRequest("_wedge/complete-command", { n: 1, endReply: true });
              yield* ctx.waitFor(() => ctx.scheduledMs.some((millis) => millis === 3_000));
              yield* ctx.settle;
              yield* TestClock.adjust("3 seconds");
              yield* Deferred.await(adapterTerminalSeen);

              yield* Deferred.succeed(releaseBeforeRelease, undefined);
              yield* ctx.waitFor(() => ctx.releaseOutcomes.length >= 1);
              const outcome = ctx.releaseOutcomes[0];
              assert.equal(outcome?.status, "ok");
              if (outcome?.status === "ok") {
                assert.deepEqual(outcome.matched, []);
              }

              yield* ctx.waitFor(
                () =>
                  hasRunStatus(ctx.domainEvents, threadId, 1, "completed") &&
                  hasRunStatus(ctx.domainEvents, threadId, 2, "running") &&
                  hasCommandStatus(ctx.domainEvents, threadId, "call_wedge_command_2", "running") &&
                  ctx.settledWithBackgroundWork.count >= 2,
              );

              yield* ctx.settle;
              yield* TestClock.adjust("1 minute");
              yield* ctx.settle;

              const after = yield* ctx.orchestrator.getThreadProjection(threadId);
              const runB = after.runs.find((run) => run.ordinal === 2)!;
              assert.equal(runB.status, "running");
            }),
        );
      }),
  );
});
