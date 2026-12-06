import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import { CodexProviderCapabilitiesV2 } from "../../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EffectWorker from "../../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProviderReplayHarness from "../../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as RemoteDelegation from "../../peer/RemoteDelegation.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../../secrets/SecretRequests.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import { applyMode } from "./membership.ts";
import { SendToolkit, sendHandlersLayer } from "./sendTool.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test-model" };
const ROOT = ThreadId.make("thread:so-root");
const projectId = ProjectId.make("project:so");

interface StartedTurn {
  readonly turn: ProviderAdapter.ProviderAdapterV2TurnInput;
  readonly events: Queue.Queue<ProviderAdapter.ProviderAdapterV2Event>;
}

const makeAdapter = (cwd: string) => {
  const turns: Array<StartedTurn> = [];
  const steers: Array<{ readonly threadId: string; readonly text: string }> = [];
  const state = { settleInterrupts: true };
  const capabilities = {
    ...CodexProviderCapabilitiesV2,
    turns: {
      ...CodexProviderCapabilitiesV2.turns,
      supportsActiveSteering: true,
      supportsSteeringByInterruptRestart: true,
    },
  };
  const adapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (input) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        return {
          instanceId,
          driver,
          providerSessionId: input.providerSessionId,
          providerSession: {
            id: input.providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready",
            cwd,
            model: modelSelection.model,
            capabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.fromQueue(events),
          ensureThread: ({ threadId }) =>
            Effect.succeed({
              id: ProviderThreadId.make(`provider-thread:${threadId}`),
              driver,
              providerInstanceId: instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: `native:${threadId}`, strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn: (turn) =>
            Effect.gen(function* () {
              turns.push({ turn, events });
              yield* Queue.offer(events, {
                type: "provider_turn.updated",
                driver,
                providerTurn: {
                  id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
                  providerThreadId: turn.providerThread.id,
                  nodeId: turn.rootNodeId,
                  runAttemptId: turn.attemptId,
                  nativeTurnRef: {
                    driver,
                    nativeId: `native:${turn.attemptId}`,
                    strength: "strong",
                  },
                  ordinal: turn.providerTurnOrdinal,
                  status: "running",
                  startedAt: now,
                  completedAt: null,
                },
              });
            }),
          steerTurn: (turn) =>
            Effect.sync(() => {
              steers.push({
                threadId: turn.providerThread.appThreadId ?? "",
                text: turn.message.text,
              });
            }),
          interruptTurn: ({ providerTurnId }) =>
            Effect.gen(function* () {
              if (!state.settleInterrupts) return;
              for (const entry of turns) {
                if (ProviderTurnId.make(`provider-turn:${entry.turn.attemptId}`) !== providerTurnId)
                  continue;
                yield* Queue.offer(entry.events, {
                  type: "provider_turn.updated",
                  driver,
                  providerTurn: {
                    id: providerTurnId,
                    providerThreadId: entry.turn.providerThread.id,
                    nodeId: entry.turn.rootNodeId,
                    runAttemptId: entry.turn.attemptId,
                    nativeTurnRef: null,
                    ordinal: entry.turn.providerTurnOrdinal,
                    status: "interrupted",
                    startedAt: now,
                    completedAt: now,
                  },
                });
                yield* Queue.offer(entry.events, {
                  type: "turn.terminal",
                  driver,
                  providerThreadId: entry.turn.providerThread.id,
                  providerTurnId,
                  runOrdinal: entry.turn.runOrdinal,
                  status: "interrupted",
                  failure: null,
                  threadDisposition: "reusable",
                });
              }
            }),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: () => Effect.die("unused"),
        };
      }),
  };
  return { adapter, turns, steers, state };
};

const makeLayer = (adapter: ProviderAdapter.ProviderAdapterV2["Service"], name: string) => {
  const layerAdapters = ProviderAdapterRegistry.layerSingle(adapter);
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry({ name }, layerAdapters, {
    runEffectWorker: false,
  });
  const layerOrchestration = Layer.merge(
    layerOrchestrator,
    ThreadManagementService.layer.pipe(
      Layer.provide(layerOrchestrator),
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
    ),
  );
  const layerService = OrchestratorMcpService.layer.pipe(
    Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
  );
  return McpToolAccess.HandlersLayer.layer(sendHandlersLayer).pipe(
    Layer.provideMerge(Layer.mergeAll(layerService, layerWithRoots([ROOT]))),
    Layer.provideMerge(layerOrchestration),
    Layer.provide(
      Layer.mergeAll(
        layerAdapters,
        Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
        Layer.mock(ProjectService.ProjectService)({}),
        Layer.mock(SecretRequests.SecretRequests)({}),
        Layer.mock(RemoteDelegation.RemoteDelegation)({}),
        Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
        ServerSettings.layerTest(),
        NodeServices.layer,
        NodeCrypto.layer,
      ),
    ),
  );
};

const harness = Effect.fn("sendToolHarness")(function* (name: string) {
  const cwd = yield* checkpointWorkspace(name);
  const fake = makeAdapter(cwd);
  return { ...fake, layer: makeLayer(fake.adapter, name), cwd };
});

const steerNote = (text: string) =>
  `[T3 Code: the agent in T3 thread "${ROOT}" sent this message, not the user.]\n\n${text}`;

const wakeTaskIds = (projection: {
  readonly runs: ReadonlyArray<{
    readonly delegatedCompletion?:
      | { readonly delivery: { readonly taskIds: ReadonlyArray<string> } | null }
      | undefined;
  }>;
}) => projection.runs.flatMap((run) => run.delegatedCompletion?.delivery?.taskIds ?? []);

type Harness = Effect.Success<ReturnType<typeof harness>>;

const toolkit = (h: Harness) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const sink = yield* EventSink.EventSinkV2;
    const store = yield* OrchStore;
    const tools = yield* SendToolkit;
    let counter = 0;
    const next = (label: string) => `${label}-${(counter += 1)}`;
    const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
      orchestrator.streamDomainEvents.pipe(
        Stream.filter(predicate),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
    const projection = (threadId: string) =>
      orchestrator.getThreadProjection(ThreadId.make(threadId));
    const turnRunning = () =>
      watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );

    const startRoot = Effect.gen(function* () {
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(next("create-root")),
        threadId: ROOT,
        projectId,
        title: "Root",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: h.cwd,
        createdBy: "user",
        creationSource: "web",
      });
      const running = yield* turnRunning();
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(next("start-root")),
        threadId: ROOT,
        messageId: MessageId.make(next("message:start-root")),
        text: "Coordinate",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();
      yield* Fiber.join(running);
    });

    const delegate = (parentThreadId: string, task: string) =>
      Effect.gen(function* () {
        const parent = yield* projection(parentThreadId);
        const parentRun = parent.runs.findLast((run) => run.status === "running")!;
        const running = yield* turnRunning();
        yield* orchestrator.dispatch({
          type: "delegated_task.request",
          commandId: CommandId.make(next("delegate")),
          parentThreadId: ThreadId.make(parentThreadId),
          parentRunId: parentRun.id,
          parentNodeId: parentRun.rootNodeId!,
          task,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          completionWake: "always",
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* worker.drain();
        yield* Fiber.join(running);
        const created = (yield* projection(parentThreadId)).subagents.at(-1)!;
        return { threadId: created.childThreadId!, taskId: created.id };
      });

    const finish = (threadId: string, text: string) =>
      Effect.gen(function* () {
        const entry = h.turns.findLast((started) => started.turn.threadId === threadId)!;
        const now = yield* DateTime.now;
        const providerTurn = {
          id: ProviderTurnId.make(`provider-turn:${entry.turn.attemptId}`),
          providerThreadId: entry.turn.providerThread.id,
          nodeId: entry.turn.rootNodeId,
          runAttemptId: entry.turn.attemptId,
          nativeTurnRef: null,
          ordinal: entry.turn.providerTurnOrdinal,
          startedAt: now,
        };
        const settled = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === entry.turn.runId &&
            event.payload.status === "completed",
        );
        yield* Queue.offer(entry.events, {
          type: "turn_item.updated",
          driver,
          turnItem: {
            id: TurnItemId.make(next("item")),
            threadId: ThreadId.make(threadId),
            runId: entry.turn.runId,
            nodeId: entry.turn.rootNodeId,
            providerThreadId: providerTurn.providerThreadId,
            providerTurnId: providerTurn.id,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 0,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "assistant_message",
            messageId: MessageId.make(next("message:answer")),
            text,
            streaming: false,
          },
        });
        yield* Queue.offer(entry.events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...providerTurn, status: "completed", completedAt: now },
        });
        yield* Queue.offer(entry.events, {
          type: "turn.terminal",
          driver,
          providerThreadId: providerTurn.providerThreadId,
          providerTurnId: providerTurn.id,
          runOrdinal: entry.turn.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();
      });

    const scopeOf = (threadId: string, session = `session:${threadId}`) =>
      Layer.succeed(McpInvocationContext.McpInvocationContext, {
        environmentId: EnvironmentId.make("environment:so"),
        requestNamespace: session,
        thread: {
          threadId: ThreadId.make(threadId),
          providerSessionId: session,
          providerInstanceId: instanceId,
        },
        client: undefined,
        capabilities: new Set(["orchestration" as const]),
        issuedAt: 1,
      });

    const send = (callerThreadId: string, params: Record<string, unknown>) =>
      Effect.gen(function* () {
        const parts = yield* tools
          .handle("t3_orch_send", { message: "Follow up", ...params } as never)
          .pipe(Stream.unwrap, Stream.runCollect);
        const last = parts.at(-1)!;
        const result = last.result as Record<string, any>;
        yield* worker.drain();
        return { isFailure: last.isFailure, result, message: String(result.message ?? "") };
      }).pipe(Effect.provide(scopeOf(callerThreadId)));

    const stop = (
      threadId: string,
      options: { readonly hold?: boolean; readonly drain?: boolean },
    ) =>
      Effect.gen(function* () {
        const run = (yield* projection(threadId)).runs.findLast((row) => row.status === "running")!;
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make(next("stop")),
          threadId: ThreadId.make(threadId),
          runId: run.id,
          ...(options.hold === true ? { holdQueue: true } : {}),
        });
        if (options.drain !== false) yield* worker.drain();
        return run;
      });

    const setCanDelegate = (unassignedCanDelegate: boolean) =>
      Effect.gen(function* () {
        const current = (yield* store.getMode(ROOT))!;
        applyMode(
          yield* store.putMode(
            ROOT,
            { enabled: true, unassignedCanDelegate, source: "owner" },
            current.revision,
          ),
        );
      });

    const tree = Effect.gen(function* () {
      yield* setCanDelegate(true);
      yield* startRoot;
      const lead = yield* delegate(ROOT, "Own the feature");
      return { lead };
    });

    return {
      orchestrator,
      worker,
      sink,
      watch,
      projection,
      startRoot,
      delegate,
      finish,
      send,
      stop,
      setCanDelegate,
      tree,
    };
  });

it.effect(
  "root sends to a finished direct child: a follow-up task under root that wakes root",
  () =>
    Effect.gen(function* () {
      const h = yield* harness("send-root-direct");
      yield* Effect.gen(function* () {
        const t = yield* toolkit(h);
        yield* t.setCanDelegate(true);
        yield* t.startRoot;
        const child = yield* t.delegate(ROOT, "Build it");
        yield* t.finish(child.threadId, "Built.");

        const sent = yield* t.send(ROOT, { threadId: child.threadId });
        assert.isFalse(sent.isFailure, sent.message);
        assert.equal(sent.result.delivery, "started");
        assert.isString(sent.result.taskId);
        assert.notEqual(sent.result.taskId, child.taskId);

        const rootTasks = (yield* t.projection(ROOT)).subagents;
        const followup = rootTasks.find((task) => task.id === sent.result.taskId);
        assert.equal(followup?.childThreadId, child.threadId);
        const message = (yield* t.projection(child.threadId)).messages.find(
          (entry) => entry.text === "Follow up",
        );
        assert.equal(message?.senderThreadId, ROOT);
        yield* t.finish(child.threadId, "Followed up.");
        const settled = (yield* t.projection(ROOT)).subagents.find(
          (task) => task.id === sent.result.taskId,
        );
        assert.isNotNull(settled?.result);
        assert.equal(settled?.completionDelivery?.state, "claimed");
        assert.include(wakeTaskIds(yield* t.projection(ROOT)), sent.result.taskId);
      }).pipe(Effect.provide(h.layer));
    }),
);

it.effect("root sends to a grandchild: the follow-up task and its wake belong to the lead", () =>
  Effect.gen(function* () {
    const h = yield* harness("send-root-grandchild");
    yield* Effect.gen(function* () {
      const t = yield* toolkit(h);
      yield* t.setCanDelegate(true);
      yield* t.startRoot;
      const lead = yield* t.delegate(ROOT, "Own the feature");
      const worker = yield* t.delegate(lead.threadId, "Do the slice");
      yield* t.finish(worker.threadId, "Slice done.");
      const rootSteersBefore = h.steers.filter((steer) => steer.threadId === ROOT).length;

      const sent = yield* t.send(ROOT, { threadId: worker.threadId });
      assert.isFalse(sent.isFailure, sent.message);
      assert.isString(sent.result.taskId);
      const message = (yield* t.projection(worker.threadId)).messages.find(
        (entry) => entry.text === "Follow up",
      );
      assert.equal(message?.senderThreadId, ROOT);
      const leadTasks = (yield* t.projection(lead.threadId)).subagents;
      const rootTasks = (yield* t.projection(ROOT)).subagents;
      assert.isTrue(leadTasks.some((task) => task.id === sent.result.taskId));
      assert.isFalse(rootTasks.some((task) => task.id === sent.result.taskId));

      yield* t.finish(worker.threadId, "Slice reworked.");
      const settled = (yield* t.projection(lead.threadId)).subagents.find(
        (task) => task.id === sent.result.taskId,
      );
      assert.isNotNull(settled?.result);
      assert.equal(settled?.completionDelivery?.state, "claimed");
      assert.include(wakeTaskIds(yield* t.projection(lead.threadId)), sent.result.taskId);
      assert.notInclude(wakeTaskIds(yield* t.projection(ROOT)), sent.result.taskId);
      assert.equal(h.steers.filter((steer) => steer.threadId === ROOT).length, rootSteersBefore);
    }).pipe(Effect.provide(h.layer));
  }),
);

it.effect("a child adopted without an app-owned task gets the message and no task", () =>
  Effect.gen(function* () {
    const h = yield* harness("send-adopted");
    yield* Effect.gen(function* () {
      const t = yield* toolkit(h);
      yield* t.setCanDelegate(true);
      yield* t.startRoot;
      const child = yield* t.delegate(ROOT, "Adopted work");
      yield* t.finish(child.threadId, "Done.");
      const task = (yield* t.projection(ROOT)).subagents.find(
        (entry) => entry.id === child.taskId,
      )!;
      yield* t.sink.write({
        events: [
          {
            id: EventId.make("adopt-task"),
            type: "subagent.updated",
            threadId: ROOT,
            ...(task.runId === null ? {} : { runId: task.runId }),
            nodeId: task.id,
            occurredAt: yield* DateTime.now,
            payload: { ...task, origin: "provider_native" },
          },
        ],
      });

      const sent = yield* t.send(ROOT, { threadId: child.threadId });
      assert.isFalse(sent.isFailure, sent.message);
      assert.isUndefined(sent.result.taskId);
      assert.equal(sent.result.delivery, "started");
      const messages = (yield* t.projection(child.threadId)).messages;
      assert.isTrue(messages.some((entry) => entry.text === "Follow up"));
    }).pipe(Effect.provide(h.layer));
  }),
);

it.effect("a running child is steered by auto and queued behind by queue", () =>
  Effect.gen(function* () {
    const h = yield* harness("send-running");
    yield* Effect.gen(function* () {
      const t = yield* toolkit(h);
      yield* t.setCanDelegate(true);
      yield* t.startRoot;
      const child = yield* t.delegate(ROOT, "Long work");

      const steered = yield* t.send(ROOT, { threadId: child.threadId, message: "Change course" });
      assert.isFalse(steered.isFailure, steered.message);
      assert.equal(steered.result.delivery, "steered");
      assert.deepEqual(
        h.steers.filter((steer) => steer.threadId === child.threadId).map((steer) => steer.text),
        [steerNote("Change course")],
      );

      const queued = yield* t.send(ROOT, {
        threadId: child.threadId,
        message: "Then this",
        mode: "queue",
      });
      assert.isFalse(queued.isFailure, queued.message);
      assert.equal(queued.result.delivery, "queued");
      assert.equal(queued.result.status, "queued");
    }).pipe(Effect.provide(h.layer));
  }),
);

it.effect.each(["steer", "restart"] as const)(
  "an idle child rejects an explicit %s as not sendable",
  (mode) =>
    Effect.gen(function* () {
      const h = yield* harness(`send-idle-${mode}`);
      yield* Effect.gen(function* () {
        const t = yield* toolkit(h);
        yield* t.setCanDelegate(true);
        yield* t.startRoot;
        const child = yield* t.delegate(ROOT, "Short work");
        yield* t.finish(child.threadId, "Done.");

        const sent = yield* t.send(ROOT, { threadId: child.threadId, mode });
        assert.isTrue(sent.isFailure);
        assert.equal(sent.result.code, "thread_not_sendable");
        const runs = (yield* t.projection(child.threadId)).runs;
        assert.equal(runs.length, 1);
      }).pipe(Effect.provide(h.layer));
    }),
);

it.effect(
  "an idle child after a settled Stop starts the new run and keeps the older held message held",
  () =>
    Effect.gen(function* () {
      const h = yield* harness("send-after-settled-stop");
      yield* Effect.gen(function* () {
        const t = yield* toolkit(h);
        yield* t.setCanDelegate(true);
        yield* t.startRoot;
        const child = yield* t.delegate(ROOT, "Long work");
        const held = yield* t.send(ROOT, {
          threadId: child.threadId,
          message: "Older agent message",
          mode: "queue",
        });
        assert.equal(held.result.status, "queued");
        yield* t.stop(child.threadId, { hold: true });
        const afterStop = yield* t.projection(child.threadId);
        assert.isTrue(afterStop.runs.find((run) => run.id === held.result.runId)?.queueHeld);
        assert.isUndefined(afterStop.runs.find((run) => run.status === "running"));

        const sent = yield* t.send(ROOT, { threadId: child.threadId, message: "Newer message" });
        assert.isFalse(sent.isFailure, sent.message);
        assert.equal(sent.result.delivery, "started");
        const after = yield* t.projection(child.threadId);
        assert.include(
          ["starting", "running"],
          after.runs.find((run) => run.id === sent.result.runId)?.status,
        );
        assert.isTrue(after.runs.find((run) => run.id === held.result.runId)?.queueHeld);
      }).pipe(Effect.provide(h.layer));
    }),
);

it.effect.each(["auto", "steer", "restart"] as const)(
  "a child Stop already reached stays unsteered on %s",
  (mode) =>
    Effect.gen(function* () {
      const h = yield* harness(`send-stop-reached-${mode}`);
      yield* Effect.gen(function* () {
        const t = yield* toolkit(h);
        yield* t.setCanDelegate(true);
        yield* t.startRoot;
        const child = yield* t.delegate(ROOT, "Long work");
        const stopped = yield* t.stop(child.threadId, { drain: false });

        const sent = yield* t.send(ROOT, { threadId: child.threadId, message: "After stop", mode });
        if (mode === "steer") {
          assert.isTrue(sent.isFailure);
          assert.equal(sent.result.code, "orchestration_error");
          assert.include(sent.message, "is stopping and cannot be steered");
        } else {
          assert.isFalse(sent.isFailure, sent.message);
          assert.equal(sent.result.status, "queued");
          assert.notEqual(sent.result.runId, stopped.id);
        }
        assert.deepEqual(
          h.steers.filter((steer) => steer.threadId === child.threadId),
          [],
        );
      }).pipe(Effect.provide(h.layer));
    }),
);

it.effect(
  "a retry with the same clientRequestId is one run, and it is refused once the caller lost delegation",
  () =>
    Effect.gen(function* () {
      const h = yield* harness("send-retry");
      yield* Effect.gen(function* () {
        const t = yield* toolkit(h);
        yield* t.setCanDelegate(true);
        yield* t.startRoot;
        const lead = yield* t.delegate(ROOT, "Own the feature");
        const worker = yield* t.delegate(lead.threadId, "Do the slice");
        yield* t.finish(worker.threadId, "Slice done.");

        const first = yield* t.send(lead.threadId, {
          threadId: worker.threadId,
          clientRequestId: "retry-1",
        });
        assert.isFalse(first.isFailure, first.message);
        const again = yield* t.send(lead.threadId, {
          threadId: worker.threadId,
          clientRequestId: "retry-1",
        });
        assert.isFalse(again.isFailure, again.message);
        assert.equal(again.result.runId, first.result.runId);
        assert.equal(
          (yield* t.projection(worker.threadId)).runs.filter((run) => run.id === first.result.runId)
            .length,
          1,
        );
        assert.equal((yield* t.projection(worker.threadId)).runs.length, 2);

        yield* t.setCanDelegate(false);
        const refused = yield* t.send(lead.threadId, {
          threadId: worker.threadId,
          clientRequestId: "retry-1",
        });
        assert.isTrue(refused.isFailure);
        assert.include(refused.message, "do this work yourself");
        assert.equal((yield* t.projection(worker.threadId)).runs.length, 2);
      }).pipe(Effect.provide(h.layer));
    }),
);
