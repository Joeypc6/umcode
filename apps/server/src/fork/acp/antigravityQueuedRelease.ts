import {
  isDelegatedAppThread,
  isRuntimeModeAbove,
  resolveProviderInstanceEnabled,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type ProjectId,
  type ProviderInstanceId,
  type ProviderSessionId,
  type RunId,
  type RuntimeMode,
  type ServerSettings,
  type ThreadId,
} from "@t3tools/contracts";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import type * as Digest from "effect/crypto/Digest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import type * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";

import { isActiveRun } from "../../orchestration-v2/CommandPolicy.ts";
import { EventSinkV2 } from "../../orchestration-v2/EventSink.ts";
import { isBufferedProviderNotification } from "../../orchestration-v2/NotificationMailbox.ts";
import { OrchestratorV2 } from "../../orchestration-v2/Orchestrator.ts";
import type {
  ProjectionRecordField,
  ProjectionRecordFilter,
  ProjectionRecords,
} from "../../orchestration-v2/ProjectionStore.ts";
import { queuedRunsInDeliveryOrder } from "../../orchestration-v2/QueuedRunOrder.ts";
import * as RuntimeLayer from "../../orchestration-v2/runtimeLayer.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import {
  ACTIVE_RUN_STATUSES,
  ThreadManagementService,
  type ThreadManagementBackgroundWaitError,
} from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { ServerSettingsService } from "../../serverSettings.ts";

const PRE_READ_RUN_STATUSES: ReadonlyArray<OrchestrationV2Run["status"]> = [
  ...ACTIVE_RUN_STATUSES,
  "queued",
];
const MAX_RETRIES = 2;
const RETRY_DELAY = Duration.seconds(5);
const STREAM_RETRY_BASE = Duration.seconds(1);
const STREAM_RETRY_CAP = Duration.seconds(30);
const DEFAULT_STREAM_RETRY_SCHEDULE = Schedule.exponential(STREAM_RETRY_BASE).pipe(
  Schedule.modifyDelay(({ duration }) => Effect.succeed(Duration.min(duration, STREAM_RETRY_CAP))),
);
const ALLOWED_CREATION_SOURCES = new Set(["web", "mobile", "mcp"]);

export type QueuedReleaseSettings = Pick<
  ServerSettings,
  "providerInstances" | "projectSettingsOverrides"
>;

export interface QueuedReleaseDecisionInput {
  readonly thread: OrchestrationV2AppThread;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
  readonly turnItems: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly settings: QueuedReleaseSettings;
  readonly runtimeModeCeiling: RuntimeMode | undefined;
}

export type QueuedReleaseDecision =
  | {
      readonly action: "release";
      readonly activeRunId: RunId;
      readonly providerSessionId: ProviderSessionId;
      readonly taskIds: ReadonlyArray<string>;
    }
  | {
      readonly action: "skip";
      readonly reason: string;
    };

export type QueuedReleaseOutcome =
  | {
      readonly status: "ok";
      readonly threadId: ThreadId;
      readonly activeRunId: RunId;
      readonly providerSessionId: ProviderSessionId;
      readonly taskIds: ReadonlyArray<string>;
      readonly matched: ReadonlyArray<string>;
      readonly unmatched: ReadonlyArray<string>;
    }
  | {
      readonly status: ThreadManagementBackgroundWaitError["reason"];
      readonly threadId: ThreadId;
      readonly error: ThreadManagementBackgroundWaitError;
    };

export interface QueuedReleasePassInfo {
  readonly threadId: ThreadId;
  readonly observedHeadRunId: RunId | null;
  readonly released: boolean;
}

export interface AntigravityQueuedReleaseTestHooks {
  readonly onSubscribed?: () => Effect.Effect<void>;
  readonly beforeLock?: (threadId: ThreadId) => Effect.Effect<void>;
  readonly beforeRelease?: (input: {
    readonly threadId: ThreadId;
    readonly activeRunId: RunId;
    readonly providerSessionId: ProviderSessionId;
    readonly taskIds: ReadonlyArray<string>;
  }) => Effect.Effect<void>;
  readonly onReleaseOutcome?: (outcome: QueuedReleaseOutcome) => Effect.Effect<void>;
  readonly onPassComplete?: (info: QueuedReleasePassInfo) => Effect.Effect<void>;
}

export interface AntigravityQueuedReleaseDeps {
  readonly latestSequence: () => Effect.Effect<number, Error>;
  readonly streamStoredEventsFrom: (
    afterSequence: number,
  ) => Stream.Stream<
    { readonly sequence: number; readonly event: OrchestrationV2DomainEvent },
    Error
  >;
  readonly streamRetrySchedule?: Schedule.Schedule<unknown, Error>;
  readonly getThreadRecords: <K extends ProjectionRecordField>(
    threadId: ThreadId,
    fields: ReadonlyArray<K>,
    filter?: ProjectionRecordFilter,
  ) => Effect.Effect<ProjectionRecords<K>, Error>;
  readonly awaitBackgroundTasks: (input: {
    readonly threadId: ThreadId;
    readonly taskIds: ReadonlyArray<string>;
    readonly awaited: boolean;
  }) => Effect.Effect<
    { readonly matched: ReadonlyArray<string>; readonly unmatched: ReadonlyArray<string> },
    ThreadManagementBackgroundWaitError
  >;
  readonly withThreadLock: <A, E, R>(
    threadId: ThreadId,
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E, R>;
  readonly getSettings: Effect.Effect<QueuedReleaseSettings, Error>;
  readonly runtimeModeCeiling?: RuntimeMode | undefined;
  readonly testHooks?: AntigravityQueuedReleaseTestHooks;
}

interface WorkerEntry {
  dirty: boolean;
  closed: boolean;
  generation: number;
}

const skip = (reason: string): QueuedReleaseDecision => ({ action: "skip", reason });

function isInstanceDisabledForProject(
  settings: QueuedReleaseSettings,
  projectId: ProjectId,
  providerInstanceId: ProviderInstanceId,
): boolean {
  const projectOverride =
    settings.projectSettingsOverrides[projectId]?.providerInstances?.[providerInstanceId]?.enabled;
  if (projectOverride !== undefined) return !projectOverride;
  const machineInstance = Object.hasOwn(settings.providerInstances, providerInstanceId)
    ? settings.providerInstances[providerInstanceId]
    : undefined;
  return machineInstance !== undefined && !resolveProviderInstanceEnabled(machineInstance);
}

export function decideQueuedRelease(input: QueuedReleaseDecisionInput): QueuedReleaseDecision {
  const { thread } = input;
  if (thread.deletedAt !== null) return skip("thread_deleted");
  if (thread.archivedAt !== null) return skip("thread_archived");
  if (thread.handoff !== undefined && thread.handoff.state !== "failed") {
    return skip("thread_handoff");
  }
  if (isDelegatedAppThread(thread)) return skip("delegated_thread");
  if (isRuntimeModeAbove(thread.runtimeMode, input.runtimeModeCeiling)) {
    return skip("runtime_mode_above_ceiling");
  }

  const activeRuns = input.runs.filter(isActiveRun);
  if (activeRuns.length !== 1) {
    return skip(activeRuns.length === 0 ? "no_active_run" : "multiple_active_runs");
  }
  const activeRun = activeRuns[0]!;
  if (
    activeRun.providerThreadId === null ||
    activeRun.providerThreadId !== thread.activeProviderThreadId
  ) {
    return skip("provider_thread_mismatch");
  }
  const providerThread = input.providerThreads.find(
    (candidate) =>
      candidate.id === activeRun.providerThreadId && candidate.appThreadId === thread.id,
  );
  if (
    providerThread === undefined ||
    providerThread.providerSessionId === null ||
    providerThread.providerInstanceId !== activeRun.providerInstanceId
  ) {
    return skip("provider_session_unavailable");
  }

  const taskIds = [
    ...new Set(
      input.turnItems.flatMap((item) =>
        item.runId === activeRun.id &&
        item.type === "command_execution" &&
        item.status === "running" &&
        item.nativeItemRef?.driver === "antigravity" &&
        item.nativeItemRef.nativeId !== null
          ? [item.nativeItemRef.nativeId]
          : [],
      ),
    ),
  ];
  if (taskIds.length === 0) return skip("no_running_antigravity_command");

  const head = queuedRunsInDeliveryOrder({ runs: input.runs, messages: input.messages }).find(
    (run) => run.queueHeld !== true,
  );
  if (head === undefined) return skip("no_startable_queued_run");
  if (head.steerWhenReadyRunId !== undefined) return skip("steer_when_ready");

  const message = input.messages.find((candidate) => candidate.id === head.userMessageId);
  if (message === undefined) return skip("missing_head_message");
  if (message.role !== "user") return skip("non_user_message");
  if (isBufferedProviderNotification(message)) return skip("buffered_provider_notification");
  if (message.notification !== undefined) return skip("notification_message");
  if (message.delegatedCompletion !== undefined) return skip("delegated_completion");
  if (message.scheduledTaskId !== undefined) return skip("scheduled_task");
  if (message.idleCompaction !== undefined) return skip("idle_compaction");
  if (
    message.creationSource === undefined ||
    !ALLOWED_CREATION_SOURCES.has(message.creationSource)
  ) {
    return skip("disallowed_creation_source");
  }

  if (head.freshContext === true) return skip("fresh_context");
  if (head.providerInstanceId !== activeRun.providerInstanceId) {
    return skip("different_provider_instance");
  }
  const effectiveSelection =
    message.followsThreadSelection === true ? thread.modelSelection : head.modelSelection;
  if (effectiveSelection.instanceId !== activeRun.providerInstanceId) {
    return skip("different_effective_instance");
  }
  if (!modelSelectionsEqual(effectiveSelection, activeRun.modelSelection)) {
    return skip("different_effective_model");
  }
  if (
    isInstanceDisabledForProject(input.settings, thread.projectId, effectiveSelection.instanceId)
  ) {
    return skip("provider_instance_disabled");
  }

  return {
    action: "release",
    activeRunId: activeRun.id,
    providerSessionId: providerThread.providerSessionId,
    taskIds,
  };
}

type EventAction = "schedule" | "reopen" | "close" | "ignore";

function classifyEvent(event: OrchestrationV2DomainEvent): EventAction {
  switch (event.type) {
    case "turn-item.updated":
      return event.payload.type === "command_execution" &&
        event.payload.nativeItemRef?.driver === "antigravity" &&
        event.payload.status === "running"
        ? "schedule"
        : "ignore";
    case "run.created":
      return event.payload.status === "queued" ? "schedule" : "ignore";
    case "run.updated":
      return event.payload.status === "queued" || event.payload.status === "cancelled"
        ? "schedule"
        : "ignore";
    case "thread.metadata-updated":
    case "thread.runtime-mode-updated":
    case "thread.model-selection-updated":
    case "thread.provider-switched":
      return "schedule";
    case "thread.unarchived":
      return "reopen";
    case "thread.deleted":
    case "thread.archived":
      return "close";
    default:
      return "ignore";
  }
}

export const makeAntigravityQueuedRelease = Effect.fn("AntigravityQueuedRelease.make")(function* (
  deps: AntigravityQueuedReleaseDeps,
) {
  const workers = new Map<ThreadId, WorkerEntry>();
  const workerFibers = yield* FiberSet.make<void>();

  const isPassClosedOrStale = (threadId: ThreadId, gen: number): Effect.Effect<boolean> =>
    Effect.sync(() => {
      const entry = workers.get(threadId);
      return entry === undefined || entry.closed || entry.generation !== gen;
    });

  const evaluate = Effect.fn("AntigravityQueuedRelease.evaluate")(function* (threadId: ThreadId) {
    const preRead = yield* deps
      .getThreadRecords(threadId, ["runs"], { runStatuses: PRE_READ_RUN_STATUSES })
      .pipe(Effect.result);
    if (preRead._tag === "Failure") {
      yield* Effect.logDebug("antigravity queued release pre-read failed", {
        threadId,
        error: preRead.failure,
      });
      return {
        status: "retry" as const,
        observedHeadRunId: null as RunId | null,
        released: false,
      };
    }
    const preActiveRuns = preRead.success.runs.filter(isActiveRun);
    const preQueuedRuns = preRead.success.runs.filter((run) => run.status === "queued");
    if (preActiveRuns.length !== 1 || preQueuedRuns.length === 0) {
      return {
        status: "done" as const,
        observedHeadRunId: null as RunId | null,
        released: false,
      };
    }

    if (deps.testHooks?.beforeLock !== undefined) {
      yield* deps.testHooks.beforeLock(threadId);
    }

    const initialMessageIds = [...new Set(preQueuedRuns.map((run) => run.userMessageId))];
    return yield* deps.withThreadLock(
      threadId,
      Effect.gen(function* () {
        const lockedRead = yield* deps
          .getThreadRecords(threadId, ["runs", "providerThreads", "messages"], {
            runStatuses: PRE_READ_RUN_STATUSES,
            messageIds: initialMessageIds,
          })
          .pipe(Effect.result);
        if (lockedRead._tag === "Failure") {
          yield* Effect.logDebug("antigravity queued release locked read failed", {
            threadId,
            error: lockedRead.failure,
          });
          return {
            status: "retry" as const,
            observedHeadRunId: null as RunId | null,
            released: false,
          };
        }
        const records = lockedRead.success;
        const activeRuns = records.runs.filter(isActiveRun);
        const queuedRuns = records.runs.filter((run) => run.status === "queued");
        if (activeRuns.length !== 1 || queuedRuns.length === 0) {
          return {
            status: "done" as const,
            observedHeadRunId: null as RunId | null,
            released: false,
          };
        }
        const activeRun = activeRuns[0]!;
        const knownMessageIds = new Set(initialMessageIds);
        const missingMessageIds = [
          ...new Set(
            queuedRuns
              .map((run) => run.userMessageId)
              .filter((messageId) => !knownMessageIds.has(messageId)),
          ),
        ];

        const turnItemFilter: ProjectionRecordFilter = {
          turnItemRunIds: [activeRun.id],
          turnItemTypes: ["command_execution"],
          turnItemStatuses: ["running"],
          ...(missingMessageIds.length > 0 ? { messageIds: missingMessageIds } : {}),
        };
        let turnItems: ReadonlyArray<OrchestrationV2TurnItem>;
        let messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
        if (missingMessageIds.length > 0) {
          const extraRead = yield* deps
            .getThreadRecords(threadId, ["turnItems", "messages"], turnItemFilter)
            .pipe(Effect.result);
          if (extraRead._tag === "Failure") {
            yield* Effect.logDebug("antigravity queued release turn-item read failed", {
              threadId,
              error: extraRead.failure,
            });
            return {
              status: "retry" as const,
              observedHeadRunId: null as RunId | null,
              released: false,
            };
          }
          turnItems = extraRead.success.turnItems;
          messages = [...records.messages, ...extraRead.success.messages];
        } else {
          const turnItemRead = yield* deps
            .getThreadRecords(threadId, ["turnItems"], turnItemFilter)
            .pipe(Effect.result);
          if (turnItemRead._tag === "Failure") {
            yield* Effect.logDebug("antigravity queued release turn-item read failed", {
              threadId,
              error: turnItemRead.failure,
            });
            return {
              status: "retry" as const,
              observedHeadRunId: null as RunId | null,
              released: false,
            };
          }
          turnItems = turnItemRead.success.turnItems;
          messages = records.messages;
        }

        const settingsResult = yield* deps.getSettings.pipe(Effect.result);
        if (settingsResult._tag === "Failure") {
          yield* Effect.logDebug("antigravity queued release settings read failed", {
            threadId,
            error: settingsResult.failure,
          });
          return {
            status: "retry" as const,
            observedHeadRunId: null as RunId | null,
            released: false,
          };
        }

        const observedHeadRunId =
          queuedRunsInDeliveryOrder({ runs: records.runs, messages }).find(
            (run) => run.queueHeld !== true,
          )?.id ?? null;

        const decision = decideQueuedRelease({
          thread: records.thread,
          runs: records.runs,
          providerThreads: records.providerThreads,
          messages,
          turnItems,
          settings: settingsResult.success,
          runtimeModeCeiling: deps.runtimeModeCeiling,
        });
        if (decision.action === "skip") {
          yield* Effect.logDebug("antigravity queued release skipped", {
            threadId,
            reason: decision.reason,
          });
          return {
            status: "done" as const,
            observedHeadRunId,
            released: false,
          };
        }

        if (deps.testHooks?.beforeRelease !== undefined) {
          yield* deps.testHooks.beforeRelease({
            threadId,
            activeRunId: decision.activeRunId,
            providerSessionId: decision.providerSessionId,
            taskIds: decision.taskIds,
          });
        }

        const released = yield* deps
          .awaitBackgroundTasks({ threadId, taskIds: decision.taskIds, awaited: false })
          .pipe(Effect.result);
        if (released._tag === "Success") {
          const { matched, unmatched } = released.success;
          yield* Effect.logDebug(
            matched.length > 0
              ? "antigravity queued release marked commands unawaited"
              : "antigravity queued release no-op; active turn already settled",
            {
              threadId,
              activeRunId: decision.activeRunId,
              providerSessionId: decision.providerSessionId,
              matched,
            },
          );
          if (deps.testHooks?.onReleaseOutcome !== undefined) {
            yield* deps.testHooks.onReleaseOutcome({
              status: "ok",
              threadId,
              activeRunId: decision.activeRunId,
              providerSessionId: decision.providerSessionId,
              taskIds: decision.taskIds,
              matched,
              unmatched,
            });
          }
          return {
            status: "done" as const,
            observedHeadRunId,
            released: matched.length > 0,
          };
        }

        const error = released.failure;
        if (deps.testHooks?.onReleaseOutcome !== undefined) {
          yield* deps.testHooks.onReleaseOutcome({
            status: error.reason,
            threadId,
            error,
          });
        }
        if (error.reason === "failed") {
          yield* Effect.logDebug("antigravity queued release attempt failed", {
            threadId,
            error,
          });
          return {
            status: "retry" as const,
            observedHeadRunId,
            released: false,
          };
        }
        yield* Effect.logDebug("antigravity queued release not retried", {
          threadId,
          reason: error.reason,
        });
        return {
          status: "done" as const,
          observedHeadRunId,
          released: false,
        };
      }),
    );
  });

  const runEvaluationWithRetries = Effect.fn("AntigravityQueuedRelease.runWithRetries")(function* (
    threadId: ThreadId,
    gen: number,
  ) {
    let lastResult: { readonly observedHeadRunId: RunId | null; readonly released: boolean } = {
      observedHeadRunId: null,
      released: false,
    };
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt += 1) {
      if (attempt > 0) {
        if (yield* isPassClosedOrStale(threadId, gen)) break;
        yield* Effect.sleep(RETRY_DELAY);
        if (yield* isPassClosedOrStale(threadId, gen)) break;
      }
      const outcome = yield* evaluate(threadId);
      lastResult = {
        observedHeadRunId: outcome.observedHeadRunId,
        released: outcome.released,
      };
      if (outcome.status !== "retry") return lastResult;
      if (attempt === MAX_RETRIES) {
        yield* Effect.logWarning("antigravity queued release failed after retries", { threadId });
      }
    }
    return lastResult;
  });

  const loop = Effect.fn("AntigravityQueuedRelease.loop")(
    function* (threadId: ThreadId) {
      const startGen = yield* Effect.sync(() => {
        const entry = workers.get(threadId);
        if (entry === undefined || entry.closed) {
          workers.delete(threadId);
          return null;
        }
        entry.dirty = false;
        return entry.generation;
      });
      if (startGen === null) return;
      let passGen = startGen;
      while (true) {
        const passResult = yield* runEvaluationWithRetries(threadId, passGen).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("antigravity queued release pass failed", {
                  threadId,
                  cause,
                }).pipe(Effect.as({ observedHeadRunId: null as RunId | null, released: false })),
          ),
        );
        if (deps.testHooks?.onPassComplete !== undefined) {
          yield* deps.testHooks.onPassComplete({
            threadId,
            observedHeadRunId: passResult.observedHeadRunId,
            released: passResult.released,
          });
        }
        const nextGen = yield* Effect.sync(() => {
          const entry = workers.get(threadId);
          if (entry !== undefined && entry.dirty && !entry.closed) {
            entry.dirty = false;
            return entry.generation;
          }
          workers.delete(threadId);
          return null;
        });
        if (nextGen === null) return;
        passGen = nextGen;
      }
    },
    (effect, threadId) =>
      Effect.onInterrupt(effect, () =>
        Effect.sync(() => {
          workers.delete(threadId);
        }),
      ),
  );

  const schedule = (threadId: ThreadId): Effect.Effect<void> =>
    Effect.sync(() => {
      const existing = workers.get(threadId);
      if (existing !== undefined) {
        existing.dirty = true;
        return false;
      }
      workers.set(threadId, { dirty: false, closed: false, generation: 0 });
      return true;
    }).pipe(
      Effect.flatMap((shouldStart) =>
        shouldStart
          ? loop(threadId).pipe(
              FiberSet.run(workerFibers, { startImmediately: false }),
              Effect.asVoid,
            )
          : Effect.void,
      ),
    );

  const reopen = (threadId: ThreadId): Effect.Effect<void> =>
    Effect.sync(() => {
      const existing = workers.get(threadId);
      if (existing !== undefined) {
        existing.dirty = true;
        existing.closed = false;
        existing.generation += 1;
        return false;
      }
      workers.set(threadId, { dirty: false, closed: false, generation: 0 });
      return true;
    }).pipe(
      Effect.flatMap((shouldStart) =>
        shouldStart
          ? loop(threadId).pipe(
              FiberSet.run(workerFibers, { startImmediately: false }),
              Effect.asVoid,
            )
          : Effect.void,
      ),
    );

  // Never interrupt an admitted awaitBackgroundTasks call; interrupting mid-release can skip rearmDeferredFinalize.
  const close = (threadId: ThreadId): Effect.Effect<void> =>
    Effect.sync(() => {
      const existing = workers.get(threadId);
      if (existing === undefined) return;
      existing.closed = true;
      existing.generation += 1;
    });

  const onEvent = (event: OrchestrationV2DomainEvent): Effect.Effect<void> => {
    switch (classifyEvent(event)) {
      case "schedule":
        return schedule(event.threadId);
      case "reopen":
        return reopen(event.threadId);
      case "close":
        return close(event.threadId);
      case "ignore":
        return Effect.void;
    }
  };

  let cursor: number | null = null;
  const onStoredEvent = (stored: {
    readonly sequence: number;
    readonly event: OrchestrationV2DomainEvent;
  }): Effect.Effect<void> =>
    Effect.suspend(() => {
      if (cursor === null || stored.sequence > cursor) {
        cursor = stored.sequence;
      }
      return onEvent(stored.event);
    });

  const eventStream = Stream.unwrap(
    Effect.gen(function* () {
      if (cursor === null) {
        cursor = yield* deps.latestSequence();
      }
      const stream = deps.streamStoredEventsFrom(cursor);
      if (deps.testHooks?.onSubscribed !== undefined) {
        yield* deps.testHooks.onSubscribed();
      }
      return stream;
    }),
  ).pipe(
    Stream.tapCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.void
        : Effect.logWarning("antigravity queued release stream failed", { cause }),
    ),
    Stream.retry(deps.streamRetrySchedule ?? DEFAULT_STREAM_RETRY_SCHEDULE),
  );

  yield* forkParked(
    Stream.runForEach(eventStream, onStoredEvent).pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.logWarning("antigravity queued release stream stopped", { cause }),
      ),
    ),
  );

  return {
    activeWorkerCount: Effect.sync(() => workers.size),
    awaitIdle: FiberSet.awaitEmpty(workerFibers),
  };
});

export const antigravityQueuedReleaseLayer: Layer.Layer<
  never,
  never,
  | OrchestratorV2
  | ThreadManagementService
  | ServerSettingsService
  | SqlClient.SqlClient
  | Digest.Digest
> = Layer.effectDiscard(
  Effect.gen(function* () {
    const orchestrator = yield* OrchestratorV2;
    const eventSink = yield* EventSinkV2;
    const threadManagement = yield* ThreadManagementService;
    const executor = yield* ThreadCommandExecutor.ThreadCommandExecutor;
    const serverSettings = yield* ServerSettingsService;
    yield* makeAntigravityQueuedRelease({
      latestSequence: () => eventSink.latestSequence(),
      streamStoredEventsFrom: (afterSequence) => eventSink.stream({ afterSequence }),
      getThreadRecords: (threadId, fields, filter) =>
        orchestrator.getThreadRecords(threadId, fields, filter),
      awaitBackgroundTasks: (input) => threadManagement.awaitBackgroundTasks(input),
      withThreadLock: (threadId, effect) => executor.withLock(threadId, effect),
      getSettings: serverSettings.getSettings,
      runtimeModeCeiling: serverSettings.managedPolicy?.limits?.maxRuntimeMode,
    });
  }),
).pipe(Layer.provide(ThreadCommandExecutor.layer), Layer.provide(RuntimeLayer.layerEventSink));
