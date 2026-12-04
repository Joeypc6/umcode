import { assert, describe, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type RuntimeMode,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Queue from "effect/Queue";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { EventSinkStreamError } from "../../orchestration-v2/EventSink.ts";
import { OrchestratorProjectionError } from "../../orchestration-v2/Orchestrator.ts";
import type {
  ProjectionRecordField,
  ProjectionRecordFilter,
  ProjectionRecords,
} from "../../orchestration-v2/ProjectionStore.ts";
import { ThreadManagementBackgroundWaitError } from "../../orchestration-v2/ThreadManagementService.ts";
import {
  decideQueuedRelease,
  makeAntigravityQueuedRelease,
  type AntigravityQueuedReleaseTestHooks,
  type QueuedReleaseDecisionInput,
  type QueuedReleasePassInfo,
  type QueuedReleaseSettings,
} from "./antigravityQueuedRelease.ts";

const NOW = DateTime.makeUnsafe("2026-12-04T12:00:00.000Z");
const LATER = DateTime.makeUnsafe("2026-12-04T12:00:05.000Z");
const PROJECT_ID = ProjectId.make("project-1");
const THREAD_ID = ThreadId.make("thread-1");
const AG_INSTANCE = ProviderInstanceId.make("antigravity");
const OTHER_INSTANCE = ProviderInstanceId.make("antigravity-other");
const AG_DRIVER = ProviderDriverKind.make("antigravity");
const CODEX_DRIVER = ProviderDriverKind.make("codex");
const PROVIDER_THREAD_ID = ProviderThreadId.make("pt-1");
const OTHER_PROVIDER_THREAD_ID = ProviderThreadId.make("pt-2");
const SESSION_ID = ProviderSessionId.make("session-1");
const RUN_A = RunId.make("run-a");
const RUN_B = RunId.make("run-b");
const RUN_C = RunId.make("run-c");
const RUN_OLD = RunId.make("run-old");
const MSG_A = MessageId.make("msg-a");
const MSG_B = MessageId.make("msg-b");
const MSG_C = MessageId.make("msg-c");
const MODEL_LOW: ModelSelection = { instanceId: AG_INSTANCE, model: "gemini-test-low" };
const MODEL_HIGH: ModelSelection = { instanceId: AG_INSTANCE, model: "gemini-test-high" };
const MODEL_OTHER_INSTANCE: ModelSelection = {
  instanceId: OTHER_INSTANCE,
  model: "gemini-test-low",
};

const EMPTY_SETTINGS: QueuedReleaseSettings = {
  providerInstances: {},
  projectSettingsOverrides: {},
};

const makeThread = (
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread => ({
  createdBy: "user",
  creationSource: "web",
  id: THREAD_ID,
  projectId: PROJECT_ID,
  title: "Test thread",
  providerInstanceId: AG_INSTANCE,
  modelSelection: MODEL_LOW,
  runtimeMode: "full-access",
  interactionMode: "default",
  branch: null,
  worktreePath: null,
  activeProviderThreadId: PROVIDER_THREAD_ID,
  lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: THREAD_ID },
  forkedFrom: null,
  createdAt: NOW,
  updatedAt: NOW,
  archivedAt: null,
  settledOverride: null,
  settledAt: null,
  lastVisitedAt: null,
  deletedAt: null,
  ...overrides,
});

const makeProviderThread = (
  overrides: Partial<OrchestrationV2ProviderThread> = {},
): OrchestrationV2ProviderThread => ({
  id: PROVIDER_THREAD_ID,
  driver: AG_DRIVER,
  providerInstanceId: AG_INSTANCE,
  providerSessionId: SESSION_ID,
  appThreadId: THREAD_ID,
  ownerNodeId: null,
  nativeThreadRef: { driver: AG_DRIVER, nativeId: "native-thread-1", strength: "strong" },
  nativeConversationHeadRef: null,
  status: "active",
  firstRunOrdinal: 1,
  lastRunOrdinal: 1,
  handoffIds: [],
  forkedFrom: null,
  pendingBackgroundTasks: [],
  contextUsage: null,
  nativeMetadata: null,
  goal: null,
  createdAt: NOW,
  updatedAt: NOW,
  ...overrides,
});

const makeRun = (overrides: Partial<OrchestrationV2Run> = {}): OrchestrationV2Run => ({
  id: RUN_A,
  threadId: THREAD_ID,
  ordinal: 1,
  providerInstanceId: AG_INSTANCE,
  modelSelection: MODEL_LOW,
  providerThreadId: PROVIDER_THREAD_ID,
  userMessageId: MSG_A,
  rootNodeId: null,
  activeAttemptId: null,
  status: "running",
  requestedAt: NOW,
  startedAt: NOW,
  completedAt: null,
  checkpointId: null,
  contextHandoffId: null,
  ...overrides,
});

const makeQueuedRun = (overrides: Partial<OrchestrationV2Run> = {}): OrchestrationV2Run =>
  makeRun({
    id: RUN_B,
    ordinal: 2,
    providerThreadId: null,
    userMessageId: MSG_B,
    status: "queued",
    queuePosition: 1,
    startedAt: null,
    requestedAt: LATER,
    ...overrides,
  });

const makeMessage = (
  overrides: Partial<OrchestrationV2ConversationMessage> = {},
): OrchestrationV2ConversationMessage => ({
  id: MSG_B,
  threadId: THREAD_ID,
  runId: RUN_B,
  nodeId: null,
  role: "user",
  text: "follow up",
  attachments: [],
  streaming: false,
  createdBy: "user",
  creationSource: "web",
  createdAt: LATER,
  updatedAt: LATER,
  ...overrides,
});

const makeCommandItem = (
  overrides: Partial<Extract<OrchestrationV2TurnItem, { type: "command_execution" }>> = {},
): Extract<OrchestrationV2TurnItem, { type: "command_execution" }> => ({
  id: TurnItemId.make("item-cmd-1"),
  threadId: THREAD_ID,
  runId: RUN_A,
  nodeId: null,
  providerThreadId: PROVIDER_THREAD_ID,
  providerTurnId: null,
  nativeItemRef: { driver: AG_DRIVER, nativeId: "call_cmd_1", strength: "strong" },
  parentItemId: null,
  ordinal: 1,
  status: "running",
  title: "sleep 30",
  startedAt: NOW,
  completedAt: null,
  updatedAt: NOW,
  type: "command_execution",
  input: "sleep 30",
  ...overrides,
});

const makeScheduleItem = (
  overrides: Partial<Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>> = {},
): Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }> => ({
  id: TurnItemId.make("item-sched-1"),
  threadId: THREAD_ID,
  runId: RUN_A,
  nodeId: null,
  providerThreadId: PROVIDER_THREAD_ID,
  providerTurnId: null,
  nativeItemRef: { driver: AG_DRIVER, nativeId: "call_sched_1", strength: "strong" },
  parentItemId: null,
  ordinal: 2,
  status: "running",
  title: "Run schedule",
  startedAt: NOW,
  completedAt: null,
  updatedAt: NOW,
  type: "dynamic_tool",
  toolName: "Run schedule",
  input: {},
  ...overrides,
});

const makeFixture = (
  overrides: Partial<QueuedReleaseDecisionInput> = {},
): QueuedReleaseDecisionInput => ({
  thread: makeThread(),
  runs: [makeRun(), makeQueuedRun()],
  providerThreads: [makeProviderThread()],
  messages: [makeMessage()],
  turnItems: [makeCommandItem()],
  settings: EMPTY_SETTINGS,
  runtimeModeCeiling: undefined,
  ...overrides,
});

type EventPayload<T extends OrchestrationV2DomainEvent["type"]> =
  OrchestrationV2DomainEvent extends infer E
    ? E extends { readonly type: infer U; readonly payload: infer P }
      ? T extends U
        ? P
        : never
      : never
    : never;

let eventCounter = 0;
const makeEvent = <T extends OrchestrationV2DomainEvent["type"]>(
  type: T,
  threadId: ThreadId,
  payload: EventPayload<T>,
): OrchestrationV2DomainEvent => {
  eventCounter += 1;
  return {
    id: EventId.make(`event-${eventCounter}`),
    threadId,
    providerInstanceId: AG_INSTANCE,
    occurredAt: NOW,
    type,
    payload,
  } as OrchestrationV2DomainEvent;
};

function filterRecords<K extends ProjectionRecordField>(
  fixture: QueuedReleaseDecisionInput,
  fields: ReadonlyArray<K>,
  filter?: ProjectionRecordFilter,
): ProjectionRecords<K> {
  const runs =
    filter?.runStatuses === undefined
      ? fixture.runs
      : fixture.runs.filter((run) => filter.runStatuses!.includes(run.status));
  const messages =
    filter?.messageIds === undefined
      ? fixture.messages
      : fixture.messages.filter((message) => filter.messageIds!.includes(message.id));
  const turnItems = fixture.turnItems.filter((item) => {
    if (filter?.turnItemRunIds !== undefined && !filter.turnItemRunIds.includes(item.runId)) {
      return false;
    }
    if (filter?.turnItemTypes !== undefined && !filter.turnItemTypes.includes(item.type)) {
      return false;
    }
    if (filter?.turnItemStatuses !== undefined && !filter.turnItemStatuses.includes(item.status)) {
      return false;
    }
    return true;
  });
  const source = {
    thread: fixture.thread,
    runs,
    providerThreads: fixture.providerThreads,
    messages,
    turnItems,
  };
  const result: Record<string, unknown> = { thread: source.thread };
  for (const field of fields) {
    result[field] = source[field as keyof typeof source] ?? [];
  }
  return result as ProjectionRecords<K>;
}

describe("antigravityQueuedRelease", () => {
  describe("decideQueuedRelease", () => {
    it("releases when active run A has a running antigravity command and head is a composer queue message", () => {
      const decision = decideQueuedRelease(makeFixture());
      assert.deepEqual(decision, {
        action: "release",
        activeRunId: RUN_A,
        providerSessionId: SESSION_ID,
        taskIds: ["call_cmd_1"],
      });
    });

    it("releases when active run A is waiting and head is from t3_thread_send with outputSchema", () => {
      const decision = decideQueuedRelease(
        makeFixture({
          runs: [
            makeRun({ status: "waiting" }),
            makeQueuedRun({ outputSchema: { type: "object" } }),
          ],
          messages: [makeMessage({ creationSource: "mcp" })],
        }),
      );
      assert.deepEqual(decision, {
        action: "release",
        activeRunId: RUN_A,
        providerSessionId: SESSION_ID,
        taskIds: ["call_cmd_1"],
      });
    });

    it("releases when head has followsThreadSelection and thread selection matches A despite stale snapshot", () => {
      const decision = decideQueuedRelease(
        makeFixture({
          thread: makeThread({ modelSelection: MODEL_LOW }),
          runs: [makeRun(), makeQueuedRun({ modelSelection: MODEL_HIGH })],
          messages: [makeMessage({ followsThreadSelection: true })],
        }),
      );
      assert.deepEqual(decision, {
        action: "release",
        activeRunId: RUN_A,
        providerSessionId: SESSION_ID,
        taskIds: ["call_cmd_1"],
      });
    });

    it("releases when project override enables an instance disabled at machine level", () => {
      const decision = decideQueuedRelease(
        makeFixture({
          settings: {
            providerInstances: {
              [AG_INSTANCE]: { driver: AG_DRIVER, enabled: false, config: {} },
            },
            projectSettingsOverrides: {
              [PROJECT_ID]: { providerInstances: { [AG_INSTANCE]: { enabled: true } } },
            },
          },
        }),
      );
      assert.equal(decision.action, "release");
    });

    it("releases when thread handoff failed and excludes commands from older settled runs", () => {
      const decision = decideQueuedRelease(
        makeFixture({
          thread: makeThread({
            handoff: {
              state: "failed",
              handoffId: "handoff-1",
              environmentId: EnvironmentId.make("env-1"),
              label: "vps",
              lastError: "network",
            },
          }),
          turnItems: [
            makeCommandItem({
              id: TurnItemId.make("item-old"),
              runId: RUN_OLD,
              nativeItemRef: { driver: AG_DRIVER, nativeId: "call_old_cmd", strength: "strong" },
            }),
            makeCommandItem(),
          ],
        }),
      );
      assert.deepEqual(decision, {
        action: "release",
        activeRunId: RUN_A,
        providerSessionId: SESSION_ID,
        taskIds: ["call_cmd_1"],
      });
    });

    const skipCases: ReadonlyArray<{
      readonly name: string;
      readonly fixture: QueuedReleaseDecisionInput;
    }> = [
      {
        name: "no active run",
        fixture: makeFixture({ runs: [makeRun({ status: "completed" }), makeQueuedRun()] }),
      },
      {
        name: "no queued run",
        fixture: makeFixture({ runs: [makeRun()] }),
      },
      {
        name: "all queued runs queueHeld",
        fixture: makeFixture({ runs: [makeRun(), makeQueuedRun({ queueHeld: true })] }),
      },
      {
        name: "head has steerWhenReadyRunId",
        fixture: makeFixture({ runs: [makeRun(), makeQueuedRun({ steerWhenReadyRunId: RUN_A })] }),
      },
      {
        name: "head is a buffered provider notification",
        fixture: makeFixture({
          messages: [
            makeMessage({
              createdBy: "agent",
              creationSource: "provider",
              notification: {
                source: { kind: "background_task" },
                outcome: "completed",
                summary: "done",
              },
            }),
          ],
        }),
      },
      {
        name: "head has a delegated completion",
        fixture: makeFixture({
          messages: [
            makeMessage({
              delegatedCompletion: {
                parentRunId: RUN_A,
                generation: 1,
                taskIds: [NodeId.make("node-1")],
              },
            }),
          ],
        }),
      },
      {
        name: "head is a scheduled-task send",
        fixture: makeFixture({
          messages: [makeMessage({ scheduledTaskId: ScheduledTaskId.make("sched-1") })],
        }),
      },
      {
        name: "head is idle compaction",
        fixture: makeFixture({
          messages: [makeMessage({ idleCompaction: "beforeCacheExpires" })],
        }),
      },
      {
        name: "head has creationSource server",
        fixture: makeFixture({
          messages: [makeMessage({ creationSource: "server" })],
        }),
      },
      {
        name: "head message record is missing",
        fixture: makeFixture({ messages: [] }),
      },
      {
        name: "head is ineligible even when a later queued run is eligible",
        fixture: makeFixture({
          runs: [
            makeRun(),
            makeQueuedRun({
              id: RUN_B,
              userMessageId: MSG_B,
              queuePosition: 1,
              freshContext: true,
            }),
            makeQueuedRun({
              id: RUN_C,
              ordinal: 3,
              userMessageId: MSG_C,
              queuePosition: 2,
              requestedAt: DateTime.makeUnsafe("2026-12-04T12:00:10.000Z"),
            }),
          ],
          messages: [
            makeMessage({ id: MSG_B, runId: RUN_B }),
            makeMessage({ id: MSG_C, runId: RUN_C }),
          ],
        }),
      },
      {
        name: "head has freshContext: true",
        fixture: makeFixture({
          runs: [makeRun(), makeQueuedRun({ freshContext: true })],
        }),
      },
      {
        name: "head is on another provider instance",
        fixture: makeFixture({
          runs: [
            makeRun(),
            makeQueuedRun({
              providerInstanceId: OTHER_INSTANCE,
              modelSelection: MODEL_OTHER_INSTANCE,
            }),
          ],
        }),
      },
      {
        name: "thread selection is on another instance for followsThreadSelection head",
        fixture: makeFixture({
          thread: makeThread({ modelSelection: MODEL_OTHER_INSTANCE }),
          messages: [makeMessage({ followsThreadSelection: true })],
        }),
      },
      {
        name: "head has a different model",
        fixture: makeFixture({
          runs: [makeRun(), makeQueuedRun({ modelSelection: MODEL_HIGH })],
        }),
      },
      {
        name: "head with followsThreadSelection whose thread selection moved to another model",
        fixture: makeFixture({
          thread: makeThread({ modelSelection: MODEL_HIGH }),
          runs: [makeRun(), makeQueuedRun({ modelSelection: MODEL_LOW })],
          messages: [makeMessage({ followsThreadSelection: true })],
        }),
      },
      {
        name: "head instance disabled in machine settings",
        fixture: makeFixture({
          settings: {
            providerInstances: {
              [AG_INSTANCE]: { driver: AG_DRIVER, enabled: false, config: {} },
            },
            projectSettingsOverrides: {},
          },
        }),
      },
      {
        name: "head instance disabled by project override",
        fixture: makeFixture({
          settings: {
            providerInstances: {
              [AG_INSTANCE]: { driver: AG_DRIVER, enabled: true, config: {} },
            },
            projectSettingsOverrides: {
              [PROJECT_ID]: { providerInstances: { [AG_INSTANCE]: { enabled: false } } },
            },
          },
        }),
      },
      {
        name: "thread is archived",
        fixture: makeFixture({ thread: makeThread({ archivedAt: NOW }) }),
      },
      {
        name: "thread is deleted",
        fixture: makeFixture({ thread: makeThread({ deletedAt: NOW }) }),
      },
      {
        name: "thread is in pending handoff",
        fixture: makeFixture({
          thread: makeThread({
            handoff: {
              state: "pending",
              handoffId: "handoff-1",
              environmentId: EnvironmentId.make("env-1"),
              label: "vps",
            },
          }),
        }),
      },
      {
        name: "runtime mode is above ceiling",
        fixture: makeFixture({
          thread: makeThread({ runtimeMode: "full-access" }),
          runtimeModeCeiling: "auto-accept-edits" as RuntimeMode,
        }),
      },
      {
        name: "local subagent thread",
        fixture: makeFixture({
          thread: makeThread({
            lineage: {
              parentThreadId: ThreadId.make("parent-1"),
              relationshipToParent: "subagent",
              rootThreadId: ThreadId.make("parent-1"),
            },
          }),
        }),
      },
      {
        name: "linked delegate thread",
        fixture: makeFixture({
          thread: makeThread({
            delegatedFrom: {
              environmentId: EnvironmentId.make("env-remote"),
              threadId: ThreadId.make("remote-parent"),
              title: "Parent",
            },
          }),
        }),
      },
      {
        name: "active run only command is pending",
        fixture: makeFixture({ turnItems: [makeCommandItem({ status: "pending" })] }),
      },
      {
        name: "active run command is on another driver",
        fixture: makeFixture({
          turnItems: [
            makeCommandItem({
              nativeItemRef: { driver: CODEX_DRIVER, nativeId: "call_codex_1", strength: "strong" },
            }),
          ],
        }),
      },
      {
        name: "running command belongs to an older settled run",
        fixture: makeFixture({
          turnItems: [
            makeCommandItem({
              runId: RUN_OLD,
              nativeItemRef: { driver: AG_DRIVER, nativeId: "call_old_cmd", strength: "strong" },
            }),
          ],
        }),
      },
      {
        name: "active run providerThreadId differs from thread activeProviderThreadId",
        fixture: makeFixture({
          thread: makeThread({ activeProviderThreadId: OTHER_PROVIDER_THREAD_ID }),
        }),
      },
      {
        name: "provider thread has null providerSessionId",
        fixture: makeFixture({
          providerThreads: [makeProviderThread({ providerSessionId: null })],
        }),
      },
    ];

    it.each(skipCases)("skips when $name", (testCase) => {
      const decision = decideQueuedRelease(testCase.fixture);
      assert.equal(decision.action, "skip", `${testCase.name} should skip`);
    });
  });

  describe("worker", () => {
    const setupWorker = Effect.fn("setupWorker")(function* (options?: {
      readonly fixtures?: Map<ThreadId, QueuedReleaseDecisionInput>;
      readonly getThreadRecords?: (
        threadId: ThreadId,
        fields: ReadonlyArray<ProjectionRecordField>,
        filter?: ProjectionRecordFilter,
      ) => Effect.Effect<ProjectionRecords<ProjectionRecordField>, Error>;
      readonly awaitBackgroundTasks?: (input: {
        readonly threadId: ThreadId;
        readonly taskIds: ReadonlyArray<string>;
        readonly awaited: boolean;
      }) => Effect.Effect<
        { readonly matched: ReadonlyArray<string>; readonly unmatched: ReadonlyArray<string> },
        ThreadManagementBackgroundWaitError
      >;
      readonly testHooks?: AntigravityQueuedReleaseTestHooks;
    }) {
      let sequence = 0;
      const events = yield* Queue.unbounded<{
        readonly sequence: number;
        readonly event: OrchestrationV2DomainEvent;
      }>();
      const passes = yield* Queue.unbounded<ThreadId>();
      const subscribed = yield* Deferred.make<void>();
      const lock = yield* KeyedLock.make<ThreadId>();
      const fixtures = options?.fixtures ?? new Map([[THREAD_ID, makeFixture()]]);
      const calls: Array<{
        readonly threadId: ThreadId;
        readonly taskIds: ReadonlyArray<string>;
        readonly awaited: boolean;
      }> = [];
      const worker = yield* makeAntigravityQueuedRelease({
        latestSequence: () => Effect.sync(() => sequence),
        streamStoredEventsFrom: () => Stream.fromQueue(events),
        getThreadRecords: (threadId, fields, filter) =>
          options?.getThreadRecords !== undefined
            ? (options.getThreadRecords(threadId, fields, filter) as Effect.Effect<
                ProjectionRecords<(typeof fields)[number]>,
                Error
              >)
            : Effect.sync(() => {
                const fixture = fixtures.get(threadId);
                if (fixture === undefined) throw new Error(`missing fixture for ${threadId}`);
                return filterRecords(fixture, fields, filter);
              }),
        awaitBackgroundTasks: (input) => {
          calls.push(input);
          if (options?.awaitBackgroundTasks !== undefined) {
            return options.awaitBackgroundTasks(input);
          }
          return Effect.succeed({ matched: input.taskIds, unmatched: [] });
        },
        withThreadLock: (threadId, effect) => lock.withLock(threadId, effect),
        getSettings: Effect.succeed(EMPTY_SETTINGS),
        testHooks: {
          ...options?.testHooks,
          onSubscribed: () =>
            Effect.andThen(
              options?.testHooks?.onSubscribed?.() ?? Effect.void,
              Deferred.succeed(subscribed, undefined).pipe(Effect.asVoid),
            ),
          onPassComplete: (info) =>
            Effect.andThen(
              options?.testHooks?.onPassComplete?.(info) ?? Effect.void,
              Queue.offer(passes, info.threadId).pipe(Effect.asVoid),
            ),
        },
      });
      yield* Deferred.await(subscribed);
      return {
        events,
        passes,
        fixtures,
        calls,
        worker,
        push: (event: OrchestrationV2DomainEvent) =>
          Effect.suspend(() => {
            sequence += 1;
            return Queue.offer(events, { sequence, event }).pipe(Effect.asVoid);
          }),
        awaitPass: Queue.take(passes),
      };
    });

    it.effect("triggers once for running command then queued run", () =>
      Effect.gen(function* () {
        const h = yield* setupWorker();
        h.fixtures.set(THREAD_ID, makeFixture({ runs: [makeRun()] }));
        yield* h.push(makeEvent("turn-item.updated", THREAD_ID, makeCommandItem()));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 0);

        h.fixtures.set(THREAD_ID, makeFixture());
        yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
        yield* h.awaitPass;
        assert.deepEqual(h.calls, [
          { threadId: THREAD_ID, taskIds: ["call_cmd_1"], awaited: false },
        ]);
        yield* h.worker.awaitIdle;
        assert.equal(yield* h.worker.activeWorkerCount, 0);
      }),
    );

    it.effect("triggers once for queued run then running command", () =>
      Effect.gen(function* () {
        const h = yield* setupWorker();
        h.fixtures.set(THREAD_ID, makeFixture({ turnItems: [] }));
        yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 0);

        h.fixtures.set(THREAD_ID, makeFixture());
        yield* h.push(makeEvent("turn-item.updated", THREAD_ID, makeCommandItem()));
        yield* h.awaitPass;
        assert.deepEqual(h.calls, [
          { threadId: THREAD_ID, taskIds: ["call_cmd_1"], awaited: false },
        ]);
      }),
    );

    it.effect("ignores pending command and releases on pending to running transition", () =>
      Effect.gen(function* () {
        const h = yield* setupWorker();
        const pendingItem = makeCommandItem({ status: "pending" });
        h.fixtures.set(THREAD_ID, makeFixture({ turnItems: [pendingItem] }));
        yield* h.push(makeEvent("turn-item.updated", THREAD_ID, pendingItem));
        yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 0);

        const runningItem = makeCommandItem({ status: "running" });
        h.fixtures.set(THREAD_ID, makeFixture({ turnItems: [runningItem] }));
        yield* h.push(makeEvent("turn-item.updated", THREAD_ID, runningItem));
        yield* h.awaitPass;
        assert.deepEqual(h.calls, [
          { threadId: THREAD_ID, taskIds: ["call_cmd_1"], awaited: false },
        ]);
      }),
    );

    it.effect("releases a second running command with both command ids", () =>
      Effect.gen(function* () {
        const h = yield* setupWorker();
        yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
        yield* h.awaitPass;
        assert.deepEqual(h.calls[0]?.taskIds, ["call_cmd_1"]);

        const cmd2 = makeCommandItem({
          id: TurnItemId.make("item-cmd-2"),
          ordinal: 2,
          nativeItemRef: { driver: AG_DRIVER, nativeId: "call_cmd_2", strength: "strong" },
        });
        h.fixtures.set(THREAD_ID, makeFixture({ turnItems: [makeCommandItem(), cmd2] }));
        yield* h.push(makeEvent("turn-item.updated", THREAD_ID, cmd2));
        yield* h.awaitPass;
        assert.deepEqual(h.calls[1]?.taskIds, ["call_cmd_1", "call_cmd_2"]);
      }),
    );

    it.effect(
      "does not block thread Y while thread X is parked and coalesces 10 X triggers into one re-run",
      () =>
        Effect.gen(function* () {
          const threadX = ThreadId.make("thread-x");
          const threadY = ThreadId.make("thread-y");
          const xParked = yield* Deferred.make<void>();
          const releaseX = yield* Deferred.make<void>();
          let xCalls = 0;

          const fixtureFor = (threadId: ThreadId, taskId: string) =>
            makeFixture({
              thread: makeThread({ id: threadId }),
              runs: [makeRun({ threadId }), makeQueuedRun({ threadId })],
              providerThreads: [makeProviderThread({ appThreadId: threadId })],
              messages: [makeMessage({ threadId })],
              turnItems: [
                makeCommandItem({
                  threadId,
                  nativeItemRef: { driver: AG_DRIVER, nativeId: taskId, strength: "strong" },
                }),
              ],
            });

          const h = yield* setupWorker({
            fixtures: new Map([
              [threadX, fixtureFor(threadX, "call_x")],
              [threadY, fixtureFor(threadY, "call_y")],
            ]),
            awaitBackgroundTasks: (input) =>
              Effect.gen(function* () {
                if (input.threadId === threadX) {
                  xCalls += 1;
                  if (xCalls === 1) {
                    yield* Deferred.succeed(xParked, undefined);
                    yield* Deferred.await(releaseX);
                  }
                }
                return { matched: input.taskIds, unmatched: [] };
              }),
          });

          yield* h.push(makeEvent("run.created", threadX, makeQueuedRun({ threadId: threadX })));
          yield* Deferred.await(xParked);

          yield* h.push(makeEvent("run.created", threadY, makeQueuedRun({ threadId: threadY })));
          const yDone = yield* h.awaitPass;
          assert.equal(yDone, threadY);
          assert.isTrue(h.calls.some((call) => call.threadId === threadY));

          for (let index = 0; index < 10; index += 1) {
            yield* h.push(
              makeEvent("turn-item.updated", threadX, makeCommandItem({ threadId: threadX })),
            );
          }
          yield* Effect.yieldNow;
          yield* Deferred.succeed(releaseX, undefined);

          assert.equal(yield* h.awaitPass, threadX);
          assert.equal(yield* h.awaitPass, threadX);
          yield* h.worker.awaitIdle;
          assert.equal(xCalls, 2);
          assert.equal(yield* h.worker.activeWorkerCount, 0);
        }),
    );

    it.effect("empties worker map after drain and prevents re-run on close during a pass", () =>
      Effect.gen(function* () {
        const parked = yield* Deferred.make<void>();
        const resume = yield* Deferred.make<void>();
        const h = yield* setupWorker({
          testHooks: {
            beforeLock: () =>
              Deferred.succeed(parked, undefined).pipe(Effect.andThen(Deferred.await(resume))),
          },
        });
        yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
        yield* Deferred.await(parked);
        yield* h.push(makeEvent("turn-item.updated", THREAD_ID, makeCommandItem()));
        yield* h.push(makeEvent("thread.deleted", THREAD_ID, makeThread({ deletedAt: NOW })));
        yield* Effect.yieldNow;
        h.fixtures.set(THREAD_ID, makeFixture({ thread: makeThread({ deletedAt: NOW }) }));
        yield* Deferred.succeed(resume, undefined);
        yield* h.awaitPass;
        yield* h.worker.awaitIdle;
        assert.lengthOf(h.calls, 0);
        assert.equal(yield* h.worker.activeWorkerCount, 0);
      }),
    );

    it.effect(
      "retries getThreadRecords failure twice 5 s apart, stops, and resumes on next trigger",
      () =>
        Effect.gen(function* () {
          let attempts = 0;
          let shouldFail = true;
          const attemptSeen = yield* Queue.unbounded<number>();
          const h = yield* setupWorker({
            getThreadRecords: (threadId, fields, filter) =>
              Effect.gen(function* () {
                if (fields.length === 1 && fields[0] === "runs") {
                  attempts += 1;
                  yield* Queue.offer(attemptSeen, attempts);
                }
                if (shouldFail) {
                  return yield* new OrchestratorProjectionError({
                    threadId,
                    cause: "transient db failure",
                  });
                }
                return filterRecords(
                  makeFixture({ thread: makeThread({ id: threadId }) }),
                  fields,
                  filter,
                );
              }),
          });

          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          assert.equal(yield* Queue.take(attemptSeen), 1);
          yield* TestClock.adjust("5 seconds");
          assert.equal(yield* Queue.take(attemptSeen), 2);
          yield* TestClock.adjust("5 seconds");
          assert.equal(yield* Queue.take(attemptSeen), 3);
          yield* h.awaitPass;
          yield* TestClock.adjust("20 seconds");
          assert.equal(attempts, 3);
          assert.lengthOf(h.calls, 0);

          shouldFail = false;
          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          assert.equal(yield* Queue.take(attemptSeen), 4);
          yield* h.awaitPass;
          assert.lengthOf(h.calls, 1);
        }),
    );

    it.effect(
      "retries failed awaitBackgroundTasks twice 5 s apart, does not retry unavailable or unsupported, and keeps stream alive",
      () =>
        Effect.gen(function* () {
          const threadOther = ThreadId.make("thread-other");
          let mode: "failed" | "unavailable" | "unsupported" | "ok" = "failed";
          const attemptSeen = yield* Queue.unbounded<number>();
          let callCount = 0;
          const h = yield* setupWorker({
            fixtures: new Map([
              [THREAD_ID, makeFixture()],
              [
                threadOther,
                makeFixture({
                  thread: makeThread({ id: threadOther }),
                  runs: [
                    makeRun({ threadId: threadOther }),
                    makeQueuedRun({ threadId: threadOther }),
                  ],
                  providerThreads: [makeProviderThread({ appThreadId: threadOther })],
                  messages: [makeMessage({ threadId: threadOther })],
                  turnItems: [makeCommandItem({ threadId: threadOther })],
                }),
              ],
            ]),
            awaitBackgroundTasks: (input) =>
              Effect.gen(function* () {
                callCount += 1;
                yield* Queue.offer(attemptSeen, callCount);
                if (mode === "ok") return { matched: input.taskIds, unmatched: [] };
                return yield* new ThreadManagementBackgroundWaitError({
                  threadId: input.threadId,
                  reason: mode,
                });
              }),
          });

          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          assert.equal(yield* Queue.take(attemptSeen), 1);
          yield* TestClock.adjust("5 seconds");
          assert.equal(yield* Queue.take(attemptSeen), 2);
          yield* TestClock.adjust("5 seconds");
          assert.equal(yield* Queue.take(attemptSeen), 3);
          yield* h.awaitPass;
          yield* TestClock.adjust("20 seconds");
          assert.equal(callCount, 3);

          mode = "unavailable";
          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          assert.equal(yield* Queue.take(attemptSeen), 4);
          yield* h.awaitPass;
          yield* TestClock.adjust("20 seconds");
          assert.equal(callCount, 4);

          mode = "unsupported";
          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          assert.equal(yield* Queue.take(attemptSeen), 5);
          yield* h.awaitPass;
          yield* TestClock.adjust("20 seconds");
          assert.equal(callCount, 5);

          mode = "ok";
          yield* h.push(
            makeEvent("run.created", threadOther, makeQueuedRun({ threadId: threadOther })),
          );
          assert.equal(yield* Queue.take(attemptSeen), 6);
          yield* h.awaitPass;
          assert.equal(h.calls.at(-1)?.threadId, threadOther);
        }),
    );

    it.effect("releases only after queueHeld clears via run.updated", () =>
      Effect.gen(function* () {
        const h = yield* setupWorker();
        h.fixtures.set(
          THREAD_ID,
          makeFixture({ runs: [makeRun(), makeQueuedRun({ queueHeld: true })] }),
        );
        yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun({ queueHeld: true })));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 0);

        h.fixtures.set(
          THREAD_ID,
          makeFixture({ runs: [makeRun(), makeQueuedRun({ queueHeld: false })] }),
        );
        yield* h.push(makeEvent("run.updated", THREAD_ID, makeQueuedRun({ queueHeld: false })));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 1);
      }),
    );

    it.effect("releases when a blocking freshContext head is cancelled via run.updated", () =>
      Effect.gen(function* () {
        const h = yield* setupWorker();
        const freshHead = makeQueuedRun({
          id: RUN_B,
          userMessageId: MSG_B,
          queuePosition: 1,
          freshContext: true,
        });
        const eligibleNext = makeQueuedRun({
          id: RUN_C,
          ordinal: 3,
          userMessageId: MSG_C,
          queuePosition: 2,
          requestedAt: DateTime.makeUnsafe("2026-12-04T12:00:10.000Z"),
        });
        const messages = [
          makeMessage({ id: MSG_B, runId: RUN_B }),
          makeMessage({ id: MSG_C, runId: RUN_C }),
        ];
        h.fixtures.set(
          THREAD_ID,
          makeFixture({ runs: [makeRun(), freshHead, eligibleNext], messages }),
        );
        yield* h.push(makeEvent("run.created", THREAD_ID, eligibleNext));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 0);

        const cancelledHead = { ...freshHead, status: "cancelled" as const };
        h.fixtures.set(
          THREAD_ID,
          makeFixture({ runs: [makeRun(), cancelledHead, eligibleNext], messages }),
        );
        yield* h.push(makeEvent("run.updated", THREAD_ID, cancelledHead));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 1);
      }),
    );

    it.effect("releases when pending handoff clears via thread.metadata-updated", () =>
      Effect.gen(function* () {
        const h = yield* setupWorker();
        const handoffThread = makeThread({
          handoff: {
            state: "pending",
            handoffId: "handoff-1",
            environmentId: EnvironmentId.make("env-1"),
            label: "vps",
          },
        });
        h.fixtures.set(THREAD_ID, makeFixture({ thread: handoffThread }));
        yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 0);

        const clearedThread = makeThread();
        h.fixtures.set(THREAD_ID, makeFixture({ thread: clearedThread }));
        yield* h.push(makeEvent("thread.metadata-updated", THREAD_ID, clearedThread));
        yield* h.awaitPass;
        assert.lengthOf(h.calls, 1);
      }),
    );

    it.effect.each([
      { eventType: "thread.model-selection-updated" as const },
      { eventType: "thread.provider-switched" as const },
    ])(
      "releases a followsThreadSelection head when $eventType switches the thread back to Run A model",
      ({ eventType }) =>
        Effect.gen(function* () {
          const h = yield* setupWorker();
          const followingMessage = makeMessage({ followsThreadSelection: true });
          h.fixtures.set(
            THREAD_ID,
            makeFixture({
              thread: makeThread({ modelSelection: MODEL_HIGH }),
              messages: [followingMessage],
            }),
          );
          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          yield* h.awaitPass;
          assert.lengthOf(h.calls, 0);

          const switchedThread = makeThread({ modelSelection: MODEL_LOW });
          h.fixtures.set(
            THREAD_ID,
            makeFixture({
              thread: switchedThread,
              messages: [followingMessage],
            }),
          );
          yield* h.push(makeEvent(eventType, THREAD_ID, switchedThread));
          yield* h.awaitPass;
          assert.lengthOf(h.calls, 1);
        }),
    );

    it.effect(
      "runs exactly one re-evaluation when archived then unarchived during an in-flight pass",
      () =>
        Effect.gen(function* () {
          const firstParked = yield* Deferred.make<void>();
          const releaseFirst = yield* Deferred.make<void>();
          let preReads = 0;
          const archivedFixture = makeFixture({ thread: makeThread({ archivedAt: NOW }) });
          const unarchivedFixture = makeFixture({ thread: makeThread({ archivedAt: null }) });
          const h = yield* setupWorker({
            getThreadRecords: (_threadId, fields, filter) =>
              Effect.gen(function* () {
                if (fields.length === 1 && fields[0] === "runs") {
                  preReads += 1;
                  if (preReads === 1) {
                    yield* Deferred.succeed(firstParked, undefined);
                    yield* Deferred.await(releaseFirst);
                  }
                }
                const snapshot = preReads === 1 ? archivedFixture : unarchivedFixture;
                return filterRecords(snapshot, fields, filter);
              }),
          });

          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          yield* Deferred.await(firstParked);
          yield* h.push(makeEvent("thread.archived", THREAD_ID, makeThread({ archivedAt: NOW })));
          yield* h.push(
            makeEvent("thread.unarchived", THREAD_ID, makeThread({ archivedAt: null })),
          );
          yield* Effect.yieldNow;
          yield* Deferred.succeed(releaseFirst, undefined);

          yield* h.awaitPass;
          yield* h.awaitPass;
          yield* h.worker.awaitIdle;
          assert.equal(preReads, 2);
          assert.lengthOf(h.calls, 1);
          assert.equal(yield* h.worker.activeWorkerCount, 0);
        }),
    );

    it.effect(
      "cancels retry backoff on archive and runs one fresh pass on archive then unarchive",
      () =>
        Effect.gen(function* () {
          let evalCount = 0;
          let failFirst = true;
          const firstAttemptDone = yield* Deferred.make<void>();
          const h1 = yield* setupWorker({
            awaitBackgroundTasks: (input) =>
              Effect.gen(function* () {
                evalCount += 1;
                if (evalCount === 1) yield* Deferred.succeed(firstAttemptDone, undefined);
                if (failFirst) {
                  return yield* new ThreadManagementBackgroundWaitError({
                    threadId: input.threadId,
                    reason: "failed",
                  });
                }
                return { matched: input.taskIds, unmatched: [] };
              }),
          });

          yield* h1.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          yield* Deferred.await(firstAttemptDone);
          yield* Effect.yieldNow;
          yield* h1.push(makeEvent("thread.archived", THREAD_ID, makeThread({ archivedAt: NOW })));
          yield* Effect.yieldNow;
          yield* TestClock.adjust("5 seconds");
          yield* h1.awaitPass;
          yield* h1.worker.awaitIdle;
          assert.equal(evalCount, 1);
          assert.equal(yield* h1.worker.activeWorkerCount, 0);

          let reopenEvalCount = 0;
          const reopenFirstDone = yield* Deferred.make<void>();
          const h2 = yield* setupWorker({
            awaitBackgroundTasks: (input) =>
              Effect.gen(function* () {
                reopenEvalCount += 1;
                if (reopenEvalCount === 1) {
                  yield* Deferred.succeed(reopenFirstDone, undefined);
                  return yield* new ThreadManagementBackgroundWaitError({
                    threadId: input.threadId,
                    reason: "failed",
                  });
                }
                return { matched: input.taskIds, unmatched: [] };
              }),
          });

          yield* h2.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          yield* Deferred.await(reopenFirstDone);
          yield* Effect.yieldNow;
          yield* h2.push(makeEvent("thread.archived", THREAD_ID, makeThread({ archivedAt: NOW })));
          yield* h2.push(
            makeEvent("thread.unarchived", THREAD_ID, makeThread({ archivedAt: null })),
          );
          yield* Effect.yieldNow;
          yield* TestClock.adjust("5 seconds");
          yield* h2.awaitPass;
          yield* h2.awaitPass;
          yield* h2.worker.awaitIdle;
          assert.equal(reopenEvalCount, 2);
          assert.equal(yield* h2.worker.activeWorkerCount, 0);
        }),
    );

    it.effect(
      "does not interrupt an admitted awaitBackgroundTasks call on thread.deleted and skips retries",
      () =>
        Effect.gen(function* () {
          const admitted = yield* Deferred.make<void>();
          const finishRelease = yield* Deferred.make<void>();
          let completedWithoutInterrupt = false;
          let calls = 0;
          const h = yield* setupWorker({
            awaitBackgroundTasks: (input) =>
              Effect.gen(function* () {
                calls += 1;
                yield* Deferred.succeed(admitted, undefined);
                yield* Deferred.await(finishRelease);
                completedWithoutInterrupt = true;
                return yield* new ThreadManagementBackgroundWaitError({
                  threadId: input.threadId,
                  reason: "failed",
                });
              }),
          });

          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          yield* Deferred.await(admitted);
          yield* h.push(makeEvent("thread.deleted", THREAD_ID, makeThread({ deletedAt: NOW })));
          yield* Effect.yieldNow;
          yield* Deferred.succeed(finishRelease, undefined);
          yield* h.awaitPass;
          yield* TestClock.adjust("10 seconds");
          yield* h.worker.awaitIdle;
          assert.isTrue(completedWithoutInterrupt);
          assert.equal(calls, 1);
          assert.equal(yield* h.worker.activeWorkerCount, 0);
        }),
    );

    it.effect(
      "releases when a schedule runs alongside a command, and skips when only a schedule runs",
      () =>
        Effect.gen(function* () {
          const h = yield* setupWorker();
          h.fixtures.set(THREAD_ID, makeFixture({ turnItems: [makeScheduleItem()] }));
          yield* h.push(makeEvent("turn-item.updated", THREAD_ID, makeScheduleItem()));
          yield* h.push(makeEvent("run.created", THREAD_ID, makeQueuedRun()));
          yield* h.awaitPass;
          assert.lengthOf(h.calls, 0);

          h.fixtures.set(
            THREAD_ID,
            makeFixture({ turnItems: [makeScheduleItem(), makeCommandItem()] }),
          );
          yield* h.push(makeEvent("turn-item.updated", THREAD_ID, makeCommandItem()));
          yield* h.awaitPass;
          assert.deepEqual(h.calls, [
            { threadId: THREAD_ID, taskIds: ["call_cmd_1"], awaited: false },
          ]);
        }),
    );

    it.effect(
      "preserves sequence cursor across stream failures and catches up queued events committed during backoff",
      () =>
        Effect.gen(function* () {
          const liveEvents = yield* Queue.unbounded<{
            readonly sequence: number;
            readonly event: OrchestrationV2DomainEvent;
          }>();
          const storedLog: Array<{
            readonly sequence: number;
            readonly event: OrchestrationV2DomainEvent;
          }> = [];
          const subscribed = yield* Queue.unbounded<number>();
          const passes = yield* Queue.unbounded<QueuedReleasePassInfo>();
          const lock = yield* KeyedLock.make<ThreadId>();
          const fixture = makeFixture();
          const calls: Array<{
            readonly threadId: ThreadId;
            readonly taskIds: ReadonlyArray<string>;
            readonly awaited: boolean;
          }> = [];
          const observedAfterSequences: Array<number> = [];
          let latestSequenceCalls = 0;
          let subscriptions = 0;

          const worker = yield* makeAntigravityQueuedRelease({
            latestSequence: () =>
              Effect.sync(() => {
                latestSequenceCalls += 1;
                return storedLog.at(-1)?.sequence ?? 9;
              }),
            streamStoredEventsFrom: (afterSequence) => {
              subscriptions += 1;
              observedAfterSequences.push(afterSequence);
              if (subscriptions === 1) {
                return Stream.concat(
                  Stream.make({
                    sequence: 10,
                    event: makeEvent("run.created", THREAD_ID, makeRun()),
                  }),
                  Stream.fail(new EventSinkStreamError({ cause: "transient stream failure" })),
                );
              }
              return Stream.concat(
                Stream.fromIterable(storedLog.filter((item) => item.sequence > afterSequence)),
                Stream.fromQueue(liveEvents),
              );
            },
            getThreadRecords: (_threadId, fields, filter) =>
              Effect.sync(() => filterRecords(fixture, fields, filter)),
            awaitBackgroundTasks: (input) => {
              calls.push(input);
              return Effect.succeed({ matched: input.taskIds, unmatched: [] });
            },
            withThreadLock: (threadId, effect) => lock.withLock(threadId, effect),
            getSettings: Effect.succeed(EMPTY_SETTINGS),
            testHooks: {
              onSubscribed: () => Queue.offer(subscribed, subscriptions).pipe(Effect.asVoid),
              onPassComplete: (info) => Queue.offer(passes, info).pipe(Effect.asVoid),
            },
          });

          assert.equal(yield* Queue.take(subscribed), 1);
          yield* TestClock.adjust("500 millis");
          assert.equal(subscriptions, 1);
          assert.deepEqual(observedAfterSequences, [9]);

          storedLog.push({
            sequence: 11,
            event: makeEvent("run.created", THREAD_ID, makeQueuedRun()),
          });

          yield* TestClock.adjust("500 millis");
          assert.equal(yield* Queue.take(subscribed), 2);
          assert.equal(latestSequenceCalls, 1);
          assert.deepEqual(observedAfterSequences, [9, 10]);

          const pass = yield* Queue.take(passes);
          assert.deepEqual(pass, {
            threadId: THREAD_ID,
            observedHeadRunId: RUN_B,
            released: true,
          });
          assert.deepEqual(calls, [
            { threadId: THREAD_ID, taskIds: ["call_cmd_1"], awaited: false },
          ]);
          yield* worker.awaitIdle;
          assert.equal(yield* worker.activeWorkerCount, 0);
        }),
    );

    it.effect(
      "retries initial latestSequence failure with backoff before establishing cursor",
      () =>
        Effect.gen(function* () {
          const liveEvents = yield* Queue.unbounded<{
            readonly sequence: number;
            readonly event: OrchestrationV2DomainEvent;
          }>();
          const subscribed = yield* Queue.unbounded<number>();
          const passes = yield* Queue.unbounded<QueuedReleasePassInfo>();
          const lock = yield* KeyedLock.make<ThreadId>();
          const fixture = makeFixture();
          const calls: Array<{
            readonly threadId: ThreadId;
            readonly taskIds: ReadonlyArray<string>;
            readonly awaited: boolean;
          }> = [];
          const observedAfterSequences: Array<number> = [];
          let latestSequenceAttempts = 0;

          const worker = yield* makeAntigravityQueuedRelease({
            latestSequence: () =>
              Effect.suspend(() => {
                latestSequenceAttempts += 1;
                if (latestSequenceAttempts === 1) {
                  return Effect.fail(
                    new EventSinkStreamError({ cause: "transient latestSequence failure" }),
                  );
                }
                return Effect.succeed(5);
              }),
            streamStoredEventsFrom: (afterSequence) => {
              observedAfterSequences.push(afterSequence);
              return Stream.fromQueue(liveEvents);
            },
            getThreadRecords: (_threadId, fields, filter) =>
              Effect.sync(() => filterRecords(fixture, fields, filter)),
            awaitBackgroundTasks: (input) => {
              calls.push(input);
              return Effect.succeed({ matched: input.taskIds, unmatched: [] });
            },
            withThreadLock: (threadId, effect) => lock.withLock(threadId, effect),
            getSettings: Effect.succeed(EMPTY_SETTINGS),
            testHooks: {
              onSubscribed: () =>
                Queue.offer(subscribed, observedAfterSequences.length).pipe(Effect.asVoid),
              onPassComplete: (info) => Queue.offer(passes, info).pipe(Effect.asVoid),
            },
          });

          yield* TestClock.adjust("500 millis");
          assert.equal(latestSequenceAttempts, 1);
          assert.deepEqual(observedAfterSequences, []);
          assert.equal(yield* Queue.size(subscribed), 0);

          yield* TestClock.adjust("500 millis");
          assert.equal(yield* Queue.take(subscribed), 1);
          assert.equal(latestSequenceAttempts, 2);
          assert.deepEqual(observedAfterSequences, [5]);

          yield* Queue.offer(liveEvents, {
            sequence: 6,
            event: makeEvent("run.created", THREAD_ID, makeQueuedRun()),
          });
          const pass = yield* Queue.take(passes);
          assert.deepEqual(pass, {
            threadId: THREAD_ID,
            observedHeadRunId: RUN_B,
            released: true,
          });
          assert.deepEqual(calls, [
            { threadId: THREAD_ID, taskIds: ["call_cmd_1"], awaited: false },
          ]);
          yield* worker.awaitIdle;
          assert.equal(yield* worker.activeWorkerCount, 0);
        }),
    );

    it.effect("interrupts stream retry backoff cleanly on scope close", () =>
      Effect.gen(function* () {
        const innerScope = yield* Scope.make();
        const subscribed = yield* Queue.unbounded<number>();
        const lock = yield* KeyedLock.make<ThreadId>();
        const fixture = makeFixture();
        let subscriptions = 0;

        yield* makeAntigravityQueuedRelease({
          latestSequence: () => Effect.succeed(0),
          streamStoredEventsFrom: () => {
            subscriptions += 1;
            return Stream.fail(new EventSinkStreamError({ cause: "stream offline" }));
          },
          streamRetrySchedule: Schedule.spaced(Duration.seconds(30)),
          getThreadRecords: (_threadId, fields, filter) =>
            Effect.sync(() => filterRecords(fixture, fields, filter)),
          awaitBackgroundTasks: (input) =>
            Effect.succeed({ matched: input.taskIds, unmatched: [] }),
          withThreadLock: (threadId, effect) => lock.withLock(threadId, effect),
          getSettings: Effect.succeed(EMPTY_SETTINGS),
          testHooks: {
            onSubscribed: () => Queue.offer(subscribed, subscriptions).pipe(Effect.asVoid),
          },
        }).pipe(Scope.provide(innerScope));

        assert.equal(yield* Queue.take(subscribed), 1);
        yield* Effect.yieldNow;
        assert.equal(subscriptions, 1);

        yield* Scope.close(innerScope, Exit.void);
        yield* TestClock.adjust("2 minutes");
        assert.equal(subscriptions, 1);
      }),
    );

    it.effect.each([
      {
        name: "schedule (run.created)",
        firstEvent: () => makeEvent("run.created", THREAD_ID, makeQueuedRun()),
      },
      {
        name: "reopen (thread.unarchived)",
        firstEvent: () => makeEvent("thread.unarchived", THREAD_ID, makeThread()),
      },
    ])("defers worker execution off the event-handler stack for $name", ({ firstEvent }) =>
      Effect.gen(function* () {
        const order: Array<string> = [];
        const tail = yield* Queue.unbounded<{
          readonly sequence: number;
          readonly event: OrchestrationV2DomainEvent;
        }>();
        const passes = yield* Queue.unbounded<QueuedReleasePassInfo>();
        const lock = yield* KeyedLock.make<ThreadId>();
        const fixture = makeFixture();

        const worker = yield* makeAntigravityQueuedRelease({
          latestSequence: () => Effect.succeed(0),
          streamStoredEventsFrom: () =>
            Stream.concat(
              Stream.make({ sequence: 1, event: firstEvent() }),
              Stream.concat(
                Stream.fromEffect(
                  Effect.sync(() => {
                    order.push("handler-returned");
                    return {
                      sequence: 2,
                      event: makeEvent("thread.metadata-updated", THREAD_ID, makeThread()),
                    };
                  }),
                ),
                Stream.fromQueue(tail),
              ),
            ),
          getThreadRecords: (_threadId, fields, filter) =>
            Effect.sync(() => {
              order.push("getThreadRecords");
              return filterRecords(fixture, fields, filter);
            }),
          awaitBackgroundTasks: (input) =>
            Effect.succeed({ matched: input.taskIds, unmatched: [] }),
          withThreadLock: (threadId, effect) => lock.withLock(threadId, effect),
          getSettings: Effect.succeed(EMPTY_SETTINGS),
          testHooks: {
            onPassComplete: (info) => Queue.offer(passes, info).pipe(Effect.asVoid),
          },
        });

        const pass = yield* Queue.take(passes);
        assert.deepEqual(pass, {
          threadId: THREAD_ID,
          observedHeadRunId: RUN_B,
          released: true,
        });
        yield* worker.awaitIdle;
        assert.equal(order[0], "handler-returned");
        assert.equal(order[1], "getThreadRecords");
      }),
    );
  });
});
