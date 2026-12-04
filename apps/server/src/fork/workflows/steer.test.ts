// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
  type OrchestrationV2Command,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import { CodexProviderCapabilitiesV2 } from "../../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EffectWorker from "../../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { WorkflowRunNotFoundError, Workflows } from "../../workflows/Workflows.ts";
import {
  hasQueuedSteer,
  reconcileQueuedSteersForThread,
  reconcileSteersOnBoot,
  steerMessageFor,
  steerScriptWorker,
  watchUnresolvedSteers,
  type SteerInput,
} from "./steer.ts";
import * as Store from "./store.ts";

const RUN = "script-run";

type Dispatch = Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>;

interface FakeRun {
  readonly id: string;
  readonly status: OrchestrationV2Run["status"];
}

interface FakeRecords {
  readonly messages: ReadonlyArray<{ readonly id: string; readonly runId: string | null }>;
  readonly runs: ReadonlyArray<FakeRun>;
}

const fakeThreads = () => {
  const state = {
    shells: new Map<string, OrchestrationV2ThreadShell | null>(),
    messages: new Map<string, string | null>(),
    runs: new Map<string, FakeRun>(),
    receipts: new Set<string>(),
    dispatched: [] as Array<Dispatch>,
    reads: [] as Array<string>,
    land: (command: Dispatch): string | null =>
      command.dispatchMode.type === "steer_active" ? command.dispatchMode.targetRunId : null,
    fail: null as string | null,
    failReads: 0,
    onRead: null as ((count: number) => Effect.Effect<void>) | null,
    view: null as ((records: FakeRecords, count: number) => FakeRecords) | null,
  };
  const layer = Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) => Effect.succeed(state.shells.get(id) ?? null),
    hasReceipt: (commandId) => Effect.succeed(state.receipts.has(commandId)),
    getThreadRecords: (id, fields, filter) =>
      Effect.suspend(() => {
        state.reads.push(`${id}:${fields.join(",")}`);
        const count = state.reads.length;
        if (state.failReads > 0) {
          state.failReads -= 1;
          return Effect.fail({ _tag: "OrchestratorReadError", message: "read failed" } as never);
        }
        return (state.onRead?.(count) ?? Effect.void).pipe(
          Effect.map(() => {
            const records: FakeRecords = {
              messages: [...state.messages]
                .filter(([messageId]) => filter?.messageIds?.includes(MessageId.make(messageId)))
                .map(([messageId, runId]) => ({ id: messageId, runId })),
              runs: [...state.runs.values()].filter((run) =>
                filter?.runIds?.includes(RunId.make(run.id)),
              ),
            };
            return state.view === null ? records : state.view(records, count);
          }),
        );
      }) as never,
    dispatch: (command) =>
      Effect.suspend(() => {
        if (command.type !== "message.dispatch") return Effect.die("unexpected command");
        state.dispatched.push(command);
        if (state.fail !== null) {
          return Effect.fail({ _tag: "OrchestratorDispatchError", message: state.fail } as never);
        }
        state.receipts.add(command.commandId);
        state.messages.set(command.messageId, state.land(command));
        return Effect.succeed({ replayed: false, storedEvents: [] } as never);
      }),
  });
  return { state, layer };
};

const fakeWorkflows = (threadOf: ReadonlyMap<string, string | null>) =>
  Layer.mock(Workflows)({
    get: (runId) =>
      threadOf.has(runId)
        ? Effect.succeed({
            run: {},
            steps: [{ threadId: null }, { threadId: threadOf.get(runId) ?? null }],
            references: [],
          } as never)
        : Effect.fail(new WorkflowRunNotFoundError({ runId })),
  });

const openScript = (store: Store.WorkflowsJobStore["Service"]) =>
  store
    .admit({
      startKey: "key",
      hostVersion: 1,
      callerThreadId: "caller",
      projectId: "project",
      payloadJson: "{}",
    })
    .pipe(Effect.andThen(store.started("key", RUN)));

/** A call with an admitted attempt bound to `childRunId` unless told otherwise. */
const seedCall = (
  store: Store.WorkflowsJobStore["Service"],
  name: string,
  label: string | undefined,
  childRunId: string | null,
  options: { readonly settled?: boolean; readonly reservationId?: string | null } = {},
) =>
  Effect.gen(function* () {
    yield* store.appendCall(RUN, name, { callHash: name, label, call: {} });
    yield* store.journalAttempt({
      runId: RUN,
      callName: name,
      payloadJson: "{}",
      payloadHash: name,
      reservationId: options.reservationId === undefined ? `res-${name}` : options.reservationId,
    });
    if (childRunId !== null) yield* store.bindAttemptChild(RUN, name, childRunId);
    if (options.settled === true) yield* store.appendSettle(RUN, name, { outcome: { ok: true } });
  });

const input = (over: Partial<SteerInput> = {}): SteerInput => ({
  runId: RUN,
  label: "Fix auth",
  text: "use the new token",
  by: "owner",
  callerLink: "t3://thread/caller",
  ...over,
});

const shell = (id: string, activeRunId: string | null) =>
  liveThreadShell(ThreadId.make(id), {
    activeRunId: activeRunId === null ? null : RunId.make(activeRunId),
  });

const unitWorld = () => {
  const threads = fakeThreads();
  const children = new Map<string, string | null>([
    ["child-auth", "worker-auth"],
    ["child-api", "worker-api"],
    ["child-docs", "worker-docs"],
    ["child-idle", null],
  ]);
  threads.state.shells.set("worker-auth", shell("worker-auth", "turn-auth"));
  threads.state.shells.set("worker-api", shell("worker-api", "turn-api"));
  threads.state.shells.set("worker-docs", shell("worker-docs", null));
  return {
    threads,
    layer: Layer.mergeAll(threads.layer, fakeWorkflows(children)),
  };
};

const withUnitWorld = <A, E>(
  body: (
    world: ReturnType<typeof unitWorld>,
    store: Store.WorkflowsJobStore["Service"],
  ) => Effect.Effect<
    A,
    E,
    Store.WorkflowsJobStore | Workflows | ThreadManagementService.ThreadManagementService
  >,
) =>
  Effect.gen(function* () {
    const world = unitWorld();
    return yield* Effect.gen(function* () {
      const store = yield* Store.WorkflowsJobStore;
      yield* openScript(store);
      return yield* body(world, store);
    }).pipe(Effect.provide(Layer.mergeAll(world.layer, Store.layerMemory)));
  });

it.effect("resolves an exact label first, then a unique case-insensitive prefix", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      yield* seedCall(store, "fix-auth-tests~2", "Fix auth tests", "child-api");
      const exact = yield* steerScriptWorker(input());
      expect(exact).toMatchObject({
        callName: "fix-auth~1",
        childThreadId: "worker-auth",
        targetRunId: "turn-auth",
        state: "steered",
        landedRunId: "turn-auth",
      });
      const prefix = yield* steerScriptWorker(input({ label: "  fix AUTH t " }));
      expect(prefix).toMatchObject({ callName: "fix-auth-tests~2", state: "steered" });
      const byName = yield* steerScriptWorker(input({ label: "FIX-AUTH-T" }));
      expect(byName.callName).toBe("fix-auth-tests~2");
      expect(world.threads.state.dispatched[0]).toMatchObject({
        threadId: "worker-auth",
        commandId: `command:fork:wf-steer:${RUN}:1`,
        messageId: `message:fork:wf-steer:${RUN}:1`,
        text: "[steer from t3://thread/caller] use the new token",
        attachments: [],
        dispatchMode: { type: "steer_active", targetRunId: "turn-auth" },
        deliveryIntent: "steer",
        createdBy: "user",
        creationSource: "web",
      });
    }),
  ),
);

it.effect("lists the candidates of an ambiguous label and refuses calls that are not running", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "review-a~1", "Review A", "child-auth");
      yield* seedCall(store, "review-b~2", "Review B", "child-api");
      yield* seedCall(store, "done~3", "Done", "child-auth", { settled: true });
      yield* seedCall(store, "held~4", "Held", null, { reservationId: null });
      const ambiguous = yield* steerScriptWorker(input({ label: "review" })).pipe(Effect.flip);
      expect(ambiguous.code).toBe("ambiguous");
      expect(ambiguous.message).toContain("Review A");
      expect(ambiguous.message).toContain("Review B");
      for (const label of ["Done", "Held", "nothing"]) {
        const refused = yield* steerScriptWorker(input({ label })).pipe(Effect.flip);
        expect(refused).toMatchObject({ code: "not_running", message: `${label} is not running` });
      }
      expect((yield* steerScriptWorker(input({ label: "  " })).pipe(Effect.flip)).code).toBe(
        "invalid",
      );
      expect((yield* steerScriptWorker(input({ runId: "missing" })).pipe(Effect.flip)).code).toBe(
        "not_found",
      );
      expect(world.threads.state.dispatched).toEqual([]);
      expect(yield* store.listSteers(RUN)).toEqual([]);
    }),
  ),
);

it.effect("refuses a worker between turns and writes nothing", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "docs~1", "Docs", "child-docs");
      yield* seedCall(store, "idle~2", "Idle", "child-idle");
      yield* seedCall(store, "gone~3", "Gone", "child-unknown");
      for (const label of ["Docs", "Idle", "Gone"]) {
        const refused = yield* steerScriptWorker(input({ label })).pipe(Effect.flip);
        expect(refused).toMatchObject({
          code: "between_turns",
          message: `${label} is between turns; send again when it is working`,
        });
      }
      expect(yield* store.listSteers(RUN)).toEqual([]);
      expect(world.threads.state.dispatched).toEqual([]);
    }),
  ),
);

it.effect("returns the recorded steer for a repeated seq and never sends twice", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      const first = yield* steerScriptWorker(input({ seq: 4 }));
      const again = yield* steerScriptWorker(input({ seq: 4, text: "other" }));
      expect(again).toEqual(first);
      expect(world.threads.state.dispatched).toHaveLength(1);
      yield* store.insertSteer({
        runId: RUN,
        callName: "fix-auth~1",
        attemptIndex: 0,
        childRunId: "child-auth",
        childThreadId: "worker-auth",
        targetRunId: "turn-auth",
        text: "crashed before send",
        by: "agent",
        seq: 9,
      });
      const pending = yield* steerScriptWorker(input({ seq: 9 }));
      expect(pending.state).toBe("pending");
      world.threads.state.receipts.add(`command:fork:wf-steer:${RUN}:9`);
      world.threads.state.messages.set(`message:fork:wf-steer:${RUN}:9`, "turn-auth");
      expect((yield* steerScriptWorker(input({ seq: 9 }))).state).toBe("steered");
      expect(world.threads.state.dispatched).toHaveLength(1);
    }),
  ),
);

it.effect("records an agent's steer refused by its mode limit or by dispatch as rejected", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      const limited = yield* steerScriptWorker(
        input({
          by: "agent",
          senderThreadId: ThreadId.make("caller"),
          agentLimits: { runtimeMode: "approval-required", interactionMode: "default" },
        }),
      );
      expect(limited.state).toBe("rejected");
      expect(limited.error).toContain("above this caller's approval-required/default limit");
      expect(world.threads.state.dispatched).toEqual([]);
      world.threads.state.fail = "Run turn-auth is stopping.";
      const stopped = yield* steerScriptWorker(
        input({ by: "agent", senderThreadId: ThreadId.make("caller") }),
      );
      expect(stopped).toMatchObject({ state: "rejected", error: "Run turn-auth is stopping." });
      expect(world.threads.state.dispatched[0]).toMatchObject({
        createdBy: "agent",
        creationSource: "mcp",
        senderThreadId: "caller",
      });
      expect((yield* store.listSteers(RUN)).map((row) => row.state)).toEqual([
        "rejected",
        "rejected",
      ]);
    }),
  ),
);

it.effect("reads queued, follow-up and dropped landings from the projection", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      world.threads.state.land = () => "queued-run";
      world.threads.state.runs.set("queued-run", { id: "queued-run", status: "queued" });
      const queued = yield* steerScriptWorker(input());
      expect(queued).toMatchObject({ state: "queued", landedRunId: null });
      expect(queued.message).toBe(steerMessageFor("queued"));
      expect(hasQueuedSteer("worker-auth")).toBe(true);
      world.threads.state.runs.set("queued-run", { id: "queued-run", status: "running" });
      yield* reconcileQueuedSteersForThread("worker-auth");
      expect(yield* store.getSteer(RUN, 1)).toMatchObject({
        state: "started_followup",
        landedRunId: "queued-run",
      });
      expect(hasQueuedSteer("worker-auth")).toBe(false);
      world.threads.state.land = () => "dropped-run";
      world.threads.state.runs.set("dropped-run", { id: "dropped-run", status: "queued" });
      yield* steerScriptWorker(input());
      world.threads.state.runs.set("dropped-run", { id: "dropped-run", status: "cancelled" });
      yield* reconcileQueuedSteersForThread("worker-auth");
      expect((yield* store.getSteer(RUN, 2))?.state).toBe("rejected");
      expect(world.threads.state.dispatched).toHaveLength(2);
    }),
  ),
);

it.effect("keeps a worker indexed when a steer is queued while an older one reconciles", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      const { state } = world.threads;
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      state.land = () => "queued-1";
      state.runs.set("queued-1", { id: "queued-1", status: "queued" });
      expect((yield* steerScriptWorker(input())).state).toBe("queued");
      state.runs.set("queued-1", { id: "queued-1", status: "running" });
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      state.onRead = () => {
        state.onRead = null;
        return Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release)));
      };
      const reconciling = yield* reconcileQueuedSteersForThread("worker-auth").pipe(
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(entered);
      state.land = () => "queued-2";
      state.runs.set("queued-2", { id: "queued-2", status: "queued" });
      expect((yield* steerScriptWorker(input())).state).toBe("queued");
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(reconciling);
      expect((yield* store.getSteer(RUN, 1))?.state).toBe("started_followup");
      expect((yield* store.getSteer(RUN, 2))?.state).toBe("queued");
      expect(hasQueuedSteer("worker-auth")).toBe(true);
      state.runs.set("queued-2", { id: "queued-2", status: "running" });
      yield* reconcileQueuedSteersForThread("worker-auth");
      expect(yield* store.getSteer(RUN, 2)).toMatchObject({
        state: "started_followup",
        landedRunId: "queued-2",
      });
      expect(hasQueuedSteer("worker-auth")).toBe(false);
    }),
  ),
);

it.effect("never records a steer rejected while promotion moves it into the pinned run", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      const { state } = world.threads;
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      const promote = (seq: number, placeholder: string) => {
        state.messages.set(Store.steerIds(RUN, seq).messageId, "turn-auth");
        state.runs.set(placeholder, { id: placeholder, status: "cancelled" });
      };
      state.land = () => "placeholder-1";
      state.runs.set("placeholder-1", { id: "placeholder-1", status: "queued" });
      expect((yield* steerScriptWorker(input())).state).toBe("queued");
      const before = state.reads.length;
      state.onRead = (count) =>
        Effect.sync(() => {
          if (count === before + 2) promote(1, "placeholder-1");
        });
      yield* reconcileQueuedSteersForThread("worker-auth");
      expect(yield* store.getSteer(RUN, 1)).toMatchObject({
        state: "steered",
        landedRunId: "turn-auth",
      });

      state.onRead = null;
      state.land = () => "placeholder-2";
      state.runs.set("placeholder-2", { id: "placeholder-2", status: "queued" });
      expect((yield* steerScriptWorker(input())).state).toBe("queued");
      const torn = state.reads.length + 2;
      const stale = Store.steerIds(RUN, 2).messageId;
      state.onRead = (count) =>
        Effect.sync(() => {
          if (count === torn) promote(2, "placeholder-2");
        });
      state.view = (records, count) =>
        count !== torn
          ? records
          : {
              ...records,
              messages: records.messages.map((message) =>
                message.id === stale ? { ...message, runId: "placeholder-2" } : message,
              ),
            };
      yield* reconcileQueuedSteersForThread("worker-auth");
      expect(yield* store.getSteer(RUN, 2)).toMatchObject({
        state: "steered",
        landedRunId: "turn-auth",
      });
      expect(hasQueuedSteer("worker-auth")).toBe(false);
    }),
  ),
);

it.effect("steers only the pinned call and attempt, never a sibling with the same label", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "worker~1", "worker", "child-auth");
      yield* seedCall(store, "worker~2", "worker", "child-api");
      yield* store.appendSettle(RUN, "worker~1", { outcome: { ok: true } });
      const settled = yield* steerScriptWorker(
        input({ label: "worker", callName: "worker~1", attemptIndex: 0 }),
      ).pipe(Effect.flip);
      expect(settled).toMatchObject({ code: "not_running", message: "worker is not running" });
      const stale = yield* steerScriptWorker(
        input({ label: "worker", callName: "worker~2", attemptIndex: 1 }),
      ).pipe(Effect.flip);
      expect(stale.code).toBe("not_running");
      expect(world.threads.state.dispatched).toEqual([]);
      expect(yield* store.listSteers(RUN)).toEqual([]);
      const pinned = yield* steerScriptWorker(
        input({ label: "worker", callName: "worker~2", attemptIndex: 0 }),
      );
      expect(pinned).toMatchObject({
        callName: "worker~2",
        childThreadId: "worker-api",
        state: "steered",
      });
    }),
  ),
);

it.effect(
  "keeps an accepted steer whose landing read failed indexed until the follower lands it",
  () =>
    withUnitWorld((world, store) =>
      Effect.gen(function* () {
        const { state } = world.threads;
        yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
        state.land = () => "followup-run";
        state.failReads = 1;
        expect((yield* steerScriptWorker(input())).state).toBe("pending");
        expect(state.receipts.has(Store.steerIds(RUN, 1).commandId)).toBe(true);
        expect(hasQueuedSteer("worker-auth")).toBe(true);
        state.runs.set("followup-run", { id: "followup-run", status: "running" });
        yield* reconcileQueuedSteersForThread("worker-auth");
        expect(yield* store.getSteer(RUN, 1)).toMatchObject({
          state: "started_followup",
          landedRunId: "followup-run",
        });
        expect(hasQueuedSteer("worker-auth")).toBe(false);
      }),
    ),
);

it.effect("keeps a steer indexed when a moving pointer hits the read cap", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      const { state } = world.threads;
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      state.land = () => "followup-run";
      const moving = Store.steerIds(RUN, 1).messageId;
      state.view = (records, count) => ({
        ...records,
        messages: records.messages.map((message) =>
          message.id === moving ? { ...message, runId: `moving-${count}` } : message,
        ),
      });
      expect((yield* steerScriptWorker(input())).state).toBe("pending");
      expect(state.reads).toHaveLength(3);
      expect(hasQueuedSteer("worker-auth")).toBe(true);
      state.view = null;
      state.runs.set("followup-run", { id: "followup-run", status: "running" });
      yield* reconcileQueuedSteersForThread("worker-auth");
      expect((yield* store.getSteer(RUN, 1))?.state).toBe("started_followup");
      expect(hasQueuedSteer("worker-auth")).toBe(false);
    }),
  ),
);

it.effect("never reconciles a pending steer whose dispatch has not been accepted", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      world.threads.state.land = () => "queued-run";
      world.threads.state.runs.set("queued-run", { id: "queued-run", status: "queued" });
      expect((yield* steerScriptWorker(input())).state).toBe("queued");
      yield* store.insertSteer({
        runId: RUN,
        callName: "fix-auth~1",
        attemptIndex: 0,
        childRunId: "child-auth",
        childThreadId: "worker-auth",
        targetRunId: "turn-auth",
        text: "still dispatching",
        by: "agent",
        seq: 2,
      });
      yield* reconcileQueuedSteersForThread("worker-auth");
      expect((yield* store.getSteer(RUN, 2))?.state).toBe("pending");
      expect(hasQueuedSteer("worker-auth")).toBe(true);
    }),
  ),
);

it.effect(
  "wakes unresolved accepted pending steers independently without further worker events",
  () =>
    withUnitWorld((world, store) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { state } = world.threads;
          yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
          state.land = () => "followup-run";
          state.runs.set("followup-run", { id: "followup-run", status: "running" });
          const reconciled = yield* Deferred.make<void>();
          const watchedStore: Store.WorkflowsJobStore["Service"] = {
            ...store,
            updateSteer: (runId, seq, patch) =>
              store
                .updateSteer(runId, seq, patch)
                .pipe(
                  Effect.tap((row) =>
                    row?.state === "started_followup"
                      ? Deferred.succeed(reconciled, undefined)
                      : Effect.void,
                  ),
                ),
          };
          const watcher = yield* watchUnresolvedSteers(Duration.millis(5)).pipe(
            Effect.provideService(Store.WorkflowsJobStore, watchedStore),
            Effect.forkScoped({ startImmediately: true }),
          );
          // Simulate a failed first projection read after the final worker event already fired.
          const threads = yield* ThreadManagementService.ThreadManagementService;
          let failReads = 1;
          const flaky: ThreadManagementService.ThreadManagementService["Service"] = {
            ...threads,
            getThreadRecords: (threadId, fields, filter) =>
              failReads > 0
                ? Effect.sync(() => {
                    failReads -= 1;
                  }).pipe(Effect.andThen(Effect.fail({ message: "projection busy" } as never)))
                : threads.getThreadRecords(threadId, fields, filter),
          };
          const outcome = yield* steerScriptWorker(input()).pipe(
            Effect.provideService(ThreadManagementService.ThreadManagementService, flaky),
          );
          expect(outcome.state).toBe("pending");
          // Insert an unaccepted pending row too: the watcher must preserve the receipt check.
          yield* store.insertSteer({
            runId: RUN,
            callName: "fix-auth~1",
            attemptIndex: 0,
            childRunId: "child-auth",
            childThreadId: "worker-auth",
            targetRunId: "turn-auth",
            text: "not dispatched yet",
            by: "agent",
            seq: 2,
          });
          yield* Deferred.await(reconciled);
          expect(yield* store.getSteer(RUN, 1)).toMatchObject({
            state: "started_followup",
            landedRunId: "followup-run",
          });
          expect((yield* store.getSteer(RUN, 2))?.state).toBe("pending");
          yield* Fiber.interrupt(watcher);
        }),
      ),
    ),
);

it.effect(
  "recovers when the first updateSteer write fails and parks once accepted pending steers settle",
  () =>
    withUnitWorld((world, store) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { state } = world.threads;
          yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
          state.land = () => "followup-run";
          state.runs.set("followup-run", { id: "followup-run", status: "running" });
          const reconciled = yield* Deferred.make<void>();
          let failWrites = 1;
          let scansAfterSettle = 0;
          let settled = false;
          const flakyStore: Store.WorkflowsJobStore["Service"] = {
            ...store,
            pendingOrQueuedSteers: () =>
              Effect.sync(() => {
                if (settled) scansAfterSettle += 1;
              }).pipe(Effect.andThen(store.pendingOrQueuedSteers())),
            updateSteer: (runId, seq, patch) =>
              failWrites > 0
                ? Effect.sync(() => {
                    failWrites -= 1;
                  }).pipe(
                    Effect.andThen(
                      Effect.fail(new Store.WorkflowsStoreError({ message: "sqlite busy" })),
                    ),
                  )
                : store.updateSteer(runId, seq, patch).pipe(
                    Effect.tap((row) =>
                      row?.state === "started_followup"
                        ? Effect.sync(() => {
                            settled = true;
                          }).pipe(Effect.andThen(Deferred.succeed(reconciled, undefined)))
                        : Effect.void,
                    ),
                  ),
          };
          // Seed a receipt-less pending steer on the same worker thread to ensure the watcher parks.
          yield* store.insertSteer({
            runId: RUN,
            callName: "fix-auth~1",
            attemptIndex: 0,
            childRunId: "child-auth",
            childThreadId: "worker-auth",
            targetRunId: "turn-auth",
            text: "not dispatched yet",
            by: "agent",
            seq: 9,
          });
          const watcher = yield* watchUnresolvedSteers(Duration.millis(5)).pipe(
            Effect.provideService(Store.WorkflowsJobStore, flakyStore),
            Effect.forkScoped({ startImmediately: true }),
          );
          const first = yield* steerScriptWorker(input()).pipe(
            Effect.provideService(Store.WorkflowsJobStore, flakyStore),
            Effect.flip,
          );
          expect(first.code).toBe("internal");
          yield* Deferred.await(reconciled);
          expect(yield* store.getSteer(RUN, 10)).toMatchObject({
            state: "started_followup",
            landedRunId: "followup-run",
          });
          // Drain the trailing cleanup, then advance TestClock well past retryEvery to confirm the watcher parks.
          yield* Effect.yieldNow;
          const baseline = scansAfterSettle;
          yield* TestClock.adjust(Duration.millis(50));
          expect(scansAfterSettle).toBe(baseline);
          expect((yield* store.getSteer(RUN, 9))?.state).toBe("pending");
          yield* Fiber.interrupt(watcher);
        }),
      ),
    ),
);

it.effect(
  "wakes the watcher on interruption after dispatch and on second-write failure after queued",
  () =>
    withUnitWorld((world, store) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { state } = world.threads;
          yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
          state.land = () => "followup-1";
          state.runs.set("followup-1", { id: "followup-1", status: "running" });
          const reachedPersist = yield* Deferred.make<void>();
          const settledOne = yield* Deferred.make<void>();
          const settledTwo = yield* Deferred.make<void>();
          let failSecondWrite = false;
          let writesOnTwo = 0;
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const watchedStore: Store.WorkflowsJobStore["Service"] = {
            ...store,
            updateSteer: (runId, seq, patch) => {
              if (seq === 1 && !failSecondWrite) {
                return store
                  .updateSteer(runId, seq, patch)
                  .pipe(
                    Effect.tap((row) =>
                      row?.state === "started_followup"
                        ? Deferred.succeed(settledOne, undefined)
                        : Effect.void,
                    ),
                  );
              }
              if (seq === 2) {
                writesOnTwo += 1;
                if (writesOnTwo === 1) {
                  // Run a concurrent follower reconcile right after `queued` commits, then promote before read 2.
                  return store.updateSteer(runId, seq, patch).pipe(
                    Effect.tap(() =>
                      reconcileQueuedSteersForThread("worker-auth").pipe(
                        Effect.provideService(Store.WorkflowsJobStore, store),
                        Effect.provideService(
                          ThreadManagementService.ThreadManagementService,
                          threads,
                        ),
                        Effect.andThen(
                          Effect.sync(() => {
                            state.runs.set("queued-2", { id: "queued-2", status: "running" });
                          }),
                        ),
                      ),
                    ),
                  );
                }
                if (writesOnTwo === 2) {
                  return Effect.fail(
                    new Store.WorkflowsStoreError({ message: "second write failed" }),
                  );
                }
                return store
                  .updateSteer(runId, seq, patch)
                  .pipe(
                    Effect.tap((row) =>
                      row?.state === "started_followup"
                        ? Deferred.succeed(settledTwo, undefined)
                        : Effect.void,
                    ),
                  );
              }
              return store.updateSteer(runId, seq, patch);
            },
          };
          const watcher = yield* watchUnresolvedSteers(Duration.millis(5)).pipe(
            Effect.provideService(Store.WorkflowsJobStore, watchedStore),
            Effect.forkScoped({ startImmediately: true }),
          );
          // Case 1: interrupt the request right after dispatch succeeds, before updateSteer commits.
          const stallingStore: Store.WorkflowsJobStore["Service"] = {
            ...watchedStore,
            updateSteer: () =>
              Deferred.succeed(reachedPersist, undefined).pipe(Effect.andThen(Effect.never)),
          };
          const interrupted = yield* steerScriptWorker(input()).pipe(
            Effect.provideService(Store.WorkflowsJobStore, stallingStore),
            Effect.forkChild({ startImmediately: true }),
          );
          yield* Deferred.await(reachedPersist);
          yield* Fiber.interrupt(interrupted);
          yield* Deferred.await(settledOne);
          expect(yield* store.getSteer(RUN, 1)).toMatchObject({
            state: "started_followup",
            landedRunId: "followup-1",
          });
          // Case 2: first write records queued, second read sees followup, second write fails.
          failSecondWrite = true;
          state.land = () => "queued-2";
          state.runs.set("queued-2", { id: "queued-2", status: "queued" });
          const second = yield* steerScriptWorker(input()).pipe(
            Effect.provideService(Store.WorkflowsJobStore, watchedStore),
            Effect.flip,
          );
          expect(second.code).toBe("internal");
          yield* Deferred.await(settledTwo);
          expect(yield* store.getSteer(RUN, 2)).toMatchObject({
            state: "started_followup",
            landedRunId: "queued-2",
          });
          yield* Fiber.interrupt(watcher);
        }),
      ),
    ),
);

it.effect(
  "keeps a queued steer in the retry map across a stale owner exit and a transient watcher read failure",
  () =>
    withUnitWorld((world, store) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { state } = world.threads;
          const threads = yield* ThreadManagementService.ThreadManagementService;
          yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
          state.land = () => "queued-stale";
          state.runs.set("queued-stale", { id: "queued-stale", status: "queued" });
          expect((yield* steerScriptWorker(input({ seq: 1 }))).state).toBe("queued");
          // Owner 1 pauses after reading stale `queued` (read 2) while Owner 2 sees follow-up and fails to persist it.
          const owner1Read = yield* Deferred.make<void>();
          const releaseOwner1 = yield* Deferred.make<void>();
          let owner1Reads = 0;
          const owner1Threads: ThreadManagementService.ThreadManagementService["Service"] = {
            ...threads,
            getThreadRecords: (threadId, fields, filter) =>
              threads.getThreadRecords(threadId, fields, filter).pipe(
                Effect.tap(() => {
                  owner1Reads += 1;
                  return owner1Reads === 2
                    ? Deferred.succeed(owner1Read, undefined).pipe(
                        Effect.andThen(Deferred.await(releaseOwner1)),
                      )
                    : Effect.void;
                }),
              ),
          };
          const owner1 = yield* steerScriptWorker(input({ seq: 1 })).pipe(
            Effect.provideService(ThreadManagementService.ThreadManagementService, owner1Threads),
            Effect.forkChild({ startImmediately: true }),
          );
          yield* Deferred.await(owner1Read);
          state.runs.set("queued-stale", { id: "queued-stale", status: "running" });
          const failingStore: Store.WorkflowsJobStore["Service"] = {
            ...store,
            updateSteer: () =>
              Effect.fail(new Store.WorkflowsStoreError({ message: "write failed" })),
          };
          const owner2 = yield* steerScriptWorker(input({ seq: 1 })).pipe(
            Effect.provideService(Store.WorkflowsJobStore, failingStore),
            Effect.flip,
          );
          expect(owner2.code).toBe("internal");
          yield* Deferred.succeed(releaseOwner1, undefined);
          expect((yield* Fiber.join(owner1)).state).toBe("queued");
          // Now start the watcher with a transient projection read failure on retry 1; retry 2 must succeed.
          const failedOnce = yield* Deferred.make<void>();
          const landed = yield* Deferred.make<void>();
          let readFailures = 1;
          const flakyThreads: ThreadManagementService.ThreadManagementService["Service"] = {
            ...threads,
            getThreadRecords: (threadId, fields, filter) =>
              readFailures > 0
                ? Effect.sync(() => {
                    readFailures -= 1;
                  }).pipe(
                    Effect.andThen(Deferred.succeed(failedOnce, undefined)),
                    Effect.andThen(Effect.fail({ message: "transient projection error" } as never)),
                  )
                : threads.getThreadRecords(threadId, fields, filter),
          };
          const watchedStore: Store.WorkflowsJobStore["Service"] = {
            ...store,
            updateSteer: (runId, seq, patch) =>
              store
                .updateSteer(runId, seq, patch)
                .pipe(
                  Effect.tap((row) =>
                    row?.state === "started_followup"
                      ? Deferred.succeed(landed, undefined)
                      : Effect.void,
                  ),
                ),
          };
          const watcher = yield* watchUnresolvedSteers(Duration.millis(5)).pipe(
            Effect.provideService(Store.WorkflowsJobStore, watchedStore),
            Effect.provideService(ThreadManagementService.ThreadManagementService, flakyThreads),
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* Deferred.await(failedOnce);
          yield* TestClock.adjust(Duration.millis(10));
          yield* Deferred.await(landed);
          expect(yield* store.getSteer(RUN, 1)).toMatchObject({
            state: "started_followup",
            landedRunId: "queued-stale",
          });
          yield* Fiber.interrupt(watcher);
        }),
      ),
    ),
);

it.effect(
  "a stale follower that saw no retry entry never deletes a newer retry registered before it finishes",
  () =>
    withUnitWorld((world, store) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { state } = world.threads;
          const threads = yield* ThreadManagementService.ThreadManagementService;
          yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
          state.land = () => "queued-follower";
          state.runs.set("queued-follower", { id: "queued-follower", status: "queued" });
          expect((yield* steerScriptWorker(input({ seq: 1 }))).state).toBe("queued");
          // Follower reads `queued` while no retry entry exists, then pauses before persisting.
          const followerPaused = yield* Deferred.make<void>();
          const releaseFollower = yield* Deferred.make<void>();
          let followerReads = 0;
          const slowFollowerThreads: ThreadManagementService.ThreadManagementService["Service"] = {
            ...threads,
            getThreadRecords: (threadId, fields, filter) =>
              threads.getThreadRecords(threadId, fields, filter).pipe(
                Effect.tap(() => {
                  followerReads += 1;
                  return followerReads === 2
                    ? Deferred.succeed(followerPaused, undefined).pipe(
                        Effect.andThen(Deferred.await(releaseFollower)),
                      )
                    : Effect.void;
                }),
              ),
          };
          const follower = yield* reconcileQueuedSteersForThread("worker-auth").pipe(
            Effect.provideService(
              ThreadManagementService.ThreadManagementService,
              slowFollowerThreads,
            ),
            Effect.forkChild({ startImmediately: true }),
          );
          yield* Deferred.await(followerPaused);
          // Concurrent request sees follow-up, fails to persist it, and registers a retry entry.
          state.runs.set("queued-follower", { id: "queued-follower", status: "running" });
          const failingStore: Store.WorkflowsJobStore["Service"] = {
            ...store,
            updateSteer: () =>
              Effect.fail(new Store.WorkflowsStoreError({ message: "write failed" })),
          };
          const failed = yield* steerScriptWorker(input({ seq: 1 })).pipe(
            Effect.provideService(Store.WorkflowsJobStore, failingStore),
            Effect.flip,
          );
          expect(failed.code).toBe("internal");
          // Stale follower resumes with stale `queued` and must NOT delete the newer retry entry.
          yield* Deferred.succeed(releaseFollower, undefined);
          yield* Fiber.join(follower);
          const landed = yield* Deferred.make<void>();
          const watchedStore: Store.WorkflowsJobStore["Service"] = {
            ...store,
            updateSteer: (runId, seq, patch) =>
              store
                .updateSteer(runId, seq, patch)
                .pipe(
                  Effect.tap((row) =>
                    row?.state === "started_followup"
                      ? Deferred.succeed(landed, undefined)
                      : Effect.void,
                  ),
                ),
          };
          const watcher = yield* watchUnresolvedSteers(Duration.millis(5)).pipe(
            Effect.provideService(Store.WorkflowsJobStore, watchedStore),
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* Deferred.await(landed);
          expect(yield* store.getSteer(RUN, 1)).toMatchObject({
            state: "started_followup",
            landedRunId: "queued-follower",
          });
          yield* Fiber.interrupt(watcher);
        }),
      ),
    ),
);

it.effect("a cleanup that read before another cleanup never drops a steer queued after both", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      const { state } = world.threads;
      expect(hasQueuedSteer("worker-api")).toBe(false);
      yield* seedCall(store, "fix-api~1", "Fix api", "child-api");
      state.land = () => "queued-1";
      state.runs.set("queued-1", { id: "queued-1", status: "queued" });
      expect((yield* steerScriptWorker(input({ label: "Fix api" }))).state).toBe("queued");
      state.runs.set("queued-1", { id: "queued-1", status: "running" });
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      let openReads = 0;
      const paused: Store.WorkflowsJobStore["Service"] = {
        ...store,
        pendingOrQueuedSteers: () =>
          store.pendingOrQueuedSteers().pipe(
            Effect.tap(() => {
              openReads += 1;
              return openReads === 2
                ? Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release)))
                : Effect.void;
            }),
          ),
      };
      const first = yield* reconcileQueuedSteersForThread("worker-api").pipe(
        Effect.provideService(Store.WorkflowsJobStore, paused),
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(entered);
      expect((yield* store.getSteer(RUN, 1))?.state).toBe("started_followup");
      yield* reconcileQueuedSteersForThread("worker-api");
      expect(hasQueuedSteer("worker-api")).toBe(false);
      state.land = () => "queued-2";
      state.runs.set("queued-2", { id: "queued-2", status: "queued" });
      expect((yield* steerScriptWorker(input({ label: "Fix api" }))).state).toBe("queued");
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(first);
      expect(hasQueuedSteer("worker-api")).toBe(true);
      state.runs.set("queued-2", { id: "queued-2", status: "running" });
      yield* reconcileQueuedSteersForThread("worker-api");
      expect((yield* store.getSteer(RUN, 2))?.state).toBe("started_followup");
    }),
  ),
);

it.effect("the startup scan never rejects a live steer paused between insert and dispatch", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      const { state } = world.threads;
      yield* seedCall(store, "fix-auth~1", "Fix auth", "child-auth");
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const live = yield* steerScriptWorker(input()).pipe(
        Effect.provideService(ThreadManagementService.ThreadManagementService, {
          ...threads,
          dispatch: (command) =>
            Deferred.succeed(entered, undefined).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.andThen(threads.dispatch(command)),
            ),
        }),
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(entered);
      expect((yield* store.getSteer(RUN, 1))?.state).toBe("pending");
      yield* reconcileSteersOnBoot((commandId) => Effect.succeed(state.receipts.has(commandId)));
      expect((yield* store.getSteer(RUN, 1))?.state).toBe("pending");
      yield* Deferred.succeed(release, undefined);
      const outcome = yield* Fiber.join(live);
      expect(state.dispatched).toHaveLength(1);
      expect(state.messages.get(Store.steerIds(RUN, 1).messageId)).toBe("turn-auth");
      expect(outcome).toMatchObject({ state: "steered", landedRunId: "turn-auth" });
      expect(yield* store.getSteer(RUN, 1)).toMatchObject({
        state: "steered",
        landedRunId: "turn-auth",
      });
    }),
  ),
);

it.effect("skips the projection for a worker thread without a queued steer", () =>
  withUnitWorld((world) =>
    Effect.gen(function* () {
      yield* reconcileQueuedSteersForThread("worker-none");
      expect(hasQueuedSteer("worker-none")).toBe(false);
      expect(world.threads.state.reads).toEqual([]);
    }),
  ),
);

it.effect("reconciles open steers at startup by receipt and projection without resending", () =>
  withUnitWorld((world, store) =>
    Effect.gen(function* () {
      const steer = (seq: number, childThreadId = "worker-auth") =>
        store.insertSteer({
          runId: RUN,
          callName: "fix-auth~1",
          attemptIndex: 0,
          childRunId: "child-auth",
          childThreadId,
          targetRunId: "turn-auth",
          text: `steer ${seq}`,
          by: "agent",
          seq,
        });
      const ids = (seq: number) => Store.steerIds(RUN, seq);
      yield* steer(1);
      yield* steer(2);
      world.threads.state.messages.set(ids(2).messageId, "turn-auth");
      yield* steer(3);
      yield* store.updateSteer(RUN, 3, { state: "queued" });
      world.threads.state.messages.set(ids(3).messageId, "followup-run");
      world.threads.state.runs.set("followup-run", { id: "followup-run", status: "running" });
      yield* steer(4);
      yield* store.updateSteer(RUN, 4, { state: "queued" });
      world.threads.state.messages.set(ids(4).messageId, "waiting-run");
      world.threads.state.runs.set("waiting-run", { id: "waiting-run", status: "queued" });
      yield* steer(5, "worker-deleted");
      yield* store.updateSteer(RUN, 5, { state: "queued" });
      yield* steer(6);
      const receipts = new Set([ids(2).commandId, ids(6).commandId]);
      yield* reconcileSteersOnBoot((commandId) => Effect.succeed(receipts.has(commandId)));
      const rows = yield* store.listSteers(RUN);
      expect(rows.map((row) => [row.seq, row.state, row.landedRunId, row.error])).toEqual([
        [1, "rejected", null, "not sent before restart"],
        [2, "steered", "turn-auth", null],
        [3, "started_followup", "followup-run", null],
        [4, "queued", null, null],
        [5, "rejected", null, "the worker thread was deleted"],
        [6, "rejected", null, "the steer never reached the worker"],
      ]);
      expect(hasQueuedSteer("worker-auth")).toBe(true);
      expect(hasQueuedSteer("worker-deleted")).toBe(false);
      expect(world.threads.state.dispatched).toEqual([]);
    }),
  ),
);

const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test-model" };

/** A real upstream Orchestrator and ThreadManagementService over a scripted provider, as SteeringCompletion's harness. */
const realHarness = Effect.fn("steerTest.realHarness")(function* (name: string, canSteer: boolean) {
  const cwd = yield* checkpointWorkspace(name);
  const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
  const started: Array<ProviderAdapter.ProviderAdapterV2TurnInput> = [];
  const steered: Array<string> = [];
  const capabilities = {
    ...CodexProviderCapabilitiesV2,
    turns: {
      ...CodexProviderCapabilitiesV2.turns,
      supportsActiveSteering: canSteer,
      supportsSteeringByInterruptRestart: false,
    },
  };
  const adapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (session) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const startTurn = (turn: ProviderAdapter.ProviderAdapterV2TurnInput) =>
          Effect.gen(function* () {
            started.push(turn);
            yield* Queue.offer(events, {
              type: "provider_turn.updated",
              driver,
              providerTurn: {
                id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
                providerThreadId: turn.providerThread.id,
                nodeId: turn.rootNodeId,
                runAttemptId: turn.attemptId,
                nativeTurnRef: { driver, nativeId: `native:${turn.attemptId}`, strength: "strong" },
                ordinal: turn.providerTurnOrdinal,
                status: "running",
                startedAt: now,
                completedAt: null,
              },
            });
          });
        return {
          instanceId,
          driver,
          providerSessionId: session.providerSessionId,
          providerSession: {
            id: session.providerSessionId,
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
              providerSessionId: session.providerSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: "native-thread", strength: "strong" },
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
          startTurn,
          compactThread: startTurn,
          steerTurn: (turn) => Effect.sync(() => void steered.push(turn.message.text)),
          interruptTurn: () => Effect.void,
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: () => Effect.die("unused"),
        };
      }),
  };
  const layer = ThreadManagementService.layer.pipe(
    Layer.provideMerge(
      ProviderReplayHarness.layerWithRegistry(
        { name },
        ProviderAdapterRegistry.layerSingle(adapter),
        { runEffectWorker: false },
      ),
    ),
    Layer.provide(ServerSettings.layerTest()),
    Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
  );
  const threadId = ThreadId.make(`thread:${name}`);
  const startFirstTurn = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      projectId: ProjectId.make(`project:${name}`),
      title: "Script worker",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: cwd,
      createdBy: "user",
      creationSource: "web",
    });
    const running = yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("first"),
      threadId,
      messageId: MessageId.make("message:first"),
      text: "first",
      attachments: [],
      modelSelection,
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "server",
    });
    yield* worker.drain();
    yield* Fiber.join(running);
    yield* (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(threadId, Effect.void);
  });
  const completeFirstTurn = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const first = started[0]!;
    const settled = yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) =>
          event.type === "run.updated" &&
          event.payload.id === first.runId &&
          event.payload.status === "completed",
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped({ startImmediately: true }),
    );
    const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
    yield* Queue.offer(events, {
      type: "provider_turn.updated",
      driver,
      providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
    });
    yield* Queue.offer(events, {
      type: "turn.terminal",
      driver,
      providerThreadId: turn.providerThreadId,
      providerTurnId: turn.id,
      runOrdinal: first.runOrdinal,
      status: "completed",
      failure: null,
      threadDisposition: "reusable",
    });
    yield* Fiber.join(settled);
    yield* worker.drain();
  });
  const workflows = fakeWorkflows(new Map([["child-run", threadId]]));
  return {
    threadId,
    events,
    started,
    steered,
    layer,
    workflows,
    startFirstTurn,
    completeFirstTurn,
  };
});

/** Seeds the script whose `Worker` call runs in the harness thread, then runs `body` with the store. */
const onScript = <A, E, R>(
  harness: Effect.Success<ReturnType<typeof realHarness>>,
  body: (store: Store.WorkflowsJobStore["Service"]) => Effect.Effect<A, E, R>,
) =>
  Effect.gen(function* () {
    const store = yield* Store.WorkflowsJobStore;
    yield* openScript(store);
    yield* seedCall(store, "worker~1", "Worker", "child-run");
    yield* harness.startFirstTurn;
    return yield* body(store);
  }).pipe(Effect.provide(Layer.mergeAll(harness.layer, harness.workflows, Store.layerMemory)));

it.effect("entry check (a): a running turn takes the steer", () =>
  Effect.gen(function* () {
    const harness = yield* realHarness("fork-steer-running", true);
    yield* onScript(harness, (store) =>
      Effect.gen(function* () {
        const outcome = yield* steerScriptWorker(input({ label: "work" }));
        const firstRun = harness.started[0]!.runId;
        expect(outcome).toMatchObject({
          state: "steered",
          targetRunId: firstRun,
          landedRunId: firstRun,
          childThreadId: harness.threadId,
        });
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        expect(harness.steered).toEqual(["[steer from t3://thread/caller] use the new token"]);
        expect((yield* store.getSteer(RUN, 1))?.state).toBe("steered");
      }),
    );
  }),
);

it.effect("entry check (b): a provider without steering queues, then starts a follow-up", () =>
  Effect.gen(function* () {
    const harness = yield* realHarness("fork-steer-queued-followup", false);
    yield* onScript(harness, (store) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const queued = yield* steerScriptWorker(input({ label: "Worker" }));
        expect(queued).toMatchObject({ state: "queued", landedRunId: null });
        expect(hasQueuedSteer(harness.threadId)).toBe(true);
        yield* harness.completeFirstTurn;
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        expect(harness.started).toHaveLength(2);
        yield* reconcileQueuedSteersForThread(harness.threadId);
        expect(yield* store.getSteer(RUN, 1)).toMatchObject({
          state: "started_followup",
          landedRunId: harness.started[1]!.runId,
        });
        expect(harness.steered).toEqual([]);
      }),
    );
  }),
);

it.effect("entry check (b): a dropped queued steer reconciles to rejected", () =>
  Effect.gen(function* () {
    const harness = yield* realHarness("fork-steer-queued-dropped", false);
    yield* onScript(harness, (store) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const queued = yield* steerScriptWorker(input({ label: "Worker" }));
        expect(queued.state).toBe("queued");
        const run = (yield* orchestrator.getThreadProjection(harness.threadId)).runs.find(
          (candidate) => candidate.userMessageId === Store.steerIds(RUN, 1).messageId,
        )!;
        yield* orchestrator.dispatch({
          type: "queued-run.cancel",
          commandId: CommandId.make("drop-steer"),
          threadId: harness.threadId,
          runId: run.id,
        });
        yield* reconcileQueuedSteersForThread(harness.threadId);
        expect((yield* store.getSteer(RUN, 1))?.state).toBe("rejected");
      }),
    );
  }),
);

it.effect("entry check (b): a steer parked on a starting turn is promoted into it", () =>
  Effect.gen(function* () {
    const harness = yield* realHarness("fork-steer-queued-promoted", true);
    yield* onScript(harness, (store) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const before = yield* orchestrator.getThreadProjection(harness.threadId);
        const run = before.runs[0]!;
        const turn = before.providerTurns[0]!;
        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make("setup-run"),
              type: "run.updated",
              threadId: harness.threadId,
              occurredAt: now,
              payload: { ...run, status: "starting" },
            },
            {
              id: EventId.make("setup-turn"),
              type: "provider-turn.updated",
              threadId: harness.threadId,
              occurredAt: now,
              payload: { ...turn, status: "pending" },
            },
          ],
        });
        const queued = yield* steerScriptWorker(input({ label: "Worker" }));
        expect(queued).toMatchObject({ state: "queued", targetRunId: run.id });
        const parked = (yield* orchestrator.getThreadProjection(harness.threadId)).runs.find(
          (candidate) => candidate.userMessageId === Store.steerIds(RUN, 1).messageId,
        )!;
        expect(parked.steerWhenReadyRunId).toBe(run.id);
        const promoted = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === parked.id &&
              event.payload.status === "cancelled",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* sink.write({
          events: [
            {
              id: EventId.make("ready-run"),
              type: "run.updated",
              threadId: harness.threadId,
              occurredAt: now,
              payload: run,
            },
          ],
        });
        yield* Queue.offer(harness.events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: turn,
        });
        yield* Fiber.join(promoted);
        yield* reconcileQueuedSteersForThread(harness.threadId);
        expect(yield* store.getSteer(RUN, 1)).toMatchObject({
          state: "steered",
          landedRunId: run.id,
        });
      }),
    );
  }),
);

it.effect(
  "entry check (c): a turn that completes between pin and dispatch starts a follow-up",
  () =>
    Effect.gen(function* () {
      const harness = yield* realHarness("fork-steer-completed", true);
      yield* onScript(harness, (store) =>
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const firstRun = harness.started[0]!.runId;
          const outcome = yield* steerScriptWorker(input({ label: "Worker" })).pipe(
            Effect.provideService(ThreadManagementService.ThreadManagementService, {
              ...threads,
              dispatch: (command) =>
                harness.completeFirstTurn.pipe(Effect.andThen(threads.dispatch(command))),
            }),
          );
          expect(outcome.targetRunId).toBe(firstRun);
          expect(outcome.state).toBe("started_followup");
          expect(outcome.landedRunId).not.toBe(firstRun);
          yield* worker.drain();
          expect(harness.started.map((turn) => turn.runId)).toEqual([
            firstRun,
            outcome.landedRunId,
          ]);
          expect((yield* store.getSteer(RUN, 1))?.landedRunId).toBe(outcome.landedRunId);
          expect(harness.steered).toEqual([]);
        }),
      );
    }),
);

it.effect("entry check (d): a stopped run rejects the steer instead of queueing it", () =>
  Effect.gen(function* () {
    const harness = yield* realHarness("fork-steer-stopped", true);
    yield* onScript(harness, (store) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop"),
          threadId: harness.threadId,
        });
        const outcome = yield* steerScriptWorker(input({ label: "Worker" }));
        expect(outcome.state).toBe("rejected");
        expect(outcome.error).toContain("is stopping and cannot be steered");
        expect((yield* store.getSteer(RUN, 1))?.state).toBe("rejected");
        const after = yield* orchestrator.getThreadProjection(harness.threadId);
        expect(after.messages.some((m) => m.id === Store.steerIds(RUN, 1).messageId)).toBe(false);
        expect(harness.steered).toEqual([]);
      }),
    );
  }),
);
