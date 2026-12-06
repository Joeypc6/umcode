import { afterEach, expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { barrierOver } from "./admission.ts";
import { rememberCancelRunner } from "./cancel.ts";
import { forkOrchestrationNotes } from "./context.ts";
import { PROMOTION_NOTE_KEY } from "./instructions.ts";
import { applyMode } from "./membership.ts";
import * as Bus from "./bus.ts";
import {
  promotionBarrierToken,
  promotionLayer,
  resetPromotionForTests,
  runPromotion,
} from "./promotion.ts";
import { drain } from "./outbox.ts";
import { setEnvironmentId } from "./membershipCache.ts";
import { layerMemory, OrchStore, OrchStoreError } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";
import { raiseBarrier } from "./admission.ts";

const ROOT = "promo-root";
const KID = "promo-kid";
const link = (threadId: string) => `<t3-thread://v2/environment:local/${threadId}>`;

interface SentNote {
  readonly threadId: string;
  readonly text: string;
  readonly commandId: string;
  readonly mode: string;
}

interface Native {
  readonly id: string;
  readonly title: string;
  readonly driver: string;
  readonly workflow: boolean;
  readonly runId?: string;
}

/** A thread world with live runs, behind a mocked ThreadManagementService that records what the promotion does to it. */
class PromoWorld {
  readonly fake = new FakeWorld();
  readonly running = new Set<string>();
  readonly stuck = new Set<string>();
  readonly natives = new Map<string, Array<Native>>();
  readonly stops: Array<{
    readonly commandId: string;
    readonly threadId: string;
    readonly reason: string | undefined;
    readonly barrier: string | undefined;
    readonly expectedRunId: string | undefined;
    readonly stopDelegatedTasks: boolean | undefined;
  }> = [];
  readonly workflowStops: Array<{ readonly threadId: string; readonly subagentId: string }> = [];
  readonly scriptStops: Array<string> = [];
  readonly sent: Array<SentNote> = [];
  readonly linked = new Map<string, Array<{ readonly id: string; status: string }>>();
  readonly runsOf = new Map<
    string,
    Array<{
      readonly id: string;
      readonly status: string;
      readonly requestedAt: DateTime.DateTime;
      readonly startedAt: DateTime.DateTime | null;
    }>
  >();
  readonly runIds = new Map<string, string>();
  readonly cancels: Array<{ readonly ownerThreadId: string; readonly taskId: string }> = [];
  readonly streamed = Deferred.makeUnsafe<void>();
  readonly stuckTasks = new Set<string>();
  failWorkflowStop = false;
  readonly gates = new Map<string, Deferred.Deferred<void>>();
  readonly waiting = new Map<string, Deferred.Deferred<void>>();
  events: Queue.Queue<unknown> | undefined;
  sendFailures = 0;
  scripts: ReadonlyArray<string> = [];
  readonly scriptsOf = new Map<string, Array<string>>();
  readonly nativeStops: Array<{
    readonly threadId: string;
    readonly runId: string;
    readonly subagentId: string;
  }> = [];
  readonly nativeStuck = new Set<string>();
  beforeStop: (() => void) | undefined;

  gate(id: string) {
    let gate = this.gates.get(id);
    if (gate === undefined) {
      gate = Deferred.makeUnsafe<void>();
      this.gates.set(id, gate);
    }
    return gate;
  }

  waited(id: string) {
    let waited = this.waiting.get(id);
    if (waited === undefined) {
      waited = Deferred.makeUnsafe<void>();
      this.waiting.set(id, waited);
    }
    return waited;
  }

  activeRunId(id: string) {
    return this.running.has(id) ? (this.runIds.get(id) ?? `run-${id}`) : null;
  }

  stopThread(id: string) {
    if (this.stuck.has(id)) return;
    this.running.delete(id);
    Deferred.doneUnsafe(this.gate(id), Effect.void);
  }

  stopTree(id: string, cascade = true) {
    this.stopThread(id);
    if (!cascade) return;
    for (const thread of this.fake.threads.values()) {
      if (thread.id !== id && thread.parent !== id) continue;
      this.stopThread(thread.id);
      for (const task of thread.tasks) task.status = "cancelled";
    }
  }

  /** What the owner-scoped `task_cancel` does: the task ends and so does the thread behind it. */
  cancelTask(ownerThreadId: string, taskId: string, stopDescendants: boolean) {
    this.cancels.push({ ownerThreadId, taskId });
    if (this.stuckTasks.has(taskId)) return;
    for (const task of this.linked.get(ownerThreadId) ?? []) {
      if (task.id === taskId) task.status = "cancelled";
    }
    for (const task of this.fake.threads.get(ownerThreadId)?.tasks ?? []) {
      if (task.id !== taskId) continue;
      if (!this.stuck.has(task.childThreadId ?? "")) task.status = "cancelled";
      if (task.childThreadId !== null) this.stopTree(task.childThreadId, stopDescendants);
    }
  }

  get services() {
    const world = this;
    return Layer.mergeAll(
      Layer.mock(ThreadManagementService.ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed(world.fake.shellOf(id)),
        listAppOwnedChildThreadIds: (id) =>
          Effect.succeed(
            [...world.fake.threads.values()]
              .filter((thread) => thread.parent === id && thread.relationship === "subagent")
              .map((thread) => ThreadId.make(thread.id)),
          ),
        getThreadRecords: (id) => {
          const thread = world.fake.threads.get(id);
          return Effect.succeed({
            thread: { title: `Title ${id}` },
            runs: [
              ...(world.running.has(id)
                ? [
                    {
                      id: world.runIds.get(id) ?? `run-${id}`,
                      status: "running",
                      requestedAt: DateTime.makeUnsafe("2026-12-06T00:00:00.000Z"),
                      startedAt: DateTime.makeUnsafe("2026-12-06T00:00:00.000Z"),
                    },
                  ]
                : []),
              ...(world.runsOf.get(id) ?? []),
            ],
            subagents: [
              ...(thread?.tasks ?? []).map((task) => ({
                id: task.id,
                origin: "app_owned",
                status: task.status,
                title: task.id,
                childThreadId: task.childThreadId,
              })),
              ...(world.linked.get(id) ?? []).map((task) => ({
                id: task.id,
                origin: "app_owned",
                status: task.status,
                title: task.id,
                childThreadId: null,
                remoteChild: {},
              })),
              ...(world.natives.get(id) ?? []).map((native) => ({
                id: native.id,
                origin: "provider_native",
                status: "running",
                runId: native.runId ?? `run-${id}`,
                title: native.title,
                driver: native.driver,
                ...(native.workflow ? { workflow: {} } : {}),
              })),
            ],
          } as never);
        },
        dispatch: (command) =>
          Effect.suspend(() => {
            const committed = { storedEvents: [{}] } as never;
            if (command.type === "subagent.stop") {
              world.nativeStops.push({
                threadId: command.threadId,
                runId: command.runId,
                subagentId: command.subagentId,
              });
              if (!world.nativeStuck.has(command.subagentId)) {
                const left = (world.natives.get(command.threadId) ?? []).filter(
                  (native) => native.id !== command.subagentId,
                );
                world.natives.set(command.threadId, left);
              }
              return Effect.succeed(committed);
            }
            if (command.type !== "thread.stop")
              return Effect.succeed({ storedEvents: [] } as never);
            world.beforeStop?.();
            const expected = command.expectedRunId;
            if (expected !== undefined && world.activeRunId(command.threadId) !== expected) {
              return Effect.succeed({ storedEvents: [] } as never);
            }
            world.stops.push({
              commandId: command.commandId,
              threadId: command.threadId,
              reason: command.reason,
              barrier: barrierOver(command.threadId),
              expectedRunId: expected,
              stopDelegatedTasks: command.stopDelegatedTasks,
            });
            world.stopTree(command.threadId, command.stopDelegatedTasks !== false);
            return Effect.succeed(committed);
          }),
        stopWorkflow: (input) =>
          Effect.suspend(() => {
            world.workflowStops.push(input);
            if (world.failWorkflowStop) return Effect.fail({ message: "rejected" } as never);
            const left = (world.natives.get(input.threadId) ?? []).filter(
              (native) => native.id !== input.subagentId,
            );
            world.natives.set(input.threadId, left);
            return Effect.void;
          }),
        waitForThread: (input) =>
          Effect.gen(function* () {
            Deferred.doneUnsafe(world.waited(input.threadId), Effect.void);
            if (world.running.has(input.threadId)) {
              const settled = yield* Deferred.await(world.gate(input.threadId)).pipe(
                Effect.timeoutOption(Duration.millis(input.timeoutMs)),
              );
              return { threadId: input.threadId, run: null, timedOut: Option.isNone(settled) };
            }
            return { threadId: input.threadId, run: null, timedOut: false };
          }) as never,
        streamDomainEvents: Stream.suspend(() => {
          Deferred.doneUnsafe(world.streamed, Effect.void);
          return world.events === undefined ? Stream.never : Stream.fromQueue(world.events);
        }) as never,
        hasReceipt: () => Effect.succeed(false),
        sendToThread: (input) => {
          if (world.sendFailures > 0) {
            world.sendFailures -= 1;
            return Effect.fail({ _tag: "SendFailed", message: "no" } as never);
          }
          world.sent.push({
            threadId: input.threadId,
            text: input.text,
            commandId: input.commandId,
            mode: input.mode ?? "auto",
          });
          return Effect.succeed({ delivery: "started" } as never);
        },
      }),
      Layer.mock(Workflows.Workflows)({
        cancel: (runId) => Effect.sync(() => void world.scriptStops.push(runId)),
      }),
      Layer.mock(WorkflowsJobStore)({
        openJobsByCallerThread: (id) =>
          Effect.succeed(
            (id === ROOT ? world.scripts : (world.scriptsOf.get(id) ?? []))
              .filter((runId) => !world.scriptStops.includes(runId))
              .map((runId) => ({
                runId,
                state: "running",
                callerThreadId: id,
                payloadJson: "{}",
              })) as never,
          ),
        jobByRun: (runId) =>
          Effect.succeed({
            runId,
            state: world.scriptStops.includes(runId) ? "ended" : "running",
          } as never),
        liveWorkersOfRun: () => Effect.succeed([]),
      }),
    );
  }
}

const world = (over: { readonly rootRunning?: boolean; readonly kidRunning?: boolean } = {}) => {
  const promo = new PromoWorld();
  promo.fake.add(ROOT);
  promo.fake.child(ROOT, KID, "task-kid");
  if (over.rootRunning ?? true) promo.running.add(ROOT);
  if (over.kidRunning ?? true) promo.running.add(KID);
  return promo;
};

const env = (promo: PromoWorld) => Layer.mergeAll(layerWithRoots([]), promo.services);

/** What the mode route does: one transaction for mode and promotion, then the barrier and the cache. */
const promote = Effect.fn("promote")(function* (promo: PromoWorld) {
  resetPromotionForTests();
  setEnvironmentId("environment:local");
  rememberCancelRunner((scope, input, options) =>
    Effect.sync(() => {
      promo.cancelTask(scope.thread!.threadId, input.taskId, options?.stopDescendants !== false);
      return { taskId: input.taskId, status: "cancel_requested" } as never;
    }),
  );
  const store = yield* OrchStore;
  const { mode, promotion } = yield* store.putModeWithPromotion(
    ROOT,
    { enabled: true, source: "owner" },
    null,
  );
  applyMode(mode);
  raiseBarrier([ROOT], promotionBarrierToken(ROOT));
  yield* store.upsertMember({
    threadId: KID,
    rootThreadId: ROOT,
    parentThreadId: ROOT,
    depth: 1,
    kind: "subagent",
    taskId: "task-kid",
    roleSlug: "reviewer",
    roleSource: "delegate_role",
    source: "delegate",
  });
  return promotion!;
});

const snapshotJson = (over: Record<string, unknown>) =>
  JSON.stringify({
    rootRunId: null,
    agents: [],
    linked: [],
    idle: [],
    natives: [],
    scripts: [],
    ...over,
  });

/** An OrchStore whose promotion reads fail while `fails.left` is above zero. */
afterEach(() => {
  rememberCancelRunner(undefined);
  setEnvironmentId(undefined);
});

const flakyStore = (fails: { left: number }) =>
  Layer.effect(
    OrchStore,
    Effect.gen(function* () {
      const real = yield* OrchStore;
      return {
        ...real,
        getPromotion: (rootThreadId: string) =>
          fails.left > 0
            ? Effect.sync(() => void (fails.left -= 1)).pipe(
                Effect.andThen(Effect.fail(new OrchStoreError({ message: "read failed" }))),
              )
            : real.getPromotion(rootThreadId),
      };
    }),
  ).pipe(Layer.provide(layerMemory));

const STOPPED_NOTE = [
  "[Umcode] Orchestration Mode is on. I stopped this thread and the 3 agents running under it:",
  `- ${link(KID)} "Title ${KID}" (role reviewer, depth 1, taskId task-kid); resume with t3_thread_send on it`,
  '- (native claudeAgent Workflow) "Deep research": can\'t be resumed; re-delegate with t3_orch_delegate',
  "- (script) run run-1: stopped; start it again with t3_workflow_script",
  "You coordinate now. Resume what is worth keeping (t3_thread_send), re-shape the rest (t3_todos, t3_orch_plan, t3_orch_delegate), and task_cancel leftovers.",
].join("\n");

const withActiveWork = (promo: PromoWorld) => {
  promo.natives.set(KID, [
    { id: "wf-1", title: "Deep research", driver: "claudeAgent", workflow: true },
  ]);
  promo.scripts = ["run-1"];
};

it.effect(
  "stops the tree under a barrier, settles and sends one queued note listing what was stopped",
  () => {
    const promo = world();
    withActiveWork(promo);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const row = yield* promote(promo);
      expect(row).toMatchObject({ state: "stopping", stopCommandId: `umcode-promote:${ROOT}:1` });
      yield* runPromotion(ROOT);
      expect(promo.stops).toEqual([
        {
          commandId: `umcode-promote:${ROOT}:1`,
          threadId: ROOT,
          reason: "Orchestration Mode enabled",
          barrier: ROOT,
          expectedRunId: `run-${ROOT}`,
          stopDelegatedTasks: false,
        },
      ]);
      expect(promo.cancels).toEqual([{ ownerThreadId: ROOT, taskId: "task-kid" }]);
      expect(promo.workflowStops).toEqual([{ threadId: KID, subagentId: "wf-1" }]);
      expect(promo.scriptStops).toEqual(["run-1"]);
      expect(promo.sent).toEqual([
        {
          threadId: ROOT,
          text: STOPPED_NOTE,
          commandId: `command:umcode-orch:mode-enabled:${ROOT}:1`,
          mode: "queue",
        },
      ]);
      expect((yield* store.getPromotion(ROOT))?.state).toBe("notified");
      expect((yield* store.getOutbox(`command:umcode-orch:mode-enabled:${ROOT}:1`))?.state).toBe(
        "sent",
      );
      expect(barrierOver(ROOT)).toBeUndefined();
      expect(barrierOver(KID)).toBeUndefined();
    }).pipe(Effect.provide(env(promo)));
  },
);

it.effect("lists a thread still running after 120 seconds and never force-stops it", () => {
  const promo = world();
  promo.stuck.add(KID);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    const fiber = yield* Effect.forkChild(runPromotion(ROOT));
    yield* Deferred.await(promo.waited(KID));
    expect(promo.sent).toEqual([]);
    expect(barrierOver(ROOT)).toBe(ROOT);
    yield* TestClock.adjust("120 seconds");
    yield* Fiber.join(fiber);
    expect(promo.sent).toHaveLength(1);
    expect(promo.sent[0]!.text).toContain(`- still stopping after 120 s: ${link(KID)}`);
    expect(promo.running.has(KID)).toBe(true);
    expect(promo.stops).toHaveLength(1);
    expect((yield* store.getPromotion(ROOT))?.state).toBe("notified");
    expect(barrierOver(ROOT)).toBeUndefined();
  }).pipe(Effect.provide(env(promo)));
});

it.effect("lowers the barrier when the promotion is interrupted and leaves it stopping", () => {
  const promo = world();
  promo.stuck.add(KID);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    const fiber = yield* Effect.forkChild(runPromotion(ROOT));
    yield* Deferred.await(promo.waited(KID));
    expect(barrierOver(ROOT)).toBe(ROOT);
    yield* Fiber.interrupt(fiber);
    expect(barrierOver(ROOT)).toBeUndefined();
    expect((yield* store.getPromotion(ROOT))?.state).toBe("stopping");
    expect(promo.sent).toEqual([]);
  }).pipe(Effect.provide(env(promo)));
});

it.effect("sends no message and no turn when nothing was running, and keeps a passive note", () => {
  const promo = world({ rootRunning: false, kidRunning: false });
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect(promo.stops).toEqual([]);
    expect(promo.sent).toEqual([]);
    const row = yield* store.getPromotion(ROOT);
    expect(row?.state).toBe("pending_passive");
    expect(new TextEncoder().encode(row!.noteText!).length).toBeLessThanOrEqual(600);
    expect(row!.noteText).toBe(
      `Orchestration Mode was switched on at ${row!.createdAt}; nothing was running. Idle children you can resume with t3_thread_send:\n- ${link(KID)} "Title ${KID}"`,
    );
    expect(barrierOver(ROOT)).toBeUndefined();
    const notes = yield* forkOrchestrationNotes(ROOT);
    expect(notes.find((note) => note.key === PROMOTION_NOTE_KEY)?.text).toBe(row!.noteText);
    expect(
      (yield* forkOrchestrationNotes(KID)).some((note) => note.key === PROMOTION_NOTE_KEY),
    ).toBe(false);
  }).pipe(Effect.provide(env(promo)));
});

it.effect("hands the passive note over once the root's next run starts, then never again", () => {
  const promo = world({ rootRunning: false, kidRunning: false });
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  return Effect.scoped(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* promote(promo);
      yield* runPromotion(ROOT);
      const row = yield* store.getPromotion(ROOT);
      const changes = yield* Bus.subscribe;
      const events = yield* Queue.unbounded<unknown>();
      promo.events = events;
      yield* Layer.build(promotionLayer);
      const delivered = yield* Effect.forkChild(
        changes.pipe(
          Stream.filter((event) => event.type === "ops" && event.rootThreadId === ROOT),
          Stream.take(1),
          Stream.runDrain,
        ),
      );
      const before = DateTime.makeUnsafe(Date.parse(row!.updatedAt) - 60_000);
      const after = DateTime.makeUnsafe(Date.parse(row!.updatedAt) + 60_000);
      Queue.offerUnsafe(events, {
        type: "run.updated",
        threadId: ROOT,
        payload: { status: "running", requestedAt: before, startedAt: before },
      });
      Queue.offerUnsafe(events, {
        type: "run.updated",
        threadId: ROOT,
        payload: { status: "queued", requestedAt: after, startedAt: null },
      });
      Queue.offerUnsafe(events, {
        type: "run.updated",
        threadId: ROOT,
        payload: { status: "cancelled", requestedAt: after, startedAt: null },
      });
      Queue.offerUnsafe(events, {
        type: "run.updated",
        threadId: ROOT,
        payload: { status: "running", requestedAt: after, startedAt: after },
      });
      yield* Fiber.join(delivered);
      expect((yield* store.getPromotion(ROOT))?.state).toBe("delivered");
      expect(
        (yield* forkOrchestrationNotes(ROOT)).some((note) => note.key === PROMOTION_NOTE_KEY),
      ).toBe(false);
      expect(promo.sent).toEqual([]);
    }).pipe(Effect.provide(env(promo))),
  );
});

it.effect("leaves a settings edit on an enabled root without a promotion", () => {
  const promo = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    const tuned = yield* store.putModeWithPromotion(
      ROOT,
      { enabled: true, maxDepth: 2, source: "owner" },
      1,
    );
    expect(tuned.promotion).toBeNull();
    expect(tuned.mode.revision).toBe(2);
    expect((yield* store.getPromotion(ROOT))?.modeRevision).toBe(1);
  }).pipe(Effect.provide(env(promo)));
});

it.effect("resumes a stopping row at boot with its saved snapshot and sends one note", () => {
  const promo = world({ kidRunning: false });
  return Effect.scoped(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* promote(promo);
      const saved = snapshotJson({
        rootRunId: `run-${ROOT}`,
        agents: [
          {
            threadId: KID,
            title: "Saved title",
            roleSlug: null,
            depth: 1,
            taskId: null,
            ownerThreadId: ROOT,
            runId: null,
            kind: "subagent",
          },
        ],
      });
      expect(yield* store.savePromotionSnapshot(ROOT, saved)).toBe(true);
      expect(yield* store.savePromotionSnapshot(ROOT, "{}")).toBe(false);
      const changes = yield* Bus.subscribe;
      const done = yield* Effect.forkChild(
        changes.pipe(
          Stream.filter((event) => event.type === "ops" && event.rootThreadId === ROOT),
          Stream.take(1),
          Stream.runDrain,
        ),
      );
      yield* Layer.build(promotionLayer);
      yield* Fiber.join(done);
      expect(promo.stops.map((stop) => stop.commandId)).toEqual([`umcode-promote:${ROOT}:1`]);
      expect(promo.sent).toHaveLength(1);
      expect(promo.sent[0]!.text).toContain('"Saved title" (role none, depth 1');
      expect((yield* store.getPromotion(ROOT))?.snapshotJson).toBe(saved);
      yield* runPromotion(ROOT);
      expect(promo.sent).toHaveLength(1);
    }).pipe(Effect.provide(env(promo))),
  );
});

it.effect("redelivers a note whose send failed exactly once, under the same ids", () => {
  const promo = world();
  promo.sendFailures = 1;
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect(promo.sent).toEqual([]);
    expect((yield* store.getPromotion(ROOT))?.state).toBe("notified");
    yield* runPromotion(ROOT);
    yield* TestClock.adjust("10 minutes");
    yield* drain();
    yield* drain();
    expect(promo.sent.map((note) => note.commandId)).toEqual([
      `command:umcode-orch:mode-enabled:${ROOT}:1`,
    ]);
  }).pipe(Effect.provide(env(promo)));
});

it.effect("abandons the promotion of a deleted root and lowers the barrier", () => {
  const promo = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    promo.fake.threads.get(ROOT)!.deleted = true;
    yield* runPromotion(ROOT);
    expect(promo.stops).toEqual([]);
    expect(promo.sent).toEqual([]);
    expect((yield* store.getPromotion(ROOT))?.state).toBe("abandoned");
    expect(barrierOver(ROOT)).toBeUndefined();
  }).pipe(Effect.provide(env(promo)));
});

it.effect("abandons a notified promotion whose root disappears before the note lands", () => {
  const promo = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    const stopped = promo.stopTree.bind(promo);
    promo.stopTree = (id) => {
      stopped(id);
      promo.fake.threads.get(ROOT)!.deleted = true;
    };
    yield* runPromotion(ROOT);
    expect(promo.sent).toEqual([]);
    expect((yield* store.getPromotion(ROOT))?.state).toBe("abandoned");
  }).pipe(Effect.provide(env(promo)));
});

it.effect(
  "lowers the barrier when the first promotion read keeps failing, and a rerun recovers",
  () => {
    const promo = world();
    const fails = { left: 0 };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* promote(promo);
      fails.left = 4;
      const fiber = yield* Effect.forkChild(Effect.exit(runPromotion(ROOT)));
      yield* TestClock.adjust("10 seconds");
      const exit = yield* Fiber.join(fiber);
      expect(Exit.isFailure(exit)).toBe(true);
      expect(fails.left).toBe(0);
      expect(barrierOver(ROOT)).toBeUndefined();
      expect(promo.sent).toEqual([]);
      expect((yield* store.getPromotion(ROOT))?.state).toBe("stopping");
      yield* runPromotion(ROOT);
      expect((yield* store.getPromotion(ROOT))?.state).toBe("notified");
      expect(promo.sent).toHaveLength(1);
      expect(barrierOver(ROOT)).toBeUndefined();
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots([], flakyStore(fails)), promo.services)));
  },
);

const savedSnapshot = (over: Record<string, unknown>) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    expect(yield* store.savePromotionSnapshot(ROOT, snapshotJson(over))).toBe(true);
  });

const kidAgent = {
  threadId: KID,
  title: "Kid",
  roleSlug: null,
  depth: 1,
  taskId: "task-kid",
  ownerThreadId: ROOT,
  runId: null,
  kind: "subagent",
};

it.effect("never interrupts a newer root turn that started after the snapshot", () => {
  const promo = world({ kidRunning: false });
  promo.runIds.set(ROOT, "run-newer");
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  return Effect.gen(function* () {
    yield* promote(promo);
    yield* savedSnapshot({ rootRunId: "run-older", agents: [kidAgent] });
    yield* runPromotion(ROOT);
    expect(promo.stops).toEqual([]);
    expect(promo.cancels).toEqual([]);
    expect(promo.running.has(ROOT)).toBe(true);
    expect(promo.sent[0]!.text).not.toContain("still stopping");
    expect(promo.sent[0]!.text).toContain("I stopped the 1 agents running under this thread:");
  }).pipe(Effect.provide(env(promo)));
});

it.effect(
  "stops the captured root run and tasks only, never a task started after the snapshot",
  () => {
    const promo = world({ kidRunning: true });
    promo.fake.child(ROOT, "promo-newkid", "task-new");
    promo.running.add("promo-newkid");
    return Effect.gen(function* () {
      yield* promote(promo);
      yield* savedSnapshot({ rootRunId: `run-${ROOT}`, agents: [kidAgent] });
      yield* runPromotion(ROOT);
      expect(promo.stops.map((stop) => [stop.threadId, stop.stopDelegatedTasks])).toEqual([
        [ROOT, false],
      ]);
      expect(promo.cancels).toEqual([{ ownerThreadId: ROOT, taskId: "task-kid" }]);
      expect(promo.running.has("promo-newkid")).toBe(true);
      expect(
        promo.fake.threads.get(ROOT)!.tasks.find((task) => task.id === "task-new")!.status,
      ).toBe("running");
      expect(promo.running.has(KID)).toBe(false);
    }).pipe(Effect.provide(env(promo)));
  },
);

it.effect("stops a root-owned linked task when only that was running", () => {
  const promo = world({ rootRunning: false, kidRunning: false });
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  promo.linked.set(ROOT, [{ id: "linked-1", status: "running" }]);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect(promo.stops).toEqual([]);
    expect(promo.cancels).toEqual([{ ownerThreadId: ROOT, taskId: "linked-1" }]);
    expect(promo.sent).toHaveLength(1);
    expect(promo.sent[0]!.text).toContain("I stopped the 1 agents running under this thread:");
    expect(promo.sent[0]!.text).toMatch(/- \(linked task\) linked-1 of .*: stopped/);
    expect(promo.sent[0]!.text).not.toContain("still stopping");
    expect(JSON.parse((yield* store.getPromotion(ROOT))!.snapshotJson!)).toMatchObject({
      rootRunId: null,
      linked: [{ taskId: "linked-1", ownerThreadId: ROOT }],
    });
  }).pipe(Effect.provide(env(promo)));
});

it.effect("stops a linked task through the settled child thread that owns it", () => {
  const promo = world({ rootRunning: false, kidRunning: false });
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  promo.linked.set(KID, [{ id: "linked-nested", status: "running" }]);
  return Effect.gen(function* () {
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect(promo.cancels).toEqual([{ ownerThreadId: KID, taskId: "linked-nested" }]);
    expect(promo.linked.get(KID)![0]!.status).toBe("cancelled");
    expect(promo.sent[0]!.text).toMatch(/- \(linked task\) linked-nested of .*: stopped/);
    expect(promo.sent[0]!.text).not.toContain("still stopping");
  }).pipe(Effect.provide(env(promo)));
});

it.effect("lists a linked task that is still running only under still stopping", () => {
  const promo = world({ rootRunning: false, kidRunning: false });
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  promo.linked.set(ROOT, [{ id: "linked-1", status: "running" }]);
  promo.stuckTasks.add("linked-1");
  return Effect.gen(function* () {
    yield* promote(promo);
    yield* runPromotion(ROOT);
    const text = promo.sent[0]!.text;
    expect(text).toContain("- still stopping after 120 s: linked task linked-1");
    expect(text).not.toContain("(linked task)");
    expect(text.split("\n")[0]).toBe(
      "[Umcode] Orchestration Mode is on. I could not confirm that any agent stopped.",
    );
  }).pipe(Effect.provide(env(promo)));
});

const idleRootWithBackgroundNative = () => {
  const promo = world({ rootRunning: false, kidRunning: false });
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  promo.natives.set(ROOT, [
    {
      id: "bg-1",
      title: "Background build",
      driver: "claudeAgent",
      workflow: false,
      runId: "run-bg",
    },
  ]);
  return promo;
};

it.effect("stops a background native agent of an idle root and verifies it ended", () => {
  const promo = idleRootWithBackgroundNative();
  return Effect.gen(function* () {
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect(promo.stops).toEqual([]);
    expect(promo.nativeStops).toEqual([{ threadId: ROOT, runId: "run-bg", subagentId: "bg-1" }]);
    const text = promo.sent[0]!.text;
    expect(text).toContain("I stopped the 1 agents running under this thread:");
    expect(text).toContain('- (native claudeAgent) "Background build": can\'t be resumed');
    expect(text).not.toContain("still stopping");
  }).pipe(Effect.provide(env(promo)));
});

it.effect(
  "lists a background native agent that survives its stop only under still stopping",
  () => {
    const promo = idleRootWithBackgroundNative();
    promo.nativeStuck.add("bg-1");
    return Effect.gen(function* () {
      yield* promote(promo);
      yield* runPromotion(ROOT);
      expect(promo.nativeStops).toHaveLength(1);
      const text = promo.sent[0]!.text;
      expect(text).toContain('- still stopping after 120 s: native claudeAgent "Background build"');
      expect(text).not.toContain("(native claudeAgent)");
    }).pipe(Effect.provide(env(promo)));
  },
);

it.effect("claims no stopped thread when a replacement turn took the root before the stop", () => {
  const promo = world();
  promo.beforeStop = () => promo.runIds.set(ROOT, "run-replacement");
  return Effect.gen(function* () {
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect(promo.stops).toEqual([]);
    expect(promo.running.has(ROOT)).toBe(true);
    expect(promo.waiting.has(ROOT)).toBe(false);
    const text = promo.sent[0]!.text;
    expect(text).toContain("I stopped the 1 agents running under this thread:");
    expect(text).not.toContain("this thread and");
    expect(text).not.toContain("still stopping");
  }).pipe(Effect.provide(env(promo)));
});

it.effect(
  "stops a captured child's task alone and leaves work it started after the snapshot",
  () => {
    const promo = world({ rootRunning: false });
    promo.fake.child(KID, "promo-late", "task-late");
    promo.running.add("promo-late");
    promo.scriptsOf.set(KID, ["run-late"]);
    return Effect.gen(function* () {
      yield* promote(promo);
      yield* savedSnapshot({ agents: [{ ...kidAgent, runId: `run-${KID}` }] });
      yield* runPromotion(ROOT);
      expect(promo.cancels).toEqual([{ ownerThreadId: ROOT, taskId: "task-kid" }]);
      expect(promo.running.has(KID)).toBe(false);
      expect(promo.running.has("promo-late")).toBe(true);
      expect(promo.scriptStops).toEqual([]);
      expect(promo.fake.threads.get(KID)!.tasks[0]!.status).toBe("running");
    }).pipe(Effect.provide(env(promo)));
  },
);

it.effect("stops captured tasks deepest first", () => {
  const promo = world({ rootRunning: false });
  promo.fake.child(KID, "promo-deep", "task-deep");
  promo.running.add("promo-deep");
  return Effect.gen(function* () {
    yield* promote(promo);
    yield* savedSnapshot({
      agents: [
        kidAgent,
        {
          ...kidAgent,
          threadId: "promo-deep",
          depth: 2,
          taskId: "task-deep",
          ownerThreadId: KID,
        },
      ],
    });
    yield* runPromotion(ROOT);
    expect(promo.cancels).toEqual([
      { ownerThreadId: KID, taskId: "task-deep" },
      { ownerThreadId: ROOT, taskId: "task-kid" },
    ]);
  }).pipe(Effect.provide(env(promo)));
});

it.effect("reports a workflow whose stop was rejected as still stopping", () => {
  const promo = world();
  withActiveWork(promo);
  promo.failWorkflowStop = true;
  return Effect.gen(function* () {
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect(promo.workflowStops).toEqual([{ threadId: KID, subagentId: "wf-1" }]);
    const text = promo.sent[0]!.text;
    expect(text).toContain('- still stopping after 120 s: workflow "Deep research"');
    expect(text).not.toContain("(native claudeAgent Workflow)");
    expect(text).toContain("I stopped this thread and the 2 agents running under it:");
    expect(text).toContain("- (script) run run-1: stopped");
  }).pipe(Effect.provide(env(promo)));
});

it.effect("reports a thread whose stop was rejected and one whose wait failed", () => {
  const promo = world();
  return Effect.gen(function* () {
    yield* promote(promo);
    const dispatch = ThreadManagementService.ThreadManagementService;
    const failing = Layer.mock(dispatch)({
      getThreadShell: (id) => Effect.succeed(promo.fake.shellOf(id)),
      listAppOwnedChildThreadIds: () => Effect.succeed([]),
      getThreadRecords: () =>
        Effect.succeed({
          thread: { title: "t" },
          runs: [
            {
              id: "run-1",
              status: "running",
              requestedAt: DateTime.makeUnsafe("2026-12-06T00:00:00.000Z"),
              startedAt: DateTime.makeUnsafe("2026-12-06T00:00:00.000Z"),
            },
          ],
          subagents: [],
        } as never),
      hasReceipt: () => Effect.succeed(false),
      dispatch: () => Effect.fail({ message: "rejected" } as never),
      waitForThread: () => Effect.fail({ message: "wait failed" } as never),
      sendToThread: (input) =>
        Effect.sync(() => {
          promo.sent.push({
            threadId: input.threadId,
            text: input.text,
            commandId: input.commandId,
            mode: input.mode ?? "auto",
          });
          return { delivery: "started" } as never;
        }),
    });
    yield* runPromotion(ROOT).pipe(Effect.provide(failing));
    expect(promo.sent[0]!.text).toContain(`- still stopping after 120 s: ${link(ROOT)}`);
    expect(promo.sent[0]!.text.split("\n")[0]).toBe(
      "[Umcode] Orchestration Mode is on. I could not confirm that any agent stopped.",
    );
  }).pipe(Effect.provide(env(promo)));
});

const bootedPassive = (status: string, startedAt: boolean, requestedBefore = false) => {
  const promo = world({ rootRunning: false, kidRunning: false });
  promo.fake.threads.get(ROOT)!.tasks[0]!.status = "completed";
  return Effect.scoped(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* promote(promo);
      yield* runPromotion(ROOT);
      const row = yield* store.getPromotion(ROOT);
      promo.runsOf.set(ROOT, [
        {
          id: "run-later",
          status,
          requestedAt: DateTime.makeUnsafe(
            Date.parse(row!.updatedAt) + (requestedBefore ? -60_000 : 60_000),
          ),
          startedAt: startedAt ? DateTime.makeUnsafe(Date.parse(row!.updatedAt) + 61_000) : null,
        },
      ]);
      promo.events = yield* Queue.unbounded<unknown>();
      yield* Layer.build(promotionLayer);
      yield* Deferred.await(promo.streamed);
      return (yield* store.getPromotion(ROOT))?.state;
    }).pipe(Effect.provide(env(promo))),
  );
};

it.effect("keeps the passive note at boot when the root only has a queued run", () =>
  Effect.gen(function* () {
    expect(yield* bootedPassive("queued", false)).toBe("pending_passive");
  }),
);

it.effect("keeps the passive note at boot when the root's only run was cancelled unstarted", () =>
  Effect.gen(function* () {
    expect(yield* bootedPassive("cancelled", false)).toBe("pending_passive");
  }),
);

it.effect("hands over the passive note at boot when the root's run has started", () =>
  Effect.gen(function* () {
    expect(yield* bootedPassive("running", true)).toBe("delivered");
  }),
);

it.effect("hands over the passive note when a run queued before it started after it", () =>
  Effect.gen(function* () {
    expect(yield* bootedPassive("running", true, true)).toBe("delivered");
  }),
);

it.effect("abandons the promotion when its note is abandoned in the outbox", () => {
  const promo = world();
  promo.sendFailures = 1;
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* promote(promo);
    yield* runPromotion(ROOT);
    expect((yield* store.getPromotion(ROOT))?.state).toBe("notified");
    promo.fake.threads.get(ROOT)!.deleted = true;
    yield* TestClock.adjust("10 minutes");
    yield* drain();
    expect((yield* store.getOutbox(`command:umcode-orch:mode-enabled:${ROOT}:1`))?.state).toBe(
      "abandoned",
    );
    expect((yield* store.getPromotion(ROOT))?.state).toBe("abandoned");
  }).pipe(Effect.provide(env(promo)));
});
