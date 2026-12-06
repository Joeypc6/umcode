import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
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
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";
import { raiseBarrier } from "./admission.ts";

const ROOT = "promo-root";
const KID = "promo-kid";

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
  }> = [];
  readonly workflowStops: Array<{ readonly threadId: string; readonly subagentId: string }> = [];
  readonly scriptStops: Array<string> = [];
  readonly sent: Array<SentNote> = [];
  readonly gates = new Map<string, Deferred.Deferred<void>>();
  readonly waiting = new Map<string, Deferred.Deferred<void>>();
  events: Queue.Queue<unknown> | undefined;
  sendFailures = 0;
  scripts: ReadonlyArray<string> = [];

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

  stopTree(id: string) {
    for (const thread of this.fake.threads.values()) {
      if (thread.id !== id && thread.parent !== id) continue;
      if (this.stuck.has(thread.id)) continue;
      this.running.delete(thread.id);
      for (const task of thread.tasks) task.status = "cancelled";
      Deferred.doneUnsafe(this.gate(thread.id), Effect.void);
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
            runs: world.running.has(id)
              ? [
                  {
                    id: `run-${id}`,
                    status: "running",
                    requestedAt: DateTime.makeUnsafe("2026-12-06T00:00:00.000Z"),
                  },
                ]
              : [],
            subagents: [
              ...(thread?.tasks ?? []).map((task) => ({
                id: task.id,
                origin: "app_owned",
                status: task.status,
                title: task.id,
                childThreadId: task.childThreadId,
              })),
              ...(world.natives.get(id) ?? []).map((native) => ({
                id: native.id,
                origin: "provider_native",
                status: "running",
                title: native.title,
                driver: native.driver,
                ...(native.workflow ? { workflow: {} } : {}),
              })),
            ],
          } as never);
        },
        dispatch: (command) =>
          Effect.sync(() => {
            if (command.type === "thread.stop") {
              world.stops.push({
                commandId: command.commandId,
                threadId: command.threadId,
                reason: command.reason,
                barrier: barrierOver(command.threadId),
              });
              world.stopTree(command.threadId);
            }
            return {} as never;
          }),
        stopWorkflow: (input) => Effect.sync(() => void world.workflowStops.push(input)),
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
        streamDomainEvents: Stream.suspend(() =>
          world.events === undefined ? Stream.never : Stream.fromQueue(world.events),
        ) as never,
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
            id === ROOT
              ? (world.scripts.map((runId) => ({
                  runId,
                  state: "running",
                  callerThreadId: ROOT,
                  payloadJson: "{}",
                })) as never)
              : [],
          ),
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
const promote = Effect.fn("promote")(function* () {
  resetPromotionForTests();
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

const STOPPED_NOTE = [
  "[Umcode] Orchestration Mode is on. I stopped this thread and the 3 agents running under it:",
  `- thread ${KID} "Title ${KID}" (role reviewer, depth 1, taskId task-kid); resume with t3_thread_send on it`,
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
      const row = yield* promote();
      expect(row).toMatchObject({ state: "stopping", stopCommandId: `umcode-promote:${ROOT}:1` });
      yield* runPromotion(ROOT);
      expect(promo.stops).toEqual([
        {
          commandId: `umcode-promote:${ROOT}:1`,
          threadId: ROOT,
          reason: "Orchestration Mode enabled",
          barrier: ROOT,
        },
      ]);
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
    yield* promote();
    const fiber = yield* Effect.forkChild(runPromotion(ROOT));
    yield* Deferred.await(promo.waited(KID));
    expect(promo.sent).toEqual([]);
    expect(barrierOver(ROOT)).toBe(ROOT);
    yield* TestClock.adjust("120 seconds");
    yield* Fiber.join(fiber);
    expect(promo.sent).toHaveLength(1);
    expect(promo.sent[0]!.text).toContain(`- still stopping after 120 s: thread ${KID}`);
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
    yield* promote();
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
    yield* promote();
    yield* runPromotion(ROOT);
    expect(promo.stops).toEqual([]);
    expect(promo.sent).toEqual([]);
    const row = yield* store.getPromotion(ROOT);
    expect(row?.state).toBe("pending_passive");
    expect(new TextEncoder().encode(row!.noteText!).length).toBeLessThanOrEqual(600);
    expect(row!.noteText).toBe(
      `Orchestration Mode was switched on at ${row!.createdAt}; nothing was running. Idle children you can resume with t3_thread_send:\n- thread ${KID} "Title ${KID}"`,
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
      yield* promote();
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
        payload: { status: "running", requestedAt: before },
      });
      Queue.offerUnsafe(events, {
        type: "run.updated",
        threadId: ROOT,
        payload: { status: "queued", requestedAt: after },
      });
      Queue.offerUnsafe(events, {
        type: "run.updated",
        threadId: ROOT,
        payload: { status: "running", requestedAt: after },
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
    yield* promote();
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
  const promo = world({ rootRunning: false, kidRunning: false });
  return Effect.scoped(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* promote();
      const saved = JSON.stringify({
        rootRunning: true,
        agents: [
          {
            threadId: KID,
            title: "Saved title",
            roleSlug: null,
            depth: 1,
            taskId: null,
            kind: "subagent",
          },
        ],
        idle: [],
        natives: [],
        scripts: [],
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
    yield* promote();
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
    yield* promote();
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
    yield* promote();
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
