import {
  CommandId,
  isOrchestrationV2WorkActive,
  NodeId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { isActiveRun } from "../../orchestration-v2/CommandPolicy.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { lowerBarrier, raiseBarrier } from "./admission.ts";
import * as Bus from "./bus.ts";
import { collect } from "./cancel.ts";
import { linkOf, resetPassivePromotionNotes, setPassivePromotionNote } from "./context.ts";
import { PROMOTION_NOTE_KEY, promotionPassiveNote, promotionStoppedNote } from "./instructions.ts";
import { deliver } from "./outbox.ts";
import { OrchStore, type OutboxInput, type PromotionRow } from "./store.ts";

const SETTLE_SECONDS = 120;
const STOP_REASON = "Orchestration Mode enabled";
const IDLE_LIST_LIMIT = 12;
const RETRIES = 3;
const STARTED = new Set(["running", "waiting", "completed", "failed", "interrupted", "cancelled"]);

const PromotionSnapshot = Schema.Struct({
  rootRunning: Schema.Boolean,
  agents: Schema.Array(
    Schema.Struct({
      threadId: Schema.String,
      title: Schema.String,
      roleSlug: Schema.NullOr(Schema.String),
      depth: Schema.Int,
      taskId: Schema.NullOr(Schema.String),
      kind: Schema.String,
    }),
  ),
  idle: Schema.Array(Schema.Struct({ threadId: Schema.String, title: Schema.String })),
  natives: Schema.Array(
    Schema.Struct({
      ownerThreadId: Schema.String,
      subagentId: Schema.String,
      title: Schema.String,
      driver: Schema.String,
      isWorkflow: Schema.Boolean,
    }),
  ),
  scripts: Schema.Array(Schema.Struct({ runId: Schema.String })),
});
type PromotionSnapshot = typeof PromotionSnapshot.Type;

const encodeSnapshot = Schema.encodeEffect(Schema.fromJsonString(PromotionSnapshot));
const decodeSnapshot = Schema.decodeUnknownEffect(Schema.fromJsonString(PromotionSnapshot));

export const promotionBarrierToken = (rootThreadId: string): string => `promote:${rootThreadId}`;

const kicked = new Set<string>();
let wake: (() => void) | undefined;

/** Asks the promotion daemon to run a root's stop-and-notify; a root kicked before the daemon is up is picked up at its start. */
export const kickPromotion = (rootThreadId: string): void => {
  kicked.add(rootThreadId);
  wake?.();
};

/** Roots whose passive note still waits for the owner's next prompt, with when it was stored. */
const passive = new Map<string, string>();

export const resetPromotionForTests = (): void => {
  kicked.clear();
  passive.clear();
  resetPassivePromotionNotes();
};

const publishPromotion = (rootThreadId: string): void =>
  Bus.publish({ type: "ops", rootThreadId, sections: ["mode", "tree", "summary"] });

const holdPassive = (row: PromotionRow, text: string): void => {
  passive.set(row.rootThreadId, row.updatedAt);
  setPassivePromotionNote(row.rootThreadId, {
    key: PROMOTION_NOTE_KEY,
    text,
    updatedAt: row.createdAt,
  });
};

const releasePassive = (rootThreadId: string): void => {
  passive.delete(rootThreadId);
  setPassivePromotionNote(rootThreadId, undefined);
};

const takeSnapshot = Effect.fn("OrchPromotion.snapshot")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const collected = yield* collect(
    { store, threads, jobs, workflows: undefined, receipts: undefined },
    rootThreadId,
  );
  const taskByChild = new Map<string, string>();
  for (const [taskId, task] of collected.tasks) {
    if (task.childThreadId !== null) taskByChild.set(task.childThreadId, taskId);
  }
  let rootRunning = false;
  const agents: Array<PromotionSnapshot["agents"][number]> = [];
  const idle: Array<PromotionSnapshot["idle"][number]> = [];
  const natives: Array<PromotionSnapshot["natives"][number]> = [];
  for (const threadId of collected.threads.keys()) {
    const records = yield* threads.getThreadRecords(ThreadId.make(threadId), ["runs", "subagents"]);
    const running = records.runs.some(isActiveRun);
    for (const task of records.subagents) {
      if (task.origin !== "provider_native" || !isOrchestrationV2WorkActive(task.status)) continue;
      natives.push({
        ownerThreadId: threadId,
        subagentId: task.id,
        title: task.title ?? task.id,
        driver: task.driver,
        isWorkflow: task.driver === "claudeAgent" && task.workflow !== undefined,
      });
    }
    if (threadId === rootThreadId) {
      rootRunning = running;
      continue;
    }
    const member = yield* store.getMember(threadId);
    const title = records.thread.title ?? threadId;
    if (running || taskByChild.has(threadId)) {
      agents.push({
        threadId,
        title,
        roleSlug: member?.roleSlug ?? null,
        depth: member?.depth ?? 1,
        taskId: member?.taskId ?? taskByChild.get(threadId) ?? null,
        kind: member?.kind ?? "subagent",
      });
    } else if (member?.kind === "subagent") {
      idle.push({ threadId, title });
    }
  }
  agents.sort((a, b) => a.depth - b.depth || (a.threadId < b.threadId ? -1 : 1));
  return {
    rootRunning,
    agents,
    idle: idle.slice(0, IDLE_LIST_LIMIT),
    natives,
    scripts: [...collected.jobs.keys()].map((runId) => ({ runId })),
  } satisfies PromotionSnapshot;
});

const snapshotOf = Effect.fn("OrchPromotion.snapshotOf")(function* (row: PromotionRow) {
  const store = yield* OrchStore;
  if (row.snapshotJson !== null) return yield* decodeSnapshot(row.snapshotJson);
  const taken = yield* takeSnapshot(row.rootThreadId);
  if (yield* store.savePromotionSnapshot(row.rootThreadId, yield* encodeSnapshot(taken))) {
    return taken;
  }
  const stored = yield* store.getPromotion(row.rootThreadId);
  return stored?.snapshotJson == null ? taken : yield* decodeSnapshot(stored.snapshotJson);
});

const warn = (what: string) => (error: unknown) =>
  Effect.logWarning(`Promotion: ${what}`, {
    message:
      typeof error === "object" && error !== null && "message" in error
        ? String((error as { readonly message: unknown }).message)
        : String(error),
  });

const stopEverything = Effect.fn("OrchPromotion.stop")(function* (
  row: PromotionRow,
  snapshot: PromotionSnapshot,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const workflows = Option.getOrUndefined(yield* Effect.serviceOption(Workflows.Workflows));
  if (workflows !== undefined) {
    for (const script of snapshot.scripts) {
      yield* workflows
        .cancel(script.runId, STOP_REASON)
        .pipe(Effect.catch(warn(`could not stop script ${script.runId}`)));
    }
  }
  yield* threads
    .dispatch({
      type: "thread.stop",
      commandId: CommandId.make(row.stopCommandId),
      threadId: ThreadId.make(row.rootThreadId),
      reason: STOP_REASON,
    })
    .pipe(Effect.catch(warn("could not stop the thread")));
  for (const native of snapshot.natives) {
    if (!native.isWorkflow) continue;
    yield* threads
      .stopWorkflow({
        threadId: ThreadId.make(native.ownerThreadId),
        subagentId: NodeId.make(native.subagentId),
      })
      .pipe(Effect.catch(warn(`could not stop workflow ${native.subagentId}`)));
  }
});

/** Threads still running after the bound; each wait is bounded by the same deadline, so a stuck thread never holds the rest. */
const settle = Effect.fn("OrchPromotion.settle")(function* (threadIds: ReadonlyArray<string>) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const settled = new Set<string>();
  yield* Effect.forEach(
    threadIds,
    (threadId) =>
      Effect.gen(function* () {
        const shell = yield* threads.getThreadShell(ThreadId.make(threadId));
        if (shell === null || shell.deletedAt !== null) return true;
        const waited = yield* threads.waitForThread({
          projectId: shell.projectId,
          threadId: ThreadId.make(threadId),
          timeoutMs: SETTLE_SECONDS * 1000,
        });
        return !waited.timedOut;
      }).pipe(
        Effect.orElseSucceed(() => true),
        Effect.tap((done) => Effect.sync(() => void (done && settled.add(threadId)))),
      ),
    { concurrency: "unbounded", discard: true },
  ).pipe(Effect.timeoutOption(Duration.seconds(SETTLE_SECONDS)));
  return threadIds.filter((threadId) => !settled.has(threadId));
});

const modeEnabledNote = (row: PromotionRow, text: string): OutboxInput => {
  const stable = `${encodeURIComponent(row.rootThreadId)}:${row.modeRevision}`;
  return {
    commandId: `command:umcode-orch:mode-enabled:${stable}`,
    messageId: `message:umcode-orch:mode-enabled:${stable}`,
    threadId: row.rootThreadId,
    kind: "mode_enabled",
    dedupeKey: `mode_enabled:${row.rootThreadId}:${row.modeRevision}`,
    text,
    createdBy: "agent",
  };
};

/** Returns the note to deliver once the barrier is down, or null when nothing is to be sent. */
const settleRoot = Effect.fn("OrchPromotion.settleRoot")(function* (row: PromotionRow) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const rootId = ThreadId.make(row.rootThreadId);
  const shell = yield* threads.getThreadShell(rootId);
  if (shell === null || shell.deletedAt !== null) {
    yield* store.markPromotionAbandoned(row.rootThreadId);
    return null;
  }
  const snapshot = yield* snapshotOf(row);
  const nothingRunning =
    !snapshot.rootRunning &&
    snapshot.agents.length === 0 &&
    snapshot.natives.length === 0 &&
    snapshot.scripts.length === 0;
  if (nothingRunning) {
    const text = promotionPassiveNote({
      at: row.createdAt,
      idle: snapshot.idle.map((child) => ({ link: linkOf(child.threadId), title: child.title })),
    });
    if (yield* store.markPromotionPendingPassive(row.rootThreadId, text)) {
      const stored = yield* store.getPromotion(row.rootThreadId);
      if (stored !== null) holdPassive(stored, text);
    }
    return null;
  }
  yield* stopEverything(row, snapshot);
  const active = [
    ...(snapshot.rootRunning ? [row.rootThreadId] : []),
    ...snapshot.agents.map((agent) => agent.threadId),
  ];
  const stillStopping = yield* settle(active);
  const text = promotionStoppedNote({
    rootStopped: snapshot.rootRunning,
    agents: snapshot.agents.map((agent) => ({ ...agent, link: linkOf(agent.threadId) })),
    natives: snapshot.natives,
    scripts: snapshot.scripts,
    stillStopping: stillStopping.map(linkOf),
    settleSeconds: SETTLE_SECONDS,
  });
  return yield* store.notifyPromotion(row.rootThreadId, modeEnabledNote(row, text));
});

const retried = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.retry({
      times: RETRIES,
      schedule: Schedule.exponential(Duration.seconds(1)),
    }),
  );

/** One promotion from `stopping` to its end state; the barrier is always lowered before the note is sent, and on failure or interruption. */
export const runPromotion = Effect.fn("OrchPromotion.run")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const row = yield* store.getPromotion(rootThreadId);
  if (row === null || row.state !== "stopping") return;
  const token = promotionBarrierToken(rootThreadId);
  const note = yield* Effect.acquireUseRelease(
    Effect.sync(() => raiseBarrier([rootThreadId], token)),
    () => retried(settleRoot(row)),
    () =>
      Effect.sync(() => {
        lowerBarrier([rootThreadId], token);
        publishPromotion(rootThreadId);
      }),
  );
  if (note === null) return;
  const sent = yield* deliver(note);
  if (sent?.state === "abandoned") yield* store.markPromotionAbandoned(rootThreadId);
});

const startedAfter = (event: OrchestrationV2DomainEvent): string | undefined => {
  if (event.type !== "run.updated" && event.type !== "run.created") return undefined;
  const since = passive.get(event.threadId);
  if (since === undefined || !STARTED.has(event.payload.status)) return undefined;
  return DateTime.toEpochMillis(event.payload.requestedAt) >= Date.parse(since)
    ? event.threadId
    : undefined;
};

const deliverPassive = Effect.fn("OrchPromotion.deliverPassive")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  releasePassive(rootThreadId);
  if (yield* store.markPromotionDelivered(rootThreadId)) publishPromotion(rootThreadId);
});

/** Loads the passive notes the store still owes, and settles the ones whose root has run since. */
const bootPassive = Effect.fn("OrchPromotion.bootPassive")(function* () {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  for (const row of yield* store.listPendingPassivePromotions()) {
    if (row.noteText === null) continue;
    holdPassive(row, row.noteText);
    const records = yield* threads
      .getThreadRecords(ThreadId.make(row.rootThreadId), ["runs"])
      .pipe(Effect.option);
    const since = Date.parse(row.updatedAt);
    if (
      Option.isSome(records) &&
      records.value.runs.some((run) => DateTime.toEpochMillis(run.requestedAt) >= since)
    ) {
      yield* deliverPassive(row.rootThreadId);
    }
  }
});

const watchRuns = Effect.gen(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  yield* threads.streamDomainEvents.pipe(
    Stream.runForEach((event) => {
      const root = startedAfter(event);
      return root === undefined ? Effect.void : deliverPassive(root);
    }),
  );
}).pipe(
  Effect.retry({
    schedule: Schedule.exponential(Duration.seconds(1)).pipe(
      Schedule.modifyDelay(({ duration }) =>
        Effect.succeed(Duration.min(duration, Duration.seconds(30))),
      ),
    ),
  }),
);

/** Resumes every `stopping` promotion at start, then runs each root that is kicked, one fiber per root. */
export const promotionLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        wake = undefined;
      }),
    );
    yield* forkParked(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* bootPassive().pipe(Effect.catch(warn("could not load the passive notes")));
        for (const row of yield* store
          .listStoppingPromotions()
          .pipe(Effect.orElseSucceed(() => []))) {
          raiseBarrier([row.rootThreadId], promotionBarrierToken(row.rootThreadId));
          kicked.add(row.rootThreadId);
        }
        yield* Effect.forkScoped(watchRuns.pipe(Effect.ignore));
        const running = new Set<string>();
        return yield* Effect.forever(
          Effect.gen(function* () {
            if (kicked.size === 0) {
              yield* Effect.callback<void>((resume) => {
                wake = () => {
                  wake = undefined;
                  resume(Effect.void);
                };
                if (kicked.size > 0) wake();
              });
            }
            for (const rootThreadId of kicked) {
              kicked.delete(rootThreadId);
              if (running.has(rootThreadId)) continue;
              running.add(rootThreadId);
              yield* Effect.forkScoped(
                runPromotion(rootThreadId).pipe(
                  Effect.catchCause((cause) =>
                    Effect.logWarning("Promotion failed; it resumes at the next start.", {
                      rootThreadId,
                      cause,
                    }),
                  ),
                  Effect.ensuring(Effect.sync(() => void running.delete(rootThreadId))),
                ),
              );
            }
          }),
        );
      }),
    );
  }),
);
