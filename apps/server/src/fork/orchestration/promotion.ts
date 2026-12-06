import {
  CommandId,
  isOrchestrationV2WorkActive,
  NodeId,
  RunId,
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
import { cancelTaskAsThread, collect } from "./cancel.ts";
import { linkOf, resetPassivePromotionNotes, setPassivePromotionNote } from "./context.ts";
import { PROMOTION_NOTE_KEY, promotionPassiveNote, promotionStoppedNote } from "./instructions.ts";
import { deliver } from "./outbox.ts";
import { OrchStore, type OutboxInput, type PromotionRow } from "./store.ts";

const SETTLE_SECONDS = 120;
const STOP_REASON = "Orchestration Mode enabled";
const IDLE_LIST_LIMIT = 12;
const RETRIES = 3;
const RECOVERY_DELAY = Duration.seconds(30);
const RECOVERY_RETRIES = 5;
const STARTED = new Set(["running", "waiting", "completed", "failed", "interrupted", "cancelled"]);

const PromotionSnapshot = Schema.Struct({
  rootRunId: Schema.NullOr(Schema.String),
  agents: Schema.Array(
    Schema.Struct({
      threadId: Schema.String,
      title: Schema.String,
      roleSlug: Schema.NullOr(Schema.String),
      depth: Schema.Int,
      taskId: Schema.NullOr(Schema.String),
      ownerThreadId: Schema.String,
      runId: Schema.NullOr(Schema.String),
      kind: Schema.String,
    }),
  ),
  linked: Schema.Array(Schema.Struct({ taskId: Schema.String, ownerThreadId: Schema.String })),
  idle: Schema.Array(Schema.Struct({ threadId: Schema.String, title: Schema.String })),
  natives: Schema.Array(
    Schema.Struct({
      ownerThreadId: Schema.String,
      subagentId: Schema.String,
      runId: Schema.NullOr(Schema.String),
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
  let rootRunId: string | null = null;
  const agents: Array<PromotionSnapshot["agents"][number]> = [];
  const idle: Array<PromotionSnapshot["idle"][number]> = [];
  const natives: Array<PromotionSnapshot["natives"][number]> = [];
  for (const threadId of collected.threads.keys()) {
    const records = yield* threads.getThreadRecords(ThreadId.make(threadId), ["runs", "subagents"]);
    const activeRun = records.runs.find(isActiveRun);
    const running = activeRun !== undefined;
    for (const task of records.subagents) {
      if (task.origin !== "provider_native" || !isOrchestrationV2WorkActive(task.status)) continue;
      natives.push({
        ownerThreadId: threadId,
        subagentId: task.id,
        runId: task.runId ?? null,
        title: task.title ?? task.id,
        driver: task.driver,
        isWorkflow: task.driver === "claudeAgent" && task.workflow !== undefined,
      });
    }
    if (threadId === rootThreadId) {
      rootRunId = activeRun?.id ?? null;
      continue;
    }
    const member = yield* store.getMember(threadId);
    const title = records.thread.title ?? threadId;
    if (running || taskByChild.has(threadId)) {
      const taskId = member?.taskId ?? taskByChild.get(threadId) ?? null;
      agents.push({
        threadId,
        title,
        roleSlug: member?.roleSlug ?? null,
        depth: member?.depth ?? 1,
        taskId,
        ownerThreadId:
          (taskId === null ? undefined : collected.tasks.get(taskId)?.ownerThreadId) ??
          member?.parentThreadId ??
          rootThreadId,
        runId: activeRun?.id ?? null,
        kind: member?.kind ?? "subagent",
      });
    } else if (member?.kind === "subagent") {
      idle.push({ threadId, title });
    }
  }
  agents.sort((a, b) => a.depth - b.depth || (a.threadId < b.threadId ? -1 : 1));
  return {
    rootRunId,
    agents,
    linked: [...collected.linked.values()],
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

const taskActive = Effect.fn("OrchPromotion.taskActive")(function* (
  ownerThreadId: string,
  taskId: string,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const records = yield* threads.getThreadRecords(ThreadId.make(ownerThreadId), ["subagents"], {
    subagentIds: [NodeId.make(taskId)],
  });
  return records.subagents.some(
    (task) => task.id === taskId && isOrchestrationV2WorkActive(task.status),
  );
});

/** Stops that failed or have not settled, keyed by item so a retry or a later check never lists one twice. */
type StillStopping = Map<string, string>;

const threadKey = (threadId: string) => `thread:${threadId}`;
const linkedKey = (taskId: string) => `linked:${taskId}`;
const workflowKey = (subagentId: string) => `workflow:${subagentId}`;
const nativeKey = (subagentId: string) => `native:${subagentId}`;
const scriptKey = (runId: string) => `script:${runId}`;
const oneLineTitle = (title: string) => title.replace(/\s+/g, " ").trim().slice(0, 60);

const stopEverything = Effect.fn("OrchPromotion.stop")(function* (
  row: PromotionRow,
  snapshot: PromotionSnapshot,
  still: StillStopping,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const workflows = Option.getOrUndefined(yield* Effect.serviceOption(Workflows.Workflows));
  const failed = (key: string, label: string, what: string) => (error: unknown) =>
    warn(what)(error).pipe(Effect.andThen(Effect.sync(() => void still.set(key, label))));
  for (const script of snapshot.scripts) {
    const key = scriptKey(script.runId);
    const label = `script run ${script.runId}`;
    yield* workflows === undefined
      ? Effect.sync(() => void still.set(key, label))
      : workflows
          .cancel(script.runId, STOP_REASON)
          .pipe(Effect.catch(failed(key, label, `could not stop script ${script.runId}`)));
  }
  const stopTask = (taskId: string, ownerThreadId: string, key: string, label: string) =>
    taskActive(ownerThreadId, taskId).pipe(
      Effect.flatMap((active) =>
        active
          ? cancelTaskAsThread(
              ownerThreadId,
              { taskId: NodeId.make(taskId), reason: STOP_REASON },
              { stopDescendants: false },
            ).pipe(
              Effect.asVoid,
              Effect.catch((error) =>
                taskActive(ownerThreadId, taskId).pipe(
                  Effect.orElseSucceed(() => true),
                  Effect.flatMap((remains) =>
                    remains
                      ? failed(key, label, `could not stop task ${taskId}`)(error)
                      : Effect.void,
                  ),
                ),
              ),
            )
          : Effect.void,
      ),
      Effect.catch(failed(key, label, `could not read task ${taskId}`)),
    );
  let rootStopped = false;
  if (snapshot.rootRunId !== null) {
    yield* threads
      .dispatch({
        type: "thread.stop",
        commandId: CommandId.make(row.stopCommandId),
        threadId: ThreadId.make(row.rootThreadId),
        reason: STOP_REASON,
        expectedRunId: RunId.make(snapshot.rootRunId),
        stopDelegatedTasks: false,
      })
      .pipe(
        // A Stop that found another run on the thread commits nothing, so only events prove it.
        Effect.map((result) => void (rootStopped = result.storedEvents.length > 0)),
        Effect.catch(
          failed(
            threadKey(row.rootThreadId),
            linkOf(row.rootThreadId),
            "could not stop the thread",
          ),
        ),
      );
  }
  for (const linked of snapshot.linked) {
    yield* stopTask(
      linked.taskId,
      linked.ownerThreadId,
      linkedKey(linked.taskId),
      `linked task ${linked.taskId}`,
    );
  }
  for (const native of snapshot.natives) {
    const key = native.isWorkflow ? workflowKey(native.subagentId) : nativeKey(native.subagentId);
    const title = oneLineTitle(native.title);
    const label = native.isWorkflow ? `workflow "${title}"` : `native ${native.driver} "${title}"`;
    const what = `could not stop native agent ${native.subagentId}`;
    yield* native.isWorkflow
      ? threads
          .stopWorkflow({
            threadId: ThreadId.make(native.ownerThreadId),
            subagentId: NodeId.make(native.subagentId),
          })
          .pipe(Effect.catch(failed(key, label, what)))
      : taskActive(native.ownerThreadId, native.subagentId).pipe(
          Effect.flatMap((active) =>
            !active
              ? Effect.void
              : native.runId === null
                ? Effect.sync(() => void still.set(key, label))
                : threads.dispatch({
                    type: "subagent.stop",
                    commandId: CommandId.make(`${row.stopCommandId}:native:${native.subagentId}`),
                    threadId: ThreadId.make(native.ownerThreadId),
                    runId: RunId.make(native.runId),
                    subagentId: NodeId.make(native.subagentId),
                  }),
          ),
          Effect.asVoid,
          Effect.catch(failed(key, label, what)),
        );
  }
  for (const agent of snapshot.agents.toReversed()) {
    if (agent.taskId === null) continue;
    yield* stopTask(
      agent.taskId,
      agent.ownerThreadId,
      threadKey(agent.threadId),
      linkOf(agent.threadId),
    );
  }
  return { rootStopped };
});

interface SettleTarget {
  readonly threadId: string;
  readonly runId: string | null;
}

/** Threads still running after the bound, or whose wait failed; each wait shares the deadline, so a stuck thread never holds the rest. */
const settle = Effect.fn("OrchPromotion.settle")(function* (targets: ReadonlyArray<SettleTarget>) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const settled = new Set<string>();
  yield* Effect.forEach(
    targets,
    ({ threadId, runId }) =>
      Effect.gen(function* () {
        const shell = yield* threads.getThreadShell(ThreadId.make(threadId));
        if (shell === null || shell.deletedAt !== null) return true;
        const waited = yield* threads.waitForThread({
          projectId: shell.projectId,
          threadId: ThreadId.make(threadId),
          ...(runId === null ? {} : { runId: RunId.make(runId) }),
          timeoutMs: SETTLE_SECONDS * 1000,
        });
        return !waited.timedOut;
      }).pipe(
        Effect.orElseSucceed(() => false),
        Effect.tap((done) => Effect.sync(() => void (done && settled.add(threadId)))),
      ),
    { concurrency: "unbounded", discard: true },
  ).pipe(Effect.timeoutOption(Duration.seconds(SETTLE_SECONDS)));
  return targets.map((target) => target.threadId).filter((threadId) => !settled.has(threadId));
});

/** What is still running once the threads settled; a failed read counts as still running. */
const verifyStopped = Effect.fn("OrchPromotion.verify")(function* (
  snapshot: PromotionSnapshot,
  still: StillStopping,
) {
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  for (const native of snapshot.natives) {
    const key = native.isWorkflow ? workflowKey(native.subagentId) : nativeKey(native.subagentId);
    if (still.has(key)) continue;
    const active = yield* taskActive(native.ownerThreadId, native.subagentId).pipe(
      Effect.orElseSucceed(() => true),
    );
    if (active) {
      const title = oneLineTitle(native.title);
      still.set(
        key,
        native.isWorkflow ? `workflow "${title}"` : `native ${native.driver} "${title}"`,
      );
    }
  }
  for (const linked of snapshot.linked) {
    const key = linkedKey(linked.taskId);
    if (still.has(key)) continue;
    const active = yield* taskActive(linked.ownerThreadId, linked.taskId).pipe(
      Effect.orElseSucceed(() => true),
    );
    if (active) still.set(key, `linked task ${linked.taskId}`);
  }
  if (jobs === undefined) return;
  for (const script of snapshot.scripts) {
    const key = scriptKey(script.runId);
    if (still.has(key)) continue;
    const job = yield* jobs.jobByRun(script.runId).pipe(Effect.orElseSucceed(() => undefined));
    if (job === undefined || (job !== null && job.state !== "ended")) {
      still.set(key, `script run ${script.runId}`);
    }
  }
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
    snapshot.rootRunId === null &&
    snapshot.agents.length === 0 &&
    snapshot.natives.length === 0 &&
    snapshot.linked.length === 0 &&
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
  const still: StillStopping = new Map();
  const { rootStopped } = yield* stopEverything(row, snapshot, still);
  const unsettled = yield* settle([
    ...(rootStopped ? [{ threadId: row.rootThreadId, runId: snapshot.rootRunId }] : []),
    ...snapshot.agents.map((agent) => ({ threadId: agent.threadId, runId: agent.runId })),
  ]);
  for (const threadId of unsettled) still.set(threadKey(threadId), linkOf(threadId));
  yield* verifyStopped(snapshot, still);
  const settledOnly = <T>(items: ReadonlyArray<T>, key: (item: T) => string) =>
    items.filter((item) => !still.has(key(item)));
  const text = promotionStoppedNote({
    rootStopped: rootStopped && !still.has(threadKey(row.rootThreadId)),
    agents: settledOnly(snapshot.agents, (agent) => threadKey(agent.threadId)).map((agent) => ({
      ...agent,
      link: linkOf(agent.threadId),
    })),
    natives: settledOnly(snapshot.natives, (native) =>
      native.isWorkflow ? workflowKey(native.subagentId) : nativeKey(native.subagentId),
    ),
    linked: settledOnly(snapshot.linked, (entry) => linkedKey(entry.taskId)).map((entry) => ({
      taskId: entry.taskId,
      ownerLink: linkOf(entry.ownerThreadId),
    })),
    scripts: settledOnly(snapshot.scripts, (script) => scriptKey(script.runId)),
    stillStopping: [...still.values()],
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

/** One promotion from `stopping` to its end state; the barrier covers every read and write, and is down before the note is sent, on failure and on interruption. */
export const runPromotion = Effect.fn("OrchPromotion.run")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const token = promotionBarrierToken(rootThreadId);
  let handled = false;
  const note = yield* Effect.acquireUseRelease(
    Effect.sync(() => raiseBarrier([rootThreadId], token)),
    () =>
      retried(
        Effect.gen(function* () {
          const row = yield* store.getPromotion(rootThreadId);
          if (row === null || row.state !== "stopping") return null;
          handled = true;
          return yield* settleRoot(row);
        }),
      ),
    () =>
      Effect.sync(() => {
        lowerBarrier([rootThreadId], token);
        if (handled) publishPromotion(rootThreadId);
      }),
  );
  if (note !== null) yield* deliver(note);
});

const runStarted = (
  run: { readonly status: string; readonly startedAt: DateTime.DateTime | null },
  since: string,
): boolean =>
  STARTED.has(run.status) &&
  run.startedAt !== null &&
  DateTime.toEpochMillis(run.startedAt) >= Date.parse(since);

const startedAfter = (event: OrchestrationV2DomainEvent): string | undefined => {
  if (event.type !== "run.updated" && event.type !== "run.created") return undefined;
  const since = passive.get(event.threadId);
  return since !== undefined && runStarted(event.payload, since) ? event.threadId : undefined;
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
    if (
      Option.isSome(records) &&
      records.value.runs.some((run) => runStarted(run, row.updatedAt))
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
                  Effect.retry({
                    schedule: Schedule.spaced(RECOVERY_DELAY),
                    times: RECOVERY_RETRIES,
                  }),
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
