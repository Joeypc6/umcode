import { CommandId, ThreadId } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { CommandReceiptStoreV2 } from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { awaitAdmissionsDrained } from "../workflows/driver.ts";
import { type JobRow, WorkflowsJobStore } from "../workflows/store.ts";
import { awaitWakeInflight } from "../workflows/wake.ts";
import {
  awaitDispatchesDrained,
  lowerBarrier,
  newId,
  raiseBarrier,
  releaseSlot,
} from "./admission.ts";
import * as Bus from "./bus.ts";
import { collect, type Services } from "./cancel.ts";
import { cachedMembership } from "./membershipCache.ts";
import { OrchStore } from "./store.ts";

class StopAllFailed extends Schema.TaggedError<StopAllFailed>()("StopAllFailed", {
  cause: Schema.Defect(),
}) {}

export interface StopAllOutcome {
  readonly scriptsCancelled: number;
  readonly scriptsLeft: number | null;
  readonly linkedStopping: number;
  readonly overflow: boolean;
}

export type StopAllResult = StopAllOutcome & { readonly replay: boolean };

const StopAllRecord = Schema.Struct({
  status: Schema.Literals(["in_progress", "completed"]),
  outcome: Schema.optional(
    Schema.Struct({
      scriptsCancelled: Schema.Number,
      scriptsLeft: Schema.NullOr(Schema.Number),
      linkedStopping: Schema.Number,
      overflow: Schema.Boolean,
    }),
  ),
});
type StopAllRecord = typeof StopAllRecord.Type;
const RecordJson = Schema.fromJsonString(StopAllRecord);
const decodeRecord = Schema.decodeUnknownOption(RecordJson);
const encodeRecord = Schema.encodeSync(RecordJson);

const REASON = "stopped by Stop all";

const recordKey = (root: string, clientRequestId: string) =>
  `stop-all:${encodeURIComponent(root)}:${encodeURIComponent(clientRequestId)}`;

const readRecord = (raw: string | null): StopAllRecord | null =>
  raw === null ? null : Option.getOrNull(decodeRecord(raw));

const stopAllLocks = new Map<string, { readonly semaphore: Semaphore.Semaphore; users: number }>();

const withStopAllLock = <A, E, R>(root: string, effect: Effect.Effect<A, E, R>) =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const entry = stopAllLocks.get(root) ?? { semaphore: Semaphore.makeUnsafe(1), users: 0 };
      stopAllLocks.set(root, entry);
      entry.users++;
      return entry;
    }),
    (entry) => entry.semaphore.withPermits(1)(effect),
    (entry) =>
      Effect.sync(() => {
        if (--entry.users === 0) stopAllLocks.delete(root);
      }),
  );

const publishAll = (root: string) => {
  Bus.publish({ type: "ops", rootThreadId: root, sections: ["tree", "holds", "todos"] });
  Bus.publish({ type: "summary", rootThreadId: root });
};

/** Owner action: stops the root, every agent, every script and every pending spawn under it. */
export const stopAllUnderRoot = Effect.fn("OrchStopAll.stopAllUnderRoot")(function* (
  root: string,
  clientRequestId: string,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const workflows = Option.getOrUndefined(yield* Effect.serviceOption(Workflows.Workflows));
  const receipts = Option.getOrUndefined(yield* Effect.serviceOption(CommandReceiptStoreV2));
  const services: Services = { store, threads, jobs, workflows, receipts };
  const key = recordKey(root, clientRequestId);

  const run = Effect.gen(function* () {
    const prior = readRecord(yield* store.getMeta(key));
    if (prior?.status === "completed" && prior.outcome !== undefined) {
      return { replay: true, ...prior.outcome } satisfies StopAllResult;
    }
    yield* store.setMeta(key, encodeRecord({ status: "in_progress" }));
    const token = yield* newId;
    const outcome = yield* Effect.acquireUseRelease(
      Effect.sync(() => raiseBarrier([root], token)),
      () =>
        Effect.gen(function* () {
          const outcome = yield* stopTree(services, root, clientRequestId);
          yield* store.setMeta(key, encodeRecord({ status: "completed", outcome }));
          return outcome;
        }),
      () => Effect.sync(() => lowerBarrier([root], token)),
    );
    return { replay: false, ...outcome } satisfies StopAllResult;
  });
  return yield* withStopAllLock(root, run);
});

const inTree = (root: string, callerThreadId: string) =>
  callerThreadId === root || cachedMembership(callerThreadId)?.rootThreadId === root;

const stopTree = Effect.fn("OrchStopAll.stopTree")(function* (
  services: Services,
  root: string,
  clientRequestId: string,
) {
  const { store, threads, jobs, workflows } = services;
  yield* store.withRootLock(
    root,
    Effect.gen(function* () {
      for (const row of yield* store.liveReservations(root)) {
        yield* releaseSlot(row, "cancelling");
      }
    }),
  );
  yield* awaitDispatchesDrained(root);
  yield* awaitAdmissionsDrained(root);

  const collected = yield* collect(services, root);
  const members = yield* store.membersOfRoot(root);
  const treeThreads = new Set<string>([
    root,
    ...members.map((member) => member.threadId),
    ...collected.workers.keys(),
  ]);

  let scriptsCancelled = 0;
  let failedScripts = 0;
  if (jobs !== undefined && workflows !== undefined) {
    const byStartKey = new Map<string, JobRow>();
    for (const job of yield* jobs.openJobs()) {
      if (inTree(root, job.callerThreadId)) byStartKey.set(job.startKey, job);
    }
    for (const { job } of collected.jobs.values()) byStartKey.set(job.startKey, job);
    for (const open of byStartKey.values()) {
      let job: JobRow | null = open;
      if (job.state === "admitted" && job.runId === null) {
        if (yield* jobs.refused(job.startKey)) {
          scriptsCancelled++;
          continue;
        }
        job = yield* jobs.job(job.startKey);
        if (job === null || job.state === "ended") {
          scriptsCancelled++;
          continue;
        }
      }
      if (job.runId === null) {
        failedScripts++;
        continue;
      }
      const runId = job.runId;
      yield* jobs.suppressWake(runId, REASON);
      const cancelled = yield* Effect.exit(workflows.cancel(runId, REASON));
      if (Exit.isSuccess(cancelled)) {
        scriptsCancelled++;
        continue;
      }
      const gone = Cause.findErrorOption(cancelled.cause).pipe(
        Option.exists((error) => error._tag === "WorkflowRunNotFoundError"),
      );
      const after = gone ? null : yield* jobs.jobByRun(runId);
      if (gone || after === null || after.state === "ended") scriptsCancelled++;
      else failedScripts++;
    }
    yield* jobs.abandonPendingWakesForCallers([...treeThreads], REASON);
  }
  yield* awaitWakeInflight(treeThreads);

  const base = `command:umcode-orch:stop-all:${encodeURIComponent(root)}:${encodeURIComponent(clientRequestId)}:${yield* newId}`;
  const failures: Array<unknown> = [];
  const attempt = <A, E, R>(step: Effect.Effect<A, E, R>) =>
    Effect.exit(step).pipe(
      Effect.flatMap((exit) =>
        Exit.isFailure(exit)
          ? Cause.hasInterruptsOnly(exit.cause)
            ? Effect.failCause(exit.cause as Cause.Cause<never>)
            : Effect.sync(() => void failures.push(Cause.squash(exit.cause)))
          : Effect.void,
      ),
    );
  yield* attempt(
    threads.dispatch({
      type: "thread.stop",
      commandId: CommandId.make(`${base}:root`),
      threadId: ThreadId.make(root),
      reason: REASON,
      ...(collected.overflow ? {} : { stopDelegatedTasks: false }),
    }),
  );
  yield* attempt(
    threads.stopDelegatedTasks({
      threadId: ThreadId.make(root),
      commandId: CommandId.make(base),
      reason: REASON,
    }),
  );
  const workerThreads = new Set<string>([
    ...collected.workers.keys(),
    ...members.filter((member) => member.kind === "script_worker").map((member) => member.threadId),
  ]);
  for (const workerThread of workerThreads) {
    yield* attempt(
      threads.dispatch({
        type: "thread.stop",
        commandId: CommandId.make(`${base}:worker:${encodeURIComponent(workerThread)}`),
        threadId: ThreadId.make(workerThread),
        reason: REASON,
        stopDelegatedTasks: false,
      }),
    );
    yield* attempt(
      threads.stopDelegatedTasks({
        threadId: ThreadId.make(workerThread),
        commandId: CommandId.make(base),
        reason: REASON,
      }),
    );
  }
  publishAll(root);
  if (failures.length > 0) return yield* new StopAllFailed({ cause: failures[0] });
  return {
    scriptsCancelled,
    scriptsLeft: collected.overflow ? null : failedScripts,
    linkedStopping: collected.linked.size,
    overflow: collected.overflow,
  } satisfies StopAllOutcome;
});
