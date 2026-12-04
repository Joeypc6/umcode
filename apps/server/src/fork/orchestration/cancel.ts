import {
  NodeId,
  OrchestratorMcpFailure,
  ThreadId,
  type OrchestratorMcpTaskCancelInput,
  type OrchestratorMcpTaskCancelResult,
  type ProviderInteractionMode,
  type RuntimeMode,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { interactionModeRank, runtimeModeRank } from "../../mcp/delegatedTaskModes.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { type JobRow, WorkflowsJobStore } from "../workflows/store.ts";
import { lowerBarrier, newId, raiseBarrier } from "./admission.ts";
import { linkOf } from "./context.ts";
import { resolveMembership } from "./membership.ts";
import { MAX_WALK_HOPS, readRunThreadMap } from "./membershipCache.ts";
import { enqueueAncestorCancel } from "./outbox.ts";
import { OrchStore } from "./store.ts";

/** Past this many threads a cancel refuses rather than stop work it did not check. */
export const cancelLimits = { maxCollected: 2_000 };
const ACTIVE = new Set(["pending", "running", "waiting"]);

interface Modes {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
}

interface TaskNode {
  readonly ownerThreadId: string;
  readonly childThreadId: string | null;
}

export interface Collected {
  readonly threads: Map<string, Modes & { readonly providerInstanceId: string }>;
  readonly jobs: Map<string, { readonly job: JobRow; readonly modes: Modes | null }>;
  readonly workers: Map<string, string>;
  readonly tasks: Map<string, TaskNode>;
  readonly linked: Map<string, { readonly ownerThreadId: string; readonly taskId: string }>;
  overflow: boolean;
}

export type Services = {
  readonly store: OrchStore["Service"];
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly jobs: WorkflowsJobStore["Service"] | undefined;
  readonly workflows: Workflows.Workflows["Service"] | undefined;
};

const failure = (code: OrchestratorMcpFailure["code"], message: string) =>
  new OrchestratorMcpFailure({ code, message });

const unexpected = (error: unknown) =>
  failure(
    "orchestration_error",
    typeof error === "object" && error !== null && "message" in error
      ? String((error as { readonly message: unknown }).message)
      : String(error),
  );

const modesOfPayload = (payloadJson: string): Modes | null => {
  try {
    const parsed = JSON.parse(payloadJson) as Partial<Modes>;
    return parsed.runtimeMode === undefined || parsed.interactionMode === undefined
      ? null
      : { runtimeMode: parsed.runtimeMode, interactionMode: parsed.interactionMode };
  } catch {
    return null;
  }
};

const ceilingOf = (all: ReadonlyArray<Modes>): Modes => ({
  runtimeMode: all.reduce<RuntimeMode>(
    (low, next) =>
      runtimeModeRank(next.runtimeMode) < runtimeModeRank(low) ? next.runtimeMode : low,
    "full-access",
  ),
  interactionMode: all.reduce<ProviderInteractionMode>(
    (low, next) =>
      interactionModeRank(next.interactionMode) < interactionModeRank(low)
        ? next.interactionMode
        : low,
    "default",
  ),
});

const exceeds = (modes: Modes, ceiling: Modes): "runtime" | "interaction" | null =>
  runtimeModeRank(modes.runtimeMode) > runtimeModeRank(ceiling.runtimeMode)
    ? "runtime"
    : interactionModeRank(modes.interactionMode) > interactionModeRank(ceiling.interactionMode)
      ? "interaction"
      : null;

/** Live reads only: every descendant of `start`, through subagents, linked records, scripts and their live workers. */
const collect = Effect.fn("OrchCancel.collect")(function* (services: Services, start: string) {
  const { threads, jobs } = services;
  const found: Collected = {
    threads: new Map(),
    jobs: new Map(),
    workers: new Map(),
    tasks: new Map(),
    linked: new Map(),
    overflow: false,
  };
  const runThreads = readRunThreadMap();
  const queue: Array<string> = [start];
  const seen = new Set<string>([start]);
  while (queue.length > 0) {
    const current = queue.shift()!;
    const shell = yield* threads.getThreadShell(ThreadId.make(current));
    if (shell !== null && shell.deletedAt === null) {
      found.threads.set(current, {
        runtimeMode: shell.runtimeMode,
        interactionMode: shell.interactionMode,
        providerInstanceId: shell.providerInstanceId,
      });
    }
    const children = yield* threads.listAppOwnedChildThreadIds(ThreadId.make(current));
    const records = yield* threads.getThreadRecords(ThreadId.make(current), ["subagents"]);
    for (const task of records.subagents) {
      if (task.origin !== "app_owned" || !ACTIVE.has(task.status)) continue;
      if (task.remoteChild !== undefined) {
        found.linked.set(task.id, { ownerThreadId: current, taskId: task.id });
      } else {
        found.tasks.set(task.id, { ownerThreadId: current, childThreadId: task.childThreadId });
      }
    }
    const next: Array<string> = [...children];
    if (jobs !== undefined) {
      const open = yield* jobs.openJobsByCallerThread(current);
      for (const job of open) {
        if (job.runId === null || job.state === "ended") continue;
        found.jobs.set(job.runId, { job, modes: modesOfPayload(job.payloadJson) });
        const live = yield* jobs.liveWorkersOfRun(job.runId);
        for (const worker of live) {
          const workerThread = runThreads.get(worker.childRunId);
          if (workerThread === undefined) continue;
          found.workers.set(workerThread, job.runId);
          next.push(workerThread);
        }
      }
    }
    for (const id of next) {
      if (seen.has(id)) continue;
      if (seen.size >= cancelLimits.maxCollected) {
        found.overflow = true;
        continue;
      }
      seen.add(id);
      queue.push(id);
    }
  }
  return found;
}, Effect.mapError(unexpected));

const ownerScopeOf = (
  scope: McpInvocationContext.McpThreadInvocationScope,
  owner: string,
  providerInstanceId: string,
): McpInvocationContext.McpThreadInvocationScope => ({
  ...scope,
  thread: {
    threadId: ThreadId.make(owner),
    providerSessionId: scope.thread.providerSessionId,
    providerInstanceId: providerInstanceId as typeof scope.thread.providerInstanceId,
    subagent: true,
  },
});

export type RunCancel = (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpTaskCancelInput,
) => Effect.Effect<OrchestratorMcpTaskCancelResult, OrchestratorMcpFailure>;

interface StopInput {
  readonly scope?: McpInvocationContext.McpThreadInvocationScope | undefined;
  readonly collected: Collected;
  readonly effectiveCeiling: Modes;
  readonly reason: string;
  readonly run?: RunCancel | undefined;
  readonly stopped: Set<string>;
}

/** Stops one collected task as its owner, after re-reading the owner and the child against the ceiling. */
const stopTaskAsOwner = Effect.fn("OrchCancel.stopTask")(function* (
  services: Services,
  input: StopInput,
  taskId: string,
  ownerId: string,
  childThreadId: string | null,
) {
  if (input.scope === undefined || input.run === undefined || input.stopped.has(taskId)) return;
  const owner = yield* services.threads.getThreadShell(ThreadId.make(ownerId));
  if (owner === null || owner.deletedAt !== null) return;
  if (exceeds(owner, input.effectiveCeiling) !== null) return;
  if (childThreadId !== null) {
    const child = yield* services.threads.getThreadShell(ThreadId.make(childThreadId));
    if (child !== null && exceeds(child, input.effectiveCeiling) !== null) return;
  }
  input.stopped.add(taskId);
  const scope = ownerScopeOf(input.scope, ownerId, owner.providerInstanceId);
  yield* input
    .run(scope, { taskId: NodeId.make(taskId), reason: input.reason })
    .pipe(Effect.ignore);
});

/** Stops the collected scripts and the delegates of their live workers, each re-checked against the ceiling. */
const stopScriptsInSubtree = Effect.fn("OrchCancel.stopScripts")(function* (
  services: Services,
  input: StopInput,
) {
  const { jobs, workflows } = services;
  if (jobs === undefined || workflows === undefined) return;
  for (const [runId, entry] of input.collected.jobs) {
    if (input.stopped.has(runId)) continue;
    const current = yield* jobs.jobByRun(runId);
    if (current === null || current.state === "ended") continue;
    const modes = modesOfPayload(current.payloadJson) ?? entry.modes;
    if (modes !== null && exceeds(modes, input.effectiveCeiling) !== null) continue;
    input.stopped.add(runId);
    yield* workflows.cancel(runId, input.reason).pipe(Effect.ignore);
  }
  for (const [taskId, task] of input.collected.tasks) {
    if (!input.collected.workers.has(task.ownerThreadId)) continue;
    yield* stopTaskAsOwner(services, input, taskId, task.ownerThreadId, task.childThreadId);
  }
}, Effect.mapError(unexpected));

/** Children that appeared after the first collect: stopped as their owner, linked ones included. */
const stopLateChildren = Effect.fn("OrchCancel.stopLate")(function* (
  services: Services,
  input: StopInput & { readonly initial: Collected },
) {
  for (const [taskId, task] of input.collected.tasks) {
    const late = task.childThreadId !== null && !input.initial.threads.has(task.childThreadId);
    if (late)
      yield* stopTaskAsOwner(services, input, taskId, task.ownerThreadId, task.childThreadId);
  }
  for (const [taskId, entry] of input.collected.linked) {
    if (input.initial.linked.has(taskId)) continue;
    yield* stopTaskAsOwner(services, input, taskId, entry.ownerThreadId, null);
  }
}, Effect.mapError(unexpected));

/** An upstream cancel of a delegated task has no script cascade of its own; the follower asks for it here. */
export const cascadeCancelledChild = Effect.fn("OrchCancel.cascade")(function* (input: {
  readonly ownerThreadId: string;
  readonly childThreadId: string;
}) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const workflows = Option.getOrUndefined(yield* Effect.serviceOption(Workflows.Workflows));
  if (jobs === undefined || workflows === undefined) return;
  const services: Services = { store, threads, jobs, workflows };
  const owner = yield* threads.getThreadShell(ThreadId.make(input.ownerThreadId));
  const child = yield* threads.getThreadShell(ThreadId.make(input.childThreadId));
  if (owner === null || child === null) return;
  const collected = yield* collect(services, input.childThreadId);
  if (collected.overflow) {
    yield* Effect.logWarning(
      "A cancelled task's subtree is too large to cascade into its scripts.",
      {
        childThreadId: input.childThreadId,
      },
    );
    return;
  }
  yield* stopScriptsInSubtree(services, {
    collected,
    effectiveCeiling: ceilingOf([owner, child]),
    reason: "stopped because its owner task was cancelled",
    stopped: new Set<string>(),
  });
});

export const forkCancelTask = Effect.fn("OrchCancel.cancel")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpTaskCancelInput,
  run: RunCancel,
) {
  const store = yield* Effect.serviceOption(OrchStore);
  const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  if (scope.thread === undefined || Option.isNone(store) || Option.isNone(threads)) {
    return yield* run(scope, input);
  }
  const caller = scope as McpInvocationContext.McpThreadInvocationScope;
  const callerId = caller.thread.threadId;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const workflows = Option.getOrUndefined(yield* Effect.serviceOption(Workflows.Workflows));
  const services: Services = { store: store.value, threads: threads.value, jobs, workflows };
  const provided = <A, E>(
    effect: Effect.Effect<A, E, OrchStore | ThreadManagementService.ThreadManagementService>,
  ) =>
    effect.pipe(
      Effect.provideService(OrchStore, store.value),
      Effect.provideService(ThreadManagementService.ThreadManagementService, threads.value),
    );
  const membership = yield* provided(resolveMembership(callerId)).pipe(
    Effect.orElseSucceed(() => null),
  );
  if (membership === null) return yield* run(scope, input);
  const own = yield* services.threads
    .getThreadRecords(callerId, ["subagents"], { subagentIds: [input.taskId] })
    .pipe(Effect.mapError(unexpected));
  if (own.subagents.some((task) => task.id === input.taskId && task.origin === "app_owned")) {
    return yield* run(scope, input);
  }
  const target = yield* services.store.memberByTask(input.taskId).pipe(Effect.mapError(unexpected));
  if (target === null || target.deletedAt !== null || target.kind !== "subagent") {
    return yield* run(scope, input);
  }
  const path: Array<string> = [];
  let cursor: string = target.parentThreadId;
  let reaches = false;
  for (let hops = 0; hops <= MAX_WALK_HOPS && !reaches; hops++) {
    if (cursor === callerId) {
      reaches = true;
      break;
    }
    path.push(cursor);
    const row = yield* services.store.getMember(cursor).pipe(Effect.mapError(unexpected));
    if (row === null || row.deletedAt !== null) break;
    cursor = row.parentThreadId;
  }
  if (!reaches) return yield* run(scope, input);
  const ownerId = target.parentThreadId;
  const record = yield* services.threads
    .getThreadRecords(ThreadId.make(ownerId), ["subagents"], { subagentIds: [input.taskId] })
    .pipe(Effect.mapError(unexpected));
  const task = record.subagents.find((candidate) => candidate.id === input.taskId);
  const bound =
    task !== undefined &&
    task.origin === "app_owned" &&
    (task.childThreadId === target.threadId || task.remoteChild !== undefined) &&
    task.completionDelivery?.state !== "disposed";
  if (!bound) return yield* run(scope, input);
  const shellOf = (id: string) =>
    services.threads.getThreadShell(ThreadId.make(id)).pipe(Effect.mapError(unexpected));
  const ownerShell = yield* shellOf(ownerId);
  const callerShell = yield* shellOf(callerId);
  const targetShell = yield* shellOf(target.threadId);
  if (ownerShell === null || callerShell === null || targetShell === null)
    return yield* run(scope, input);
  const pathModes: Array<Modes> = [callerShell, targetShell];
  for (const id of path) {
    const shell = yield* shellOf(id);
    if (shell !== null) pathModes.push(shell);
  }
  const effectiveCeiling = ceilingOf(pathModes);
  const initial = yield* collect(services, target.threadId);
  if (initial.overflow) {
    return yield* failure(
      "orchestration_error",
      `This subtree has more than ${cancelLimits.maxCollected} threads, too many to check before stopping. Nothing was stopped.`,
    );
  }
  const denied = (over: "runtime" | "interaction", message: string) =>
    failure(
      over === "runtime" ? "runtime_mode_escalation_denied" : "interaction_mode_escalation_denied",
      message,
    );
  const refuse = (collected: Collected) => {
    for (const [threadId, modes] of collected.threads) {
      const over = exceeds(modes, effectiveCeiling);
      if (over !== null) {
        return denied(
          over,
          `Thread ${linkOf(threadId)} runs in ${modes.runtimeMode}/${modes.interactionMode} mode, above what this cancel may stop (${effectiveCeiling.runtimeMode}/${effectiveCeiling.interactionMode}). Nothing was stopped.`,
        );
      }
    }
    for (const entry of collected.jobs.values()) {
      const over = entry.modes === null ? "runtime" : exceeds(entry.modes, effectiveCeiling);
      if (over !== null) {
        return denied(
          over,
          `A script of ${linkOf(entry.job.callerThreadId)} runs above what this cancel may stop. Nothing was stopped.`,
        );
      }
    }
    for (const [taskId, entry] of collected.linked) {
      const owner = collected.threads.get(entry.ownerThreadId);
      const over = owner === undefined ? "runtime" : exceeds(owner, effectiveCeiling);
      if (over !== null) {
        return denied(
          over,
          `The linked task ${taskId} of ${linkOf(entry.ownerThreadId)} may run above what this cancel may stop. Nothing was stopped.`,
        );
      }
    }
    return undefined;
  };
  const refused = refuse(initial);
  if (refused !== undefined) return yield* refused;
  const token = yield* newId;
  const barrierIds = new Set<string>(initial.threads.keys());
  const reason = input.reason ?? "stopped by ancestor cancel";
  const stopped = new Set<string>([input.taskId]);
  const result = yield* Effect.gen(function* () {
    raiseBarrier(barrierIds, token);
    return yield* services.store.withRootLock(
      membership.rootThreadId,
      Effect.gen(function* () {
        const live = yield* services.store
          .liveReservations(membership.rootThreadId)
          .pipe(Effect.mapError(unexpected));
        for (const row of live) {
          if (initial.threads.has(row.parentThreadId)) {
            yield* services.store
              .releaseReservation(row.id, "cancelling")
              .pipe(Effect.mapError(unexpected));
          }
        }
        const ownerScope = ownerScopeOf(caller, ownerId, ownerShell.providerInstanceId);
        const outcome = yield* run(ownerScope, input);
        const stopInput = { scope: caller, effectiveCeiling, reason, run, stopped };
        yield* stopScriptsInSubtree(services, { ...stopInput, collected: initial });
        const sweep = yield* collect(services, target.threadId);
        for (const id of sweep.threads.keys()) {
          barrierIds.add(id);
          raiseBarrier([id], token);
        }
        const late = sweep.overflow ? undefined : refuse(sweep);
        if (sweep.overflow || late !== undefined) {
          yield* Effect.logWarning("Late children of a cancelled subtree were left running.", {
            message: late?.message ?? "the subtree grew beyond the check limit",
          });
        } else {
          yield* stopScriptsInSubtree(services, { ...stopInput, collected: sweep });
          yield* stopLateChildren(services, { ...stopInput, collected: sweep, initial });
        }
        return outcome;
      }),
    );
  }).pipe(Effect.ensuring(Effect.sync(() => lowerBarrier(barrierIds, token))));
  yield* provided(
    enqueueAncestorCancel({
      ownerThreadId: ownerId,
      taskId: input.taskId,
      title: task?.title ?? null,
      callerLink: linkOf(callerId),
      reason,
    }),
  ).pipe(
    Effect.catch((error) =>
      Effect.logWarning("Could not queue the ancestor-cancel note.", { message: String(error) }),
    ),
  );
  return result;
});
