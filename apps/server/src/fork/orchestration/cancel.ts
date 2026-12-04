import {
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

const MAX_COLLECTED = 2_000;
const ACTIVE = new Set(["pending", "running", "waiting"]);

interface Modes {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
}

interface Collected {
  readonly threads: Map<string, Modes & { readonly providerInstanceId: string }>;
  readonly jobs: Map<string, { readonly job: JobRow; readonly modes: Modes | null }>;
  readonly linked: Map<string, { readonly ownerThreadId: string; readonly taskId: string }>;
}

type Services = {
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

/** Live reads only: every descendant of `start`, through subagents, linked records, scripts and their workers. */
const collect = Effect.fn("OrchCancel.collect")(function* (services: Services, start: string) {
  const { threads, jobs } = services;
  const found: Collected = { threads: new Map(), jobs: new Map(), linked: new Map() };
  const runThreads = readRunThreadMap();
  const queue: Array<string> = [start];
  const seen = new Set<string>([start]);
  while (queue.length > 0 && found.threads.size < MAX_COLLECTED) {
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
      if (task.origin !== "app_owned" || task.remoteChild === undefined) continue;
      if (ACTIVE.has(task.status))
        found.linked.set(task.id, { ownerThreadId: current, taskId: task.id });
    }
    const next: Array<string> = [...children];
    if (jobs !== undefined) {
      const open = yield* jobs.openJobsByCallerThread(current);
      for (const job of open) {
        if (job.runId === null || job.state === "ended") continue;
        found.jobs.set(job.runId, { job, modes: modesOfPayload(job.payloadJson) });
      }
      const workers = yield* jobs.workersByCaller(current);
      for (const worker of workers) {
        const workerThread = runThreads.get(worker.childRunId);
        if (workerThread !== undefined && found.jobs.has(worker.scriptRunId))
          next.push(workerThread);
      }
    }
    for (const id of next) {
      if (seen.has(id)) continue;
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

type RunCancel = (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpTaskCancelInput,
) => Effect.Effect<OrchestratorMcpTaskCancelResult, OrchestratorMcpFailure>;

/** Stops the collected scripts and the app-owned subagents of their workers, each only within the ceiling. */
const stopScriptsInSubtree = Effect.fn("OrchCancel.stopScripts")(function* (
  services: Services,
  input: {
    readonly scope: McpInvocationContext.McpThreadInvocationScope;
    readonly collected: Collected;
    readonly effectiveCeiling: Modes;
    readonly reason: string;
    readonly run: RunCancel;
    readonly stopped: Set<string>;
  },
) {
  const { jobs, workflows, threads } = services;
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
  const workerThreads = new Set<string>();
  const runThreads = readRunThreadMap();
  for (const job of input.collected.jobs.values()) {
    const workers = yield* jobs.workersByCaller(job.job.callerThreadId);
    for (const worker of workers) {
      const thread = runThreads.get(worker.childRunId);
      if (thread !== undefined) workerThreads.add(thread);
    }
  }
  for (const worker of workerThreads) {
    const shell = yield* threads.getThreadShell(ThreadId.make(worker));
    if (shell === null || shell.deletedAt !== null) continue;
    const records = yield* threads.getThreadRecords(ThreadId.make(worker), ["subagents"]);
    for (const task of records.subagents) {
      if (task.origin !== "app_owned" || !ACTIVE.has(task.status) || input.stopped.has(task.id))
        continue;
      const child =
        task.childThreadId === null ? null : yield* threads.getThreadShell(task.childThreadId);
      if (child !== null && exceeds(child, input.effectiveCeiling) !== null) continue;
      input.stopped.add(task.id);
      const scope = ownerScopeOf(input.scope, worker, shell.providerInstanceId);
      yield* input.run(scope, { taskId: task.id, reason: input.reason }).pipe(Effect.ignore);
    }
  }
}, Effect.mapError(unexpected));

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
  const refuse = (collected: Collected) => {
    for (const [threadId, modes] of collected.threads) {
      const over = exceeds(modes, effectiveCeiling);
      if (over !== null) {
        return failure(
          over === "runtime"
            ? "runtime_mode_escalation_denied"
            : "interaction_mode_escalation_denied",
          `Thread ${linkOf(threadId)} runs in ${modes.runtimeMode}/${modes.interactionMode} mode, above what this cancel may stop (${effectiveCeiling.runtimeMode}/${effectiveCeiling.interactionMode}). Nothing was stopped.`,
        );
      }
    }
    for (const entry of collected.jobs.values()) {
      if (entry.modes === null) continue;
      const over = exceeds(entry.modes, effectiveCeiling);
      if (over !== null) {
        return failure(
          over === "runtime"
            ? "runtime_mode_escalation_denied"
            : "interaction_mode_escalation_denied",
          `A script of ${linkOf(entry.job.callerThreadId)} runs above what this cancel may stop. Nothing was stopped.`,
        );
      }
    }
    return undefined;
  };
  const refused = refuse(initial);
  if (refused !== undefined) return yield* refused;
  const token = yield* newId;
  const barrierIds = [...initial.threads.keys()];
  const reason = input.reason ?? "stopped by ancestor cancel";
  const stopped = new Set<string>();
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
        yield* stopScriptsInSubtree(services, {
          scope: caller,
          collected: initial,
          effectiveCeiling,
          reason,
          run,
          stopped,
        });
        const sweep = yield* collect(services, target.threadId);
        raiseBarrier(sweep.threads.keys(), token);
        if (refuse(sweep) === undefined) {
          yield* stopScriptsInSubtree(services, {
            scope: caller,
            collected: sweep,
            effectiveCeiling,
            reason,
            run,
            stopped,
          });
        }
        return { outcome, swept: [...sweep.threads.keys()] };
      }),
    );
  }).pipe(Effect.ensuring(Effect.sync(() => lowerBarrier([...barrierIds], token))));
  lowerBarrier(result.swept, token);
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
  return result.outcome;
});
