import { ThreadId } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import type * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { subjectReference } from "../../workflows/WorkflowForge.ts";
import type * as Workflows from "../../workflows/Workflows.ts";
import type { WorkflowRun } from "../../workflows/WorkflowStore.ts";
import {
  attemptKeyOf,
  callName,
  canonicalJson,
  doneWait,
  hashOf,
  jsonText,
  parseJson,
  splitAttemptKey,
} from "./names.ts";
import { barrierOver } from "../orchestration/barrier.ts";
import { cachedMembership } from "../orchestration/membershipCache.ts";
import { runWorkflowScript } from "./realm.ts";
import {
  awaitScriptHooks,
  offerAdmitHeld,
  registerHeldRun,
  type ScriptFailedTarget,
  scriptHooks,
} from "./scriptHooks.ts";
import { type JsonObject, schemaHooks } from "./schema.ts";
import {
  type AttemptCapacity,
  type AttemptRefusal,
  type AttemptRow,
  type BudgetCharge,
  type DrainReason,
  type EventRow,
  type JobOutcome,
  type JobRow,
  type PausedBy,
  type UnboundClose,
  WorkflowsJobStore,
} from "./store.ts";
import type { WakeNotifier } from "./wake.ts";
import {
  AgentOutcome,
  BACKSTOP_MS,
  PAUSE_RETRY_MS,
  CHILD_DRAIN_MS,
  type AgentCall,
  type DefaultModel,
  effectiveBudget,
  effectiveConcurrency,
  type ErrorName,
  type FromRealm,
  HOST_AGENT,
  HOST_AGENT_VERSION,
  HOST_SCRIPT,
  MAX_CALLS,
  MAX_LOGS,
  MAX_SCRIPT_BYTES,
  type ModelRef,
  type ScriptDone,
  type ScriptPayload,
  utf8Bytes,
} from "./wire.ts";

export const realmHooks = { open: runWorkflowScript };

/** Pauses a script: no new attempt is admitted until resume; running agents keep running. */
export const pauseScriptRun = (runId: string, by: PausedBy) =>
  Effect.flatMap(Effect.service(WorkflowsJobStore), (store) => store.pauseJob(runId, by));

/** Resumes a script and offers its held attempts to its pump, in call order. */
export const resumeScriptRun = (runId: string) =>
  Effect.flatMap(Effect.service(WorkflowsJobStore), (store) => store.resumeJob(runId)).pipe(
    Effect.tap((state) => Effect.sync(() => state !== null && offerAdmitHeld(runId))),
  );

const kickers = new Set<(startKey: string) => Effect.Effect<void>>();

export const kickDrivers = (startKey: string): Effect.Effect<void> =>
  Effect.forEach([...kickers], (kick) => kick(startKey), { discard: true });

const admitting = new Map<string, string>();
let admissionWaiters: Array<() => void> = [];

const isAdmitting = (startKey: string): boolean => admitting.has(startKey);

export const whileAdmitting = <A, E, R>(
  startKey: string,
  callerThreadId: string,
  body: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.acquireUseRelease(
    Effect.sync(() => void admitting.set(startKey, callerThreadId)),
    () => body,
    () =>
      Effect.sync(() => {
        admitting.delete(startKey);
        const waiting = admissionWaiters;
        admissionWaiters = [];
        for (const resume of waiting) resume();
      }),
  );

/** Waits until no script start by a caller in this root's tree is in flight. */
export const awaitAdmissionsDrained = (rootThreadId: string): Effect.Effect<void> => {
  const inTree = (caller: string) =>
    caller === rootThreadId || cachedMembership(caller)?.rootThreadId === rootThreadId;
  const drained: Effect.Effect<void> = Effect.suspend(() =>
    [...admitting.values()].some(inTree)
      ? Effect.callback<void>((resume) => {
          const wake = () => resume(Effect.void);
          admissionWaiters.push(wake);
          return Effect.sync(
            () => void (admissionWaiters = admissionWaiters.filter((waiter) => waiter !== wake)),
          );
        }).pipe(Effect.andThen(drained))
      : Effect.void,
  );
  return drained;
};

export interface DriverEnv {
  readonly store: WorkflowsJobStore["Service"];
  readonly workflows: Workflows.Workflows["Service"];
  readonly wakes: WakeNotifier;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly defaultModel: DefaultModel;
  readonly scope: Scope.Scope;
}

type SettleBody =
  | { readonly outcome: AgentOutcome; readonly model?: ModelRef | undefined }
  | { readonly error: { readonly name: ErrorName; readonly message: string } };

interface SettleEntry {
  readonly name: string;
  readonly body: SettleBody;
  readonly child?: string;
}

interface Usage {
  readonly tokens: number;
  readonly unknown: boolean;
  readonly threadId?: string;
  readonly model?: ModelRef | undefined;
}

export interface BudgetBody {
  readonly spent: number;
  readonly delta: number;
  readonly usageUnknown: boolean;
  readonly threadId?: string;
}

/** How a routed call picks its targets; recorded with the call so a replay never re-routes. */
export interface CallRouting {
  readonly roleSlug: string;
  readonly chainLength: number;
  readonly retryOnLimit: boolean;
  readonly excludeModels?: ReadonlyArray<string> | undefined;
  readonly routeJson: string;
}

export interface CallBody {
  readonly routing?: CallRouting;
  readonly hash: string;
  readonly label: string | undefined;
  readonly phase: string | undefined;
  readonly callHash: string;
  readonly call: AgentCall;
  readonly refused?: { readonly name: ErrorName; readonly message: string };
  readonly startRefused?: { readonly reason: string };
  readonly reused?: { readonly fromRunId: string };
}

export interface UsageTurn {
  readonly status?: string | undefined;
  readonly promptDropped?: boolean | undefined;
  readonly turnTokenUsage?:
    | {
        readonly usageStatus: string;
        readonly inputTokens?: number | undefined;
        readonly outputTokens?: number | undefined;
        readonly otherUsage?:
          | { readonly inputTokens: number; readonly outputTokens: number }
          | undefined;
      }
    | undefined;
  readonly tokenUsage?:
    | { readonly inputTokens?: number | undefined; readonly outputTokens?: number | undefined }
    | undefined;
}

// Main-agent input plus output of one delivered turn; a dropped prompt counts nothing, a turn with no counts is unknown.
export const turnUsage = (
  turn: UsageTurn,
): { readonly tokens: number; readonly unknown: boolean } => {
  if (turn.promptDropped === true) return { tokens: 0, unknown: false };
  if (turn.status === "pending" || turn.status === "running") return { tokens: 0, unknown: true };
  const exact = turn.turnTokenUsage;
  if (
    exact !== undefined &&
    exact.usageStatus !== "unavailable" &&
    (exact.inputTokens !== undefined || exact.outputTokens !== undefined)
  ) {
    return {
      tokens:
        (exact.inputTokens ?? 0) +
        (exact.outputTokens ?? 0) +
        (exact.otherUsage?.inputTokens ?? 0) +
        (exact.otherUsage?.outputTokens ?? 0),
      unknown: exact.usageStatus !== "complete",
    };
  }
  const snapshot = turn.tokenUsage;
  if (
    snapshot !== undefined &&
    (snapshot.inputTokens !== undefined || snapshot.outputTokens !== undefined)
  ) {
    return {
      tokens: (snapshot.inputTokens ?? 0) + (snapshot.outputTokens ?? 0),
      unknown: snapshot.inputTokens === undefined || snapshot.outputTokens === undefined,
    };
  }
  return { tokens: 0, unknown: true };
};

export const turnsUsage = (turns: ReadonlyArray<UsageTurn>) => {
  let tokens = 0;
  let unknown = turns.length === 0;
  for (const turn of turns) {
    const usage = turnUsage(turn);
    tokens += usage.tokens;
    unknown ||= usage.unknown;
  }
  return { tokens, unknown };
};

// A child paused with no auto-resume waits for a person; each new pause is told once.
export const needsPerson = (run: WorkflowRun, notified: number): boolean =>
  run.status === "paused" && run.resumesAt === null && run.pauses > notified;

const isChildless = (body: CallBody): boolean =>
  body.refused !== undefined || body.startRefused !== undefined || body.reused !== undefined;

type CallMessage = Extract<FromRealm, { readonly t: "call" }>;
type Inbox =
  | FromRealm
  | { readonly t: "settleReady" }
  | { readonly t: "admitHeld" }
  | {
      readonly t: "attemptEnded";
      readonly name: string;
      readonly child: string;
      readonly outcome: AgentOutcome;
    };

const MAX_ATTEMPTS = 4;

const indexOfKey = (key: string): number => splitAttemptKey(key).attempt;

const isOutcome = Schema.is(AgentOutcome);

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const db = <A, E>(effect: Effect.Effect<A, E>) => Effect.orDie(effect);

const outcomeOf = (run: WorkflowRun): AgentOutcome => {
  if (run.status === "completed") {
    return isOutcome(run.result)
      ? run.result
      : { ok: false, reason: "the agent run returned no outcome" };
  }
  return { ok: false, reason: run.detail ?? run.status };
};

const jobOutcome = (run: WorkflowRun): JobOutcome =>
  run.status === "completed" ||
  run.status === "stopped" ||
  run.status === "skipped" ||
  run.status === "cancelled"
    ? run.status
    : "stopped";

const wakeText = (name: string, runId: string, run: WorkflowRun, job: JobRow): string => {
  const outcome = jobOutcome(run);
  const detail =
    outcome === "completed" || run.detail === null || run.detail === "" ? "" : `: ${run.detail}`;
  const head = `Workflow script "${name}" (run ${runId}) ${outcome}${detail}.`;
  if (outcome !== "completed" || job.resultJson === null) return head;
  const done = parseJson(job.resultJson) as ScriptDone;
  if (!done.ok) return head;
  const body = jsonText(done.result);
  return `${head}\nResult: ${body.length > 4096 ? `${body.slice(0, 4096)}…` : body}`;
};

const oversized = (body: SettleBody) =>
  "outcome" in body && utf8Bytes(jsonText(body.outcome)) > MAX_SCRIPT_BYTES;

const openCalls = (events: ReadonlyArray<EventRow>) => {
  const settled = new Set(
    events.filter((event) => event.kind === "settle").map((event) => event.callName),
  );
  return events.filter(
    (event) =>
      event.kind === "call" && !isChildless(event.body as CallBody) && !settled.has(event.callName),
  );
};

const ended = (run: WorkflowRun) => run.endedAt !== null;

interface LaunchFailure {
  readonly message: string;
  readonly held?: boolean;
  readonly startRefused?: boolean;
  readonly stopping?: boolean;
  readonly cancelling?: boolean;
}

type Launched = Result.Result<{ readonly runId: string }, LaunchFailure>;

type Recovered =
  | { readonly child: string }
  | {
      readonly closed: string;
      readonly startRefused: boolean;
      readonly stopping: boolean;
      readonly cancelling: boolean;
    }
  | { readonly held: true };

const refusalOf = (failure: LaunchFailure): AttemptRefusal => ({
  kind: failure.startRefused === true ? "start_refused" : "refused",
  reason: failure.message,
});

const refusedClose = (failure: LaunchFailure): UnboundClose => ({
  status: "refused",
  startRefused: failure.message,
  refusal: refusalOf(failure),
});

const routedClose = (failure: LaunchFailure): UnboundClose => ({
  status: "refused",
  refusal: refusalOf(failure),
});

const STOPPING_REASON = "the script stopped before this agent was admitted";
const CANCELLING_REASON = "an ancestor is cancelling this script";
const PAUSED_REASON = "the script is paused; the agent starts after resume";
const CLOSED_REASON = "this attempt was already closed";
const FULL_REASON = "the orchestration tree is full; the agent waits for a slot";

const FULL: AttemptCapacity = { _tag: "Full" };

const stoppingClose = (failure: LaunchFailure): UnboundClose => ({
  status: "stopped",
  settle: { error: { name: "ScriptStopping", message: failure.message } },
});

// The settle is not journaled here: it must enter the log in delivery order, and `repair` re-queues it from the refusal.
const cancellingClose = (failure: LaunchFailure): UnboundClose => ({
  status: "stopped",
  refusal: { kind: "refused", reason: failure.message },
});

const attemptFor = (runId: string, name: string, call: AgentCall, routing?: CallRouting) => {
  const attemptKey = call.attemptKey ?? name;
  return {
    callerThreadId: call.callerThreadId,
    scriptRunId: runId,
    attemptKey,
    attemptIndex: indexOfKey(attemptKey),
    ...(routing === undefined ? {} : { roleSlug: routing.roleSlug, routeJson: routing.routeJson }),
  };
};

const closedAttempt = (attempt: AttemptRow) =>
  attempt.status === "settled" || attempt.status === "refused" || attempt.status === "stopped";

const pauseText = (
  scriptName: string,
  scriptRunId: string,
  childRunId: string,
  run: WorkflowRun,
  label: string | undefined,
): string => {
  const who = label === undefined ? "an agent" : `agent "${label}"`;
  const why = run.detail === null || run.detail === "" ? "" : `: ${run.detail.slice(0, 300)}`;
  return `Workflow script "${scriptName}" (run ${scriptRunId}): ${who} (run ${childRunId}) is paused and needs you${why}. Resume it with \`umcode workflow resume ${childRunId}\` or stop it with \`umcode workflow cancel ${childRunId}\`.`;
};

interface Reusable {
  readonly fromRunId: string;
  readonly callHash: string;
  readonly outcome: AgentOutcome;
  readonly model: ModelRef | undefined;
}

const normalizeModelRef = (ref: ModelRef) => ({
  instanceId: ref.instanceId,
  model: ref.model,
  options: (ref.options ?? []).map((entry) => ({ id: entry.id, value: entry.value })),
});

const modelRefOf = (
  selection:
    | {
        readonly instanceId: string;
        readonly model: string;
        readonly options?:
          | ReadonlyArray<{ readonly id: string; readonly value: unknown }>
          | undefined;
      }
    | null
    | undefined,
): ModelRef | undefined =>
  selection === null || selection === undefined
    ? undefined
    : {
        instanceId: selection.instanceId,
        model: selection.model,
        ...(selection.options === undefined ? {} : { options: selection.options }),
      };

const isModelRef = (value: unknown): value is ModelRef =>
  isRecord(value) && typeof value.instanceId === "string" && typeof value.model === "string";

const optionList = (value: unknown) =>
  Array.isArray(value)
    ? value.flatMap((entry) =>
        isRecord(entry) &&
        typeof entry.id === "string" &&
        (typeof entry.value === "string" || typeof entry.value === "boolean")
          ? [{ id: entry.id, value: entry.value }]
          : [],
      )
    : undefined;

/** A model as the launch contract takes it: option values narrowed to strings and booleans. */
const launchModelOf = (value: unknown): AgentCall["model"] => {
  if (!isRecord(value) || typeof value.instanceId !== "string" || typeof value.model !== "string") {
    return undefined;
  }
  const options = optionList(value.options);
  return {
    instanceId: value.instanceId,
    model: value.model,
    ...(options === undefined || options.length === 0 ? {} : { options }),
  };
};

const explicitModelOf = (opts: Record<string, unknown>): AgentCall["model"] =>
  launchModelOf(opts.model);

const EXCLUDE_LIMIT = 8;

const excludeModelsOf = (opts: Record<string, unknown>): ReadonlyArray<string> | undefined =>
  Array.isArray(opts.excludeModels)
    ? opts.excludeModels
        .filter((entry): entry is string => typeof entry === "string")
        .slice(0, EXCLUDE_LIMIT)
    : undefined;

const chargeOf = (usage: Usage): BudgetCharge => ({
  delta: usage.tokens,
  usageUnknown: usage.unknown,
  threadId: usage.threadId,
});

export const makeDriver = (env: DriverEnv) => {
  const { store, workflows, wakes, threads, defaultModel, scope } = env;
  const driving = new Set<string>();

  // The worker launches before its step records the thread, so an unreadable run or a missing link proves nothing.
  const workerThreadOf = Effect.fn("forkWorkflows.workerThreadOf")(function* (childRunId: string) {
    const detail = yield* workflows.get(childRunId).pipe(Effect.result);
    if (Result.isFailure(detail)) return undefined;
    return detail.success.steps.find((step) => step.threadId !== null)?.threadId ?? undefined;
  });

  const usageOf = Effect.fn("forkWorkflows.usageOf")(function* (
    childRunId: string,
  ): Effect.fn.Return<Usage> {
    const detail = yield* workflows.get(childRunId).pipe(Effect.result);
    if (Result.isFailure(detail)) return { tokens: 0, unknown: true };
    const threadId = detail.success.steps.find((step) => step.threadId !== null)?.threadId;
    if (threadId === null || threadId === undefined) return { tokens: 0, unknown: false };
    const records = yield* threads
      .getThreadRecords(ThreadId.make(threadId), ["providerTurns", "runs"])
      .pipe(Effect.result);
    const shell = yield* threads.getThreadShell(ThreadId.make(threadId)).pipe(Effect.result);
    const completedRun = Result.isSuccess(records)
      ? records.success.runs?.findLast((run) => run.status === "completed")
      : undefined;
    const picked =
      completedRun?.modelSelection ??
      (Result.isSuccess(shell) ? shell.success?.modelSelection : undefined);
    const model = modelRefOf(picked);
    if (Result.isFailure(records)) return { tokens: 0, unknown: true, threadId, model };
    return { ...turnsUsage(records.success.providerTurns), threadId, model };
  });

  const reusableOf = Effect.fn("forkWorkflows.reusableOf")(function* (
    job: JobRow,
    payload: ScriptPayload,
  ) {
    const found = new Map<string, Reusable>();
    const from = payload.resumeFromRunId;
    if (from === undefined) return found;
    const sourceJob = yield* db(store.jobByRun(from));
    if (
      sourceJob === null ||
      sourceJob.callerThreadId !== job.callerThreadId ||
      sourceJob.state !== "ended"
    ) {
      return found;
    }
    const events = yield* db(store.events(from));
    const outcomes = new Map<string, { outcome: AgentOutcome; model: ModelRef | undefined }>();
    for (const event of events) {
      const body = event.body as { readonly outcome?: unknown; readonly model?: unknown };
      if (event.kind === "settle" && event.callName !== null && isOutcome(body.outcome)) {
        if (body.outcome.ok) {
          outcomes.set(event.callName, {
            outcome: body.outcome,
            model: isModelRef(body.model) ? body.model : undefined,
          });
        }
      }
    }
    for (const event of events) {
      const settled = event.callName === null ? undefined : outcomes.get(event.callName);
      const callHash = (event.body as CallBody).callHash;
      if (event.kind === "call" && settled !== undefined && typeof callHash === "string") {
        found.set(event.callName!, { fromRunId: from, callHash, ...settled });
      }
    }
    return found;
  });

  const startAgent = (call: AgentCall) =>
    workflows
      .start(HOST_AGENT, call, {
        idempotencyKey: `${call.scriptRunId}/${call.attemptKey ?? call.name}`,
        version: HOST_AGENT_VERSION,
        parent: { runId: call.scriptRunId, wait: "agents" },
        subject: subjectReference("subject", { threadId: call.callerThreadId }),
      })
      .pipe(Effect.result);

  const fencedStart = Effect.fn("forkWorkflows.fencedStart")(function* (
    runId: string,
    name: string,
    call: AgentCall,
    reservationId: string | null,
  ) {
    const fenced = yield* scriptHooks.fence(attemptFor(runId, name, call), reservationId);
    if (!fenced.ok) {
      return Result.fail(
        fenced.cancelling === true
          ? { message: CANCELLING_REASON, cancelling: true }
          : { message: fenced.reason },
      ) as Launched;
    }
    const started = yield* startAgent(call);
    return Result.isSuccess(started)
      ? (started as Launched)
      : (Result.fail({ message: started.failure.message, startRefused: true }) as Launched);
  });

  // Step 1 reserves, step 2 is the store's single commit point, step 3 releases a reservation the decision did not use.
  const admitAttempt = Effect.fn("forkWorkflows.admitAttempt")(function* (
    runId: string,
    name: string,
    call: AgentCall,
    routing: CallRouting | undefined,
  ): Effect.fn.Return<Result.Result<AttemptRow, LaunchFailure>> {
    const attempt = attemptFor(runId, name, call, routing);
    const input = {
      runId,
      callName: name,
      attemptKey: attempt.attemptKey,
      attemptIndex: attempt.attemptIndex,
      payloadJson: jsonText(call),
      payloadHash: hashOf(call),
      modelJson: call.model === undefined ? null : jsonText(call.model),
      routeJson: routing?.routeJson ?? null,
    };
    // A paused run skips the reservation; the decision below still re-reads the pause.
    const paused = ((yield* db(store.jobByRun(runId)))?.pausedAt ?? null) !== null;
    const verdict = paused ? null : yield* scriptHooks.admit(attempt);
    if (verdict !== null && !verdict.ok && verdict.hold === undefined) {
      yield* db(
        store.refuseAttempt(
          { ...input, reservationId: null },
          { kind: "refused", reason: verdict.reason },
        ),
      );
      return Result.fail({ message: verdict.reason });
    }
    const capacity: AttemptCapacity =
      verdict === null || !verdict.ok
        ? FULL
        : verdict.reservationId === undefined
          ? { _tag: "Untracked" }
          : { _tag: "Reserved", reservationId: verdict.reservationId };
    const decision = yield* db(store.decideAttempt({ ...input, capacity }));
    const reserved = capacity._tag === "Reserved";
    switch (decision._tag) {
      case "Admitted":
        return Result.succeed(decision.row);
      case "Held":
        if (reserved) yield* scriptHooks.release(attempt, "held");
        return Result.fail({
          message: decision.reason === "paused" ? PAUSED_REASON : FULL_REASON,
          held: true,
        });
      case "Stopping":
        return Result.fail({ message: STOPPING_REASON, stopping: true });
      case "Closed":
        if (reserved) yield* scriptHooks.release(attempt, "refused");
        return Result.fail({ message: decision.row.refusal?.reason ?? CLOSED_REASON });
    }
  });

  const admitAndStart = Effect.fn("forkWorkflows.admitAndStart")(function* (
    runId: string,
    name: string,
    call: AgentCall,
    prior: AttemptRow | null,
    routing?: CallRouting,
  ) {
    if (prior?.status === "admitted") {
      return yield* fencedStart(runId, name, call, prior.reservationId);
    }
    const admitted = yield* admitAttempt(runId, name, call, routing);
    if (Result.isFailure(admitted)) return Result.fail(admitted.failure) as Launched;
    return yield* fencedStart(runId, name, call, admitted.success.reservationId);
  });

  const adoptChild = Effect.fn("forkWorkflows.adoptChild")(function* (
    runId: string,
    event: EventRow,
    call: AgentCall,
    childRunId: string,
  ) {
    const name = event.callName!;
    if (call.attemptKey === undefined) {
      if (event.childRunId !== childRunId) yield* db(store.setChild(runId, name, childRunId));
    } else {
      yield* db(store.bindAttemptChild(runId, call.attemptKey, childRunId));
    }
    yield* scriptHooks.bind(attemptFor(runId, name, call), childRunId);
    return { child: childRunId } satisfies Recovered;
  });

  // A child run already bound to the attempt is always adopted; only an unbound attempt launches, and a failed launch closes it only while it is still unbound.
  const recoverAttempt = Effect.fn("forkWorkflows.recoverAttempt")(function* (
    runId: string,
    event: EventRow,
    call: AgentCall,
    prior: AttemptRow | null,
    launch: Effect.Effect<Launched>,
    close: (failure: LaunchFailure) => UnboundClose,
    strictRelease = false,
  ) {
    const name = event.callName!;
    const key = call.attemptKey ?? name;
    const known =
      (call.attemptKey === undefined ? event.childRunId : null) ?? prior?.childRunId ?? null;
    if (known !== null) return yield* adoptChild(runId, event, call, known);
    const started = yield* launch;
    if (Result.isSuccess(started)) {
      return yield* adoptChild(runId, event, call, started.success.runId);
    }
    if (started.failure.held === true) return { held: true } satisfies Recovered;
    const closing =
      started.failure.stopping === true
        ? stoppingClose(started.failure)
        : started.failure.cancelling === true
          ? cancellingClose(started.failure)
          : close(started.failure);
    const raced = yield* db(store.closeUnboundAttempt(runId, name, closing, key));
    if (raced !== null) return yield* adoptChild(runId, event, call, raced);
    yield* Effect.logWarning("A workflow agent run was not started.", {
      call: key,
      message: started.failure.message,
    });
    const releaseReason = started.failure.cancelling === true ? "cancelling" : closing.status;
    if (strictRelease) {
      yield* db(scriptHooks.releaseStrict(attemptFor(runId, name, call), releaseReason));
    } else {
      yield* scriptHooks.release(attemptFor(runId, name, call), releaseReason);
    }
    return {
      closed: started.failure.message,
      startRefused: started.failure.startRefused === true,
      stopping: started.failure.stopping === true,
      cancelling: started.failure.cancelling === true,
    } satisfies Recovered;
  });

  const startScript = (job: JobRow) =>
    workflows
      .start(HOST_SCRIPT, parseJson(job.payloadJson), {
        idempotencyKey: job.startKey,
        version: job.hostVersion,
        subject: subjectReference("subject", { threadId: job.callerThreadId }),
      })
      .pipe(Effect.result);

  const runPhase = Effect.fn("forkWorkflows.runPhase")(function* (
    job: JobRow,
    payload: ScriptPayload,
  ) {
    const runId = job.runId!;
    const everything = yield* db(store.events(runId));
    const recorded = everything.filter((event) => event.kind === "call" || event.kind === "settle");
    const budgetOf = new Map(
      everything
        .filter((event) => event.kind === "budget" && event.callName !== null)
        .map((event) => [event.callName!, event.body as BudgetBody] as const),
    );
    const recordedLogs = everything.filter((event) => event.kind === "log").length;
    const total = effectiveBudget(payload);
    // Every charge and retry already journaled counts before the first live call, replayed or not.
    const durableSpent = yield* db(store.spentTotal(runId));
    const priorRetries = yield* db(store.retryCount(runId));
    const reusable = yield* reusableOf(job, payload);
    const settledNames = new Set(
      recorded.filter((event) => event.kind === "settle").map((event) => event.callName),
    );
    const replayedNames = new Set(
      recorded.filter((event) => event.kind === "call").map((event) => event.callName),
    );
    const phase = yield* Effect.scope;
    const lock = yield* Semaphore.make(1);
    const inbox = yield* Queue.unbounded<Inbox>();
    const stopped = yield* Deferred.make<void>();
    const settleQ: Array<SettleEntry> = [];
    const current = new Map<string, AgentCall>();
    const routingOf = new Map<string, CallRouting>();
    const held = new Set<string>();
    const keyOf = (name: string) => current.get(name)?.attemptKey ?? name;
    const settleWithCharge = Effect.fn("forkWorkflows.settleWithCharge")(function* (
      entry: SettleEntry,
      body: SettleBody,
    ) {
      const known = budgetOf.get(entry.name);
      const key = keyOf(entry.name);
      held.delete(entry.name);
      yield* scriptHooks.release({ scriptRunId: runId, attemptKey: key }, "terminal");
      const retried =
        entry.child === undefined &&
        known === undefined &&
        (yield* db(store.attemptsOf(runId, entry.name))).some((row) => row.charged);
      if ((entry.child === undefined && !retried) || known !== undefined) {
        yield* db(store.appendSettle(runId, entry.name, body));
        yield* db(store.closeAttempt(runId, key, "settled"));
        if (known !== undefined) state.spent = Math.max(state.spent, known.spent);
        return body;
      }
      const usage =
        entry.child === undefined ? { tokens: 0, unknown: false } : yield* usageOf(entry.child);
      const recorded: SettleBody =
        "outcome" in body && usage.model !== undefined ? { ...body, model: usage.model } : body;
      const saved = yield* db(
        store.settleCharged(runId, entry.name, recorded, chargeOf(usage), key),
      );
      const budget = saved.budget.body as BudgetBody;
      budgetOf.set(entry.name, budget);
      state.spent = Math.max(state.spent, budget.spent);
      return recorded;
    });
    const idOf = new Map<string, number>();
    const labelOf = new Map<string, string>();
    const childOf = new Map<string, string>();
    const occurrences = new Map<string, number>();
    const state = {
      cursor: 0,
      idle: false,
      live: false,
      closed: false,
      calls: priorRetries,
      logs: 0,
      spent: 0,
    };

    const stopLocked = Effect.fn("forkWorkflows.stopLocked")(function* (
      reason: DrainReason,
      done: ScriptDone | null,
    ) {
      if (state.closed) return;
      state.closed = true;
      yield* db(store.stopping(runId, ["running"], reason, done === null ? null : jsonText(done)));
      yield* Deferred.succeed(stopped, undefined);
    });
    const stopRunning = (reason: DrainReason, done: ScriptDone | null) =>
      lock.withPermits(1)(stopLocked(reason, done));
    const diverge = (message: string) =>
      stopRunning("failed", { ok: false, error: `script is not deterministic: ${message}` });

    const offered = { admitHeld: false };
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        registerHeldRun(runId, {
          callerThreadId: job.callerThreadId,
          // Never filtered on `held`: a wake may land while the call that will be held is still being decided.
          offer: () => {
            if (offered.admitHeld) return;
            offered.admitHeld = true;
            Queue.offerUnsafe(inbox, { t: "admitHeld" });
          },
        }),
      ),
      (unregister) => Effect.sync(unregister),
    );

    const realm = yield* Effect.acquireRelease(
      Effect.sync(() =>
        realmHooks.open({
          script: payload.script,
          args: payload.args,
          concurrency: effectiveConcurrency(payload),
          budget: total,
          host: { onMessage: (message) => void Queue.offerUnsafe(inbox, message) },
        }),
      ),
      (session) => Effect.promise(() => session.terminate()),
    );

    const wakeInbox = Queue.offer(inbox, { t: "settleReady" }).pipe(Effect.asVoid);
    const tellPause = Effect.fn("forkWorkflows.tellPause")(function* (
      name: string,
      childRunId: string,
      run: WorkflowRun,
    ) {
      const commandId = `fork-wf:${childRunId}:pause:${run.pauses}`;
      const text = pauseText(payload.meta.name, runId, childRunId, run, labelOf.get(name));
      yield* db(
        store.notice({
          commandId,
          messageId: `fork-wf-msg:${childRunId}:pause:${run.pauses}`,
          runId,
          threadId: job.callerThreadId,
          projectId: job.projectId,
          text,
        }),
      );
      yield* Effect.gen(function* () {
        const row = yield* db(store.wake(commandId));
        if (row !== null) yield* wakes.deliver(row);
      }).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.failCause(cause as Cause.Cause<never>)
            : Effect.logWarning("A workflow pause notice could not be delivered yet.", {
                childRunId,
                cause: Cause.pretty(cause),
              }),
        ),
      );
    });
    const watchPauses = (name: string, childRunId: string) =>
      Effect.forkIn(
        Effect.gen(function* () {
          let notified = 0;
          for (;;) {
            const run = yield* workflows.waitFor(
              childRunId,
              (candidate) => ended(candidate) || needsPerson(candidate, notified),
            );
            if (ended(run)) return;
            const queued = yield* tellPause(name, childRunId, run).pipe(
              Effect.as(true),
              Effect.catchCause((cause) =>
                Cause.hasInterruptsOnly(cause)
                  ? Effect.failCause(cause as Cause.Cause<never>)
                  : Effect.logWarning("A workflow pause notice failed.", {
                      childRunId,
                      cause: Cause.pretty(cause),
                    }).pipe(Effect.as(false)),
              ),
            );
            if (queued) notified = run.pauses;
            else yield* Effect.sleep(Duration.millis(PAUSE_RETRY_MS));
          }
        }),
        phase,
      );
    const watchChild = Effect.fn("forkWorkflows.watchChild")(function* (
      name: string,
      childRunId: string,
    ) {
      yield* Effect.forkIn(
        workflows.waitFor(childRunId, ended).pipe(
          Effect.flatMap((run) =>
            Queue.offer(inbox, {
              t: "attemptEnded",
              name,
              child: childRunId,
              outcome: outcomeOf(run),
            }),
          ),
        ),
        phase,
      );
      yield* watchPauses(name, childRunId);
    });

    const nameFor = (message: CallMessage) => {
      const opts = isRecord(message.opts) ? message.opts : {};
      const key = canonicalJson([message.prompt, message.opts]);
      const n = (occurrences.get(key) ?? 0) + 1;
      occurrences.set(key, n);
      const label = typeof opts.label === "string" ? opts.label : undefined;
      return { name: callName(label, message.prompt, message.opts, n), opts, label };
    };

    const callOf = (
      message: CallMessage,
      name: string,
      opts: Record<string, unknown>,
      label: string | undefined,
    ): AgentCall => {
      const model = explicitModelOf(opts) ?? payload.target?.model;
      const phaseTitle = typeof opts.phase === "string" ? opts.phase : message.phase;
      return {
        scriptRunId: runId,
        name,
        callerThreadId: job.callerThreadId,
        projectId: payload.target?.project ?? job.projectId,
        brief: message.prompt,
        ...(label === undefined ? {} : { label }),
        ...(phaseTitle === undefined ? {} : { phase: phaseTitle }),
        ...(isRecord(opts.schema) ? { schema: opts.schema as AgentCall["schema"] } : {}),
        ...(model === undefined ? {} : { model }),
        runtimeMode: payload.runtimeMode,
        interactionMode: payload.interactionMode,
      };
    };

    const bodyOf = (call: AgentCall, message: CallMessage, routing?: CallRouting): CallBody => ({
      ...(routing === undefined ? {} : { routing }),
      hash: hashOf([message.prompt, message.opts]),
      label: call.label,
      phase: call.phase,
      callHash: hashOf(call),
      call,
    });

    // `opts.model` wins over `role`; the role then names the agent without choosing its target.
    const routeOf = Effect.fn("forkWorkflows.routeOf")(function* (
      call: AgentCall,
      opts: Record<string, unknown>,
    ) {
      const roleSlug = typeof opts.role === "string" ? opts.role : undefined;
      if (roleSlug === undefined) return { call } as const;
      const excludeModels = excludeModelsOf(opts);
      const explicit = explicitModelOf(opts);
      if (explicit !== undefined) {
        const routeJson = jsonText({
          roleSlug,
          via: "explicit",
          entryIndex: -1,
          target: { providerInstanceId: explicit.instanceId, model: explicit.model },
          skipped: [],
        });
        return {
          call,
          routing: { roleSlug, chainLength: 0, retryOnLimit: false, routeJson },
        } as const;
      }
      const inherited =
        excludeModels === undefined || excludeModels.length === 0
          ? undefined
          : (call.model ?? launchModelOf(yield* defaultModel(call.projectId)) ?? null);
      const routed = yield* scriptHooks.route({
        callerThreadId: job.callerThreadId,
        projectId: call.projectId,
        runtimeMode: call.runtimeMode,
        roleSlug,
        excludeModels,
        ...(inherited === undefined ? {} : { inherited }),
      });
      if (routed.kind === "refused") return { call, refused: routed.message } as const;
      if (routed.kind === "unrouted") return { call } as const;
      const routing: CallRouting = {
        roleSlug,
        chainLength: routed.chainLength,
        retryOnLimit: opts.retryOnLimit !== false,
        ...(excludeModels === undefined ? {} : { excludeModels }),
        routeJson: routed.routeJson,
      };
      const model = routed.target ?? inherited ?? undefined;
      return { call: model === undefined ? call : { ...call, model }, routing } as const;
    });

    const refuse = Effect.fn("forkWorkflows.refuse")(function* (
      name: string,
      body: CallBody,
      error: ErrorName,
      message: string,
    ) {
      yield* db(store.appendCall(runId, name, { ...body, refused: { name: error, message } }));
      settleQ.push({ name, body: { error: { name: error, message } } });
      yield* wakeInbox;
    });

    const retryable = (name: string) => {
      const routing = routingOf.get(name);
      return routing !== undefined && routing.retryOnLimit && routing.chainLength > 1;
    };

    // One decision per attempt: admitted and started, held for capacity, or closed; a routed start refusal goes to the next target.
    const launchAttempt = Effect.fn("forkWorkflows.launchAttempt")(function* (
      event: EventRow,
      call: AgentCall,
      prior: AttemptRow | null,
    ): Effect.fn.Return<void> {
      const name = event.callName!;
      current.set(name, call);
      const routed = retryable(name);
      const recovered = yield* recoverAttempt(
        runId,
        event,
        call,
        prior,
        admitAndStart(runId, name, call, prior, routingOf.get(name)),
        routed ? routedClose : refusedClose,
      );
      if ("held" in recovered) {
        held.add(name);
        return;
      }
      if ("closed" in recovered) {
        if (recovered.stopping) return yield* stopLocked("cancelled", null);
        if (routed && recovered.startRefused) {
          return yield* retryCall(name, null, recovered.closed, "start_refused");
        }
        settleQ.push({ name, body: { outcome: { ok: false, reason: recovered.closed } } });
        return yield* wakeInbox;
      }
      childOf.set(name, recovered.child);
      // Before startLive, a recorded call's child is watched by startLive itself.
      const watch = state.live || !replayedNames.has(name);
      if (watch && !settledNames.has(name)) yield* watchChild(name, recovered.child);
    });

    const failedTargets = (rows: ReadonlyArray<AttemptRow>, last: "start_refused" | "cooldown") =>
      rows.flatMap((row, index): ReadonlyArray<ScriptFailedTarget> => {
        const model = (parseJson(row.payloadJson) as AgentCall).model;
        if (model === undefined) return [];
        const decided = rows[index + 1]?.decisionJson;
        const reason =
          decided == null ? last : (parseJson(decided) as { readonly reason?: unknown }).reason;
        return [
          {
            providerInstanceId: model.instanceId,
            model: model.model,
            reason: reason === "start_refused" ? "start_refused" : "cooldown",
          },
        ];
      });

    const exhausted = (name: string, child: string | null, reason: string) => {
      settleQ.push({
        name,
        body: { outcome: { ok: false, reason } },
        ...(child === null ? {} : { child }),
      });
      return wakeInbox;
    };

    // Journals the next attempt before it is admitted; the failed one is settled and charged in the same write.
    const retryCall = Effect.fn("forkWorkflows.retryCall")(function* (
      name: string,
      failedChild: string | null,
      reason: string,
      kind: "start_refused" | "cooldown",
    ): Effect.fn.Return<void> {
      const routing = routingOf.get(name)!;
      const call = current.get(name)!;
      const index = indexOfKey(call.attemptKey ?? name);
      const next = index + 1;
      const spent =
        total === undefined ? 0 : Math.max(state.spent, yield* db(store.spentTotal(runId)));
      if (
        state.closed ||
        next >= Math.min(routing.chainLength, MAX_ATTEMPTS) ||
        state.calls >= MAX_CALLS ||
        (total !== undefined && spent >= total)
      ) {
        return yield* exhausted(name, failedChild, reason);
      }
      const rows = yield* db(store.attemptsOf(runId, name));
      const routed = yield* scriptHooks.route({
        callerThreadId: job.callerThreadId,
        projectId: call.projectId,
        runtimeMode: call.runtimeMode,
        roleSlug: routing.roleSlug,
        excludeModels: routing.excludeModels,
        failed: failedTargets(rows, kind),
      });
      if (routed.kind !== "routed" || routed.target === null) {
        const why = routed.kind === "refused" ? routed.message : "no other target is configured";
        return yield* exhausted(name, failedChild, `${reason} (${why})`);
      }
      const key = attemptKeyOf(name, next);
      const nextCall: AgentCall = { ...call, model: routed.target, attemptKey: key };
      const usage =
        failedChild === null ? { tokens: 0, unknown: false } : yield* usageOf(failedChild);
      const row = yield* db(
        store.appendAttempt({
          runId,
          callName: name,
          attemptIndex: next,
          attemptKey: key,
          payloadJson: jsonText(nextCall),
          payloadHash: hashOf(nextCall),
          modelJson: jsonText(routed.target),
          routeJson: routed.routeJson,
          decisionJson: jsonText({
            failedAttempt: index,
            reason: kind,
            detail: reason.slice(0, 300),
          }),
          failed: {
            attemptKey: call.attemptKey ?? name,
            tokenDelta: usage.tokens,
            tokenUnknown: usage.unknown,
          },
        }),
      );
      state.spent += usage.tokens;
      state.calls += 1;
      yield* scriptHooks.release(attemptFor(runId, name, call), "terminal");
      routingOf.set(name, { ...routing, routeJson: routed.routeJson });
      const event = yield* db(store.call(runId, name));
      if (event === null) return yield* exhausted(name, null, reason);
      yield* launchAttempt(event, nextCall, row);
    });

    const attemptEnded = Effect.fn("forkWorkflows.attemptEnded")(function* (
      name: string,
      child: string,
      outcome: AgentOutcome,
    ) {
      if (childOf.get(name) !== child) return;
      if (outcome.ok || state.closed || !retryable(name)) {
        settleQ.push({ name, body: { outcome }, child });
        return yield* wakeInbox;
      }
      const worker = yield* workerThreadOf(child);
      const verdict =
        worker === undefined ? { preExecution: false } : yield* scriptHooks.classify(worker);
      if (!verdict.preExecution) {
        settleQ.push({ name, body: { outcome }, child });
        return yield* wakeInbox;
      }
      const reason = outcome.reason;
      yield* retryCall(name, child, reason, "cooldown");
    });

    // Re-decides held attempts in call order; while paused nothing is re-decided, so a release never loops back here.
    const admitHeld = Effect.fn("forkWorkflows.admitHeld")(function* () {
      if (held.size === 0) return;
      if (((yield* db(store.jobByRun(runId)))?.pausedAt ?? null) !== null) return;
      for (const row of yield* db(store.heldAttempts(runId))) {
        if (state.closed) return;
        const name = row.callName;
        const call = current.get(name);
        if (!held.has(name) || call === undefined || keyOf(name) !== row.attemptKey) continue;
        held.delete(name);
        const event = yield* db(store.call(runId, name));
        if (event === null) continue;
        yield* launchAttempt(event, call, row);
      }
    });

    const sameModel = Effect.fn("forkWorkflows.sameModel")(function* (
      call: AgentCall,
      prior: Reusable,
    ) {
      if (call.model !== undefined) return true;
      if (prior.model === undefined) return false;
      const current = yield* defaultModel(call.projectId);
      return (
        current !== undefined &&
        canonicalJson(normalizeModelRef(current)) === canonicalJson(normalizeModelRef(prior.model))
      );
    });

    const liveCall = (message: CallMessage) =>
      lock.withPermits(1)(
        Effect.gen(function* () {
          const { name, opts, label } = nameFor(message);
          if (state.closed) return;
          state.calls += 1;
          idOf.set(name, message.id);
          const call = callOf(message, name, opts, label);
          const body = bodyOf(call, message);
          labelOf.set(name, call.label ?? call.brief.slice(0, 60));
          if (state.calls > MAX_CALLS) {
            realm.send({
              t: "reject",
              id: message.id,
              name: "LimitError",
              message: `A script may call agent() at most ${MAX_CALLS} times.`,
            });
            return;
          }
          let admitted = call;
          if (opts.schema !== undefined) {
            const checked = isRecord(opts.schema)
              ? schemaHooks.check(opts.schema as JsonObject)
              : undefined;
            if (checked === undefined || !checked.ok) {
              return yield* refuse(
                name,
                body,
                "AgentSchemaError",
                checked === undefined ? "schema: it must be a JSON Schema object" : checked.message,
              );
            }
            admitted = { ...call, schema: checked.schema };
          }
          const parent = yield* workflows.get(runId).pipe(Effect.result);
          if (Result.isFailure(parent) || ended(parent.success.run)) {
            return yield* stopLocked("cancelled", null);
          }
          const prior = reusable.get(name);
          if (
            prior !== undefined &&
            prior.callHash === hashOf({ ...admitted, scriptRunId: prior.fromRunId }) &&
            (yield* sameModel(admitted, prior))
          ) {
            yield* db(
              store.appendCall(runId, name, {
                ...bodyOf(admitted, message),
                reused: { fromRunId: prior.fromRunId },
              }),
            );
            settleQ.push({ name, body: { outcome: prior.outcome, model: prior.model } });
            return yield* wakeInbox;
          }
          const spent = Math.max(state.spent, durableSpent);
          if (total !== undefined && spent >= total) {
            return yield* refuse(
              name,
              body,
              "LimitError",
              `BudgetExceeded: the token budget of ${total} is spent (${spent} used).`,
            );
          }
          const routed = yield* routeOf(admitted, opts);
          if ("refused" in routed)
            return yield* refuse(name, body, "AgentRoleError", routed.refused);
          if (routed.routing !== undefined) routingOf.set(name, routed.routing);
          const event = yield* db(
            store.appendCall(runId, name, bodyOf(routed.call, message, routed.routing)),
          );
          yield* launchAttempt(event, routed.call, null);
        }),
      );

    // Follows the recorded attempts in order: the latest one is adopted, re-decided, retried only after a start refusal, or settled.
    const repair = Effect.fn("forkWorkflows.repair")(function* (event: EventRow, body: CallBody) {
      const name = event.callName!;
      const rows = yield* db(store.attemptsOf(runId, name));
      const latest = rows.at(-1) ?? null;
      if (body.routing !== undefined) {
        routingOf.set(
          name,
          latest?.routeJson == null
            ? body.routing
            : { ...body.routing, routeJson: latest.routeJson },
        );
      }
      const call =
        latest === null || latest.attemptIndex === 0
          ? body.call
          : (parseJson(latest.payloadJson) as AgentCall);
      current.set(name, call);
      if (latest !== null && closedAttempt(latest)) {
        if (
          latest.status === "settled" ||
          (latest.status === "stopped" && latest.refusal === null)
        ) {
          return;
        }
        const reason = latest.refusal?.reason ?? "the agent was not started";
        if (latest.refusal?.kind === "start_refused" && retryable(name)) {
          return yield* retryCall(name, null, reason, "start_refused");
        }
        settleQ.push({ name, body: { outcome: { ok: false, reason } } });
        return yield* wakeInbox;
      }
      yield* launchAttempt(event, call, latest);
    });

    const replayCall = (message: CallMessage) =>
      lock.withPermits(1)(
        Effect.gen(function* () {
          const { name } = nameFor(message);
          if (state.closed) return;
          state.calls += 1;
          const event = recorded[state.cursor];
          if (event === undefined || event.kind !== "call" || event.callName !== name) {
            const expected =
              event === undefined ? "the end of the log" : `${event.callName ?? event.kind}`;
            return yield* stopLocked("failed", {
              ok: false,
              error: `script is not deterministic: expected ${expected} at seq ${event?.seq ?? "end"}, got ${name}`,
            });
          }
          state.cursor += 1;
          idOf.set(name, message.id);
          const body = event.body as CallBody;
          labelOf.set(name, body.call.label ?? body.call.brief.slice(0, 60));
          if (!isChildless(body) && !settledNames.has(name)) yield* repair(event, body);
        }),
      );

    const post = (message: Parameters<typeof realm.send>[0]) =>
      Effect.sync(() => {
        state.idle = false;
        realm.send(message);
      });

    const sendSettle = (name: string, body: SettleBody) => {
      const id = idOf.get(name);
      if (id === undefined) return Effect.succeed(false);
      const spent = state.spent;
      if ("error" in body) {
        return post({
          t: "reject",
          id,
          name: body.error.name,
          message: body.error.message,
          spent,
        }).pipe(Effect.as(true));
      }
      return post({ t: "settle", id, value: jsonText(body.outcome), spent }).pipe(Effect.as(true));
    };

    const startLive = Effect.gen(function* () {
      state.live = true;
      state.spent = Math.max(state.spent, yield* db(store.spentTotal(runId)));
      for (const event of recorded) {
        const name = event.callName;
        if (event.kind !== "call" || name === null || settledNames.has(name)) continue;
        const body = event.body as CallBody;
        if (body.refused !== undefined) {
          settleQ.push({ name, body: { error: body.refused } });
          continue;
        }
        if (body.startRefused !== undefined) {
          settleQ.push({
            name,
            body: { outcome: { ok: false, reason: body.startRefused.reason } },
          });
          continue;
        }
        if (body.reused !== undefined) {
          const prior = reusable.get(name);
          settleQ.push({
            name,
            body: {
              outcome: prior?.outcome ?? { ok: false, reason: "the resumed result is gone" },
              model: prior?.model,
            },
          });
          continue;
        }
        const child =
          childOf.get(name) ??
          (current.get(name)?.attemptKey === undefined ? event.childRunId : null);
        if (child !== null && child !== undefined) {
          childOf.set(name, child);
          yield* watchChild(name, child);
        }
      }
    });

    const maybeDeliver: Effect.Effect<void> = Effect.gen(function* () {
      if (!state.idle || state.closed) return;
      if (state.cursor < recorded.length) {
        const event = recorded[state.cursor]!;
        if (event.kind !== "settle" || event.callName === null) {
          return yield* diverge(
            `the script went idle before issuing ${event.callName ?? "a call"} at seq ${event.seq}`,
          );
        }
        state.cursor += 1;
        state.spent = budgetOf.get(event.callName)?.spent ?? state.spent;
        const delivered = yield* sendSettle(event.callName, event.body as SettleBody);
        if (!delivered) {
          return yield* diverge(`the log settles ${event.callName}, which the script never called`);
        }
        return;
      }
      if (!state.live) yield* startLive;
      const entry = settleQ.shift();
      if (entry === undefined) return;
      const body: SettleBody = oversized(entry.body)
        ? { outcome: { ok: false, reason: "The result is larger than 4 MiB." } }
        : entry.body;
      const written = yield* settleWithCharge(entry, body);
      yield* sendSettle(entry.name, written);
    });

    const handle = (message: Inbox): Effect.Effect<void> => {
      switch (message.t) {
        case "call":
          return state.cursor < recorded.length ? replayCall(message) : liveCall(message);
        case "log": {
          state.logs += 1;
          if (state.logs <= recordedLogs || state.logs > MAX_LOGS) return Effect.void;
          const line = { n: state.logs, text: message.text, phase: message.phase ?? null };
          return db(store.appendLog(runId, line));
        }
        case "idle":
          state.idle = true;
          return maybeDeliver;
        case "settleReady":
          return maybeDeliver;
        case "attemptEnded":
          return lock
            .withPermits(1)(attemptEnded(message.name, message.child, message.outcome))
            .pipe(Effect.andThen(maybeDeliver));
        case "admitHeld":
          offered.admitHeld = false;
          return lock.withPermits(1)(admitHeld());
        case "done":
          if (state.cursor < recorded.length) {
            return diverge("the script finished before its recorded events were replayed");
          }
          return message.ok
            ? stopRunning("completed", { ok: true, result: message.result as Schema.Json })
            : stopRunning("failed", { ok: false, error: message.error });
        case "died":
          return stopRunning("failed", { ok: false, error: message.reason });
      }
    };

    const pump = Effect.forever(Queue.take(inbox).pipe(Effect.flatMap(handle)));
    const runEnded = workflows
      .waitFor(runId, ended)
      .pipe(Effect.andThen(stopRunning("cancelled", null)), Effect.andThen(Effect.never));
    yield* Effect.raceFirst(Deferred.await(stopped), Effect.raceFirst(pump, runEnded));
  }, Effect.scoped);

  // The latest attempt of an open call, with the call it runs and its child, if any.
  const latestOf = Effect.fn("forkWorkflows.latestOf")(function* (runId: string, event: EventRow) {
    const latest = (yield* db(store.attemptsOf(runId, event.callName!))).at(-1) ?? null;
    const body = event.body as CallBody;
    const first = latest === null || latest.attemptIndex === 0;
    return {
      latest,
      call: first ? body.call : (parseJson(latest.payloadJson) as AgentCall),
      child: latest?.childRunId ?? (first ? event.childRunId : null),
    };
  });

  const drain = Effect.fn("forkWorkflows.drain")(function* (job: JobRow) {
    const runId = job.runId!;
    for (const event of openCalls(yield* db(store.events(runId)))) {
      const name = event.callName!;
      const { latest, call, child } = yield* latestOf(runId, event);
      if (child !== null) continue;
      if (latest !== null && closedAttempt(latest)) {
        if (latest.refusal !== null) {
          const releaseReason =
            latest.status === "stopped"
              ? latest.refusal.reason === CANCELLING_REASON
                ? "cancelling"
                : "stopped"
              : latest.status === "refused"
                ? "refused"
                : "terminal";
          yield* db(scriptHooks.releaseStrict(attemptFor(runId, name, call), releaseReason));
          yield* db(
            store.appendSettle(runId, name, {
              outcome: { ok: false, reason: latest.refusal.reason },
            }),
          );
        }
        continue;
      }
      // Never admitted: settled ScriptStopping, and no reservation is released for it.
      if (latest === null || latest.status === "held") {
        const key = call.attemptKey ?? name;
        const closing = stoppingClose({ message: STOPPING_REASON });
        const raced = yield* db(store.closeUnboundAttempt(runId, name, closing, key));
        if (raced !== null) yield* adoptChild(runId, event, call, raced);
        continue;
      }
      const admitted = latest.status === "admitted";
      const recovered = yield* recoverAttempt(
        runId,
        event,
        call,
        latest,
        admitted
          ? fencedStart(runId, name, call, latest.reservationId)
          : Effect.succeed(Result.fail({ message: STOPPING_REASON }) as Launched),
        admitted ? refusedClose : stoppingClose,
        true,
      );
      if ("closed" in recovered && recovered.cancelling) {
        yield* db(
          store.appendSettle(runId, name, {
            outcome: { ok: false, reason: recovered.closed },
          }),
        );
      }
    }
    const open = yield* Effect.forEach(openCalls(yield* db(store.events(runId))), (event) =>
      latestOf(runId, event).pipe(Effect.map((found) => ({ event, ...found }))),
    );
    yield* Effect.forEach(
      open.flatMap(({ child }) => (child === null ? [] : [child])),
      (child) =>
        workflows.cancel(child, "script ended").pipe(
          Effect.ignore,
          Effect.andThen(
            workflows.waitFor(child, ended).pipe(
              Effect.timeoutOption(Duration.millis(CHILD_DRAIN_MS)),
              Effect.flatMap((waited) =>
                Option.isNone(waited)
                  ? Effect.logWarning("A workflow agent run did not end in time.", { child })
                  : Effect.void,
              ),
            ),
          ),
        ),
      { concurrency: 8, discard: true },
    );
    for (const { event, call } of open) {
      const key = call.attemptKey ?? event.callName!;
      yield* scriptHooks.release({ scriptRunId: runId, attemptKey: key }, "stopped");
      yield* db(store.closeAttempt(runId, key, "stopped"));
    }
    const charged = new Set(
      (yield* db(store.budgets(runId))).flatMap((event) =>
        event.callName === null ? [] : [event.callName],
      ),
    );
    for (const { event, child } of open) {
      if (child === null || charged.has(event.callName!)) continue;
      const usage = yield* usageOf(child);
      yield* db(store.appendBudget(runId, event.callName!, chargeOf(usage)));
    }
  });

  const finalize = Effect.fn("forkWorkflows.finalize")(function* (job: JobRow, run: WorkflowRun) {
    const runId = job.runId!;
    const payload = parseJson(job.payloadJson) as ScriptPayload;
    const text = wakeText(payload.meta.name, runId, run, job);
    yield* db(
      store.ended(runId, jobOutcome(run), run.detail, {
        commandId: `fork-wf:${runId}:end`,
        messageId: `fork-wf-msg:${runId}:end`,
        threadId: job.callerThreadId,
        projectId: job.projectId,
        text,
      }),
    );
    const wake = yield* db(store.wake(`fork-wf:${runId}:end`));
    if (wake !== null) yield* wakes.deliver(wake);
  });

  const activeDoneWait = Effect.fn("forkWorkflows.activeDoneWait")(function* (
    runId: string,
    waitBase: string,
  ) {
    const detail = yield* workflows.get(runId).pipe(Effect.orElseSucceed(() => null));
    if (detail === null) return waitBase;
    const prefix = `${waitBase}:`;
    let highest = -1;
    for (const step of detail.steps) {
      if (step.kind !== "wait") continue;
      if (step.name !== waitBase && !step.name.startsWith(prefix)) continue;
      if (step.status === "running") return step.name;
      const attempt = step.name === waitBase ? 0 : Number(step.name.slice(prefix.length));
      if (Number.isInteger(attempt) && attempt > highest) highest = attempt;
    }
    return highest < 0 ? waitBase : `${waitBase}:${highest + 1}`;
  });

  const finishRun = Effect.fn("forkWorkflows.finishRun")(function* (job: JobRow) {
    const runId = job.runId!;
    if (job.drainReason === "cancelled") {
      yield* workflows.cancel(runId, "script ended").pipe(Effect.ignore);
    } else {
      if (job.state === "stopping") yield* db(store.finish(runId));
      const signal = { token: job.doneToken, done: parseJson(job.resultJson ?? "null") };
      const waitBase = doneWait(job.doneToken);
      const targetWait = yield* activeDoneWait(runId, waitBase);
      const sent = yield* workflows
        .signal({ runId, wait: targetWait }, signal as Schema.Json, {
          id: `${runId}/done/${targetWait}`,
        })
        .pipe(Effect.result);
      if (Result.isFailure(sent)) {
        yield* Effect.logWarning("A workflow script's result could not be signalled.", {
          runId,
          message: sent.failure.message,
        });
        return;
      }
    }
    const run = yield* workflows.waitFor(runId, ended);
    yield* finalize(job, run);
  });

  const drive = Effect.fn("forkWorkflows.drive")(function* (startKey: string) {
    let job = yield* db(store.job(startKey));
    if (job === null || job.state === "ended") return;
    if (job.state === "admitted" && isAdmitting(startKey)) return;
    if (job.state === "admitted" || job.state === "running") {
      const admittedJob = job;
      const proceeded = yield* whileAdmitting(
        startKey,
        admittedJob.callerThreadId,
        Effect.gen(function* () {
          if (barrierOver(admittedJob.callerThreadId) !== undefined) {
            if (admittedJob.state === "admitted") yield* db(store.refused(startKey));
            return false;
          }
          const started = yield* startScript(admittedJob);
          if (Result.isFailure(started)) {
            yield* Effect.logError("A workflow script could not be started.", {
              startKey,
              message: started.failure.message,
            });
            if (admittedJob.state === "admitted") yield* db(store.refused(startKey));
            return false;
          }
          if (admittedJob.state === "admitted") {
            yield* db(store.started(startKey, started.success.runId));
          }
          return true;
        }),
      );
      if (!proceeded) return;
      job = yield* db(store.job(startKey));
      if (job === null) return;
    }
    if (job.state === "running") {
      yield* runPhase(job, parseJson(job.payloadJson) as ScriptPayload);
      job = yield* db(store.job(startKey));
      if (job === null) return;
    }
    if (job.state === "stopping") {
      yield* drain(job);
      job = yield* db(store.job(startKey));
      if (job === null) return;
    }
    if (job.state === "stopping" || job.state === "finishing") yield* finishRun(job);
  });

  const driveSafely = (startKey: string) =>
    awaitScriptHooks.pipe(
      Effect.andThen(drive(startKey)),
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.failCause(cause as Cause.Cause<never>)
          : Effect.logError("A workflow script drive failed; the backstop scan will retry.", {
              startKey,
              cause: Cause.pretty(cause),
            }),
      ),
    );

  const ensureDriven = (startKey: string): Effect.Effect<void> =>
    Effect.suspend(() => {
      if (driving.has(startKey)) return Effect.void;
      driving.add(startKey);
      return Effect.forkIn(
        Effect.onExit(driveSafely(startKey), () =>
          Effect.sync(() => void driving.delete(startKey)),
        ),
        scope,
      ).pipe(Effect.asVoid);
    });

  const scan = Effect.gen(function* () {
    const open = yield* db(store.openJobs());
    yield* Effect.forEach(open, (job) => ensureDriven(job.startKey), { discard: true });
    yield* wakes.scan;
  }).pipe(
    Effect.catchCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.failCause(cause as Cause.Cause<never>)
        : Effect.logWarning("The workflow script scan failed.", { cause: Cause.pretty(cause) }),
    ),
  );

  const boot = Effect.gen(function* () {
    yield* Effect.acquireRelease(
      Effect.sync(() => void kickers.add(ensureDriven)),
      () => Effect.sync(() => void kickers.delete(ensureDriven)),
    );
    yield* Effect.forkScoped(
      scan.pipe(
        Effect.andThen(
          Effect.forever(Effect.sleep(Duration.millis(BACKSTOP_MS)).pipe(Effect.andThen(scan))),
        ),
      ),
    );
  });

  return { ensureDriven, scan, boot };
};
