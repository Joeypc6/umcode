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
import { callName, canonicalJson, doneWait, hashOf, jsonText, parseJson } from "./names.ts";
import { runWorkflowScript } from "./realm.ts";
import { awaitScriptHooks, scriptHooks } from "./scriptHooks.ts";
import { type JsonObject, schemaHooks } from "./schema.ts";
import type {
  AttemptRow,
  BudgetCharge,
  DrainReason,
  EventRow,
  JobOutcome,
  JobRow,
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

const kickers = new Set<(startKey: string) => Effect.Effect<void>>();

export const kickDrivers = (startKey: string): Effect.Effect<void> =>
  Effect.forEach([...kickers], (kick) => kick(startKey), { discard: true });

const admitting = new Set<string>();

const isAdmitting = (startKey: string): boolean => admitting.has(startKey);

export const whileAdmitting = <A, E, R>(
  startKey: string,
  body: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.acquireUseRelease(
    Effect.sync(() => void admitting.add(startKey)),
    () => body,
    () => Effect.sync(() => void admitting.delete(startKey)),
  );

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

export interface CallBody {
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

// Counts main-agent input plus output per delivered turn; a turn with no counts marks the total unknown.
export const turnsUsage = (turns: ReadonlyArray<UsageTurn>) => {
  let tokens = 0;
  let unknown = turns.length === 0;
  for (const turn of turns) {
    if (turn.promptDropped === true) continue;
    if (turn.status === "pending" || turn.status === "running") {
      unknown = true;
      continue;
    }
    const exact = turn.turnTokenUsage;
    if (
      exact !== undefined &&
      exact.usageStatus !== "unavailable" &&
      (exact.inputTokens !== undefined || exact.outputTokens !== undefined)
    ) {
      tokens += (exact.inputTokens ?? 0) + (exact.outputTokens ?? 0);
      tokens += (exact.otherUsage?.inputTokens ?? 0) + (exact.otherUsage?.outputTokens ?? 0);
      unknown ||= exact.usageStatus !== "complete";
      continue;
    }
    const snapshot = turn.tokenUsage;
    if (
      snapshot !== undefined &&
      (snapshot.inputTokens !== undefined || snapshot.outputTokens !== undefined)
    ) {
      tokens += (snapshot.inputTokens ?? 0) + (snapshot.outputTokens ?? 0);
      unknown ||= snapshot.inputTokens === undefined || snapshot.outputTokens === undefined;
    } else unknown = true;
  }
  return { tokens, unknown };
};

// A child paused with no auto-resume waits for a person; each new pause is told once.
export const needsPerson = (run: WorkflowRun, notified: number): boolean =>
  run.status === "paused" && run.resumesAt === null && run.pauses > notified;

const isChildless = (body: CallBody): boolean =>
  body.refused !== undefined || body.startRefused !== undefined || body.reused !== undefined;

type CallMessage = Extract<FromRealm, { readonly t: "call" }>;
type Inbox = FromRealm | { readonly t: "settleReady" };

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

const chargeOf = (usage: Usage): BudgetCharge => ({
  delta: usage.tokens,
  usageUnknown: usage.unknown,
  threadId: usage.threadId,
});

export const makeDriver = (env: DriverEnv) => {
  const { store, workflows, wakes, threads, defaultModel, scope } = env;
  const driving = new Set<string>();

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
        idempotencyKey: `${call.scriptRunId}/${call.name}`,
        version: HOST_AGENT_VERSION,
        parent: { runId: call.scriptRunId, wait: "agents" },
        subject: subjectReference("subject", { threadId: call.callerThreadId }),
      })
      .pipe(Effect.result);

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
    const reusable = yield* reusableOf(job, payload);
    const settledNames = new Set(
      recorded.filter((event) => event.kind === "settle").map((event) => event.callName),
    );
    const phase = yield* Effect.scope;
    const lock = yield* Semaphore.make(1);
    const inbox = yield* Queue.unbounded<Inbox>();
    const stopped = yield* Deferred.make<void>();
    const settleQ: Array<SettleEntry> = [];
    const settleWithCharge = Effect.fn("forkWorkflows.settleWithCharge")(function* (
      entry: SettleEntry,
      body: SettleBody,
    ) {
      const known = budgetOf.get(entry.name);
      yield* scriptHooks.release({ scriptRunId: runId, attemptKey: entry.name }, "terminal");
      if (entry.child === undefined || known !== undefined) {
        yield* db(store.appendSettle(runId, entry.name, body));
        yield* db(store.closeAttempt(runId, entry.name, "settled"));
        if (known !== undefined) state.spent = Math.max(state.spent, known.spent);
        return body;
      }
      const usage = yield* usageOf(entry.child);
      const recorded: SettleBody =
        "outcome" in body && usage.model !== undefined ? { ...body, model: usage.model } : body;
      const saved = yield* db(store.settleCharged(runId, entry.name, recorded, chargeOf(usage)));
      yield* db(store.closeAttempt(runId, entry.name, "settled"));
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
      calls: 0,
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

    const wakeInbox = Queue.offer(inbox, { t: "settleReady" });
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
          Effect.flatMap((run) => {
            settleQ.push({ name, body: { outcome: outcomeOf(run) }, child: childRunId });
            return wakeInbox;
          }),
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
      const model =
        isRecord(opts.model) &&
        typeof opts.model.instanceId === "string" &&
        typeof opts.model.model === "string"
          ? { instanceId: opts.model.instanceId, model: opts.model.model }
          : payload.target?.model;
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

    const bodyOf = (call: AgentCall, message: CallMessage): CallBody => ({
      hash: hashOf([message.prompt, message.opts]),
      label: call.label,
      phase: call.phase,
      callHash: hashOf(call),
      call,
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

    const attemptOf = (name: string, call: AgentCall) => ({
      callerThreadId: call.callerThreadId,
      scriptRunId: runId,
      attemptKey: name,
    });

    const fencedStart = Effect.fn("forkWorkflows.fencedStart")(function* (
      name: string,
      call: AgentCall,
      reservationId: string | null,
    ) {
      const fenced = yield* scriptHooks.fence(attemptOf(name, call), reservationId);
      return fenced.ok ? yield* startAgent(call) : Result.fail({ message: fenced.reason });
    });

    const admitAttempt = Effect.fn("forkWorkflows.admitAttempt")(function* (
      name: string,
      call: AgentCall,
    ) {
      const verdict = yield* scriptHooks.admit(attemptOf(name, call));
      if (!verdict.ok) return Result.fail({ message: verdict.reason });
      return Result.succeed(
        yield* db(
          store.journalAttempt({
            runId,
            callName: name,
            payloadJson: jsonText(call),
            payloadHash: hashOf(call),
            reservationId: verdict.reservationId ?? null,
          }),
        ),
      );
    });

    const admitAndStart = Effect.fn("forkWorkflows.admitAndStart")(function* (
      name: string,
      call: AgentCall,
      prior: AttemptRow | null,
    ) {
      if (prior?.status === "admitted") return yield* fencedStart(name, call, prior.reservationId);
      const admitted = yield* admitAttempt(name, call);
      if (Result.isFailure(admitted)) return admitted;
      return yield* fencedStart(name, call, admitted.success.reservationId);
    });

    const startChild = Effect.fn("forkWorkflows.startChild")(function* (
      name: string,
      call: AgentCall,
    ) {
      const attempt = attemptOf(name, call);
      const started = yield* admitAndStart(name, call, null);
      if (Result.isFailure(started)) {
        yield* Effect.logWarning("A workflow agent run was refused.", {
          call: name,
          message: started.failure.message,
        });
        yield* db(
          store.patchCall(runId, name, { startRefused: { reason: started.failure.message } }),
        );
        yield* db(store.closeAttempt(runId, name, "refused"));
        yield* scriptHooks.release(attempt, "refused");
        settleQ.push({ name, body: { outcome: { ok: false, reason: started.failure.message } } });
        yield* wakeInbox;
        return;
      }
      yield* db(store.setChild(runId, name, started.success.runId));
      yield* scriptHooks.bind(attempt, started.success.runId);
      childOf.set(name, started.success.runId);
      if (!settledNames.has(name)) yield* watchChild(name, started.success.runId);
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
          if (total !== undefined && state.spent >= total) {
            return yield* refuse(
              name,
              body,
              "LimitError",
              `BudgetExceeded: the token budget of ${total} is spent (${state.spent} used).`,
            );
          }
          yield* db(store.appendCall(runId, name, bodyOf(admitted, message)));
          yield* startChild(name, admitted);
        }),
      );

    const repair = Effect.fn("forkWorkflows.repair")(function* (event: EventRow, body: CallBody) {
      const name = event.callName!;
      const prior = yield* db(store.attempt(runId, name));
      if (prior !== null && closedAttempt(prior)) return;
      const known = event.childRunId ?? prior?.childRunId ?? null;
      const started =
        known === null
          ? yield* admitAndStart(name, body.call, prior)
          : prior?.status === "journaled"
            ? Result.map(yield* admitAttempt(name, body.call), () => ({ runId: known }))
            : Result.succeed({ runId: known });
      if (Result.isFailure(started)) {
        yield* db(
          store.patchCall(runId, name, { startRefused: { reason: started.failure.message } }),
        );
        yield* db(store.closeAttempt(runId, name, "refused"));
        yield* scriptHooks.release(attemptOf(name, body.call), "refused");
        settleQ.push({ name, body: { outcome: { ok: false, reason: started.failure.message } } });
        return;
      }
      if (event.childRunId !== started.success.runId) {
        yield* db(store.setChild(runId, name, started.success.runId));
      }
      yield* scriptHooks.bind(attemptOf(name, body.call), started.success.runId);
      childOf.set(name, started.success.runId);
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
      for (const known of budgetOf.values()) state.spent = Math.max(state.spent, known.spent);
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
        const child = childOf.get(name) ?? event.childRunId;
        if (child !== null && child !== undefined) yield* watchChild(name, child);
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

  const drain = Effect.fn("forkWorkflows.drain")(function* (job: JobRow) {
    const runId = job.runId!;
    const lost = openCalls(yield* db(store.events(runId))).filter(
      (event) => event.childRunId === null,
    );
    yield* Effect.forEach(
      lost,
      Effect.fn("forkWorkflows.reconcile")(function* (event: EventRow) {
        const prior = yield* db(store.attempt(runId, event.callName!));
        if (prior === null || closedAttempt(prior)) return;
        if (prior.childRunId !== null) {
          return yield* db(store.setChild(runId, event.callName!, prior.childRunId));
        }
        const call = (event.body as CallBody).call;
        const attempt = {
          callerThreadId: call.callerThreadId,
          scriptRunId: runId,
          attemptKey: event.callName!,
        };
        if (prior.status !== "admitted") {
          yield* db(
            store.appendSettle(runId, event.callName!, {
              error: {
                name: "ScriptStopping",
                message: "the script stopped before this agent was admitted",
              },
            }),
          );
          yield* db(store.closeAttempt(runId, event.callName!, "stopped"));
          yield* scriptHooks.release(attempt, "stopped");
          return;
        }
        const fenced = yield* scriptHooks.fence(attempt, prior.reservationId);
        const started = fenced.ok
          ? yield* startAgent(call)
          : Result.fail({ message: fenced.reason });
        if (Result.isFailure(started)) {
          yield* Effect.logWarning("A workflow agent run could not be reconciled.", {
            call: event.callName,
            message: started.failure.message,
          });
          yield* db(
            store.patchCall(runId, event.callName!, {
              startRefused: { reason: started.failure.message },
            }),
          );
          yield* db(store.closeAttempt(runId, event.callName!, "refused"));
          yield* scriptHooks.release(attempt, "refused");
          return;
        }
        const child = started.success.runId;
        yield* workflows.cancel(child, "script ended").pipe(Effect.ignore);
        yield* workflows
          .waitFor(child, ended)
          .pipe(Effect.timeoutOption(Duration.millis(CHILD_DRAIN_MS)));
        yield* db(store.setChild(runId, event.callName!, child));
      }),
      { discard: true },
    );
    const children = openCalls(yield* db(store.events(runId)))
      .map((event) => event.childRunId)
      .filter((child): child is string => child !== null);
    yield* Effect.forEach(
      children,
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
    for (const event of openCalls(yield* db(store.events(runId)))) {
      yield* scriptHooks.release({ scriptRunId: runId, attemptKey: event.callName! }, "stopped");
      yield* db(store.closeAttempt(runId, event.callName!, "stopped"));
    }
    const charged = new Set(
      (yield* db(store.budgets(runId))).flatMap((event) =>
        event.callName === null ? [] : [event.callName],
      ),
    );
    for (const event of openCalls(yield* db(store.events(runId)))) {
      if (event.childRunId === null || charged.has(event.callName!)) continue;
      const usage = yield* usageOf(event.childRunId);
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
      const started = yield* startScript(job);
      if (Result.isFailure(started)) {
        yield* Effect.logError("A workflow script could not be started.", {
          startKey,
          message: started.failure.message,
        });
        if (job.state === "admitted") yield* db(store.refused(startKey));
        return;
      }
      if (job.state === "admitted") yield* db(store.started(startKey, started.success.runId));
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
