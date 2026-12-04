import * as NodeOS from "node:os";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";

import type * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { threadBurn } from "../orchestration/usage/burn.ts";
import type { BudgetBody, CallBody } from "./driver.ts";
import type {
  ScriptTimeline,
  ScriptTimelineAttempt,
  ScriptTimelineCall,
  ScriptTimelineOutcome,
  ScriptTimelinePhase,
  ScriptTimelineSteer,
} from "./httpWire.ts";
import { parseJson } from "./names.ts";
import { attemptsByCall, modelOf } from "./status.ts";
import { steerMessageFor } from "./steer.ts";
import {
  type AttemptRow,
  type EventRow,
  type Snapshot,
  type SteerRow,
  WorkflowsJobStore,
  type WorkflowsStoreError,
} from "./store.ts";
import { defaultConcurrency, effectiveConcurrency, type ScriptPayload } from "./wire.ts";

const NO_TOKENS = { total: 0, unknown: false } as const;

type Read<A> = Effect.fn.Return<
  A,
  WorkflowsStoreError,
  ThreadManagementService.ThreadManagementService
>;

const threadOfRun = (workflows: Workflows.Workflows["Service"], childRunId: string | null) =>
  childRunId === null
    ? Effect.succeed(null)
    : workflows.get(childRunId).pipe(
        Effect.result,
        Effect.map((found) =>
          Result.isFailure(found)
            ? null
            : (found.success.steps.find((step) => step.threadId !== null)?.threadId ?? null),
        ),
      );

const tokensOf = (threadId: string) =>
  threadBurn(threadId).pipe(Effect.map((burn) => ({ total: burn.tokens, unknown: burn.unknown })));

const rowOutcome = (
  row: AttemptRow,
  isFinal: boolean,
  settledOk: boolean | null | undefined,
): ScriptTimelineOutcome | null => {
  switch (row.status) {
    case "held":
      return "held";
    case "refused":
      return "refused";
    case "stopped":
      return "failed";
    case "settled":
      return isFinal && settledOk === true ? "completed" : "failed";
    case "admitted":
    case "journaled":
      return null;
  }
};

const steerOf = (row: SteerRow): ScriptTimelineSteer => ({
  seq: row.seq,
  callName: row.callName,
  attemptIndex: row.attemptIndex,
  childThreadId: row.childThreadId,
  targetRunId: row.targetRunId,
  state: row.state,
  landedRunId: row.landedRunId,
  message: steerMessageFor(row.state, row.error),
  error: row.error,
  at: row.at,
  updatedAt: row.updatedAt,
});

const isTerminal = (row: AttemptRow) =>
  row.status === "settled" || row.status === "refused" || row.status === "stopped";

/** Phases in first-seen order with repeats kept: a phase opens a new entry unless it continues the last one. */
const phasesOf = (calls: ReadonlyArray<EventRow>) => {
  const phases: Array<ScriptTimelinePhase> = [];
  const seqOf = calls.map((event) => {
    const phase = (event.body as CallBody).phase;
    if (phase === undefined || phase === null || phase === "") return null;
    const last = phases.at(-1);
    if (last?.phase === phase) return last.seq;
    phases.push({ phase, seq: phases.length, firstAt: event.at });
    return phases.length - 1;
  });
  return { phases, seqOf };
};

// Without the upstream run, the script's span is read from its own journal.
const fallbackTimes = (snapshot: Snapshot, rows: ReadonlyArray<AttemptRow>) =>
  Effect.map(DateTime.now, (now) => {
    const stamps = [
      ...snapshot.calls.map((event) => event.at),
      ...rows.flatMap((row) => [row.createdAt, row.updatedAt]),
    ].toSorted();
    const startedAt = stamps[0] ?? DateTime.formatIso(now);
    return {
      startedAt,
      endedAt: snapshot.job.state === "ended" ? (stamps.at(-1) ?? startedAt) : null,
    };
  });

export const buildScriptTimeline = Effect.fn("forkWorkflows.buildScriptTimeline")(function* (
  snapshot: Snapshot,
) {
  const workflows = yield* Workflows.Workflows;
  const store = yield* WorkflowsJobStore;
  const { job, calls, budgets } = snapshot;
  const runId = job.runId!;
  const payload = parseJson(job.payloadJson) as ScriptPayload;
  const settles = new Map(snapshot.settles.map((row) => [row.callName, row]));
  const budgetThread = new Map(
    budgets.flatMap((event) => {
      const threadId = (event.body as BudgetBody).threadId;
      return event.callName === null || threadId === undefined
        ? []
        : [[event.callName, threadId] as const];
    }),
  );
  const attempts = attemptsByCall(yield* store.allAttemptsOfRun(runId));
  const parent = yield* workflows.get(runId).pipe(Effect.result);
  const { phases, seqOf } = phasesOf(calls);

  const attemptOf = Effect.fn("forkWorkflows.timelineAttempt")(function* (
    row: AttemptRow,
    isFinal: boolean,
  ): Read<ScriptTimelineAttempt> {
    const threadId = yield* threadOfRun(workflows, row.childRunId);
    const tokens =
      threadId !== null
        ? yield* tokensOf(threadId)
        : row.status === "held" || row.status === "refused"
          ? NO_TOKENS
          : row.childRunId !== null
            ? { total: 0, unknown: true }
            : NO_TOKENS;
    return {
      attempt: row.attemptIndex,
      childRunId: row.childRunId,
      threadId,
      model: modelOf(row.modelJson),
      startedAt: row.createdAt,
      endedAt: isTerminal(row) ? row.updatedAt : null,
      outcome: rowOutcome(row, isFinal, settles.get(row.callName)?.ok),
      tokens,
    };
  });

  // A call journaled before fork_wf_attempts existed gets one attempt rebuilt from its events.
  const legacyAttempt = Effect.fn("forkWorkflows.timelineLegacyAttempt")(function* (
    event: EventRow,
  ): Read<ScriptTimelineAttempt> {
    const name = event.callName!;
    const body = event.body as CallBody;
    const settle = settles.get(name);
    const settledAt = (yield* store.settleOf(runId, name))?.at;
    const base = { attempt: 0, model: body.call?.model?.model ?? null, startedAt: event.at };
    if (body.reused !== undefined) {
      return {
        ...base,
        childRunId: event.childRunId,
        threadId: budgetThread.get(name) ?? null,
        endedAt: settledAt ?? event.at,
        outcome: "reused",
        tokens: NO_TOKENS,
      };
    }
    if (body.refused !== undefined || body.startRefused !== undefined) {
      return {
        ...base,
        childRunId: null,
        threadId: null,
        endedAt: event.at,
        outcome: body.refused !== undefined ? "refused" : "failed",
        tokens: NO_TOKENS,
      };
    }
    const threadId =
      (yield* threadOfRun(workflows, event.childRunId)) ?? budgetThread.get(name) ?? null;
    return {
      ...base,
      childRunId: event.childRunId,
      threadId,
      endedAt: settledAt ?? null,
      outcome:
        settle === undefined || settle.ok === null ? null : settle.ok ? "completed" : "failed",
      tokens:
        threadId !== null
          ? yield* tokensOf(threadId)
          : event.childRunId !== null
            ? { total: 0, unknown: true }
            : NO_TOKENS,
    };
  });

  const callOf = Effect.fn("forkWorkflows.timelineCall")(function* (
    event: EventRow,
    index: number,
  ): Read<ScriptTimelineCall> {
    const name = event.callName!;
    const body = event.body as CallBody;
    const rows = attempts.get(name) ?? [];
    const phaseSeq = seqOf[index] ?? null;
    return {
      callName: name,
      label: body.label ?? null,
      phase: phaseSeq === null ? null : body.phase!,
      phaseSeq,
      attempts:
        rows.length === 0
          ? [yield* legacyAttempt(event)]
          : yield* Effect.forEach(rows, (row, at) => attemptOf(row, at === rows.length - 1)),
    };
  });

  const timelineCalls = yield* Effect.forEach(calls, callOf, { concurrency: 8 });
  const steers = (yield* store.listSteers(runId)).map(steerOf);
  const times = Result.isSuccess(parent)
    ? { startedAt: parent.success.run.startedAt, endedAt: parent.success.run.endedAt }
    : yield* fallbackTimes(snapshot, [...attempts.values()].flat());
  return {
    version: 1,
    runId,
    ...times,
    concurrency: effectiveConcurrency(payload) ?? defaultConcurrency(NodeOS.availableParallelism()),
    phases,
    calls: timelineCalls,
    steers,
  } satisfies ScriptTimeline;
});
