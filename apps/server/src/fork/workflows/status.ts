import * as Effect from "effect/Effect";
import * as Result from "effect/Result";

import * as Workflows from "../../workflows/Workflows.ts";
import type { BudgetBody, CallBody } from "./driver.ts";
import { parseJson } from "./names.ts";
import {
  type AttemptRow,
  type EventRow,
  type HoldReason,
  type Snapshot,
  WorkflowsJobStore,
} from "./store.ts";
import { effectiveBudget, type ScriptPayload } from "./wire.ts";

interface ChildStatus {
  readonly callName: string;
  readonly label: string | null;
  readonly childRunId: string | null;
  readonly threadId: string | null;
  readonly status: string;
  readonly outcome?: "completed" | "failed";
  readonly reason?: string;
  readonly holdReason?: HoldReason;
  readonly model?: string | null;
}

const NO_PHASE = "(no phase)";

const budgetOf = (event: EventRow) => event.body as BudgetBody;

/** The model id of an attempt's recorded selection, `{ instanceId, model, options? }`. */
export const modelOf = (modelJson: string | null): string | null => {
  if (modelJson === null) return null;
  try {
    const parsed = parseJson(modelJson) as { readonly model?: unknown } | null;
    return typeof parsed?.model === "string" ? parsed.model : null;
  } catch {
    return null;
  }
};

/** Each call's attempts in attempt order. */
export const attemptsByCall = (rows: ReadonlyArray<AttemptRow>) => {
  const byCall = new Map<string, Array<AttemptRow>>();
  for (const row of rows) {
    const list = byCall.get(row.callName) ?? [];
    list.push(row);
    byCall.set(row.callName, list);
  }
  for (const list of byCall.values()) list.sort((a, b) => a.attemptIndex - b.attemptIndex);
  return byCall;
};

export const scriptStatus = Effect.fn("forkWorkflows.scriptStatus")(function* (snapshot: Snapshot) {
  const workflows = yield* Workflows.Workflows;
  const store = yield* WorkflowsJobStore;
  const { job, calls, budgets, logs } = snapshot;
  const runId = job.runId!;
  const payload = parseJson(job.payloadJson) as ScriptPayload;
  const settles = new Map(snapshot.settles.map((row) => [row.callName, row]));
  const threadOf = new Map(
    budgets.flatMap((event) => {
      const threadId = budgetOf(event).threadId;
      return event.callName === null || threadId === undefined
        ? []
        : [[event.callName, threadId] as const];
    }),
  );
  const run = yield* workflows.get(runId).pipe(Effect.result);
  const attempts = attemptsByCall(yield* store.allAttemptsOfRun(runId));
  const held = yield* store.heldCountsOfRun(runId);

  const childOf = Effect.fn("forkWorkflows.childStatus")(function* (
    event: EventRow,
  ): Effect.fn.Return<ChildStatus> {
    const name = event.callName!;
    const body = event.body as CallBody;
    const label = body.label ?? null;
    const latest = attempts.get(name)?.at(-1);
    const modelPart = latest === undefined ? {} : { model: modelOf(latest.modelJson) };
    const childRunId =
      latest === undefined || latest.attemptIndex === 0
        ? (latest?.childRunId ?? event.childRunId)
        : latest.childRunId;
    const base = { callName: name, label, childRunId };
    const settled = settles.get(name);
    if (body.refused !== undefined) {
      return { ...base, threadId: null, status: "refused", reason: body.refused.message };
    }
    if (body.startRefused !== undefined) {
      return { ...base, threadId: null, status: "failed", reason: body.startRefused.reason };
    }
    if (settled !== undefined && settled.ok !== null) {
      const known = { ...base, threadId: threadOf.get(name) ?? null, ...modelPart };
      const status = body.reused === undefined ? "settled" : "reused";
      return settled.ok
        ? { ...known, status, outcome: "completed" }
        : { ...known, status, outcome: "failed", reason: settled.message ?? "failed" };
    }
    if (latest?.status === "held") {
      return {
        ...base,
        threadId: null,
        status: "held",
        ...(latest.holdReason === null ? {} : { holdReason: latest.holdReason }),
        ...modelPart,
      };
    }
    if (childRunId === null) return { ...base, threadId: null, status: "starting", ...modelPart };
    const child = yield* workflows.get(childRunId).pipe(Effect.result);
    if (Result.isFailure(child)) {
      return { ...base, threadId: null, status: "unknown", ...modelPart };
    }
    const threadId = child.success.steps.find((step) => step.threadId !== null)?.threadId ?? null;
    return {
      ...base,
      threadId,
      status: child.success.run.status,
      ...(child.success.run.detail === null ? {} : { reason: child.success.run.detail }),
      ...modelPart,
    };
  });

  const children = yield* Effect.forEach(calls, childOf, { concurrency: 8 });
  const phases: Array<{ phase: string; children: Array<ChildStatus> }> = [];
  calls.forEach((event, index) => {
    const title = (event.body as CallBody).phase ?? NO_PHASE;
    const group = phases.find((candidate) => candidate.phase === title);
    if (group === undefined) phases.push({ phase: title, children: [children[index]!] });
    else group.children.push(children[index]!);
  });

  const last = budgets.at(-1);
  const ended = Result.isSuccess(run) && run.success.run.endedAt !== null ? run.success.run : null;
  return {
    runId,
    name: payload.meta.name,
    status: Result.isSuccess(run) ? run.success.run.status : "unknown",
    jobState: job.state,
    paused: job.pausedAt !== null,
    pausedBy: job.pausedBy,
    held: { paused: held.paused, capacity: held.capacity },
    phases,
    logs: logs.map((event) => {
      const line = event.body as { readonly text: string; readonly phase: string | null };
      return { phase: line.phase, text: line.text, at: event.at };
    }),
    budget: {
      total: effectiveBudget(payload) ?? null,
      spent: last === undefined ? 0 : budgetOf(last).spent,
      usageUnknown: budgets.some((event) => budgetOf(event).usageUnknown),
    },
    ...(ended === null
      ? {}
      : ended.status === "completed"
        ? { result: ended.result }
        : { error: ended.detail ?? ended.status }),
  };
});
