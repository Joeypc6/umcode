import * as Effect from "effect/Effect";
import * as Result from "effect/Result";

import * as Workflows from "../../workflows/Workflows.ts";
import type { BudgetBody, CallBody } from "./driver.ts";
import { parseJson } from "./names.ts";
import { type EventRow, type JobRow, WorkflowsJobStore } from "./store.ts";
import { effectiveBudget, type ScriptPayload, STATUS_LOG_LINES } from "./wire.ts";

interface ChildStatus {
  readonly callName: string;
  readonly label: string | null;
  readonly childRunId: string | null;
  readonly threadId: string | null;
  readonly status: string;
  readonly outcome?: "completed" | "failed";
  readonly reason?: string;
}

const NO_PHASE = "(no phase)";

const budgetOf = (event: EventRow) => event.body as BudgetBody;

export const scriptStatus = Effect.fn("forkWorkflows.scriptStatus")(function* (job: JobRow) {
  const store = yield* WorkflowsJobStore;
  const workflows = yield* Workflows.Workflows;
  const runId = job.runId!;
  const payload = parseJson(job.payloadJson) as ScriptPayload;
  const calls = yield* store.calls(runId);
  const settles = new Map((yield* store.settleSummaries(runId)).map((row) => [row.callName, row]));
  const budgets = yield* store.budgets(runId);
  const logs = yield* store.recentLogs(runId, STATUS_LOG_LINES);
  const threadOf = new Map(
    budgets.flatMap((event) => {
      const threadId = budgetOf(event).threadId;
      return event.callName === null || threadId === undefined
        ? []
        : [[event.callName, threadId] as const];
    }),
  );
  const run = yield* workflows.get(runId).pipe(Effect.result);

  const childOf = Effect.fn("forkWorkflows.childStatus")(function* (
    event: EventRow,
  ): Effect.fn.Return<ChildStatus> {
    const name = event.callName!;
    const body = event.body as CallBody;
    const label = body.label ?? null;
    const base = { callName: name, label, childRunId: event.childRunId };
    const settled = settles.get(name);
    if (body.refused !== undefined) {
      return { ...base, threadId: null, status: "refused", reason: body.refused.message };
    }
    if (body.startRefused !== undefined) {
      return { ...base, threadId: null, status: "failed", reason: body.startRefused.reason };
    }
    if (settled !== undefined && settled.ok !== null) {
      const known = { ...base, threadId: threadOf.get(name) ?? null };
      const status = body.reused === undefined ? "settled" : "reused";
      return settled.ok
        ? { ...known, status, outcome: "completed" }
        : { ...known, status, outcome: "failed", reason: settled.message ?? "failed" };
    }
    if (event.childRunId === null) return { ...base, threadId: null, status: "starting" };
    const child = yield* workflows.get(event.childRunId).pipe(Effect.result);
    if (Result.isFailure(child)) return { ...base, threadId: null, status: "unknown" };
    const threadId = child.success.steps.find((step) => step.threadId !== null)?.threadId ?? null;
    return {
      ...base,
      threadId,
      status: child.success.run.status,
      ...(child.success.run.detail === null ? {} : { reason: child.success.run.detail }),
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
