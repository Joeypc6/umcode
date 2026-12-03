import * as Schema from "effect/Schema";

export const ScriptChild = Schema.Struct({
  callName: Schema.String,
  label: Schema.NullOr(Schema.String),
  childRunId: Schema.NullOr(Schema.String),
  threadId: Schema.NullOr(Schema.String),
  status: Schema.String,
  outcome: Schema.optionalKey(Schema.Literals(["completed", "failed"])),
  reason: Schema.optionalKey(Schema.String),
});
export type ScriptChild = typeof ScriptChild.Type;

export const ScriptPhase = Schema.Struct({
  phase: Schema.String,
  children: Schema.Array(ScriptChild),
});
export type ScriptPhase = typeof ScriptPhase.Type;

export const ScriptLog = Schema.Struct({
  phase: Schema.NullOr(Schema.String),
  text: Schema.String,
  at: Schema.String,
});
export type ScriptLog = typeof ScriptLog.Type;

export const ScriptBudget = Schema.Struct({
  total: Schema.NullOr(Schema.Number),
  spent: Schema.Number,
  usageUnknown: Schema.Boolean,
});
export type ScriptBudget = typeof ScriptBudget.Type;

export const ScriptJob = Schema.Struct({
  name: Schema.String,
  status: Schema.String,
  state: Schema.Literals(["admitted", "running", "stopping", "finishing", "ended"]),
  outcome: Schema.NullOr(Schema.String),
  error: Schema.optionalKey(Schema.String),
});
export type ScriptJob = typeof ScriptJob.Type;

export const ScriptRunEvents = Schema.Struct({
  version: Schema.Literal(1),
  runId: Schema.String,
  job: ScriptJob,
  logs: Schema.Array(ScriptLog),
  budget: ScriptBudget,
  phases: Schema.Array(ScriptPhase),
});
export type ScriptRunEvents = typeof ScriptRunEvents.Type;

export const ScriptThreadRun = Schema.Struct({
  runId: Schema.String,
  name: Schema.String,
  status: Schema.String,
  state: ScriptJob.fields.state,
  outcome: Schema.NullOr(Schema.String),
  startedAt: Schema.String,
  endedAt: Schema.NullOr(Schema.String),
  updatedAt: Schema.String,
});
export type ScriptThreadRun = typeof ScriptThreadRun.Type;

export const ScriptThreadRuns = Schema.Struct({
  version: Schema.Literal(1),
  runs: Schema.Array(ScriptThreadRun),
});
export type ScriptThreadRuns = typeof ScriptThreadRuns.Type;

export const ScriptThreadSignal = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), runId: Schema.String }),
]);
export type ScriptThreadSignal = typeof ScriptThreadSignal.Type;

export const ScriptRunsErrorResponse = Schema.Struct({
  error: Schema.Literals(["unauthorized", "forbidden", "run_not_found", "bad_request", "internal"]),
  message: Schema.String,
});
export type ScriptRunsErrorResponse = typeof ScriptRunsErrorResponse.Type;
