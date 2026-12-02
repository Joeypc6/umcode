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

export const ScriptRunChange = Schema.Struct({ runId: Schema.String, revision: Schema.Int });
export type ScriptRunChange = typeof ScriptRunChange.Type;

export const ScriptRunStopRequest = Schema.Struct({ threadId: Schema.String });
export type ScriptRunStopRequest = typeof ScriptRunStopRequest.Type;

export const ScriptRunStopResponse = Schema.Struct({
  version: Schema.Literal(1),
  runId: Schema.String,
  status: Schema.Literals(["cancelling", "ended"]),
});
export type ScriptRunStopResponse = typeof ScriptRunStopResponse.Type;

export const ScriptRunsErrorResponse = Schema.Struct({
  error: Schema.Literals([
    "unauthorized",
    "forbidden",
    "run_not_found",
    "bad_request",
    "too_large",
    "unsupported_media_type",
    "internal",
  ]),
  message: Schema.String,
});
export type ScriptRunsErrorResponse = typeof ScriptRunsErrorResponse.Type;
