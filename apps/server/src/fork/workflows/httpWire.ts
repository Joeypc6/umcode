import * as Schema from "effect/Schema";

export const ScriptChild = Schema.Struct({
  callName: Schema.String,
  label: Schema.NullOr(Schema.String),
  childRunId: Schema.NullOr(Schema.String),
  threadId: Schema.NullOr(Schema.String),
  status: Schema.String,
  outcome: Schema.optionalKey(Schema.Literals(["completed", "failed"])),
  reason: Schema.optionalKey(Schema.String),
  holdReason: Schema.optionalKey(Schema.Literals(["paused", "capacity"])),
  model: Schema.optionalKey(Schema.NullOr(Schema.String)),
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

export const ScriptHeldCounts = Schema.Struct({
  paused: Schema.Int,
  capacity: Schema.Int,
});
export type ScriptHeldCounts = typeof ScriptHeldCounts.Type;

export const ScriptJob = Schema.Struct({
  name: Schema.String,
  status: Schema.String,
  state: Schema.Literals(["admitted", "running", "stopping", "finishing", "ended"]),
  outcome: Schema.NullOr(Schema.String),
  error: Schema.optionalKey(Schema.String),
  paused: Schema.optionalKey(Schema.Boolean),
  pausedBy: Schema.optionalKey(Schema.NullOr(Schema.Literals(["agent", "owner"]))),
  held: Schema.optionalKey(ScriptHeldCounts),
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
  paused: Schema.optionalKey(Schema.Boolean),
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

export const ScriptPauseRequest = Schema.Struct({
  threadId: Schema.String,
});
export type ScriptPauseRequest = typeof ScriptPauseRequest.Type;

export const ScriptPauseResponse = Schema.Struct({
  version: Schema.Literal(1),
  runId: Schema.String,
  paused: Schema.Boolean,
  pausedBy: Schema.NullOr(Schema.Literals(["agent", "owner"])),
  pauseSeq: Schema.Int,
});
export type ScriptPauseResponse = typeof ScriptPauseResponse.Type;

export const ScriptSteerState = Schema.Literals([
  "pending",
  "queued",
  "steered",
  "started_followup",
  "rejected",
]);
export type ScriptSteerState = typeof ScriptSteerState.Type;

export const ScriptSteerRequest = Schema.Struct({
  threadId: Schema.String,
  label: Schema.String,
  text: Schema.String,
  callName: Schema.optionalKey(Schema.String),
  attemptIndex: Schema.optionalKey(Schema.Int),
});
export type ScriptSteerRequest = typeof ScriptSteerRequest.Type;

export const ScriptSteerResponse = Schema.Struct({
  version: Schema.Literal(1),
  runId: Schema.String,
  seq: Schema.Int,
  callName: Schema.String,
  attemptIndex: Schema.Int,
  childThreadId: Schema.String,
  targetRunId: Schema.String,
  state: ScriptSteerState,
  landedRunId: Schema.NullOr(Schema.String),
  message: Schema.String,
  error: Schema.NullOr(Schema.String),
});
export type ScriptSteerResponse = typeof ScriptSteerResponse.Type;

export const ScriptTimelineOutcome = Schema.Literals([
  "completed",
  "failed",
  "refused",
  "reused",
  "held",
]);
export type ScriptTimelineOutcome = typeof ScriptTimelineOutcome.Type;

export const ScriptTimelineAttempt = Schema.Struct({
  attempt: Schema.Int,
  childRunId: Schema.NullOr(Schema.String),
  threadId: Schema.NullOr(Schema.String),
  model: Schema.NullOr(Schema.String),
  startedAt: Schema.String,
  endedAt: Schema.NullOr(Schema.String),
  outcome: Schema.NullOr(ScriptTimelineOutcome),
  tokens: Schema.Struct({ total: Schema.Number, unknown: Schema.Boolean }),
});
export type ScriptTimelineAttempt = typeof ScriptTimelineAttempt.Type;

export const ScriptTimelineCall = Schema.Struct({
  callName: Schema.String,
  label: Schema.NullOr(Schema.String),
  phase: Schema.NullOr(Schema.String),
  phaseSeq: Schema.NullOr(Schema.Int),
  attempts: Schema.Array(ScriptTimelineAttempt),
});
export type ScriptTimelineCall = typeof ScriptTimelineCall.Type;

export const ScriptTimelinePhase = Schema.Struct({
  phase: Schema.String,
  seq: Schema.Int,
  firstAt: Schema.String,
});
export type ScriptTimelinePhase = typeof ScriptTimelinePhase.Type;

export const ScriptTimelineSteer = Schema.Struct({
  seq: Schema.Int,
  callName: Schema.String,
  attemptIndex: Schema.Int,
  childThreadId: Schema.String,
  targetRunId: Schema.String,
  state: ScriptSteerState,
  landedRunId: Schema.NullOr(Schema.String),
  message: Schema.String,
  error: Schema.NullOr(Schema.String),
  at: Schema.String,
  updatedAt: Schema.String,
});
export type ScriptTimelineSteer = typeof ScriptTimelineSteer.Type;

export const ScriptTimeline = Schema.Struct({
  version: Schema.Literal(1),
  runId: Schema.String,
  startedAt: Schema.String,
  endedAt: Schema.NullOr(Schema.String),
  concurrency: Schema.Int,
  phases: Schema.Array(ScriptTimelinePhase),
  calls: Schema.Array(ScriptTimelineCall),
  steers: Schema.optionalKey(Schema.Array(ScriptTimelineSteer)),
});
export type ScriptTimeline = typeof ScriptTimeline.Type;

export const ScriptRunsErrorResponse = Schema.Struct({
  error: Schema.Literals(["unauthorized", "forbidden", "run_not_found", "bad_request", "internal"]),
  message: Schema.String,
});
export type ScriptRunsErrorResponse = typeof ScriptRunsErrorResponse.Type;
