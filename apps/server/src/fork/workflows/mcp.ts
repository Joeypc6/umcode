import {
  isRuntimeModeAbove,
  OrchestratorMcpFailure,
  PositiveInt,
  ProviderInteractionMode,
  RuntimeMode,
} from "@t3tools/contracts";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as NodeOS from "node:os";
import * as Cause from "effect/Cause";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import type * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { callerLinkOrigin } from "../../mcp/linkOrigin.ts";
import { assertFullAccess, type Caller, loadCaller } from "../../mcp/threadAccess.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { providerRuntimeMode } from "../../orchestration-v2/RuntimePolicy.ts";
import { ProviderRegistry } from "../../provider/ProviderRegistry.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { barrierOver } from "../orchestration/barrier.ts";
import { linkOf } from "../orchestration/context.ts";
import { requireMember, requireScriptCaller } from "../orchestration/gate.ts";
import { OrchStore, storeLayer as orchStoreLayer } from "../orchestration/store.ts";
import { orchestrationScriptCallers } from "../orchestration/visibility.ts";
import { kickDrivers, pauseScriptRun, resumeScriptRun, whileAdmitting } from "./driver.ts";
import { isClaudeSessionBypassingPermissions } from "./claudePermissions.ts";
import { ScriptChild, ScriptHeldCounts, ScriptSteerState } from "./httpWire.ts";
import { parseWorkflowMeta } from "./meta.ts";
import { jsonText } from "./names.ts";
import { reservedNotes } from "./host.ts";
import { scriptStatus } from "./status.ts";
import { type SteerError, steerScriptWorker } from "./steer.ts";
import { type JobRow, storeLayer, WorkflowsJobStore } from "./store.ts";
import {
  defaultConcurrency,
  HOST_SCRIPT,
  HOST_SCRIPT_VERSION,
  MAX_CONCURRENCY,
  type ScriptPayload,
  ScriptTarget,
  startProblem,
  STATUS_LOG_LINES,
} from "./wire.ts";
import { subjectReference } from "../../workflows/WorkflowForge.ts";

export const SCRIPT_ACCESS_REFUSAL =
  "Workflow scripts run in-process and are not isolated from this server's user. Only a thread whose provider session runs in full-access/default, with no administrator limit below full access, can run them. Ask the owner, or run the agents yourself.";

export const WorkflowScriptInput = Schema.Struct({
  action: Schema.Literals(["run", "status", "stop", "pause", "resume", "steer"]),
  script: Schema.optionalKey(Schema.String),
  args: Schema.optionalKey(Schema.Json),
  target: Schema.optionalKey(ScriptTarget),
  runtimeMode: Schema.optionalKey(RuntimeMode),
  interactionMode: Schema.optionalKey(ProviderInteractionMode),
  concurrency: Schema.optionalKey(PositiveInt),
  tokenBudget: Schema.optionalKey(PositiveInt),
  resumeFromRunId: Schema.optionalKey(Schema.String),
  runId: Schema.optionalKey(Schema.String),
  label: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(120))),
  text: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(4000))),
});
export type WorkflowScriptInput = typeof WorkflowScriptInput.Type;

const SteerRecord = Schema.Struct({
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

export const WorkflowScriptResult = Schema.Struct({
  runId: Schema.String,
  status: Schema.String,
  next: Schema.optionalKey(Schema.String),
  name: Schema.optionalKey(Schema.String),
  jobState: Schema.optionalKey(Schema.String),
  paused: Schema.optionalKey(Schema.Boolean),
  pausedBy: Schema.optionalKey(Schema.NullOr(Schema.Literals(["agent", "owner"]))),
  pauseSeq: Schema.optionalKey(Schema.Int),
  held: Schema.optionalKey(ScriptHeldCounts),
  steer: Schema.optionalKey(SteerRecord),
  phases: Schema.optionalKey(
    Schema.Array(Schema.Struct({ phase: Schema.String, children: Schema.Array(ScriptChild) })),
  ),
  logs: Schema.optionalKey(
    Schema.Array(
      Schema.Struct({
        phase: Schema.NullOr(Schema.String),
        text: Schema.String,
        at: Schema.String,
      }),
    ),
  ),
  budget: Schema.optionalKey(
    Schema.Struct({
      total: Schema.NullOr(Schema.Number),
      spent: Schema.Number,
      usageUnknown: Schema.Boolean,
    }),
  ),
  result: Schema.optionalKey(Schema.Json),
  error: Schema.optionalKey(Schema.String),
});

export const WorkflowScriptTool = Tool.make("t3_workflow_script", {
  description:
    "Run a JavaScript workflow script in the background (`action: \"run\"`, the default use), or inspect (`status`), stop (`stop`), `pause` or `resume` one of this thread's runs by `runId` (pause holds new `agent()` calls; running ones finish). `steer` sends `text` to the running worker of the call named by `label` and reports whether it steered the turn, queued, started a follow-up turn, or was rejected. The script is the body of an async function, optionally led by `export const meta = { name, description?, concurrency?, tokenBudget? }`. It has `agent(prompt, { label?, phase?, schema?, model? })` (resolves the agent's reply, the JSON matching `schema`, or null when the agent failed), `parallel(items, fn, { concurrency? })` or `parallel([fn, ...])`, `pipeline(items, ...stages)` or `pipeline([step, ...])`, `phase(title, fn)`, `log(...)`, `budget` (`total`, `spent()`, `remaining()`, `exceeded()`) and `args`. Phases are sequential; pass `phase` in agent options to tag concurrent work. It has no clock, timers, randomness or I/O. `tokenBudget` is a cutoff for admitting new `agent()` calls, counted in the finished agents' input plus output tokens: once it is spent, `agent()` rejects with a LimitError, while calls already running may finish above it. `resumeFromRunId` reuses the completed agent results of an ended run of this thread (a run that is still going is refused). This thread is woken once with the outcome, and told when an agent pauses for a person; do not poll.",
  parameters: WorkflowScriptInput,
  success: WorkflowScriptResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    WorkflowsJobStore,
    Workflows.Workflows,
    ProviderRegistry,
    SecureRandom.SecureRandom,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Run a workflow script")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationScriptCallers);

export const WorkflowScriptToolkit = Toolkit.make(WorkflowScriptTool);

const denied = (message: string) =>
  new OrchestratorMcpFailure({ code: "capability_denied", message });
const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const assertActiveTurn = Effect.fn("forkWorkflows.assertActiveTurn")(function* (
  caller: Caller,
  thread: NonNullable<Caller["caller"]>,
  providerDriver: string,
  providerSessionId: string,
) {
  const unverified = () => denied(SCRIPT_ACCESS_REFUSAL);
  const runId = thread.activeRunId;
  if (runId === null) return yield* unverified();
  const records = yield* caller.threads
    .getThreadRecords(thread.id, ["runs", "attempts"], { runIds: [runId] })
    .pipe(Effect.mapError(unverified));
  const run = records.runs.find((candidate) => candidate.id === runId);
  const attempt = records.attempts.find((candidate) => candidate.id === run?.activeAttemptId);
  const started = attempt?.startedModes;
  if (started?.runtimeMode !== "full-access" || started.interactionMode !== "default") {
    return yield* unverified();
  }
  if (providerDriver === "claudeAgent" && !isClaudeSessionBypassingPermissions(providerSessionId)) {
    return yield* unverified();
  }
});

const assertScriptAccess = Effect.fn("forkWorkflows.assertScriptAccess")(function* (
  caller: Caller,
) {
  const origin = callerLinkOrigin(caller);
  if (origin !== undefined) {
    return yield* denied(
      `Workflow scripts cannot run for a linked environment (work started from ${origin.label}).`,
    );
  }
  yield* assertFullAccess(caller, SCRIPT_ACCESS_REFUSAL);
  const ceiling = caller.scope.runtimeModeCeiling;
  if (isRuntimeModeAbove("full-access", ceiling ?? "full-access")) {
    return yield* denied(SCRIPT_ACCESS_REFUSAL);
  }
  const thread = caller.scope.thread;
  if (thread === undefined || caller.caller === undefined) return;
  const providers = yield* (yield* ProviderRegistry).getProviders;
  const provider = providers.find(
    (candidate) => candidate.instanceId === thread.providerInstanceId,
  );
  if (
    provider === undefined ||
    providerRuntimeMode(caller.limits.runtimeMode, provider.supportedRuntimeModes) !== "full-access"
  ) {
    return yield* denied(SCRIPT_ACCESS_REFUSAL);
  }
  yield* assertActiveTurn(caller, caller.caller, provider.driver, thread.providerSessionId);
});

const STOP_REASON = "stopped by calling thread";
const NOT_YOURS = "This thread has no workflow script run with that id.";
const MAX_ANCESTOR_HOPS = 16;

// A lead may operate a script its member started, so ownership walks the caller's member parents.
const operatesRun = Effect.fn("forkWorkflows.operatesRun")(function* (
  job: JobRow,
  threadId: string,
) {
  if (job.callerThreadId === threadId) return true;
  const orch = yield* OrchStore;
  let current = job.callerThreadId;
  for (let hop = 0; hop < MAX_ANCESTOR_HOPS; hop++) {
    const member = yield* orch.getMember(current).pipe(Effect.orElseSucceed(() => null));
    if (member === null) return false;
    if (member.parentThreadId === threadId) return true;
    current = member.parentThreadId;
  }
  return false;
});

const steerFailure = (error: SteerError) =>
  error.code === "denied" ? denied(error.message) : invalid(error.message);

const handleRun = Effect.fn("forkWorkflows.handleRun")(function* (
  input: WorkflowScriptInput,
  modes: McpToolAccess.StartedModes,
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (scope.thread !== undefined) yield* requireScriptCaller(scope, "t3_workflow_script");
  const caller = yield* loadCaller();
  yield* assertScriptAccess(caller);
  if (scope.workflows !== true) return yield* invalid(Workflows.OFF);
  if (caller.caller === undefined || scope.thread === undefined) {
    return yield* invalid("t3_workflow_script runs for a calling thread.");
  }
  if (input.script === undefined) return yield* invalid("run needs a script.");
  const script = input.script;
  if (input.concurrency !== undefined && input.concurrency > MAX_CONCURRENCY) {
    return yield* invalid(`concurrency is at most ${MAX_CONCURRENCY}.`);
  }
  const tooLarge = startProblem(script, jsonText(input.args ?? null));
  if (tooLarge !== undefined) return yield* invalid(tooLarge);
  const scanned = parseWorkflowMeta(script);
  if (!scanned.ok) return yield* invalid(scanned.message);
  const meta = scanned.meta ?? { name: "script" };
  const store = yield* WorkflowsJobStore;
  if (input.resumeFromRunId !== undefined) {
    const source = yield* store
      .jobByRun(input.resumeFromRunId)
      .pipe(Effect.mapError((error) => invalid(error.message)));
    if (source === null || source.callerThreadId !== scope.thread.threadId) {
      return yield* denied(NOT_YOURS);
    }
    if (source.state !== "ended") {
      return yield* invalid(
        `resumeFromRunId ${input.resumeFromRunId} is still ${source.state}; resume from an ended run.`,
      );
    }
  }
  const workflows = yield* Workflows.Workflows;
  const random = yield* SecureRandom.SecureRandom;
  const startKey = `script:${yield* random.uuidV4()}`;
  const payload: ScriptPayload = {
    startKey,
    callerThreadId: scope.thread.threadId,
    projectId: caller.caller.projectId,
    script,
    args: input.args ?? null,
    meta,
    ...(input.target === undefined ? {} : { target: input.target }),
    runtimeMode: modes.runtimeMode,
    interactionMode: modes.interactionMode,
    concurrency:
      input.concurrency ?? meta.concurrency ?? defaultConcurrency(NodeOS.availableParallelism()),
    ...(input.tokenBudget === undefined ? {} : { tokenBudget: input.tokenBudget }),
    ...(input.resumeFromRunId === undefined ? {} : { resumeFromRunId: input.resumeFromRunId }),
  };
  const started = yield* whileAdmitting(
    startKey,
    payload.callerThreadId,
    Effect.gen(function* () {
      if (barrierOver(payload.callerThreadId) !== undefined) {
        return yield* invalid(
          `${linkOf(payload.callerThreadId)} is being stopped; the script was not started.`,
        );
      }
      yield* store
        .admit({
          startKey,
          hostVersion: HOST_SCRIPT_VERSION,
          callerThreadId: payload.callerThreadId,
          projectId: payload.projectId,
          payloadJson: jsonText(payload),
        })
        .pipe(Effect.mapError((error) => invalid(error.message)));
      const exit = yield* Effect.exit(
        workflows.start(HOST_SCRIPT, payload, {
          idempotencyKey: startKey,
          version: HOST_SCRIPT_VERSION,
          subject: subjectReference("subject", { threadId: payload.callerThreadId }),
        }),
      );
      if (exit._tag === "Failure") {
        const typed = Cause.findError(exit.cause);
        if (Result.isFailure(typed)) {
          return yield* invalid(
            `The workflow script may still start (start key ${startKey}); it was not confirmed: ${Cause.pretty(exit.cause)}`,
          );
        }
        const removed = yield* store.refused(startKey).pipe(Effect.orElseSucceed(() => false));
        return yield* invalid(
          removed
            ? typed.success.message
            : `The workflow script may still start (start key ${startKey}); ${typed.success.message}`,
        );
      }
      yield* store
        .started(startKey, exit.value.runId)
        .pipe(Effect.mapError((error) => invalid(error.message)));
      return exit.value;
    }),
  );
  yield* kickDrivers(startKey);
  const notes = reservedNotes.names;
  return {
    runId: started.runId,
    status: "running" as const,
    next: [
      "The script runs in the background and this thread is woken once with its outcome. Do not poll.",
      ...notes,
    ].join(" "),
  };
});

const handleControl = Effect.fn("forkWorkflows.handleControl")(function* (
  input: WorkflowScriptInput,
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (scope.thread === undefined) {
    return yield* invalid("t3_workflow_script runs for a calling thread.");
  }
  yield* requireMember(scope, "t3_workflow_script");
  if (scope.workflows !== true) return yield* invalid(Workflows.OFF);
  if (input.runId === undefined) return yield* invalid(`${input.action} needs a runId.`);
  const store = yield* WorkflowsJobStore;
  const runId = input.runId;
  const job = yield* store.jobByRun(runId).pipe(Effect.mapError((error) => invalid(error.message)));
  if (job === null) return yield* denied(NOT_YOURS);
  if (input.action === "pause" || input.action === "resume" || input.action === "steer") {
    if (!(yield* operatesRun(job, scope.thread.threadId))) return yield* denied(NOT_YOURS);
  } else if (job.callerThreadId !== scope.thread.threadId) {
    return yield* denied(NOT_YOURS);
  }
  if (input.action === "status") {
    const snapshot = yield* store
      .readSnapshot(runId, STATUS_LOG_LINES)
      .pipe(Effect.mapError((error) => invalid(error.message)));
    if (snapshot === null) return yield* denied(NOT_YOURS);
    return yield* scriptStatus(snapshot).pipe(Effect.mapError((error) => invalid(error.message)));
  }
  const ended = { runId, status: job.outcome ?? "ended" };
  if (input.action === "pause" || input.action === "resume") {
    const state = yield* (
      input.action === "pause" ? pauseScriptRun(runId, "agent") : resumeScriptRun(runId)
    ).pipe(Effect.mapError((error) => invalid(error.message)));
    if (state === null) return { ...ended, paused: false, pausedBy: null };
    return {
      runId,
      status: state.paused ? "paused" : "running",
      paused: state.paused,
      pausedBy: state.pausedBy,
      pauseSeq: state.pauseSeq,
    };
  }
  if (input.action === "steer") {
    const label = input.label?.trim() ?? "";
    const text = input.text?.trim() ?? "";
    if (label === "" || text === "") return yield* invalid("steer needs a label and a text.");
    const caller = yield* loadCaller();
    const callerLink = formatThreadLink(
      { environmentId: scope.environmentId, threadId: scope.thread.threadId },
      caller.caller?.title,
    );
    const outcome = yield* steerScriptWorker({
      runId,
      label,
      text,
      by: "agent",
      callerLink,
      senderThreadId: scope.thread.threadId,
      agentLimits: caller.limits,
    }).pipe(Effect.mapError(steerFailure));
    const { runId: _runId, ...steer } = outcome;
    return { runId, status: outcome.state, next: outcome.message, steer };
  }
  if (job.state === "ended") return ended;
  const workflows = yield* Workflows.Workflows;
  yield* workflows
    .cancel(runId, STOP_REASON)
    .pipe(Effect.mapError((error) => invalid(error.message)));
  return { runId, status: "cancelling" };
});

export const handlersLayer = McpToolAccess.toLayer(WorkflowScriptToolkit, {
  t3_workflow_script: McpToolAccess.either(
    (input: WorkflowScriptInput) => input.action === "run",
    McpToolAccess.startsThreads(
      (input: WorkflowScriptInput) => ({
        runtimeMode: input.runtimeMode,
        interactionMode: input.interactionMode,
      }),
      handleRun,
      { refused: "run workflow scripts for a linked environment" },
    ),
    McpToolAccess.actsAsCaller(handleControl),
  ),
});

export const withForkTools =
  (register: typeof McpHttpServer.toolkitRegistration) =>
  <A, E, R>(upstream: Layer.Layer<A, E, R>) =>
    Layer.merge(upstream, register(WorkflowScriptToolkit, handlersLayer)).pipe(
      Layer.provide(Layer.mergeAll(storeLayer, orchStoreLayer)),
    );
