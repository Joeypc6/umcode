import {
  isRuntimeModeAbove,
  OrchestratorMcpFailure,
  PositiveInt,
  ProviderInteractionMode,
  RuntimeMode,
} from "@t3tools/contracts";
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
import { requireMember, requireScriptCaller } from "../orchestration/gate.ts";
import { OrchStore, storeLayer as orchStoreLayer } from "../orchestration/store.ts";
import { orchestrationScriptCallers } from "../orchestration/visibility.ts";
import { kickDrivers, whileAdmitting } from "./driver.ts";
import { isClaudeSessionBypassingPermissions } from "./claudePermissions.ts";
import { parseWorkflowMeta } from "./meta.ts";
import { jsonText } from "./names.ts";
import { reservedNotes } from "./host.ts";
import { scriptStatus } from "./status.ts";
import { storeLayer, WorkflowsJobStore } from "./store.ts";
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
  action: Schema.Literals(["run", "status", "stop"]),
  script: Schema.optionalKey(Schema.String),
  args: Schema.optionalKey(Schema.Json),
  target: Schema.optionalKey(ScriptTarget),
  runtimeMode: Schema.optionalKey(RuntimeMode),
  interactionMode: Schema.optionalKey(ProviderInteractionMode),
  concurrency: Schema.optionalKey(PositiveInt),
  tokenBudget: Schema.optionalKey(PositiveInt),
  resumeFromRunId: Schema.optionalKey(Schema.String),
  runId: Schema.optionalKey(Schema.String),
});
export type WorkflowScriptInput = typeof WorkflowScriptInput.Type;

const Child = Schema.Struct({
  callName: Schema.String,
  label: Schema.NullOr(Schema.String),
  childRunId: Schema.NullOr(Schema.String),
  threadId: Schema.NullOr(Schema.String),
  status: Schema.String,
  outcome: Schema.optionalKey(Schema.Literals(["completed", "failed"])),
  reason: Schema.optionalKey(Schema.String),
});

export const WorkflowScriptResult = Schema.Struct({
  runId: Schema.String,
  status: Schema.String,
  next: Schema.optionalKey(Schema.String),
  name: Schema.optionalKey(Schema.String),
  jobState: Schema.optionalKey(Schema.String),
  phases: Schema.optionalKey(
    Schema.Array(Schema.Struct({ phase: Schema.String, children: Schema.Array(Child) })),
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
    "Run a JavaScript workflow script in the background (`action: \"run\"`, the default use), or inspect (`status`) or stop (`stop`) one of this thread's runs by `runId`. The script is the body of an async function, optionally led by `export const meta = { name, description?, concurrency?, tokenBudget? }`. It has `agent(prompt, { label?, phase?, schema?, model? })` (resolves the agent's reply, the JSON matching `schema`, or null when the agent failed), `parallel(items, fn, { concurrency? })` or `parallel([fn, ...])`, `pipeline(items, ...stages)` or `pipeline([step, ...])`, `phase(title, fn)`, `log(...)`, `budget` (`total`, `spent()`, `remaining()`, `exceeded()`) and `args`. Phases are sequential; pass `phase` in agent options to tag concurrent work. It has no clock, timers, randomness or I/O. `tokenBudget` is a cutoff for admitting new `agent()` calls, counted in the finished agents' input plus output tokens: once it is spent, `agent()` rejects with a LimitError, while calls already running may finish above it. `resumeFromRunId` reuses the completed agent results of an ended run of this thread (a run that is still going is refused). This thread is woken once with the outcome, and told when an agent pauses for a person; do not poll.",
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
    Effect.gen(function* () {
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
  const job = yield* store
    .jobByRun(input.runId)
    .pipe(Effect.mapError((error) => invalid(error.message)));
  if (job === null || job.callerThreadId !== scope.thread.threadId) return yield* denied(NOT_YOURS);
  if (input.action === "status") {
    const snapshot = yield* store
      .readSnapshot(input.runId, STATUS_LOG_LINES)
      .pipe(Effect.mapError((error) => invalid(error.message)));
    if (snapshot === null) return yield* denied(NOT_YOURS);
    return yield* scriptStatus(snapshot);
  }
  if (job.state === "ended") return { runId: input.runId, status: job.outcome ?? "ended" };
  const workflows = yield* Workflows.Workflows;
  yield* workflows
    .cancel(input.runId, STOP_REASON)
    .pipe(Effect.mapError((error) => invalid(error.message)));
  return { runId: input.runId, status: "cancelling" };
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
