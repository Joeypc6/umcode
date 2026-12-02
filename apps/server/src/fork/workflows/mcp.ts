import {
  isRuntimeModeAbove,
  OrchestratorMcpFailure,
  ProviderInteractionMode,
  RuntimeMode,
} from "@t3tools/contracts";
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
import { kickDrivers, whileAdmitting } from "./driver.ts";
import { jsonText } from "./names.ts";
import { reservedNotes } from "./host.ts";
import { storeLayer, WorkflowsJobStore } from "./store.ts";
import {
  HOST_SCRIPT,
  HOST_SCRIPT_VERSION,
  type ScriptPayload,
  ScriptTarget,
  startProblem,
} from "./wire.ts";
import { subjectReference } from "../../workflows/WorkflowForge.ts";

export const SCRIPT_ACCESS_REFUSAL =
  "Workflow scripts run in-process and are not isolated from this server's user. Only a thread whose provider session runs in full-access/default, with no administrator limit below full access, can run them. Ask the owner, or run the agents yourself.";

export const WorkflowScriptInput = Schema.Struct({
  action: Schema.Literal("run"),
  script: Schema.String,
  args: Schema.optionalKey(Schema.Json),
  target: Schema.optionalKey(ScriptTarget),
  runtimeMode: Schema.optionalKey(RuntimeMode),
  interactionMode: Schema.optionalKey(ProviderInteractionMode),
});
export type WorkflowScriptInput = typeof WorkflowScriptInput.Type;

export const WorkflowScriptResult = Schema.Struct({
  runId: Schema.String,
  status: Schema.Literal("running"),
  next: Schema.String,
});

export const WorkflowScriptTool = Tool.make("t3_workflow_script", {
  description:
    "Run a JavaScript workflow script in the background. The script is the body of an async function with `agent(prompt, { label?, schema?, model? })` (resolves the agent's reply, the JSON matching `schema`, or null when the agent failed), `log(...)` and `args`. It has no clock, timers, randomness or I/O. This thread is woken once with the outcome; do not poll.",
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
  ],
})
  .annotate(Tool.Title, "Run a workflow script")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const WorkflowScriptToolkit = Toolkit.make(WorkflowScriptTool);

const denied = (message: string) =>
  new OrchestratorMcpFailure({ code: "capability_denied", message });
const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const BYPASS_DOWNGRADE_PREFIX = "bypass-policy-downgrade:";

const assertActiveTurn = Effect.fn("forkWorkflows.assertActiveTurn")(function* (
  caller: Caller,
  thread: NonNullable<Caller["caller"]>,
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
  const notices = yield* caller.threads
    .getThreadRecords(thread.id, ["turnItems"], { turnItemTypes: ["system_notice"] })
    .pipe(Effect.mapError(unverified));
  if (
    notices.turnItems.some((item) =>
      item.nativeItemRef?.nativeId?.startsWith(BYPASS_DOWNGRADE_PREFIX),
    )
  ) {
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
    providerRuntimeMode(caller.limits.runtimeMode, provider?.supportedRuntimeModes) !==
    "full-access"
  ) {
    return yield* denied(SCRIPT_ACCESS_REFUSAL);
  }
  yield* assertActiveTurn(caller, caller.caller);
});

const handle = Effect.fn("forkWorkflows.handle")(function* (
  input: WorkflowScriptInput,
  modes: McpToolAccess.StartedModes,
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* loadCaller();
  yield* assertScriptAccess(caller);
  if (scope.workflows !== true) return yield* invalid(Workflows.OFF);
  if (caller.caller === undefined || scope.thread === undefined) {
    return yield* invalid("t3_workflow_script runs for a calling thread.");
  }
  const tooLarge = startProblem(input.script, jsonText(input.args ?? null));
  if (tooLarge !== undefined) return yield* invalid(tooLarge);
  const store = yield* WorkflowsJobStore;
  const workflows = yield* Workflows.Workflows;
  const random = yield* SecureRandom.SecureRandom;
  const startKey = `script:${yield* random.uuidV4()}`;
  const payload: ScriptPayload = {
    startKey,
    callerThreadId: scope.thread.threadId,
    projectId: caller.caller.projectId,
    script: input.script,
    args: input.args ?? null,
    meta: { name: "script" },
    ...(input.target === undefined ? {} : { target: input.target }),
    runtimeMode: modes.runtimeMode,
    interactionMode: modes.interactionMode,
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

export const handlersLayer = McpToolAccess.toLayer(WorkflowScriptToolkit, {
  t3_workflow_script: McpToolAccess.startsThreads(
    (input: WorkflowScriptInput) => ({
      runtimeMode: input.runtimeMode,
      interactionMode: input.interactionMode,
    }),
    handle,
    { refused: "run workflow scripts for a linked environment" },
  ),
});

export const withForkTools =
  (register: typeof McpHttpServer.toolkitRegistration) =>
  <A, E, R>(upstream: Layer.Layer<A, E, R>) =>
    Layer.merge(upstream, register(WorkflowScriptToolkit, handlersLayer)).pipe(
      Layer.provide(storeLayer),
    );
