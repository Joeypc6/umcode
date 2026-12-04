import {
  CommandId,
  OrchestratorMcpFailure,
  type NodeId,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import type { McpThreadInvocationScope } from "../../mcp/McpInvocationContext.ts";
import type { OrchestratorMcpServiceShape } from "../../mcp/OrchestratorMcpService.ts";
import { isLiveCallerShell } from "../../mcp/threadAccess.ts";
import * as ThreadLaunchService from "../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";

const DEFAULT_WAIT_TIMEOUT_MS = 30_000;
const MAX_WAIT_TIMEOUT_MS = 45_000;
const TASK_WAKE_EVENTS = [
  { thread: "parent", eventType: "subagent.updated" },
  { thread: "child", eventType: "run.updated" },
  { thread: "child", eventType: "subagent.updated" },
  { thread: "child", eventType: "provider-thread.updated" },
  { thread: "child", eventType: "runtime-request.updated" },
] as const;

type Run = (
  input: OrchestratorMcpDelegateTaskInput,
) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;

const fail = (code: OrchestratorMcpFailure["code"], message: string) =>
  Effect.fail(new OrchestratorMcpFailure({ code, message }));

const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error));

const isTerminal = (status: OrchestratorMcpDelegateTaskResult["status"]) =>
  status === "completed" ||
  status === "failed" ||
  status === "cancelled" ||
  status === "interrupted";

const endsWait = (result: OrchestratorMcpDelegateTaskResult) =>
  result.hasPendingQuestion || result.pendingApproval !== null || isTerminal(result.status);

/** The caller gate upstream's `delegate_task` applies before it reaches its receipt replay. */
const requireActiveParent = Effect.fn("OrchReplay.requireActiveParent")(function* (
  scope: McpThreadInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const threadId = scope.thread.threadId;
  if (!scope.capabilities.has("orchestration")) {
    return yield* fail(
      "capability_denied",
      "This MCP credential does not grant orchestration capabilities.",
    );
  }
  const unreadable = (error: unknown) =>
    new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: `Unable to read thread ${threadId}: ${messageOf(error)}`,
    });
  const parent = yield* threads
    .getThreadRecords(threadId, ["runs"], {
      runStatuses: ThreadManagementService.ACTIVE_RUN_STATUSES,
    })
    .pipe(Effect.mapError(unreadable));
  if (input.target?.projectId !== undefined && input.target.projectId !== parent.thread.projectId) {
    return yield* fail(
      "invalid_request",
      "A local task runs in this thread's project. Omit target.projectId, or pass target.environmentId to run it in that environment's project.",
    );
  }
  const background = Effect.gen(function* () {
    const shell = yield* threads.getThreadShell(threadId);
    if (
      shell?.activeRunId !== null ||
      shell.latestRunId === null ||
      !isLiveCallerShell(shell, scope.thread.providerInstanceId)
    ) {
      return undefined;
    }
    const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], {
      runIds: [shell.latestRunId],
    });
    return runs[0];
  }).pipe(Effect.mapError(unreadable));
  const parentRun = ThreadManagementService.latestActiveRun(parent) ?? (yield* background);
  if (
    parentRun === undefined ||
    parentRun.rootNodeId === null ||
    parentRun.providerInstanceId !== scope.thread.providerInstanceId
  ) {
    return yield* fail(
      "parent_not_active",
      "Delegated tasks require an active run owned by this MCP provider session.",
    );
  }
});

/** Mirrors upstream's `awaitTask`: a wait that ends without a terminal result upgrades the wake so a later result still reaches the parent. */
const awaitCommitted = Effect.fn("OrchReplay.await")(function* (
  mcp: OrchestratorMcpServiceShape,
  scope: McpThreadInvocationScope,
  taskId: NodeId,
  clientRequestId: string,
  requestedTimeoutMs: number | undefined,
  restore: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const timeoutMs = Math.min(
    MAX_WAIT_TIMEOUT_MS,
    Math.max(1, requestedTimeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS),
  );
  const read = mcp.taskStatus(scope, taskId);
  const streamError = (error: unknown) =>
    new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: `Unable to watch delegated task ${taskId}: ${messageOf(error)}`,
    });
  const waitFor = Effect.gen(function* () {
    const afterSequence = yield* threads
      .getThreadEventSequence(scope.thread.threadId)
      .pipe(Effect.mapError(streamError));
    const initial = yield* read;
    if (endsWait(initial)) return Option.some(initial);
    const childThreadId = initial.childThreadId;
    const wakeEvents =
      childThreadId === null
        ? TASK_WAKE_EVENTS.filter(({ thread }) => thread === "parent")
        : TASK_WAKE_EVENTS;
    return yield* Stream.mergeAll(
      wakeEvents.map(({ thread, eventType }) =>
        threads
          .streamStoredEventsFrom({
            threadId:
              thread === "parent" || childThreadId === null ? scope.thread.threadId : childThreadId,
            afterSequence,
            eventType,
          })
          .pipe(
            Stream.filter(
              ({ event }) =>
                thread === "child" ||
                event.type !== "subagent.updated" ||
                event.payload.id === taskId,
            ),
          ),
      ),
      { concurrency: "unbounded" },
    ).pipe(
      Stream.mapError(streamError),
      Stream.mapEffect(() => read),
      Stream.filter(endsWait),
      Stream.runHead,
    );
  }).pipe(Effect.timeoutOption(Duration.millis(timeoutMs)), Effect.map(Option.flatten));
  const upgradeWake = threads
    .dispatch({
      type: "delegated_task.wake-policy",
      commandId: CommandId.make(
        `command:mcp:${encodeURIComponent(scope.requestNamespace)}:delegate-task-wake-policy:${encodeURIComponent(clientRequestId)}`,
      ),
      parentThreadId: scope.thread.threadId,
      taskId,
      completionWake: "always",
    })
    .pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestrator-mcp.delegate-task.wake-policy-failed", { taskId, cause }),
      ),
    );
  const delivered = (waited: Option.Option<OrchestratorMcpDelegateTaskResult>) =>
    Option.isSome(waited) && isTerminal(waited.value.status);
  const waited = yield* restore(waitFor).pipe(
    Effect.onExit((exit) =>
      Exit.isSuccess(exit) && delivered(exit.value) ? Effect.void : upgradeWake,
    ),
  );
  if (Option.isSome(waited) && delivered(waited)) return waited.value;
  return { ...(yield* restore(read)), waitTimedOut: Option.isNone(waited) };
});

/** A committed local delegation answers from its stored task, whose id derives from the command id, instead of relaunching through live target checks. */
export const replayCommitted = Effect.fn("OrchReplay.committed")(function* (
  mcp: OrchestratorMcpServiceShape,
  scope: McpThreadInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
  commandId: string,
  run: Run,
) {
  yield* requireActiveParent(scope, input);
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const command = CommandId.make(commandId);
  const taskId = derive.delegatedTaskNode({ commandId: command });
  const { subagents } = yield* threads
    .getThreadRecords(scope.thread.threadId, ["subagents"], { subagentIds: [taskId] })
    .pipe(
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: `Unable to read delegated task ${taskId}: ${messageOf(error)}`,
          }),
      ),
    );
  const task = subagents.find(
    (candidate) => candidate.id === taskId && candidate.origin === "app_owned",
  );
  if (task === undefined) return yield* run(input);
  const launch = yield* Effect.serviceOption(ThreadLaunchService.ThreadLaunchService);
  return yield* Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      if (Option.isSome(launch) && task.childThreadId !== null) {
        yield* launch.value.prepareRun({
          commandId: command,
          threadId: task.childThreadId,
          runId: derive.run({ threadId: task.childThreadId, ordinal: 1 }),
        });
      }
      return yield* input.mode === "wait"
        ? awaitCommitted(mcp, scope, taskId, input.clientRequestId!, input.timeoutMs, restore)
        : restore(mcp.taskStatus(scope, taskId));
    }),
  );
});
