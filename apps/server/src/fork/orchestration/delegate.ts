import {
  CommandId,
  OrchestratorMcpFailure,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as PeerForwarding from "../../peer/PeerForwarding.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { withOpenFronts } from "../fronts/delegateNote.ts";
import {
  barrierOver,
  bindSlot,
  delegateRequestKey,
  newId,
  releaseSlot,
  reserveSlot,
} from "./admission.ts";
import { linkOf } from "./context.ts";
import { BRIEF_LINE_BUDGET, briefLine, hasBriefLine, MEMBER_TASK_LIMIT } from "./instructions.ts";
import { resolveMembership } from "./membership.ts";
import { cachedMembership, putMember, rootModeOf } from "./membershipCache.ts";
import { roleSlugFromUpstream } from "./roles/catalog.ts";
import { OrchStore, type ReservationRow } from "./store.ts";

export { forkCancelTask } from "./cancel.ts";

const refuse = (
  message: string,
  code: "invalid_request" | "orchestration_error" = "invalid_request",
) => new OrchestratorMcpFailure({ code, message });

const REFUSED_CODES: ReadonlySet<string> = new Set([
  "provider_unavailable",
  "model_unavailable",
  "invalid_request",
  "capability_denied",
  "parent_not_active",
  "runtime_mode_escalation_denied",
  "interaction_mode_escalation_denied",
  "target_required",
]);

const TERMINAL_TASK: ReadonlySet<string> = new Set([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);

const isRemote = (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
) => PeerForwarding.remoteTarget(scope, input.target?.environmentId) !== undefined;

const afterRun = Effect.fn("OrchDelegate.afterRun")(function* (input: {
  readonly row: ReservationRow;
  readonly commandId: string;
  readonly parentThreadId: string;
  readonly rootThreadId: string;
  readonly depth: number;
  readonly remote: boolean;
  readonly roleSlug: string | null;
  readonly exit: Exit.Exit<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;
}) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const { exit, row } = input;
  if (Exit.isSuccess(exit)) {
    const result = exit.value;
    if (input.remote && TERMINAL_TASK.has(result.status)) {
      yield* releaseSlot(row, "terminal");
      return;
    }
    yield* bindSlot(row, { taskId: result.taskId, childThreadId: result.childThreadId });
    if (result.childThreadId !== null) {
      const childThreadId = result.childThreadId;
      yield* store.upsertMember({
        threadId: childThreadId,
        rootThreadId: input.rootThreadId,
        parentThreadId: input.parentThreadId,
        depth: input.depth,
        kind: "subagent",
        taskId: result.taskId,
        source: "delegate",
        reservationId: row.id,
        roleSlug: input.roleSlug,
        roleSource: input.roleSlug === null ? null : "delegate_role",
        routeJson: row.routeJson,
      });
      putMember(childThreadId, {
        rootThreadId: input.rootThreadId,
        depth: input.depth,
        kind: "subagent",
        parentThreadId: input.parentThreadId,
      });
    }
    return;
  }
  const receipt = yield* threads.hasReceipt(CommandId.make(input.commandId));
  if (receipt) return;
  if (input.remote) return;
  const failure = Exit.isFailure(exit) ? Exit.findErrorOption(exit) : Option.none();
  const code = Option.isSome(failure) ? failure.value.code : undefined;
  yield* releaseSlot(
    row,
    code === undefined ? "interrupted" : REFUSED_CODES.has(code) ? "refused" : "failed",
  );
});

/** Members get depth, brief-line and admission guards around upstream's delegate; everyone else gets the plain call. */
export const forkDelegate = Effect.fn("OrchDelegate.delegate")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
  run: (
    input: OrchestratorMcpDelegateTaskInput,
  ) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>,
) {
  const store = yield* Effect.serviceOption(OrchStore);
  const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  if (scope.thread === undefined || Option.isNone(store) || Option.isNone(threads)) {
    return yield* withOpenFronts(scope, yield* run(input));
  }
  const services = <A, E>(
    effect: Effect.Effect<A, E, OrchStore | ThreadManagementService.ThreadManagementService>,
  ) =>
    effect.pipe(
      Effect.provideService(OrchStore, store.value),
      Effect.provideService(ThreadManagementService.ThreadManagementService, threads.value),
    );
  const callerId = scope.thread.threadId;
  const membership = yield* services(resolveMembership(callerId)).pipe(
    Effect.catch((error) =>
      cachedMembership(callerId) === undefined
        ? Effect.succeed(null)
        : Effect.fail(refuse(error.message, "orchestration_error")),
    ),
  );
  if (membership === null) return yield* withOpenFronts(scope, yield* run(input));
  const mode = rootModeOf(membership.rootThreadId);
  if (mode === undefined) return yield* withOpenFronts(scope, yield* run(input));
  if (membership.depth + 1 > mode.maxDepth) {
    return yield* refuse(
      `Orchestration depth limit ${mode.maxDepth} reached (you are depth ${membership.depth}); do this work yourself.`,
    );
  }
  if (input.task.length > MEMBER_TASK_LIMIT) {
    return yield* refuse(
      `Orchestration needs ${BRIEF_LINE_BUDGET} characters of the 120,000-character task limit for its brief line; shorten the task.`,
    );
  }
  const childDepth = membership.depth + 1;
  const task = hasBriefLine(input.task)
    ? input.task
    : `${input.task}${briefLine({ childDepth, maxDepth: mode.maxDepth })}`;
  const clientRequestId = input.clientRequestId ?? `umcode-${yield* newId}`;
  const next: OrchestratorMcpDelegateTaskInput = { ...input, task, clientRequestId };
  const remote = isRemote(scope, input);
  const requestKey = delegateRequestKey(scope.requestNamespace, clientRequestId, remote);
  const roleSlug = roleSlugFromUpstream(input.role);
  const slot = yield* services(
    reserveSlot({
      rootThreadId: membership.rootThreadId,
      parentThreadId: callerId,
      kind: remote ? "remote_delegate" : "local_delegate",
      requestKey,
      requestNamespace: scope.requestNamespace,
      clientRequestId,
      ...(remote && input.target?.environmentId !== undefined
        ? { environmentId: input.target.environmentId }
        : {}),
      roleSlug,
      roleSource: roleSlug === null ? null : "delegate_role",
    }),
  ).pipe(Effect.mapError((error) => refuse(error.message, "orchestration_error")));
  if (slot._tag === "Terminal") return yield* withOpenFronts(scope, yield* run(next));
  if (slot._tag === "Full") {
    return yield* refuse(
      `This orchestration tree already runs ${slot.active} agents (limit ${slot.limit}); wait for one to finish or cancel one.`,
    );
  }
  const blocked = barrierOver(callerId);
  if (blocked !== undefined) {
    yield* services(releaseSlot(slot.row, "cancelling")).pipe(Effect.ignore);
    return yield* refuse(`${linkOf(blocked)} is being cancelled; this delegation was not started.`);
  }
  const result = yield* run(next).pipe(
    Effect.onExit((exit) =>
      services(
        afterRun({
          row: slot.row,
          commandId: requestKey,
          parentThreadId: callerId,
          rootThreadId: membership.rootThreadId,
          depth: childDepth,
          remote,
          roleSlug,
          exit,
        }),
      ).pipe(
        Effect.catch((error) =>
          Effect.logWarning("Could not settle an orchestration reservation.", {
            message: String(error),
          }),
        ),
      ),
    ),
  );
  return yield* withOpenFronts(scope, result);
});
