import {
  CommandId,
  OrchestratorMcpFailure,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as PeerForwarding from "../../peer/PeerForwarding.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../serverSettings.ts";
import { withOpenFronts } from "../fronts/delegateNote.ts";
import { sha256 } from "../workflows/names.ts";
import {
  barrierOver,
  bindSlot,
  delegateRequestKey,
  newId,
  releaseSlot,
  reserveSlot,
  roleFullText,
} from "./admission.ts";
import { linkOf } from "./context.ts";
import { BRIEF_LINE_BUDGET, briefLine, hasBriefLine, MEMBER_TASK_LIMIT } from "./instructions.ts";
import { resolveMembership } from "./membership.ts";
import { cachedMembership, putMember, rootModeOf } from "./membershipCache.ts";
import { roleSlugFromUpstream } from "./roles/catalog.ts";
import { routeOf } from "./roles/intake.ts";
import { rootLaunchOf } from "./roles/live.ts";
import { type FailedTarget, noTargetText, resolveRoleTarget } from "./roles/resolve.ts";
import { OrchStore, type ReservationRow, type RoleSource } from "./store.ts";
import { RoleTarget, type RoleRoute } from "./wire.ts";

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

const FAILOVER_CODES: ReadonlySet<string> = new Set(["provider_unavailable", "model_unavailable"]);

const jsonOf = (value: RoleRoute | RoleTarget): string => JSON.stringify(value);

const decodeTarget = Schema.decodeUnknownOption(Schema.fromJsonString(RoleTarget));

/** A failed-over attempt's request id is derived, never random, so a replay finds the same command. */
export const failoverClientRequestId = (originCommandId: string, attempt: number): string =>
  `umcode-fo${attempt}-${sha256(originCommandId).slice(0, 32)}`;

const afterRun = Effect.fn("OrchDelegate.afterRun")(function* (input: {
  readonly row: ReservationRow;
  readonly commandId: string;
  readonly parentThreadId: string;
  readonly rootThreadId: string;
  readonly depth: number;
  readonly remote: boolean;
  readonly roleSlug: string | null;
  readonly roleSource: RoleSource | null;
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
        roleSource: input.roleSource,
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

/** `t3_orch_delegate` names the role itself; `delegate_task` maps upstream's `role`. */
export interface DelegateRole {
  readonly roleSlug: string;
  readonly excludeModels?: ReadonlyArray<string> | undefined;
}

export interface Delegated {
  readonly result: OrchestratorMcpDelegateTaskResult;
  readonly route: RoleRoute | null;
}

type Run = (
  input: OrchestratorMcpDelegateTaskInput,
) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;

const explicitTarget = (input: OrchestratorMcpDelegateTaskInput) =>
  input.target !== undefined &&
  (input.target.providerInstanceId !== undefined ||
    input.target.driverKind !== undefined ||
    input.target.model !== undefined);

const withTarget = (
  input: OrchestratorMcpDelegateTaskInput,
  target: RoleTarget,
): OrchestratorMcpDelegateTaskInput => ({
  ...input,
  target: {
    ...input.target,
    providerInstanceId: target.providerInstanceId as never,
    model: target.model,
    ...(target.options === undefined
      ? {}
      : {
          options: target.options.map((option) => ({
            id: option.id,
            value: typeof option.value === "number" ? String(option.value) : option.value,
          })),
        }),
  },
});

/** Routing services exist in the server; a caller without them launches unrouted. */
const routingServices = Effect.gen(function* () {
  const registry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const adapters = yield* Effect.serviceOption(ProviderAdapterRegistry.ProviderAdapterRegistryV2);
  const projects = yield* Effect.serviceOption(ProjectService.ProjectService);
  const settings = yield* Effect.serviceOption(ServerSettingsService.ServerSettingsService);
  if (
    Option.isNone(registry) ||
    Option.isNone(adapters) ||
    Option.isNone(projects) ||
    Option.isNone(settings)
  ) {
    return undefined;
  }
  return <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.provideService(ProviderRegistry.ProviderRegistry, registry.value),
      Effect.provideService(ProviderAdapterRegistry.ProviderAdapterRegistryV2, adapters.value),
      Effect.provideService(ProjectService.ProjectService, projects.value),
      Effect.provideService(ServerSettingsService.ServerSettingsService, settings.value),
    );
});

const unconfigured = (roleSlug: string): RoleRoute => ({
  roleSlug,
  via: "unconfigured",
  entryIndex: -1,
  target: null,
  skipped: [],
});

/** The guarded, routed delegate: depth, brief line, routing, admission, synchronous failover and binding around upstream's call. */
export const delegateRouted = Effect.fn("OrchDelegate.routed")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
  run: Run,
  role?: DelegateRole,
) {
  const plain = (next: OrchestratorMcpDelegateTaskInput) =>
    run(next).pipe(
      Effect.flatMap((result) => withOpenFronts(scope, result)),
      Effect.map((result): Delegated => ({ result, route: null })),
    );
  const store = yield* Effect.serviceOption(OrchStore);
  const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  if (scope.thread === undefined || Option.isNone(store) || Option.isNone(threads)) {
    return yield* plain(input);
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
  if (membership === null) return yield* plain(input);
  const mode = rootModeOf(membership.rootThreadId);
  if (mode === undefined) return yield* plain(input);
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
  const root = membership.rootThreadId;
  const childDepth = membership.depth + 1;
  const task = hasBriefLine(input.task)
    ? input.task
    : `${input.task}${briefLine({ childDepth, maxDepth: mode.maxDepth })}`;
  const originRequestId = input.clientRequestId ?? `umcode-${yield* newId}`;
  const remote = isRemote(scope, input);
  const originKey = delegateRequestKey(scope.requestNamespace, originRequestId, remote);
  const roleSlug = role?.roleSlug ?? roleSlugFromUpstream(input.role);
  const roleSource: RoleSource | null =
    role !== undefined ? "orch_delegate" : roleSlug === null ? null : "delegate_role";
  const routing = yield* routingServices;
  const routed = roleSlug !== null && !remote && !explicitTarget(input) && routing !== undefined;
  const resolve = Effect.fn("OrchDelegate.resolve")(
    function* (failed: ReadonlyArray<FailedTarget>) {
      const launch = yield* rootLaunchOf(callerId);
      return yield* resolveRoleTarget(root, roleSlug!, {
        projectId: launch.projectId,
        cwd: launch.cwd,
        callerRuntimeMode: launch.runtimeMode,
        callerOptions: input.target?.options,
        excludeModels: role?.excludeModels,
        failed,
        refresh: true,
      });
    },
    (effect) => routing!(effect),
    services,
    Effect.mapError((error) => refuse(error.message, "orchestration_error")),
  );
  const prior = routed ? yield* services(store.value.getRoute(originKey)) : null;
  const failed: Array<FailedTarget> = [];
  let attempt = prior?.activeAttempt ?? 0;
  let clientRequestId = prior?.activeClientRequestId ?? originRequestId;
  let route: RoleRoute | null =
    roleSlug === null
      ? null
      : remote
        ? { ...unconfigured(roleSlug), via: "linked" }
        : explicitTarget(input)
          ? { ...unconfigured(roleSlug), via: "explicit" }
          : routing === undefined
            ? unconfigured(roleSlug)
            : null;
  if (prior !== null) {
    route = routeOf(prior.routeJson) ?? null;
    for (const skip of route?.skipped ?? []) {
      if (skip.reason === "start_refused") failed.push({ ...skip.entry, reason: skip.reason });
    }
    const target = decodeTarget(prior.targetJson);
    if (route !== null && target._tag === "Some") route = { ...route, target: target.value };
  } else if (route === null && roleSlug !== null) {
    route = yield* resolve([]);
  }
  for (;;) {
    if (routed && route !== null && route.target === null && route.via !== "unconfigured") {
      return yield* refuse(noTargetText(route));
    }
    const base: OrchestratorMcpDelegateTaskInput = { ...input, task, clientRequestId };
    const next = routed && route?.target != null ? withTarget(base, route.target) : base;
    const requestKey = delegateRequestKey(scope.requestNamespace, clientRequestId, remote);
    const routeJson = route === null ? null : jsonOf(route);
    const slot = yield* services(
      reserveSlot({
        rootThreadId: root,
        parentThreadId: callerId,
        kind: remote ? "remote_delegate" : "local_delegate",
        requestKey,
        requestNamespace: scope.requestNamespace,
        clientRequestId,
        ...(remote && input.target?.environmentId !== undefined
          ? { environmentId: input.target.environmentId }
          : {}),
        roleSlug,
        roleSource,
        routeJson,
      }),
    ).pipe(Effect.mapError((error) => refuse(error.message, "orchestration_error")));
    if (slot._tag === "Terminal") {
      return { result: yield* withOpenFronts(scope, yield* run(next)), route };
    }
    if (slot._tag === "Full") {
      return yield* refuse(
        `This orchestration tree already runs ${slot.active} agents (limit ${slot.limit}); wait for one to finish or cancel one.`,
      );
    }
    if (slot._tag === "RoleFull") return yield* refuse(roleFullText(slot.cap));
    if (attempt > 0 && route !== null && route.target !== null) {
      yield* services(
        store.value.putRoute({
          originCommandId: originKey,
          rootThreadId: root,
          activeAttempt: attempt,
          activeClientRequestId: clientRequestId,
          activeCommandId: requestKey,
          activeReservationId: slot.row.id,
          targetJson: jsonOf(route.target),
          routeJson: routeJson!,
        }),
      ).pipe(Effect.mapError((error) => refuse(error.message, "orchestration_error")));
    }
    const blocked = barrierOver(callerId);
    if (blocked !== undefined) {
      yield* services(releaseSlot(slot.row, "cancelling")).pipe(Effect.ignore);
      return yield* refuse(
        `${linkOf(blocked)} is being cancelled; this delegation was not started.`,
      );
    }
    const exit = yield* Effect.exit(
      run(next).pipe(
        Effect.onExit((done) =>
          services(
            afterRun({
              row: slot.row,
              commandId: requestKey,
              parentThreadId: callerId,
              rootThreadId: root,
              depth: childDepth,
              remote,
              roleSlug,
              roleSource,
              exit: done,
            }),
          ).pipe(
            Effect.catch((error) =>
              Effect.logWarning("Could not settle an orchestration reservation.", {
                message: String(error),
              }),
            ),
          ),
        ),
      ),
    );
    if (Exit.isSuccess(exit)) return { result: yield* withOpenFronts(scope, exit.value), route };
    const failure = Option.getOrUndefined(Exit.findErrorOption(exit));
    const target = route?.target ?? null;
    const canFailOver =
      routed &&
      failure !== undefined &&
      FAILOVER_CODES.has(failure.code) &&
      target !== null &&
      !(yield* services(threads.value.hasReceipt(CommandId.make(requestKey))));
    if (!canFailOver) return yield* Effect.failCause(exit.cause);
    failed.push({
      providerInstanceId: target.providerInstanceId,
      model: target.model,
      reason: "start_refused",
      detail: failure.message.slice(0, 300),
    });
    attempt += 1;
    clientRequestId = failoverClientRequestId(originKey, attempt);
    route = yield* resolve(failed);
  }
});

/** Members get depth, brief-line, routing and admission guards around upstream's delegate; everyone else gets the plain call. */
export const forkDelegate = (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
  run: Run,
  role?: DelegateRole,
) => delegateRouted(scope, input, run, role).pipe(Effect.map((delegated) => delegated.result));
