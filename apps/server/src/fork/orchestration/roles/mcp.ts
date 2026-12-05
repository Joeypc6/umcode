import {
  OrchestratorMcpDelegateTaskInput,
  OrchestratorMcpDelegateTaskResult,
  OrchestratorMcpFailure,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../../mcp/McpToolAccess.ts";
import * as OrchestratorMcpService from "../../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../../serverSettings.ts";
import { delegateRouted } from "../delegate.ts";
import { requireMember } from "../gate.ts";
import { MEMBER_TASK_LIMIT } from "../instructions.ts";
import { launchPlanNode, type PlanError } from "../plan.ts";
import { PlanId, PlanNodeId } from "../planWire.ts";
import { OrchStore } from "../store.ts";
import { orchestrationMembersOnly } from "../visibility.ts";
import {
  EXCLUDE_MODELS_LIMIT,
  GuidelinesDelivery,
  GuidelinesSummary,
  RoleRoute,
  SkipReason,
  UPSTREAM_ROLES,
  type RoleOption,
} from "../wire.ts";
import { computeRootRoles } from "./live.ts";
import { loadRoles, ROLE_SLUG_PATTERN } from "./store.ts";

const RouteTargetView = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  effort: Schema.NullOr(Schema.String),
});

const OrchRolesResult = Schema.Struct({
  rootThreadId: ThreadId,
  roles: Schema.Array(
    Schema.Struct({
      slug: Schema.String,
      label: Schema.String,
      kind: Schema.Literals(["core", "preset", "custom"]),
      base: Schema.NullOr(Schema.String),
      upstreamRole: Schema.Literals(UPSTREAM_ROLES),
      chain: Schema.Array(
        Schema.Struct({
          providerInstanceId: Schema.String,
          model: Schema.String,
          effort: Schema.NullOr(Schema.String),
          disabled: Schema.optionalKey(Schema.Literal(true)),
        }),
      ),
      overridden: Schema.Boolean,
      guidelines: GuidelinesSummary,
      route: Schema.Struct({
        target: Schema.NullOr(RouteTargetView),
        via: Schema.String,
        skipped: Schema.Array(
          Schema.Struct({
            providerInstanceId: Schema.String,
            model: Schema.String,
            reason: SkipReason,
            until: Schema.optionalKey(Schema.String),
          }),
        ),
      }),
    }),
  ),
});
type OrchRolesResult = typeof OrchRolesResult.Type;

const fields = OrchestratorMcpDelegateTaskInput.fields;

const OrchDelegateInput = Schema.Struct({
  role: Schema.String.check(Schema.isPattern(ROLE_SLUG_PATTERN)).annotate({
    description: "A role slug from t3_orch_roles or the roles note.",
  }),
  task: fields.task.check(Schema.isMaxLength(MEMBER_TASK_LIMIT)),
  title: fields.title,
  isolation: fields.isolation,
  mode: fields.mode,
  timeoutMs: fields.timeoutMs,
  clientRequestId: fields.clientRequestId,
  runtimeMode: fields.runtimeMode,
  interactionMode: fields.interactionMode,
  excludeModels: Schema.optional(
    Schema.Array(Schema.String).check(Schema.isMaxLength(EXCLUDE_MODELS_LIMIT)).annotate({
      description:
        "Models this task must not run on, as a model slug or providerInstanceId/model; for a reviewer that must differ from the author.",
    }),
  ),
  planNodeId: Schema.optional(
    PlanNodeId.annotate({
      description:
        "Launches a ready plan node in its own worktree with its deterministic brief prepended.",
    }),
  ),
  planId: Schema.optional(
    PlanId.annotate({
      description: "Optional active plan id guard when launching planNodeId.",
    }),
  ),
  expectedRevision: Schema.optional(
    Schema.Int.annotate({
      description: "Optional node revision guard when launching planNodeId.",
    }),
  ),
});
type OrchDelegateInput = typeof OrchDelegateInput.Type;

const OrchDelegateResult = Schema.Struct({
  ...OrchestratorMcpDelegateTaskResult.fields,
  route: RoleRoute,
  guidelines: Schema.NullOr(GuidelinesDelivery),
});

const routingDependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  OrchStore,
  ProviderRegistry.ProviderRegistry,
  ProviderAdapterRegistry.ProviderAdapterRegistryV2,
  ProjectService.ProjectService,
  ServerSettingsService.ServerSettingsService,
];

const OrchRolesTool = Tool.make("t3_orch_roles", {
  description:
    "The owner's roles for this orchestration tree: each role's model chain and the target t3_orch_delegate would pick now, with skipped models and why. Read-only.",
  success: OrchRolesResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: routingDependencies,
})
  .annotate(Tool.Title, "Show orchestration roles")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

const OrchDelegateTool = Tool.make("t3_orch_delegate", {
  description:
    "Start one child agent by role: the owner's model chain for that role picks the provider and model, skipping limited ones. Same task rules as delegate_task; keep `taskId` for task_status and task_cancel. No secrets in `task`. Role guidelines are attached to the task for you; don't restate them. `planNodeId` launches a ready plan node in its own worktree with its brief.",
  parameters: OrchDelegateInput,
  success: OrchDelegateResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [...routingDependencies, OrchestratorMcpService.OrchestratorMcpService],
})
  .annotate(Tool.Title, "Delegate a child task by role")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const OrchRolesToolkit = Toolkit.make(OrchRolesTool, OrchDelegateTool);

const isFailure = Schema.is(OrchestratorMcpFailure);

const asFailure = (error: PlanError | OrchestratorMcpFailure | { readonly message: string }) => {
  if (isFailure(error)) return error;
  if ("_tag" in error) {
    switch (error._tag) {
      case "PlanStale":
        return new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `stale: ${error.message}`,
        });
      case "PlanNotFound":
      case "PlanConflictError":
      case "PlanInvalid":
      case "PlanForbidden":
        return new OrchestratorMcpFailure({ code: "invalid_request", message: error.message });
    }
  }
  return new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: String(error.message),
  });
};

const effortOf = (options: ReadonlyArray<RoleOption> | undefined): string | null => {
  const value = options?.find((option) => /effort|reasoning|thinking/i.test(option.id))?.value;
  return value === undefined ? null : String(value);
};

const handleRoles = Effect.fn("orchestration.roles")(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_orch_roles");
  const root = caller.membership.rootThreadId;
  const computed = yield* computeRootRoles(root);
  return {
    rootThreadId: ThreadId.make(root),
    roles: computed.roles.map((role) => {
      const route = computed.routes[role.slug];
      return {
        slug: role.slug,
        label: role.label,
        kind: role.kind,
        base: role.inheritsFrom,
        upstreamRole: role.upstreamRole,
        chain: role.effectiveChain.map(({ entry }) => ({
          providerInstanceId: entry.providerInstanceId,
          model: entry.model,
          effort: effortOf(entry.options),
          ...(entry.disabled === true ? { disabled: true as const } : {}),
        })),
        overridden: role.overridden,
        guidelines: role.guidelines,
        route: {
          target:
            route?.target == null
              ? null
              : {
                  providerInstanceId: route.target.providerInstanceId,
                  model: route.target.model,
                  effort: route.target.effort ?? null,
                },
          via: route?.via ?? "unconfigured",
          skipped: (route?.skipped ?? []).map((skip) => ({
            providerInstanceId: skip.entry.providerInstanceId,
            model: skip.entry.model,
            reason: skip.reason,
            ...(skip.until === undefined ? {} : { until: skip.until }),
          })),
        },
      };
    }),
  } satisfies OrchRolesResult;
}, Effect.mapError(asFailure));

const handleDelegate = Effect.fn("orchestration.delegateByRole")(function* (
  input: OrchDelegateInput,
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_orch_delegate");
  const service = yield* OrchestratorMcpService.OrchestratorMcpService;
  const roles = yield* loadRoles();
  const role = roles.find((candidate) => candidate.slug === input.role);
  if (role === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `Unknown role ${input.role}. Roles: ${roles.map((candidate) => candidate.slug).join(", ")}.`,
    });
  }
  const { role: _slug, excludeModels, planNodeId, planId, expectedRevision, ...rest } = input;
  const upstreamRole = UPSTREAM_ROLES.find((candidate) => candidate === role.upstreamRole);
  const formatDelegated = (delegated: Effect.Success<ReturnType<typeof delegateRouted>>) => ({
    ...delegated.result,
    guidelines: delegated.guidelines,
    route: delegated.route ?? {
      roleSlug: role.slug,
      via: "unconfigured" as const,
      entryIndex: -1,
      target: null,
      skipped: [],
    },
  });
  if (planNodeId !== undefined) {
    return yield* launchPlanNode({
      scope,
      rootThreadId: caller.membership.rootThreadId,
      callerKind: caller.membership.kind,
      planNodeId,
      planId,
      expectedRevision,
      task: rest.task,
      isolation: rest.isolation,
      clientRequestId: rest.clientRequestId,
      dispatch: ({ planScope, task, isolation, clientRequestId }) =>
        delegateRouted(
          planScope,
          {
            ...rest,
            task,
            ...(isolation === undefined ? {} : { isolation }),
            clientRequestId,
            ...(upstreamRole === undefined ? {} : { role: upstreamRole }),
          },
          (next) => service.delegateTask(planScope, next),
          { roleSlug: role.slug, excludeModels },
        ).pipe(
          Effect.map((delegated) => ({
            childThreadId: delegated.result.childThreadId,
            taskId: delegated.result.taskId,
            raw: formatDelegated(delegated),
          })),
        ),
    });
  }
  const delegated = yield* delegateRouted(
    scope,
    { ...rest, ...(upstreamRole === undefined ? {} : { role: upstreamRole }) },
    (next) => service.delegateTask(scope, next),
    { roleSlug: role.slug, excludeModels },
  );
  return formatDelegated(delegated);
}, Effect.mapError(asFailure));

export const rolesHandlersLayer = McpToolAccess.toLayer(OrchRolesToolkit, {
  t3_orch_roles: McpToolAccess.readsAsCaller(handleRoles),
  t3_orch_delegate: McpToolAccess.actsAsCaller(handleDelegate),
});
