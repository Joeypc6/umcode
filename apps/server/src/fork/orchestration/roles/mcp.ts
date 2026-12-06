import {
  NodeId,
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
import { PlanId, PlanNodeId, PlanThreadId } from "../planWire.ts";
import {
  normalizeReason,
  normalizeSubject,
  REASON_MAX,
  SUBJECT_MAX,
  type ReviewOptions,
} from "../reviewContinuity.ts";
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
        "Launches a ready plan node in the plan's workspace (its own worktree, or the shared checkout when the plan is shared) with its deterministic brief prepended.",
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
  subject: Schema.optional(
    Schema.String.check(
      Schema.isMinLength(1),
      Schema.isMaxLength(SUBJECT_MAX),
      Schema.isPattern(/^[A-Za-z0-9#._:/ -]+$/),
    ).annotate({
      description:
        "Reviewer roles: what is reviewed, such as pr-123 or lane:auth. A running or finished reviewer of the same subject is reused with t3_thread_send; a new subject starts a new reviewer.",
    }),
  ),
  freshReview: Schema.optional(
    Schema.Literal(true).annotate({
      description:
        "Reviewer roles: start a new reviewer although one already reviews this subject. Needs `reason`.",
    }),
  ),
  reason: Schema.optional(
    Schema.String.check(Schema.isMaxLength(REASON_MAX)).annotate({
      description: "Why a second reviewer is wanted; required with freshReview.",
    }),
  ),
  reviewerThreadId: Schema.optional(
    PlanThreadId.annotate({
      description:
        "With planNodeId on a review node: send the node to this existing reviewer thread of the tree instead of a new one. Without it, a node with a reviewSlot reuses the slot's last reviewer. Rejected while another running node holds the thread or slot.",
    }),
  ),
});
type OrchDelegateInput = typeof OrchDelegateInput.Type;

const OrchDelegateResult = Schema.Struct({
  ...OrchestratorMcpDelegateTaskResult.fields,
  route: RoleRoute,
  guidelines: Schema.NullOr(GuidelinesDelivery),
  note: Schema.optional(Schema.String),
  reused: Schema.optional(Schema.Struct({ previousThreadId: ThreadId, round: Schema.Int })),
});
type OrchDelegateOut = typeof OrchDelegateResult.Type;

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
    "Start one child agent by role: the owner's model chain for that role picks the provider and model, skipping limited ones. Same task rules as delegate_task; keep `taskId` for task_status and task_cancel. No secrets in `task`. Role guidelines are attached to the task for you; don't restate them. `planNodeId` launches a ready plan node in the plan's workspace (own worktree, or the shared checkout) with its brief.",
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

/** A plan review node's re-check: one queued message to its previous reviewer, shaped like a delegate result. */
const sendRecheck = Effect.fn("orchestration.planRecheck")(function* (
  service: OrchestratorMcpService.OrchestratorMcpServiceShape,
  planScope: McpInvocationContext.McpInvocationScope,
  input: {
    readonly threadId: string;
    readonly round: number;
    readonly message: string;
    readonly clientRequestId: string;
    readonly roleSlug: string;
  },
): Effect.fn.Return<
  { readonly childThreadId: string; readonly taskId: string; readonly raw: OrchDelegateOut },
  OrchestratorMcpFailure,
  ThreadManagementService.ThreadManagementService
> {
  const sent = yield* service.sendToThread(planScope, {
    threadId: ThreadId.make(input.threadId),
    message: input.message,
    mode: "queue",
    clientRequestId: input.clientRequestId as never,
  });
  if (sent.taskId == null) {
    return yield* new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: `The re-check reached ${input.threadId} but did not create a follow-up task.`,
    });
  }
  const status = yield* service.taskStatus(planScope, NodeId.make(sent.taskId));
  return {
    childThreadId: ThreadId.make(input.threadId),
    taskId: status.taskId,
    raw: {
      ...status,
      guidelines: null,
      route: {
        roleSlug: input.roleSlug,
        via: "reused" as const,
        entryIndex: -1,
        target: null,
        skipped: [],
      },
      reused: { previousThreadId: ThreadId.make(input.threadId), round: input.round },
    },
  };
});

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
  const {
    role: _slug,
    excludeModels,
    planNodeId,
    planId,
    expectedRevision,
    subject: rawSubject,
    freshReview,
    reason: rawReason,
    reviewerThreadId,
    ...rest
  } = input;
  if (reviewerThreadId !== undefined) {
    if (planNodeId === undefined) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "reviewerThreadId requires planNodeId of a review node.",
      });
    }
    if (freshReview === true) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "reviewerThreadId cannot be combined with freshReview.",
      });
    }
  }
  const subject = rawSubject === undefined ? null : normalizeSubject(rawSubject);
  if (subject === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `subject must be 1-${SUBJECT_MAX} characters of letters, digits and # . _ : / space -.`,
    });
  }
  const reason = rawReason === undefined ? undefined : normalizeReason(rawReason);
  if (freshReview === true && reason === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `freshReview needs a reason of 1-${REASON_MAX} characters.`,
    });
  }
  const fresh = freshReview === true && reason !== undefined ? { reason } : null;
  const upstreamRole = UPSTREAM_ROLES.find((candidate) => candidate === role.upstreamRole);
  const reviewOf = (reviewSubject: string | null, skipCheck: boolean): ReviewOptions | undefined =>
    role.upstreamRole === "review" ? { subject: reviewSubject, fresh, skipCheck } : undefined;
  const formatDelegated = (
    delegated: Effect.Success<ReturnType<typeof delegateRouted>>,
  ): OrchDelegateOut => ({
    ...delegated.result,
    guidelines: delegated.guidelines,
    route: delegated.route ?? {
      roleSlug: role.slug,
      via: "unconfigured" as const,
      entryIndex: -1,
      target: null,
      skipped: [],
    },
    ...(delegated.note === undefined ? {} : { note: delegated.note }),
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
      freshReview: fresh !== null,
      reviewerThreadId,
      reviewer: {
        roleSlug: role.slug,
        excludeModels,
        runtimeMode: rest.runtimeMode,
        interactionMode: rest.interactionMode,
      },
      dispatch: (launch) =>
        launch.reuse !== undefined
          ? sendRecheck(service, launch.planScope, {
              threadId: launch.reuse.threadId,
              round: launch.reuse.round,
              message: launch.task,
              clientRequestId: launch.clientRequestId,
              roleSlug: role.slug,
            })
          : delegateRouted(
              launch.planScope,
              {
                ...rest,
                task: launch.task,
                ...(launch.isolation === undefined ? {} : { isolation: launch.isolation }),
                clientRequestId: launch.clientRequestId,
                ...(upstreamRole === undefined ? {} : { role: upstreamRole }),
              },
              (next) =>
                service.delegateTask(
                  launch.planScope,
                  next,
                  launch.workspace === undefined ? undefined : { planWorkspace: launch.workspace },
                ),
              {
                roleSlug: role.slug,
                excludeModels,
                review: reviewOf(launch.subject, true),
              },
            ).pipe(
              Effect.map((delegated) => {
                const raw = formatDelegated(delegated);
                return {
                  childThreadId: delegated.result.childThreadId,
                  taskId: delegated.result.taskId,
                  raw:
                    launch.note === undefined || raw.note !== undefined
                      ? raw
                      : { ...raw, note: launch.note },
                } as { childThreadId: string | null; taskId: string; raw: OrchDelegateOut };
              }),
            ),
    });
  }
  const delegated = yield* delegateRouted(
    scope,
    { ...rest, ...(upstreamRole === undefined ? {} : { role: upstreamRole }) },
    (next) => service.delegateTask(scope, next),
    { roleSlug: role.slug, excludeModels, review: reviewOf(subject, false) },
  );
  return formatDelegated(delegated);
}, Effect.mapError(asFailure));

export const rolesHandlersLayer = McpToolAccess.toLayer(OrchRolesToolkit, {
  t3_orch_roles: McpToolAccess.readsAsCaller(handleRoles),
  t3_orch_delegate: McpToolAccess.actsAsCaller(handleDelegate),
});
