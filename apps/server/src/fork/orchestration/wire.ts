import { ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import { ROLE_GLYPH_KEYS, ROLE_TINT_KEYS } from "./roles/catalog.ts";

export const ORCH_API_VERSION = 1;
export const ORCH_ROUTE = "/api/fork/orchestration";
export const MODES_MEMBER_LIMIT = 2000;
export const TREE_NODE_LIMIT = 200;
export const MAX_DEPTH_DEFAULT = 3;
export const MAX_ACTIVE_DEFAULT = 24;
export const QUIET_AFTER_DEFAULT_MS = 540_000;

export const RoleGlyphKeySchema = Schema.Literals(ROLE_GLYPH_KEYS);
export const RoleTintKeySchema = Schema.Literals(ROLE_TINT_KEYS);

export const RoleView = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  kind: Schema.Literals(["core", "preset", "custom"]),
  glyph: RoleGlyphKeySchema,
  tint: RoleTintKeySchema,
});
export type RoleView = typeof RoleView.Type;

export const Summary = Schema.Struct({ active: Schema.Int, activeScripts: Schema.Int });
export type Summary = typeof Summary.Type;

export const MemberKind = Schema.Literals(["root", "subagent", "script_worker"]);

export const ModeView = Schema.Struct({
  threadId: ThreadId,
  enabled: Schema.Boolean,
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  scriptsForLeads: Schema.Boolean,
  quietAfterMs: Schema.Int,
  source: Schema.Literals(["owner", "migration"]),
  revision: Schema.Int,
});
export type ModeView = typeof ModeView.Type;

export const ModesResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  roots: Schema.Array(
    Schema.Struct({
      threadId: ThreadId,
      maxDepth: Schema.Int,
      maxActive: Schema.Int,
      revision: Schema.Int,
      summary: Summary,
    }),
  ),
  members: Schema.Array(
    Schema.Struct({
      threadId: ThreadId,
      rootThreadId: ThreadId,
      roleSlug: Schema.NullOr(Schema.String),
    }),
  ),
  roles: Schema.Array(RoleView),
  truncated: Schema.Boolean,
});
export type ModesResponse = typeof ModesResponse.Type;

export const MemberResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  threadId: ThreadId,
  rootThreadId: ThreadId,
  depth: Schema.Int,
  kind: MemberKind,
  role: Schema.NullOr(RoleView),
});
export type MemberResponse = typeof MemberResponse.Type;

export const SetModeRequest = Schema.Struct({
  enabled: Schema.Boolean,
  expectedRevision: Schema.Int,
  maxDepth: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 4 }))),
  maxActive: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 64 }))),
  quietAfterMs: Schema.optionalKey(
    Schema.Int.check(Schema.isBetween({ minimum: 300_000, maximum: 1_800_000 })),
  ),
  scriptsForLeads: Schema.optionalKey(Schema.Boolean),
});
export type SetModeRequest = typeof SetModeRequest.Type;

export const ModeResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  mode: ModeView,
});
export type ModeResponse = typeof ModeResponse.Type;

export const RoleOption = Schema.Struct({
  id: Schema.String,
  value: Schema.Union([Schema.String, Schema.Number, Schema.Boolean]),
});
export type RoleOption = typeof RoleOption.Type;

export const ROLE_CHAIN_LIMIT = 6;
export const ROLE_OPTION_LIMIT = 8;
export const EXCLUDE_MODELS_LIMIT = 8;

export const RoleChainEntry = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  options: Schema.optionalKey(Schema.Array(RoleOption)),
  disabled: Schema.optionalKey(Schema.Literal(true)),
});
export type RoleChainEntry = typeof RoleChainEntry.Type;

const SKIP_REASONS = [
  "disabled_entry",
  "instance_missing",
  "not_orchestration_capable",
  "instance_disabled",
  "project_disabled",
  "not_ready",
  "model_missing",
  "options_invalid",
  "usage_exhausted",
  "cooldown",
  "excluded_by_caller",
  "start_refused",
] as const;
export const SkipReason = Schema.Literals(SKIP_REASONS);
export type SkipReason = typeof SkipReason.Type;

export const RoleTarget = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  options: Schema.optionalKey(Schema.Array(RoleOption)),
  effort: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type RoleTarget = typeof RoleTarget.Type;

export const RoleSkip = Schema.Struct({
  entry: RoleTarget,
  from: Schema.String,
  reason: SkipReason,
  until: Schema.optionalKey(Schema.String),
  detail: Schema.optionalKey(Schema.String),
});
export type RoleSkip = typeof RoleSkip.Type;

export const RoleRoute = Schema.Struct({
  roleSlug: Schema.String,
  via: Schema.String,
  entryIndex: Schema.Int,
  target: Schema.NullOr(RoleTarget),
  skipped: Schema.Array(RoleSkip),
});
export type RoleRoute = typeof RoleRoute.Type;

export const EffectiveChainEntry = Schema.Struct({
  entry: RoleChainEntry,
  from: Schema.String,
  inherited: Schema.Boolean,
});
export type EffectiveChainEntry = typeof EffectiveChainEntry.Type;

export const BASE_ROLE_SLUGS = ["implementer", "speccer", "reviewer"] as const;
export type BaseRoleSlug = (typeof BASE_ROLE_SLUGS)[number];

export const UPSTREAM_ROLES = [
  "implementation",
  "research",
  "review",
  "design",
  "test",
  "general",
] as const;
export type UpstreamRole = (typeof UPSTREAM_ROLES)[number];

export const RoleConfigView = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  kind: Schema.Literals(["core", "preset", "custom"]),
  glyph: RoleGlyphKeySchema,
  tint: RoleTintKeySchema,
  inheritsFrom: Schema.NullOr(Schema.Literals(BASE_ROLE_SLUGS)),
  upstreamRole: Schema.Literals(UPSTREAM_ROLES),
  chain: Schema.Array(RoleChainEntry),
  effectiveChain: Schema.Array(EffectiveChainEntry),
  overridden: Schema.Boolean,
  rootChain: Schema.NullOr(Schema.Array(RoleChainEntry)),
  rootRevision: Schema.Int,
  maxConcurrent: Schema.NullOr(Schema.Int),
  poolName: Schema.NullOr(Schema.String),
  sortKey: Schema.Number,
  revision: Schema.Int,
});
export type RoleConfigView = typeof RoleConfigView.Type;

const COOLDOWN_REASONS = ["usage_limit", "rate_limit", "capacity", "owner"] as const;
export type CooldownReason = (typeof COOLDOWN_REASONS)[number];

export const CooldownView = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  reason: Schema.Literals(COOLDOWN_REASONS),
  sourceThreadId: Schema.NullOr(Schema.String),
  detail: Schema.NullOr(Schema.String),
  startedAt: Schema.String,
  until: Schema.String,
});
export type CooldownView = typeof CooldownView.Type;

export const RootRoles = Schema.Struct({
  roles: Schema.Array(RoleConfigView),
  routes: Schema.Record(Schema.String, RoleRoute),
  cooldowns: Schema.Array(CooldownView),
});
export type RootRoles = typeof RootRoles.Type;

export const TreeBurn = Schema.Struct({
  version: Schema.Literal(1),
  computedAt: Schema.String,
  total: Schema.Struct({
    tokens: Schema.Number,
    unknownThreads: Schema.Number,
    threads: Schema.Number,
  }),
  byModel: Schema.Array(
    Schema.Struct({
      providerInstanceId: Schema.NullOr(Schema.String),
      driver: Schema.NullOr(Schema.String),
      model: Schema.NullOr(Schema.String),
      tokens: Schema.Number,
      threads: Schema.Number,
      unknown: Schema.Boolean,
    }),
  ),
  byRole: Schema.Array(
    Schema.Struct({
      roleSlug: Schema.NullOr(Schema.String),
      isRoot: Schema.Boolean,
      tokens: Schema.Number,
      threads: Schema.Number,
      unknown: Schema.Boolean,
    }),
  ),
  scripts: Schema.Struct({
    tokens: Schema.Number,
    unknown: Schema.Boolean,
    threads: Schema.Number,
  }),
});
export type TreeBurn = typeof TreeBurn.Type;

export const RoleSaveRequest = Schema.Struct({
  label: Schema.optionalKey(Schema.String),
  glyph: Schema.optionalKey(RoleGlyphKeySchema),
  tint: Schema.optionalKey(RoleTintKeySchema),
  inheritsFrom: Schema.optionalKey(Schema.NullOr(Schema.Literals(BASE_ROLE_SLUGS))),
  upstreamRole: Schema.optionalKey(Schema.Literals(UPSTREAM_ROLES)),
  chain: Schema.Array(RoleChainEntry),
  maxConcurrent: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  poolName: Schema.optionalKey(Schema.NullOr(Schema.String)),
  expectedRevision: Schema.Int,
});
export type RoleSaveRequest = typeof RoleSaveRequest.Type;

export const RoleOrderRequest = Schema.Struct({ slugs: Schema.Array(Schema.String) });

export const RootOverrideRequest = Schema.Struct({
  chain: Schema.NullOr(Schema.Array(RoleChainEntry)),
  expectedRevision: Schema.Int,
});
export type RootOverrideRequest = typeof RootOverrideRequest.Type;

const COOLDOWN_DURATIONS = ["15m", "1h", "until_reset"] as const;
export type CooldownDuration = (typeof COOLDOWN_DURATIONS)[number];

export const CooldownRequest = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  for: Schema.Literals(COOLDOWN_DURATIONS),
});
export type CooldownRequest = typeof CooldownRequest.Type;

export const NodeStatus = Schema.Literals([
  "starting",
  "working",
  "waiting",
  "input",
  "idle",
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);
export type NodeStatus = typeof NodeStatus.Type;

export const TreeNode = Schema.Struct({
  threadId: ThreadId,
  taskId: Schema.NullOr(Schema.String),
  parentThreadId: Schema.NullOr(ThreadId),
  depth: Schema.Int,
  kind: MemberKind,
  title: Schema.String,
  link: Schema.String,
  status: NodeStatus,
  providerInstanceId: Schema.String,
  model: Schema.NullOr(Schema.String),
  effort: Schema.NullOr(Schema.String),
  tokens: Schema.Struct({ total: Schema.Number, unknown: Schema.Boolean }),
  role: Schema.NullOr(
    Schema.Struct({
      slug: Schema.String,
      label: Schema.String,
      glyph: RoleGlyphKeySchema,
      tint: RoleTintKeySchema,
    }),
  ),
  failedOver: Schema.Boolean,
  route: Schema.optionalKey(Schema.NullOr(RoleRoute)),
  todo: Schema.NullOr(
    Schema.Struct({ id: Schema.String, title: Schema.String, status: Schema.String }),
  ),
  flags: Schema.Array(
    Schema.Struct({
      kind: Schema.Literals(["silent_exit", "quiet"]),
      sinceMs: Schema.optionalKey(Schema.Number),
      bgUnknown: Schema.optionalKey(Schema.Literal(true)),
    }),
  ),
  activeBackground: Schema.Int,
  pendingQuestion: Schema.Boolean,
  scriptRunId: Schema.optionalKey(Schema.String),
  callName: Schema.optionalKey(Schema.String),
  attempt: Schema.optionalKey(Schema.Int),
  label: Schema.optionalKey(Schema.String),
  startedAt: Schema.NullOr(Schema.String),
  endedAt: Schema.NullOr(Schema.String),
});
export type TreeNode = typeof TreeNode.Type;

export const OpsResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  mode: ModeView,
  summary: Summary,
  tree: Schema.Array(TreeNode),
  roles: Schema.optionalKey(RootRoles),
  burn: Schema.optionalKey(TreeBurn),
});
export type OpsResponse = typeof OpsResponse.Type;

export const OpsPartialResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  mode: Schema.optionalKey(ModeView),
  summary: Schema.optionalKey(Summary),
  tree: Schema.optionalKey(Schema.Array(TreeNode)),
  roles: Schema.optionalKey(RootRoles),
  burn: Schema.optionalKey(TreeBurn),
});
export type OpsPartialResponse = typeof OpsPartialResponse.Type;

export const OpsSection = Schema.Literals([
  "mode",
  "summary",
  "tree",
  "roles",
  "burn",
  "todos",
  "holds",
  "flags",
  "achat",
]);

export const ModesEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), threadId: ThreadId, enabled: Schema.Boolean }),
  Schema.Struct({
    type: Schema.Literal("members"),
    rootThreadId: ThreadId,
    threadIds: Schema.Array(ThreadId),
  }),
  Schema.Struct({ type: Schema.Literal("summary"), threadId: ThreadId, summary: Summary }),
  Schema.Struct({ type: Schema.Literal("roles") }),
]);
export type ModesEvent = typeof ModesEvent.Type;

export const OpsEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), sections: Schema.Array(OpsSection) }),
]);
export type OpsEvent = typeof OpsEvent.Type;

export const OrchErrorCode = Schema.Literals([
  "unauthorized",
  "forbidden",
  "thread_not_found",
  "member_not_found",
  "not_top_level",
  "stale",
  "not_found",
  "bad_request",
  "too_large",
  "unsupported_media_type",
  "internal",
]);

export const OrchErrorResponse = Schema.Struct({
  error: OrchErrorCode,
  message: Schema.String,
  currentRevision: Schema.optionalKey(Schema.Int),
});
export type OrchErrorResponse = typeof OrchErrorResponse.Type;

export const OrchTreeInput = Schema.Struct({
  focus: Schema.optionalKey(Schema.Literals(["all", "leads", "subtree"])),
  threadId: Schema.optionalKey(ThreadId),
});
export type OrchTreeInput = typeof OrchTreeInput.Type;

export const OrchTreeResult = Schema.Struct({
  rootThreadId: ThreadId,
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  active: Schema.Int,
  nodes: Schema.Array(TreeNode),
  truncated: Schema.Boolean,
});
export type OrchTreeResult = typeof OrchTreeResult.Type;
