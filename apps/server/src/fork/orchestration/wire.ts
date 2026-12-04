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
});
export type OpsResponse = typeof OpsResponse.Type;

export const OpsPartialResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  mode: Schema.optionalKey(ModeView),
  summary: Schema.optionalKey(Summary),
  tree: Schema.optionalKey(Schema.Array(TreeNode)),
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
