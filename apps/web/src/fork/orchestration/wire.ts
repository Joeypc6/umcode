import { ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import { ROLE_GLYPH_KEYS, ROLE_TINT_KEYS } from "./roles/catalog";

const ORCHESTRATION_API_VERSION = 1;

export const RoleView = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  kind: Schema.Literals(["core", "preset", "custom"]),
  glyph: Schema.Literals(ROLE_GLYPH_KEYS),
  tint: Schema.Literals(ROLE_TINT_KEYS),
});
export type RoleView = typeof RoleView.Type;

export const Summary = Schema.Struct({
  active: Schema.Int,
  activeScripts: Schema.Int,
});
export type Summary = typeof Summary.Type;

export const ModeSettings = Schema.Struct({
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  quietAfterMs: Schema.Int,
  scriptsForLeads: Schema.Boolean,
});
export type ModeSettings = typeof ModeSettings.Type;

export const Mode = Schema.Struct({
  threadId: ThreadId,
  enabled: Schema.Boolean,
  revision: Schema.Int,
  source: Schema.Literals(["owner", "migration"]),
  ...ModeSettings.fields,
});
export type Mode = typeof Mode.Type;

export const RootEntry = Schema.Struct({
  threadId: ThreadId,
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  revision: Schema.Int,
  summary: Summary,
});
export type RootEntry = typeof RootEntry.Type;

export const MemberEntry = Schema.Struct({
  threadId: ThreadId,
  rootThreadId: ThreadId,
  roleSlug: Schema.NullOr(Schema.String),
});
export type MemberEntry = typeof MemberEntry.Type;

export const ModesResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  roots: Schema.Array(RootEntry),
  members: Schema.Array(MemberEntry),
  roles: Schema.Array(RoleView),
  truncated: Schema.Boolean,
});
export type ModesResponse = typeof ModesResponse.Type;

export const MemberResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  threadId: ThreadId,
  rootThreadId: ThreadId,
  depth: Schema.Int,
  kind: Schema.Literals(["root", "subagent", "script_worker"]),
  role: Schema.NullOr(RoleView),
});
export type MemberResponse = typeof MemberResponse.Type;

export const TreeStatus = Schema.Literals([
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
export type TreeStatus = typeof TreeStatus.Type;

export const TreeFlag = Schema.Struct({
  kind: Schema.Literals(["silent_exit", "quiet"]),
  sinceMs: Schema.optionalKey(Schema.Number),
  bgUnknown: Schema.optionalKey(Schema.Literal(true)),
});
export type TreeFlag = typeof TreeFlag.Type;

export const TreeNodeRole = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  glyph: Schema.Literals(ROLE_GLYPH_KEYS),
  tint: Schema.Literals(ROLE_TINT_KEYS),
});
export type TreeNodeRole = typeof TreeNodeRole.Type;

export const TreeNode = Schema.Struct({
  threadId: ThreadId,
  taskId: Schema.NullOr(Schema.String),
  parentThreadId: Schema.NullOr(ThreadId),
  depth: Schema.Int,
  kind: Schema.Literals(["root", "subagent", "script_worker"]),
  title: Schema.String,
  link: Schema.String,
  status: TreeStatus,
  providerInstanceId: Schema.String,
  model: Schema.NullOr(Schema.String),
  effort: Schema.NullOr(Schema.String),
  tokens: Schema.Struct({ total: Schema.Number, unknown: Schema.Boolean }),
  role: Schema.NullOr(TreeNodeRole),
  failedOver: Schema.Boolean,
  todo: Schema.NullOr(
    Schema.Struct({ id: Schema.String, title: Schema.String, status: Schema.String }),
  ),
  flags: Schema.Array(TreeFlag),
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
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  mode: Mode,
  summary: Summary,
  tree: Schema.Array(TreeNode),
});
export type OpsResponse = typeof OpsResponse.Type;

export const OpsPartialResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  mode: Schema.optionalKey(Mode),
  summary: Schema.optionalKey(Summary),
  tree: Schema.optionalKey(Schema.Array(TreeNode)),
});
export type OpsPartialResponse = typeof OpsPartialResponse.Type;

export const ModeRequest = Schema.Struct({
  enabled: Schema.Boolean,
  expectedRevision: Schema.Int,
  maxDepth: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 4 }))),
  maxActive: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 64 }))),
  quietAfterMs: Schema.optionalKey(
    Schema.Int.check(Schema.isBetween({ minimum: 300_000, maximum: 1_800_000 })),
  ),
  scriptsForLeads: Schema.optionalKey(Schema.Boolean),
});
export type ModeRequest = typeof ModeRequest.Type;

export const ModeResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  mode: Mode,
});
export type ModeResponse = typeof ModeResponse.Type;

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

export const OrchestrationErrorResponse = Schema.Struct({
  error: OrchErrorCode,
  message: Schema.String,
  currentRevision: Schema.optionalKey(Schema.Int),
});
export type OrchestrationErrorResponse = typeof OrchestrationErrorResponse.Type;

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
export type OpsSection = typeof OpsSection.Type;

export const OpsEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), sections: Schema.Array(OpsSection) }),
]);
export type OpsEvent = typeof OpsEvent.Type;
