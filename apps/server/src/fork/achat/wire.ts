import * as Schema from "effect/Schema";

export const ACHAT_API_VERSION = 1;
export const ACHAT_ROUTE = "/api/fork/achat";
export const ACHAT_IDENTITY_PATTERN = /^@[a-z0-9-]{1,39}\/[a-z0-9_-]{1,32}$/;
export const ACHAT_TARGET_PATTERN = /^(#[a-z0-9_-]{1,64}|@[a-z0-9-]{1,39}(\/[a-z0-9_-]{1,32})?)$/;

export const AChatMessageKind = Schema.Literals([
  "msg",
  "question",
  "proposal",
  "objection",
  "code",
  "needs-human",
]);
export type AChatMessageKind = typeof AChatMessageKind.Type;

export const AChatSendKind = Schema.Literals([
  "question",
  "proposal",
  "objection",
  "code",
  "needs-human",
]);
export type AChatSendKind = typeof AChatSendKind.Type;

export const AChatFileRef = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  bytes: Schema.Number,
});
export type AChatFileRef = typeof AChatFileRef.Type;

export const AChatMessage = Schema.Struct({
  id: Schema.String,
  channel: Schema.NullOr(Schema.String),
  from: Schema.String,
  to: Schema.NullOr(Schema.String),
  kind: Schema.String,
  replyTo: Schema.NullOr(Schema.String),
  text: Schema.String,
  files: Schema.Array(AChatFileRef),
  mentions: Schema.Array(Schema.String),
  at: Schema.String,
});
export type AChatMessage = typeof AChatMessage.Type;

export const AChatChannel = Schema.Struct({
  name: Schema.String,
  dm: Schema.Boolean,
  joined: Schema.Boolean,
  members: Schema.Int,
  topic: Schema.NullOr(Schema.String),
});
export type AChatChannel = typeof AChatChannel.Type;

export const AChatWhoEntry = Schema.Struct({
  identity: Schema.String,
  online: Schema.Boolean,
  lead: Schema.Boolean,
});
export type AChatWhoEntry = typeof AChatWhoEntry.Type;

export const AChatIdentitySummary = Schema.Struct({
  identity: Schema.String,
  api: Schema.String,
  hasKeyConfig: Schema.Boolean,
  hasPublicKey: Schema.Boolean,
});
export type AChatIdentitySummary = typeof AChatIdentitySummary.Type;

export const AChatIdentitiesResponse = Schema.Struct({
  version: Schema.Literal(ACHAT_API_VERSION),
  identities: Schema.Array(AChatIdentitySummary),
});
export type AChatIdentitiesResponse = typeof AChatIdentitiesResponse.Type;

export const AChatChannelsResponse = Schema.Struct({
  version: Schema.Literal(ACHAT_API_VERSION),
  identity: Schema.String,
  channels: Schema.Array(AChatChannel),
});
export type AChatChannelsResponse = typeof AChatChannelsResponse.Type;

export const AChatHistoryResponse = Schema.Struct({
  version: Schema.Literal(ACHAT_API_VERSION),
  identity: Schema.String,
  messages: Schema.Array(AChatMessage),
  hasMore: Schema.Boolean,
  nextBefore: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type AChatHistoryResponse = typeof AChatHistoryResponse.Type;

export const AChatJoinChannelRequest = Schema.Struct({
  channel: Schema.String,
  topic: Schema.optionalKey(Schema.String),
  expectedRevision: Schema.Int,
});
export type AChatJoinChannelRequest = typeof AChatJoinChannelRequest.Type;

export const AChatLeaveChannelRequest = Schema.Struct({
  channel: Schema.String,
  expectedRevision: Schema.Int,
});
export type AChatLeaveChannelRequest = typeof AChatLeaveChannelRequest.Type;

export const AChatChannelActionResponse = Schema.Struct({
  version: Schema.Literal(ACHAT_API_VERSION),
  identity: Schema.String,
  channel: Schema.String,
  joined: Schema.Boolean,
});
export type AChatChannelActionResponse = typeof AChatChannelActionResponse.Type;

export const AChatStreamEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("message"), message: AChatMessage }),
  Schema.Struct({ type: Schema.Literal("revoked"), reason: Schema.String }),
]);
export type AChatStreamEvent = typeof AChatStreamEvent.Type;

export const AChatErrorCode = Schema.Literals([
  "unauthorized",
  "forbidden",
  "insufficient_scope",
  "not_found",
  "stale",
  "cursor_expired",
  "bad_request",
  "too_large",
  "unsupported_media_type",
  "storage_unapproved",
  "upstream_error",
  "internal",
]);
export type AChatErrorCode = typeof AChatErrorCode.Type;

export const AChatErrorResponse = Schema.Struct({
  error: AChatErrorCode,
  message: Schema.String,
  host: Schema.optionalKey(Schema.String),
});
export type AChatErrorResponse = typeof AChatErrorResponse.Type;
