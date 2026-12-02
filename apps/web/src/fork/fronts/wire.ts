import { ThreadId, TrimmedNonEmptyString } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

const FRONTS_API_VERSION = 1;

export const FrontState = Schema.Literals(["parked", "needs_owner"]);
export type FrontState = typeof FrontState.Type;

export const FrontId = Schema.String.check(Schema.isPattern(/^[a-z0-9][a-z0-9-]{0,47}$/));

const text = (max: number) => TrimmedNonEmptyString.check(Schema.isMaxLength(max));

export const FrontItem = Schema.Struct({
  id: FrontId,
  title: Schema.String,
  state: FrontState,
  why: Schema.String,
  unparkCondition: Schema.String,
  ref: Schema.optionalKey(Schema.String),
  revision: Schema.Int,
  createdAt: Schema.String,
  updatedAt: Schema.String,
});
export type FrontItem = typeof FrontItem.Type;

export const OpenCount = Schema.Struct({
  total: Schema.Int,
  runningDelegates: Schema.Int,
  watchedPullRequests: Schema.Int,
  parked: Schema.Int,
  needsOwner: Schema.Int,
});
export type OpenCount = typeof OpenCount.Type;

export const countOpen = (
  items: ReadonlyArray<Pick<FrontItem, "state">>,
  live: { readonly runningDelegates: number; readonly watchedPullRequests: number },
): OpenCount => {
  const parked = items.filter((item) => item.state === "parked").length;
  const needsOwner = items.length - parked;
  return {
    total: live.runningDelegates + live.watchedPullRequests + parked + needsOwner,
    runningDelegates: live.runningDelegates,
    watchedPullRequests: live.watchedPullRequests,
    parked,
    needsOwner,
  };
};

export const FrontsToolInput = Schema.Struct({
  action: Schema.Literals(["list", "upsert", "retire", "remove"]),
  id: Schema.optionalKey(FrontId),
  title: Schema.optionalKey(text(120)),
  state: Schema.optionalKey(FrontState),
  why: Schema.optionalKey(text(500)),
  unparkCondition: Schema.optionalKey(text(300)),
  ref: Schema.optionalKey(text(300)),
  reason: Schema.optionalKey(text(300)),
});
export type FrontsToolInput = typeof FrontsToolInput.Type;

export const FrontsToolResult = Schema.Struct({
  items: Schema.Array(FrontItem),
  open: OpenCount,
  changed: Schema.optionalKey(FrontItem),
});
export type FrontsToolResult = typeof FrontsToolResult.Type;

export const UndeliveredNote = Schema.Struct({
  id: FrontId,
  title: Schema.String,
  fromRevision: Schema.Int,
  attempts: Schema.Int,
  error: Schema.NullOr(Schema.String),
});
export type UndeliveredNote = typeof UndeliveredNote.Type;

export const FrontsListResponse = Schema.Struct({
  version: Schema.Literal(FRONTS_API_VERSION),
  threadId: ThreadId,
  revision: Schema.Int,
  items: Schema.Array(FrontItem),
  undelivered: Schema.Array(UndeliveredNote),
});
export type FrontsListResponse = typeof FrontsListResponse.Type;

export const FrontsChangeEvent = Schema.Struct({ threadId: ThreadId, revision: Schema.Int });
export type FrontsChangeEvent = typeof FrontsChangeEvent.Type;

export const FrontsRetireRequest = Schema.Struct({
  threadId: ThreadId,
  id: FrontId,
  revision: Schema.Int,
});
export type FrontsRetireRequest = typeof FrontsRetireRequest.Type;

export const FrontsUnparkRequest = Schema.Struct({
  threadId: ThreadId,
  id: FrontId,
  revision: Schema.Int,
  notifyAgent: Schema.Boolean,
});
export type FrontsUnparkRequest = typeof FrontsUnparkRequest.Type;

export const FrontsNotifyStatus = Schema.Struct({
  state: Schema.Literals(["pending", "sent", "abandoned"]),
  delivery: Schema.optionalKey(Schema.Literals(["started", "queued", "steered", "restarted"])),
  error: Schema.optionalKey(Schema.String),
});
export type FrontsNotifyStatus = typeof FrontsNotifyStatus.Type;

export const FrontsMutationResponse = Schema.Struct({
  version: Schema.Literal(FRONTS_API_VERSION),
  threadId: ThreadId,
  id: FrontId,
  revision: Schema.Int,
  threadRevision: Schema.Int,
  replayed: Schema.Boolean,
  notify: Schema.optionalKey(FrontsNotifyStatus),
});
export type FrontsMutationResponse = typeof FrontsMutationResponse.Type;

export const FrontsErrorCode = Schema.Literals([
  "unauthorized",
  "forbidden",
  "thread_not_found",
  "front_not_found",
  "stale",
  "bad_request",
  "too_large",
  "unsupported_media_type",
  "internal",
]);

export const FrontsErrorResponse = Schema.Struct({
  error: FrontsErrorCode,
  message: Schema.String,
  currentRevision: Schema.optionalKey(Schema.Int),
});
export type FrontsErrorResponse = typeof FrontsErrorResponse.Type;
