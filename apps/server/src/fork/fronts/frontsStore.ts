import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as Stream from "effect/Stream";

import type { FrontItem, FrontState } from "./wire.ts";

export const FRONTS_OPEN_LIMIT = 50;

export class FrontsStoreError extends Schema.TaggedError<FrontsStoreError>()("FrontsStoreError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {}

export class FrontsLimitError extends Schema.TaggedError<FrontsLimitError>()("FrontsLimitError", {
  limit: Schema.Int,
}) {}

export class FrontNotFound extends Schema.TaggedError<FrontNotFound>()("FrontNotFound", {
  frontId: Schema.String,
}) {}

export class FrontStale extends Schema.TaggedError<FrontStale>()("FrontStale", {
  currentRevision: Schema.Int,
}) {}

export interface FrontUpsert {
  readonly id: string;
  readonly title: string;
  readonly state: FrontState;
  readonly why: string;
  readonly unparkCondition: string;
  readonly ref: string | undefined;
}

export type OwnerAction =
  | { readonly _tag: "Retire" }
  | { readonly _tag: "Unpark"; readonly notify: boolean };

export type NotifyDelivery = "started" | "queued" | "steered" | "restarted";

export interface NotifyRow {
  readonly commandId: string;
  readonly messageId: string;
  readonly threadId: string;
  readonly frontId: string;
  readonly fromRevision: number;
  readonly title: string;
  readonly text: string;
  readonly state: "pending" | "sent" | "abandoned";
  readonly delivery: NotifyDelivery | null;
  readonly lastError: string | null;
  readonly attempts: number;
}

export type NotifyOutcome =
  | { readonly _tag: "Sent"; readonly delivery: NotifyDelivery }
  | { readonly _tag: "Failed"; readonly error: string }
  | { readonly _tag: "Abandoned"; readonly reason: string };

export interface FrontsSnapshot {
  readonly revision: number;
  readonly items: ReadonlyArray<FrontItem>;
  readonly undelivered: ReadonlyArray<NotifyRow>;
}

export interface OwnerActionResult {
  readonly item: FrontItem;
  readonly replayed: boolean;
  readonly notify: NotifyRow | null;
  readonly threadRevision: number;
}

export class FrontsStore extends Context.Service<
  FrontsStore,
  {
    readonly list: (threadId: string) => Effect.Effect<FrontsSnapshot, FrontsStoreError>;
    readonly upsert: (
      threadId: string,
      input: FrontUpsert,
    ) => Effect.Effect<FrontItem, FrontsStoreError | FrontsLimitError>;
    readonly retireByAgent: (
      threadId: string,
      frontId: string,
      reason: string | null,
    ) => Effect.Effect<FrontItem | null, FrontsStoreError>;
    readonly ownerAction: (
      threadId: string,
      frontId: string,
      expectedRevision: number,
      action: OwnerAction,
    ) => Effect.Effect<OwnerActionResult, FrontsStoreError | FrontNotFound | FrontStale>;
    readonly markNotify: (
      commandId: string,
      outcome: NotifyOutcome,
    ) => Effect.Effect<NotifyRow | null, FrontsStoreError>;
    readonly getNotify: (commandId: string) => Effect.Effect<NotifyRow | null, FrontsStoreError>;
    readonly pendingNotifies: () => Effect.Effect<ReadonlyArray<NotifyRow>, FrontsStoreError>;
    readonly changes: (threadId: string) => Stream.Stream<number, FrontsStoreError>;
    readonly subscriberCount: (threadId: string) => Effect.Effect<number>;
    /** Serializes one front's revival against the delivery of its unpark note. */
    readonly withFrontLock: <A, E, R>(
      threadId: string,
      frontId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
  }
>()("t3/fork/fronts/frontsStore") {}
