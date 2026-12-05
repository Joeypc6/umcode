import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import {
  FrontNotFound,
  FrontsLimitError,
  FrontStale,
  FrontsStore,
  FrontsStoreError,
  type NotifyRow,
} from "../fronts/frontsStore.ts";
import type { FrontItem } from "../fronts/wire.ts";
import { backoffMs } from "./outbox.ts";
import { revisionChanges, subscriberCount } from "./revisionFeed.ts";
import {
  layerMemory as orchLayerMemory,
  OrchStore,
  type OutboxRow,
  storeLayer as orchStoreLayer,
} from "./store.ts";
import type { TodoRow } from "./todoStore.ts";
import { isOpenTodo } from "./todoStore.ts";
import {
  afterAgentWrite,
  ownerTodoAction,
  publishTodoChange,
  retireFrontByAgent,
  upsertTodo,
} from "./todos.ts";

const storeError = (error: { readonly message: string }) =>
  new FrontsStoreError({ message: error.message, cause: error });

const frontItemOf = (row: TodoRow): FrontItem => ({
  id: row.id,
  title: row.title,
  state: row.frontState ?? row.lastFrontState ?? "parked",
  why: row.why ?? "",
  unparkCondition: row.unparkCondition ?? "",
  ...(row.ref === null ? {} : { ref: row.ref }),
  revision: row.revision,
  createdAt: row.createdAt,
  updatedAt: row.updatedAt,
});

const notifyOf = (row: OutboxRow): NotifyRow => ({
  commandId: row.commandId,
  messageId: row.messageId,
  threadId: row.threadId,
  frontId: row.subjectId ?? "",
  fromRevision: row.fromRevision ?? 0,
  title: row.title ?? "",
  text: row.text,
  state: row.state,
  delivery: row.delivery === "inline" ? "queued" : row.delivery,
  lastError: row.lastError,
  attempts: row.attempts,
});

export const unparkOnly = (row: OutboxRow | null) =>
  row === null || row.kind !== "unpark" ? null : notifyOf(row);

const isFront = (row: TodoRow) => isOpenTodo(row) && row.frontState !== null;

const byFrontOrder = (left: TodoRow, right: TodoRow) =>
  (left.frontState === "needs_owner" ? 0 : 1) - (right.frontState === "needs_owner" ? 0 : 1) ||
  (left.updatedAt < right.updatedAt ? 1 : left.updatedAt > right.updatedAt ? -1 : 0) ||
  (left.id < right.id ? -1 : left.id > right.id ? 1 : 0);

const countSubscribers = (threadId: string) => Effect.sync(() => subscriberCount(threadId));

/** `FrontsStore` over `fork_orch_todos` and the outbox: a front is an open todo with `front_state` set. */
export const makeFrontsFacade = Effect.gen(function* () {
  const store = yield* OrchStore;

  const list: FrontsStore["Service"]["list"] = (threadId) =>
    store
      .transaction(
        Effect.gen(function* () {
          const revision = yield* store.threadRevision(threadId);
          const rows = yield* store.todos.list(threadId);
          const pending = yield* store.todos.pendingUnparks(threadId);
          return {
            revision,
            items: rows.filter(isFront).toSorted(byFrontOrder).map(frontItemOf),
            undelivered: pending.map(notifyOf),
          };
        }),
      )
      .pipe(Effect.mapError(storeError));

  const upsert: FrontsStore["Service"]["upsert"] = (threadId, input) =>
    upsertTodo(store, threadId, {
      id: input.id,
      title: input.title,
      ref: input.ref ?? null,
      front: { state: input.state, why: input.why, unparkCondition: input.unparkCondition },
    }).pipe(
      Effect.tap(() => afterAgentWrite(store, threadId, [input.id])),
      Effect.map(frontItemOf),
      Effect.catchTags({
        TodoLimit: (error) => Effect.fail(new FrontsLimitError({ limit: error.limit })),
        TodoInvalid: (error) => Effect.fail(new FrontsStoreError({ message: error.message })),
        OrchStoreError: (error) => Effect.fail(storeError(error)),
      }),
    );

  const retireByAgent: FrontsStore["Service"]["retireByAgent"] = (threadId, frontId, reason) =>
    retireFrontByAgent(store, threadId, frontId, reason).pipe(
      Effect.tap((row) =>
        row === null ? Effect.void : afterAgentWrite(store, threadId, [frontId]),
      ),
      Effect.map((row) => (row === null ? null : frontItemOf(row))),
      Effect.mapError(storeError),
    );

  const ownerAction: FrontsStore["Service"]["ownerAction"] = (
    threadId,
    frontId,
    expected,
    action,
  ) =>
    ownerTodoAction(
      store,
      threadId,
      frontId,
      expected,
      action._tag === "Retire" ? "retire" : "unpark",
      action._tag === "Unpark" && action.notify,
    ).pipe(
      Effect.tap((outcome) =>
        outcome.replayed ? Effect.void : publishTodoChange(store, threadId),
      ),
      Effect.map((outcome) => ({
        item: frontItemOf(outcome.row),
        replayed: outcome.replayed,
        notify: outcome.notify === null ? null : notifyOf(outcome.notify),
        threadRevision: outcome.threadRevision,
      })),
      Effect.catchTags({
        TodoNotFound: () => Effect.fail(new FrontNotFound({ frontId })),
        TodoStale: (error) =>
          Effect.fail(new FrontStale({ currentRevision: error.currentRevision })),
        TodoLimit: () =>
          Effect.fail(new FrontsStoreError({ message: "This thread has too many open todos." })),
        OrchStoreError: (error) => Effect.fail(storeError(error)),
      }),
    );

  const markNotify: FrontsStore["Service"]["markNotify"] = Effect.fn("frontsFacade.markNotify")(
    function* (commandId, outcome) {
      if (outcome._tag !== "Failed") {
        return unparkOnly(
          yield* store.markOutbox(commandId, outcome).pipe(Effect.mapError(storeError)),
        );
      }
      const current = yield* store.getOutbox(commandId).pipe(Effect.mapError(storeError));
      const at = yield* DateTime.now;
      const nextAt = DateTime.formatIso(
        DateTime.add(at, { milliseconds: backoffMs(current?.attempts ?? 0) }),
      );
      return unparkOnly(
        yield* store
          .markOutbox(commandId, { _tag: "Failed", error: outcome.error, nextAt })
          .pipe(Effect.mapError(storeError)),
      );
    },
  );

  const getNotify: FrontsStore["Service"]["getNotify"] = (commandId) =>
    store.getOutbox(commandId).pipe(Effect.map(unparkOnly), Effect.mapError(storeError));

  const pendingNotifies: FrontsStore["Service"]["pendingNotifies"] = () =>
    store.pendingOutbox("9999-12-31T23:59:59.999Z", 10_000).pipe(
      Effect.map((rows) => rows.flatMap((row) => (row.kind === "unpark" ? [notifyOf(row)] : []))),
      Effect.mapError(storeError),
    );

  return FrontsStore.of({
    list,
    upsert,
    retireByAgent,
    ownerAction,
    markNotify,
    getNotify,
    pendingNotifies,
    changes: (threadId) =>
      revisionChanges(threadId, store.threadRevision(threadId).pipe(Effect.mapError(storeError))),
    subscriberCount: countSubscribers,
    withFrontLock: store.withTodoLock,
  });
});

/** Self-contained: an in-memory orchestration store under the facade. */
export const layerMemory = Layer.effect(FrontsStore, makeFrontsFacade).pipe(
  Layer.provideMerge(orchLayerMemory),
);

export const storeLayer = Layer.effect(FrontsStore, makeFrontsFacade).pipe(
  Layer.provide(orchStoreLayer),
);
