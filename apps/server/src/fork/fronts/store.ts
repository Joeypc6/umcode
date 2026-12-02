import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";

import * as ServerConfig from "../../config.ts";
import { formatUnparkText } from "./summary.ts";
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
>()("t3/fork/fronts/store/FrontsStore") {}

const MIGRATIONS: ReadonlyArray<readonly [number, ReadonlyArray<string>]> = [
  [
    1,
    [
      `CREATE TABLE fork_fronts (
        thread_id        TEXT NOT NULL,
        front_id         TEXT NOT NULL,
        title            TEXT NOT NULL,
        state            TEXT NOT NULL CHECK (state IN ('parked', 'needs_owner')),
        why              TEXT NOT NULL,
        unpark_condition TEXT NOT NULL,
        ref              TEXT,
        revision         INTEGER NOT NULL,
        created_at       TEXT NOT NULL,
        updated_at       TEXT NOT NULL,
        retired_at       TEXT,
        retired_by       TEXT CHECK (retired_by IN ('agent', 'owner')),
        retire_reason    TEXT,
        PRIMARY KEY (thread_id, front_id)
      )`,
      `CREATE INDEX fork_fronts_open ON fork_fronts (thread_id, state, updated_at) WHERE retired_at IS NULL`,
      `CREATE TABLE fork_fronts_threads (
        thread_id TEXT PRIMARY KEY,
        revision  INTEGER NOT NULL
      )`,
      `CREATE TABLE fork_fronts_notify (
        command_id    TEXT PRIMARY KEY,
        message_id    TEXT NOT NULL,
        thread_id     TEXT NOT NULL,
        front_id      TEXT NOT NULL,
        from_revision INTEGER NOT NULL,
        title         TEXT NOT NULL,
        text          TEXT NOT NULL,
        state         TEXT NOT NULL CHECK (state IN ('pending', 'sent', 'abandoned')),
        delivery      TEXT CHECK (delivery IN ('started', 'queued', 'steered', 'restarted')),
        last_error    TEXT,
        attempts      INTEGER NOT NULL DEFAULT 0,
        created_at    TEXT NOT NULL,
        updated_at    TEXT NOT NULL,
        UNIQUE (thread_id, front_id, from_revision)
      )`,
      `CREATE INDEX fork_fronts_notify_pending ON fork_fronts_notify (thread_id) WHERE state = 'pending'`,
    ],
  ],
];

const KNOWN_VERSION = MIGRATIONS.at(-1)![0];

interface FrontRow {
  readonly thread_id: string;
  readonly front_id: string;
  readonly title: string;
  readonly state: FrontState;
  readonly why: string;
  readonly unpark_condition: string;
  readonly ref: string | null;
  readonly revision: number;
  readonly created_at: string;
  readonly updated_at: string;
  readonly retired_at: string | null;
  readonly retired_by: "agent" | "owner" | null;
  readonly retire_reason: string | null;
}

interface NotifyDbRow {
  readonly command_id: string;
  readonly message_id: string;
  readonly thread_id: string;
  readonly front_id: string;
  readonly from_revision: number;
  readonly title: string;
  readonly text: string;
  readonly state: "pending" | "sent" | "abandoned";
  readonly delivery: NotifyDelivery | null;
  readonly last_error: string | null;
  readonly attempts: number;
}

const toItem = (row: FrontRow): FrontItem => ({
  id: row.front_id,
  title: row.title,
  state: row.state,
  why: row.why,
  unparkCondition: row.unpark_condition,
  ...(row.ref === null ? {} : { ref: row.ref }),
  revision: row.revision,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

const toNotify = (row: NotifyDbRow): NotifyRow => ({
  commandId: row.command_id,
  messageId: row.message_id,
  threadId: row.thread_id,
  frontId: row.front_id,
  fromRevision: row.from_revision,
  title: row.title,
  text: row.text,
  state: row.state,
  delivery: row.delivery,
  lastError: row.last_error,
  attempts: row.attempts,
});

interface Written<A> {
  readonly value: A;
  readonly revision: number | null;
}

interface RevisionSubscriber {
  readonly queue: Queue.Queue<number>;
  highest: number;
}

const isSqlError = Schema.is(SqlError);

const written = <A>(value: A, revision: number | null): Written<A> => ({ value, revision });

const storeError = (message: string) => (cause: unknown) =>
  new FrontsStoreError({ message, cause });

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const subscribers = new Map<string, Set<RevisionSubscriber>>();
  const locks = new Map<string, { readonly semaphore: Semaphore.Semaphore; users: number }>();
  const now = Effect.map(DateTime.now, DateTime.formatIso);

  yield* sql
    .withTransaction(
      Effect.gen(function* () {
        const [row] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
        const current = row?.user_version ?? 0;
        if (current > KNOWN_VERSION) {
          return yield* new FrontsStoreError({
            message: `fronts.sqlite is from a newer build (user_version ${current}, this build knows ${KNOWN_VERSION}).`,
          });
        }
        for (const [version, statements] of MIGRATIONS) {
          if (version <= current) continue;
          for (const statement of statements) yield* sql.unsafe(statement);
          yield* sql.unsafe(`PRAGMA user_version = ${version}`);
        }
      }),
    )
    .pipe(
      Effect.mapError((error) =>
        error._tag === "FrontsStoreError"
          ? error
          : storeError("Could not migrate fronts.sqlite.")(error),
      ),
    );

  const bump = (threadId: string) =>
    sql<{
      readonly revision: number;
    }>`INSERT INTO fork_fronts_threads (thread_id, revision) VALUES (${threadId}, 1)
      ON CONFLICT (thread_id) DO UPDATE SET revision = revision + 1
      RETURNING revision`.pipe(Effect.map((rows) => rows[0]!.revision));

  const publish = (threadId: string, revision: number) =>
    Effect.sync(() => {
      for (const sub of subscribers.get(threadId) ?? []) {
        if (revision <= sub.highest) continue;
        sub.highest = revision;
        Queue.offerUnsafe(sub.queue, revision);
      }
    });

  const withFrontLock: FrontsStore["Service"]["withFrontLock"] = (threadId, frontId, effect) => {
    const key = `${threadId}\u0000${frontId}`;
    return Effect.acquireUseRelease(
      Effect.sync(() => {
        const entry = locks.get(key) ?? { semaphore: Semaphore.makeUnsafe(1), users: 0 };
        locks.set(key, entry);
        entry.users++;
        return entry;
      }),
      (entry) => entry.semaphore.withPermits(1)(effect),
      (entry) =>
        Effect.sync(() => {
          if (--entry.users === 0) locks.delete(key);
        }),
    );
  };

  const transact = <A, E>(
    threadId: string,
    body: Effect.Effect<Written<A>, E, never>,
  ): Effect.Effect<A, Exclude<E, SqlError> | FrontsStoreError> =>
    sql
      .withTransaction(
        body.pipe(
          Effect.tap(({ revision }) =>
            revision === null ? Effect.void : sql.afterCommit(publish(threadId, revision)),
          ),
        ),
      )
      .pipe(
        Effect.mapError((error: E | SqlError): Exclude<E, SqlError> | FrontsStoreError =>
          isSqlError(error)
            ? storeError("The fronts store failed.")(error)
            : (error as Exclude<E, SqlError>),
        ),
        Effect.map(({ value }) => value),
      );

  const readRow = (threadId: string, frontId: string) =>
    sql<FrontRow>`SELECT * FROM fork_fronts WHERE thread_id = ${threadId} AND front_id = ${frontId}`.pipe(
      Effect.map((rows) => rows[0] ?? null),
    );

  const openCount = (threadId: string) =>
    sql<{
      readonly n: number;
    }>`SELECT count(*) AS n FROM fork_fronts WHERE thread_id = ${threadId} AND retired_at IS NULL`.pipe(
      Effect.map((rows) => rows[0]!.n),
    );

  const threadRevision = (threadId: string) =>
    sql<{
      readonly revision: number;
    }>`SELECT revision FROM fork_fronts_threads WHERE thread_id = ${threadId}`.pipe(
      Effect.map((rows) => rows[0]?.revision ?? 0),
    );

  const notifyFor = (threadId: string, frontId: string, fromRevision: number) =>
    sql<NotifyDbRow>`SELECT * FROM fork_fronts_notify
      WHERE thread_id = ${threadId} AND front_id = ${frontId} AND from_revision = ${fromRevision}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toNotify(rows[0]))),
    );

  const list: FrontsStore["Service"]["list"] = (threadId) =>
    sql
      .withTransaction(
        Effect.gen(function* () {
          const revision = yield* threadRevision(threadId);
          const rows = yield* sql<FrontRow>`SELECT * FROM fork_fronts
            WHERE thread_id = ${threadId} AND retired_at IS NULL
            ORDER BY CASE state WHEN 'needs_owner' THEN 0 ELSE 1 END, updated_at DESC, front_id ASC`;
          const pending = yield* sql<NotifyDbRow>`SELECT * FROM fork_fronts_notify
            WHERE thread_id = ${threadId} AND state = 'pending' ORDER BY created_at ASC`;
          return { revision, items: rows.map(toItem), undelivered: pending.map(toNotify) };
        }),
      )
      .pipe(Effect.mapError(storeError("Could not read fronts.")));

  const upsert: FrontsStore["Service"]["upsert"] = (threadId, input) =>
    withFrontLock(
      threadId,
      input.id,
      transact(
        threadId,
        Effect.gen(function* () {
          const at = yield* now;
          const existing = yield* readRow(threadId, input.id);
          const ref = input.ref ?? null;
          if (existing !== null && existing.retired_at === null) {
            yield* sql`UPDATE fork_fronts SET title = ${input.title}, state = ${input.state},
            why = ${input.why}, unpark_condition = ${input.unparkCondition}, ref = ${ref},
            revision = revision + 1, updated_at = ${at}
            WHERE thread_id = ${threadId} AND front_id = ${input.id}`;
          } else {
            if ((yield* openCount(threadId)) >= FRONTS_OPEN_LIMIT) {
              return yield* new FrontsLimitError({ limit: FRONTS_OPEN_LIMIT });
            }
            if (existing === null) {
              yield* sql`INSERT INTO fork_fronts (thread_id, front_id, title, state, why,
              unpark_condition, ref, revision, created_at, updated_at)
              VALUES (${threadId}, ${input.id}, ${input.title}, ${input.state}, ${input.why},
              ${input.unparkCondition}, ${ref}, 1, ${at}, ${at})`;
            } else {
              yield* sql`UPDATE fork_fronts SET title = ${input.title}, state = ${input.state},
              why = ${input.why}, unpark_condition = ${input.unparkCondition}, ref = ${ref},
              revision = revision + 1, updated_at = ${at}, retired_at = NULL, retired_by = NULL,
              retire_reason = NULL
              WHERE thread_id = ${threadId} AND front_id = ${input.id}`;
              yield* sql`UPDATE fork_fronts_notify SET state = 'abandoned',
              last_error = 'revived by the agent', updated_at = ${at}
              WHERE thread_id = ${threadId} AND front_id = ${input.id} AND state = 'pending'`;
            }
          }
          const row = (yield* readRow(threadId, input.id))!;
          return { value: toItem(row), revision: yield* bump(threadId) };
        }),
      ),
    );

  const retireByAgent: FrontsStore["Service"]["retireByAgent"] = (threadId, frontId, reason) =>
    transact(
      threadId,
      Effect.gen(function* () {
        const existing = yield* readRow(threadId, frontId);
        if (existing === null || existing.retired_at !== null) {
          return { value: null, revision: null };
        }
        const at = yield* now;
        yield* sql`UPDATE fork_fronts SET retired_at = ${at}, retired_by = 'agent',
          retire_reason = ${reason}, revision = revision + 1, updated_at = ${at}
          WHERE thread_id = ${threadId} AND front_id = ${frontId}`;
        const row = (yield* readRow(threadId, frontId))!;
        return { value: toItem(row), revision: yield* bump(threadId) };
      }),
    );

  const ownerAction: FrontsStore["Service"]["ownerAction"] = (
    threadId,
    frontId,
    expected,
    action,
  ) =>
    transact(
      threadId,
      Effect.gen(function* () {
        const row = yield* readRow(threadId, frontId);
        if (row === null) return yield* new FrontNotFound({ frontId });
        const reason = action._tag === "Retire" ? "retired" : "unparked";
        if (row.retired_at === null && row.revision === expected) {
          const at = yield* now;
          yield* sql`UPDATE fork_fronts SET retired_at = ${at}, retired_by = 'owner',
            retire_reason = ${reason}, revision = revision + 1, updated_at = ${at}
            WHERE thread_id = ${threadId} AND front_id = ${frontId}`;
          if (action._tag === "Unpark" && action.notify) {
            yield* sql`INSERT INTO fork_fronts_notify (command_id, message_id, thread_id, front_id,
              from_revision, title, text, state, attempts, created_at, updated_at)
              VALUES (${`fork-fronts-unpark:${threadId}:${frontId}:${expected}`},
              ${`fork-fronts-unpark-message:${threadId}:${frontId}:${expected}`}, ${threadId},
              ${frontId}, ${expected}, ${row.title},
              ${formatUnparkText(row.title, row.unpark_condition)}, 'pending', 0, ${at}, ${at})`;
          }
          const item = toItem((yield* readRow(threadId, frontId))!);
          const revision = yield* bump(threadId);
          return written<OwnerActionResult>(
            {
              item,
              replayed: false,
              notify: yield* notifyFor(threadId, frontId, expected),
              threadRevision: revision,
            },
            revision,
          );
        }
        if (
          row.retired_at !== null &&
          row.retired_by === "owner" &&
          row.retire_reason === reason &&
          row.revision === expected + 1
        ) {
          return written<OwnerActionResult>(
            {
              item: toItem(row),
              replayed: true,
              notify: yield* notifyFor(threadId, frontId, expected),
              threadRevision: yield* threadRevision(threadId),
            },
            null,
          );
        }
        return yield* new FrontStale({ currentRevision: row.revision });
      }),
    );

  const markNotify: FrontsStore["Service"]["markNotify"] = Effect.fn("fronts.markNotify")(
    function* (commandId, outcome) {
      const rows = yield* sql<NotifyDbRow>`SELECT * FROM fork_fronts_notify
        WHERE command_id = ${commandId}`.pipe(
        Effect.mapError(storeError("Could not read a fronts notification.")),
      );
      const threadId = rows[0]?.thread_id;
      if (threadId === undefined) return null;
      return yield* transact(
        threadId,
        Effect.gen(function* () {
          const at = yield* now;
          const [row] = yield* sql<NotifyDbRow>`SELECT * FROM fork_fronts_notify
            WHERE command_id = ${commandId}`;
          if (row === undefined || row.state !== "pending") {
            return { value: row === undefined ? null : toNotify(row), revision: null };
          }
          if (outcome._tag === "Sent") {
            yield* sql`UPDATE fork_fronts_notify SET state = 'sent', delivery = ${outcome.delivery},
              last_error = NULL, attempts = attempts + 1, updated_at = ${at}
              WHERE command_id = ${commandId}`;
          } else if (outcome._tag === "Failed") {
            yield* sql`UPDATE fork_fronts_notify SET attempts = attempts + 1,
              last_error = ${outcome.error}, updated_at = ${at} WHERE command_id = ${commandId}`;
          } else {
            yield* sql`UPDATE fork_fronts_notify SET state = 'abandoned',
              last_error = ${outcome.reason}, updated_at = ${at} WHERE command_id = ${commandId}`;
          }
          const [updated] = yield* sql<NotifyDbRow>`SELECT * FROM fork_fronts_notify
            WHERE command_id = ${commandId}`;
          return { value: toNotify(updated!), revision: yield* bump(threadId) };
        }),
      );
    },
  );

  const getNotify: FrontsStore["Service"]["getNotify"] = (commandId) =>
    sql<NotifyDbRow>`SELECT * FROM fork_fronts_notify WHERE command_id = ${commandId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toNotify(rows[0]))),
      Effect.mapError(storeError("Could not read a fronts notification.")),
    );

  const pendingNotifies: FrontsStore["Service"]["pendingNotifies"] = () =>
    sql<NotifyDbRow>`SELECT * FROM fork_fronts_notify WHERE state = 'pending' ORDER BY created_at ASC`.pipe(
      Effect.map((rows) => rows.map(toNotify)),
      Effect.mapError(storeError("Could not read pending fronts notifications.")),
    );

  const changesOf: FrontsStore["Service"]["changes"] = (threadId) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const unsubscribe = (entry: RevisionSubscriber) =>
          Effect.sync(() => {
            const forThread = subscribers.get(threadId);
            if (forThread === undefined) return;
            forThread.delete(entry);
            if (forThread.size === 0) subscribers.delete(threadId);
          });
        // Capacity 1 sliding keeps only the newest revision, so a slow client never queues a backlog.
        const sub = yield* Effect.acquireRelease(
          Effect.map(Queue.sliding<number>(1), (queue) => {
            const entry: RevisionSubscriber = { queue, highest: -1 };
            const forThread = subscribers.get(threadId) ?? new Set<RevisionSubscriber>();
            forThread.add(entry);
            subscribers.set(threadId, forThread);
            return entry;
          }),
          unsubscribe,
        );
        const current = yield* threadRevision(threadId).pipe(
          Effect.mapError(storeError("Could not read the fronts revision.")),
          Effect.onError(() => unsubscribe(sub)),
        );
        return Stream.concat(
          Stream.make(current),
          Stream.fromQueue(sub.queue).pipe(Stream.filter((revision) => revision > current)),
        ).pipe(Stream.ensuring(unsubscribe(sub)));
      }),
    );

  const subscriberCount: FrontsStore["Service"]["subscriberCount"] = (threadId) =>
    Effect.sync(() => subscribers.get(threadId)?.size ?? 0);

  return FrontsStore.of({
    list,
    upsert,
    retireByAgent,
    ownerAction,
    markNotify,
    getNotify,
    pendingNotifies,
    changes: changesOf,
    subscriberCount,
    withFrontLock,
  });
});

export const layerFile = (filename: string) =>
  Layer.effect(FrontsStore, make).pipe(Layer.provide(NodeSqliteClient.layer({ filename })));

export const layerMemory = layerFile(":memory:");

/** One constant, so S1 and S3 share one store, one connection and one change feed. */
export const storeLayer = Layer.unwrap(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = path.join(config.stateDir, "fork");
    yield* fileSystem.makeDirectory(directory, { recursive: true });
    return layerFile(path.join(directory, "fronts.sqlite"));
  }),
).pipe(Layer.orDie);
