import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";

import * as ServerConfig from "../../config.ts";
import { MAX_ACTIVE_DEFAULT, MAX_DEPTH_DEFAULT, QUIET_AFTER_DEFAULT_MS } from "./wire.ts";

export class OrchStoreError extends Schema.TaggedError<OrchStoreError>()("OrchStoreError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {}

export class OrchStale extends Schema.TaggedError<OrchStale>()("OrchStale", {
  currentRevision: Schema.Int,
}) {}

export type MemberKindValue = "subagent" | "script_worker";
export type MemberSource = "delegate" | "follower" | "fallback" | "boot" | "grandfather";
export type RoleSource = "delegate_role" | "orch_delegate" | "script_opt";
export type ReservationKind = "local_delegate" | "remote_delegate" | "script_attempt";
export type ReservationState = "reserved" | "bound" | "released";
export type ReleaseReason =
  | "refused"
  | "failed"
  | "interrupted"
  | "replayed"
  | "abandoned"
  | "terminal"
  | "stopped"
  | "held"
  | "lease_expired"
  | "cancelling";
export type OutboxKind =
  | "unpark"
  | "bubble_up"
  | "quiet"
  | "silent_exit"
  | "ancestor_cancel"
  | "failover"
  | "achat";
export type OutboxState = "pending" | "sent" | "abandoned";
export type OutboxDelivery = "started" | "queued" | "steered" | "restarted";

export interface ModeRow {
  readonly threadId: string;
  readonly enabled: boolean;
  readonly maxDepth: number;
  readonly maxActive: number;
  readonly scriptsForLeads: boolean;
  readonly quietAfterMs: number;
  readonly source: "owner" | "migration";
  readonly revision: number;
  readonly enabledAt: string | null;
  readonly disabledAt: string | null;
  readonly deletedAt: string | null;
  readonly updatedAt: string;
}

export interface ModePatch {
  readonly enabled: boolean;
  readonly maxDepth?: number | undefined;
  readonly maxActive?: number | undefined;
  readonly scriptsForLeads?: boolean | undefined;
  readonly quietAfterMs?: number | undefined;
  readonly source: "owner" | "migration";
}

export interface MemberRow {
  readonly threadId: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly depth: number;
  readonly kind: MemberKindValue;
  readonly taskId: string | null;
  readonly scriptRunId: string | null;
  readonly callName: string | null;
  readonly attempt: number | null;
  readonly childRunId: string | null;
  readonly reservationId: string | null;
  readonly roleSlug: string | null;
  readonly roleSource: RoleSource | null;
  readonly routeJson: string | null;
  readonly source: MemberSource;
  readonly createdAt: string;
  readonly endedAt: string | null;
  readonly deletedAt: string | null;
}

export interface MemberUpsert {
  readonly threadId: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly depth: number;
  readonly kind: MemberKindValue;
  readonly taskId?: string | null | undefined;
  readonly scriptRunId?: string | null | undefined;
  readonly callName?: string | null | undefined;
  readonly attempt?: number | null | undefined;
  readonly childRunId?: string | null | undefined;
  readonly reservationId?: string | null | undefined;
  readonly roleSlug?: string | null | undefined;
  readonly roleSource?: RoleSource | null | undefined;
  readonly routeJson?: string | null | undefined;
  readonly source: MemberSource;
}

export interface ReservationRow {
  readonly id: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly kind: ReservationKind;
  readonly requestKey: string;
  readonly requestNamespace: string | null;
  readonly clientRequestId: string | null;
  readonly environmentId: string | null;
  readonly state: ReservationState;
  readonly leaseUntil: string | null;
  readonly taskId: string | null;
  readonly childThreadId: string | null;
  readonly childRunId: string | null;
  readonly roleSlug: string | null;
  readonly roleSource: string | null;
  readonly routeJson: string | null;
  readonly releaseReason: ReleaseReason | null;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface ReservationInput {
  readonly id: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly kind: ReservationKind;
  readonly requestKey: string;
  readonly requestNamespace?: string | undefined;
  readonly clientRequestId?: string | undefined;
  readonly environmentId?: string | undefined;
  readonly leaseUntil?: string | undefined;
  readonly roleSlug?: string | null | undefined;
  readonly roleSource?: string | null | undefined;
  readonly routeJson?: string | null | undefined;
}

export interface RequestRoute {
  readonly originCommandId: string;
  readonly rootThreadId: string;
  readonly activeAttempt: number;
  readonly activeClientRequestId: string;
  readonly activeCommandId: string;
  readonly activeReservationId: string;
  readonly targetJson: string;
  readonly routeJson: string;
}

export interface OutboxRow {
  readonly commandId: string;
  readonly messageId: string;
  readonly threadId: string;
  readonly kind: OutboxKind;
  readonly dedupeKey: string;
  readonly subjectId: string | null;
  readonly fromRevision: number | null;
  readonly title: string | null;
  readonly text: string;
  readonly createdBy: "user" | "agent";
  readonly state: OutboxState;
  readonly delivery: OutboxDelivery | null;
  readonly lastError: string | null;
  readonly attempts: number;
  readonly nextAt: string;
}

export interface OutboxInput {
  readonly commandId: string;
  readonly messageId: string;
  readonly threadId: string;
  readonly kind: OutboxKind;
  readonly dedupeKey: string;
  readonly text: string;
  readonly createdBy: "user" | "agent";
}

export type OutboxOutcome =
  | { readonly _tag: "Sent"; readonly delivery: OutboxDelivery }
  | { readonly _tag: "Failed"; readonly error: string; readonly nextAt: string }
  | { readonly _tag: "Abandoned"; readonly reason: string };

type StoreResult<A> = Effect.Effect<A, OrchStoreError>;

export class OrchStore extends Context.Service<
  OrchStore,
  {
    readonly getMeta: (key: string) => StoreResult<string | null>;
    readonly setMeta: (key: string, value: string) => StoreResult<void>;
    readonly metaWithPrefix: (
      prefix: string,
    ) => StoreResult<ReadonlyArray<{ readonly key: string; readonly value: string }>>;
    readonly deleteMeta: (key: string) => StoreResult<void>;
    readonly transaction: <A, E>(
      effect: Effect.Effect<A, E>,
    ) => Effect.Effect<A, Exclude<E, SqlError> | OrchStoreError>;
    readonly withThreadLock: <A, E, R>(
      threadId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly withRootLock: <A, E, R>(
      rootThreadId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly threadRevision: (threadId: string) => StoreResult<number>;
    readonly getMode: (threadId: string) => StoreResult<ModeRow | null>;
    readonly listModes: () => StoreResult<ReadonlyArray<ModeRow>>;
    readonly putMode: (
      threadId: string,
      patch: ModePatch,
      expectedRevision: number | null,
    ) => Effect.Effect<ModeRow, OrchStoreError | OrchStale>;
    readonly deleteRoot: (threadId: string, at: string) => StoreResult<boolean>;
    readonly upsertMember: (input: MemberUpsert) => StoreResult<MemberRow>;
    readonly getMember: (threadId: string) => StoreResult<MemberRow | null>;
    readonly membersOfRoot: (
      rootThreadId: string,
      options?: { readonly includeDeleted?: boolean; readonly limit?: number },
    ) => StoreResult<ReadonlyArray<MemberRow>>;
    readonly liveMembersOfEnabledRoots: () => StoreResult<ReadonlyArray<MemberRow>>;
    readonly membersByParent: (parentThreadId: string) => StoreResult<ReadonlyArray<MemberRow>>;
    readonly memberByTask: (taskId: string) => StoreResult<MemberRow | null>;
    readonly memberByChildRun: (childRunId: string) => StoreResult<MemberRow | null>;
    readonly markEnded: (threadId: string, at: string) => StoreResult<boolean>;
    readonly softDeleteMember: (threadId: string, at: string) => StoreResult<MemberRow | null>;
    readonly setMemberIdentity: (
      threadId: string,
      identity: {
        readonly roleSlug: string | null;
        readonly roleSource: RoleSource | null;
        readonly routeJson: string | null;
        readonly reservationId: string | null;
      },
    ) => StoreResult<void>;
    readonly reserve: (
      input: ReservationInput,
      limit: number,
    ) => StoreResult<{ readonly row: ReservationRow; readonly created: boolean } | "full">;
    readonly getReservation: (id: string) => StoreResult<ReservationRow | null>;
    readonly reservationByKey: (
      kind: ReservationKind,
      requestKey: string,
    ) => StoreResult<ReservationRow | null>;
    readonly bindReservation: (
      id: string,
      fields: {
        readonly taskId?: string | null | undefined;
        readonly childThreadId?: string | null | undefined;
        readonly childRunId?: string | null | undefined;
      },
    ) => StoreResult<ReservationRow | null>;
    readonly releaseReservation: (id: string, reason: ReleaseReason) => StoreResult<boolean>;
    readonly reviveReservation: (
      id: string,
      leaseUntil: string | null,
      limit: number,
    ) => StoreResult<ReservationRow | "full" | null>;
    readonly releaseByChild: (
      child: {
        readonly taskId?: string | undefined;
        readonly threadId?: string | undefined;
        readonly runId?: string | undefined;
      },
      reason: ReleaseReason,
    ) => StoreResult<number>;
    readonly liveReservations: (
      rootThreadId?: string,
    ) => StoreResult<ReadonlyArray<ReservationRow>>;
    /** The roots whose leases expired, so the caller can refresh their counts. */
    readonly expireLeases: (nowIso: string) => StoreResult<ReadonlyArray<string>>;
    readonly pruneReleased: (beforeIso: string) => StoreResult<number>;
    readonly activeCount: (rootThreadId: string) => StoreResult<number>;
    readonly getRoute: (originCommandId: string) => StoreResult<RequestRoute | null>;
    readonly putRoute: (route: RequestRoute) => StoreResult<void>;
    readonly enqueueOutbox: (input: OutboxInput) => StoreResult<OutboxRow>;
    readonly getOutbox: (commandId: string) => StoreResult<OutboxRow | null>;
    readonly pendingOutbox: (
      nowIso: string,
      limit: number,
    ) => StoreResult<ReadonlyArray<OutboxRow>>;
    readonly markOutbox: (
      commandId: string,
      outcome: OutboxOutcome,
    ) => StoreResult<OutboxRow | null>;
  }
>()("t3/fork/orchestration/store/OrchStore") {}

const MIGRATIONS: ReadonlyArray<readonly [number, ReadonlyArray<string>]> = [
  [
    1,
    [
      `CREATE TABLE fork_orch_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
      `CREATE TABLE fork_orch_threads (thread_id TEXT PRIMARY KEY, revision INTEGER NOT NULL)`,
      `CREATE TABLE fork_orch_modes (
        thread_id        TEXT PRIMARY KEY,
        enabled          INTEGER NOT NULL CHECK (enabled IN (0,1)),
        max_depth        INTEGER NOT NULL DEFAULT 3 CHECK (max_depth BETWEEN 1 AND 4),
        max_active       INTEGER NOT NULL DEFAULT 24 CHECK (max_active BETWEEN 1 AND 64),
        scripts_for_leads INTEGER NOT NULL DEFAULT 1 CHECK (scripts_for_leads IN (0,1)),
        quiet_after_ms   INTEGER NOT NULL DEFAULT 540000 CHECK (quiet_after_ms BETWEEN 300000 AND 1800000),
        source           TEXT NOT NULL CHECK (source IN ('owner','migration')),
        revision         INTEGER NOT NULL,
        enabled_at       TEXT,
        disabled_at      TEXT,
        deleted_at       TEXT,
        updated_at       TEXT NOT NULL
      )`,
      `CREATE INDEX fork_orch_modes_enabled ON fork_orch_modes (thread_id) WHERE enabled = 1`,
      `CREATE TABLE fork_orch_members (
        thread_id        TEXT PRIMARY KEY,
        root_thread_id   TEXT NOT NULL,
        parent_thread_id TEXT NOT NULL,
        depth            INTEGER NOT NULL CHECK (depth BETWEEN 1 AND 64),
        kind             TEXT NOT NULL CHECK (kind IN ('subagent','script_worker')),
        task_id          TEXT,
        script_run_id    TEXT,
        call_name        TEXT,
        attempt          INTEGER,
        child_run_id     TEXT,
        reservation_id   TEXT,
        role_slug        TEXT CHECK (role_slug IS NULL OR (length(role_slug) BETWEEN 2 AND 40 AND role_slug GLOB '[a-z]*' AND role_slug NOT GLOB '*[^a-z0-9-]*')),
        role_source      TEXT CHECK (role_source IN ('delegate_role','orch_delegate','script_opt')),
        route_json       TEXT,
        source           TEXT NOT NULL CHECK (source IN ('delegate','follower','fallback','boot','grandfather')),
        created_at       TEXT NOT NULL,
        ended_at         TEXT,
        deleted_at       TEXT,
        CHECK ((role_slug IS NULL) = (role_source IS NULL)),
        CHECK (deleted_at IS NULL OR ended_at IS NOT NULL),
        CHECK ((kind = 'script_worker') = (script_run_id IS NOT NULL AND call_name IS NOT NULL AND attempt IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_members_root ON fork_orch_members (root_thread_id)`,
      `CREATE INDEX fork_orch_members_parent ON fork_orch_members (parent_thread_id)`,
      `CREATE UNIQUE INDEX fork_orch_members_task ON fork_orch_members (task_id) WHERE task_id IS NOT NULL`,
      `CREATE INDEX fork_orch_members_child_run ON fork_orch_members (child_run_id) WHERE child_run_id IS NOT NULL`,
      `CREATE TABLE fork_orch_reservations (
        id               TEXT PRIMARY KEY,
        root_thread_id   TEXT NOT NULL,
        parent_thread_id TEXT NOT NULL,
        kind             TEXT NOT NULL CHECK (kind IN ('local_delegate','remote_delegate','script_attempt')),
        request_key      TEXT NOT NULL,
        request_namespace TEXT,
        client_request_id TEXT,
        environment_id   TEXT,
        state            TEXT NOT NULL CHECK (state IN ('reserved','bound','released')),
        lease_until      TEXT,
        task_id          TEXT,
        child_thread_id  TEXT,
        child_run_id     TEXT,
        role_slug        TEXT,
        role_source      TEXT,
        route_json       TEXT,
        release_reason   TEXT CHECK (release_reason IN ('refused','failed','interrupted','replayed','abandoned','terminal','stopped','held','lease_expired','cancelling')),
        created_at       TEXT NOT NULL,
        updated_at       TEXT NOT NULL,
        UNIQUE (kind, request_key),
        CHECK (kind = 'script_attempt' OR (request_namespace IS NOT NULL AND client_request_id IS NOT NULL)),
        CHECK ((kind = 'remote_delegate') = (environment_id IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_reservations_live ON fork_orch_reservations (root_thread_id) WHERE state <> 'released'`,
      `CREATE TABLE fork_orch_request_routes (
        origin_command_id   TEXT PRIMARY KEY,
        root_thread_id      TEXT NOT NULL,
        active_attempt      INTEGER NOT NULL CHECK (active_attempt BETWEEN 0 AND 5),
        active_client_request_id TEXT NOT NULL,
        active_command_id   TEXT NOT NULL,
        active_reservation_id TEXT NOT NULL,
        target_json         TEXT NOT NULL,
        route_json          TEXT NOT NULL,
        updated_at          TEXT NOT NULL
      )`,
      `CREATE TABLE fork_orch_outbox (
        command_id    TEXT PRIMARY KEY,
        message_id    TEXT NOT NULL,
        thread_id     TEXT NOT NULL,
        kind          TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat')),
        dedupe_key    TEXT NOT NULL UNIQUE,
        subject_id    TEXT,
        from_revision INTEGER,
        title         TEXT,
        text          TEXT NOT NULL,
        created_by    TEXT NOT NULL CHECK (created_by IN ('user','agent')),
        state         TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
        delivery      TEXT CHECK (delivery IN ('started','queued','steered','restarted')),
        last_error    TEXT,
        attempts      INTEGER NOT NULL DEFAULT 0,
        next_at       TEXT NOT NULL,
        created_at    TEXT NOT NULL,
        updated_at    TEXT NOT NULL,
        CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
      `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
    ],
  ],
];

export const KNOWN_VERSION = MIGRATIONS.at(-1)![0];

const isSqlError = Schema.is(SqlError);

const storeError = (message: string) => (cause: unknown) => new OrchStoreError({ message, cause });

const bool = (value: number) => value === 1;

interface ModeDb {
  readonly thread_id: string;
  readonly enabled: number;
  readonly max_depth: number;
  readonly max_active: number;
  readonly scripts_for_leads: number;
  readonly quiet_after_ms: number;
  readonly source: "owner" | "migration";
  readonly revision: number;
  readonly enabled_at: string | null;
  readonly disabled_at: string | null;
  readonly deleted_at: string | null;
  readonly updated_at: string;
}

const toMode = (row: ModeDb): ModeRow => ({
  threadId: row.thread_id,
  enabled: bool(row.enabled),
  maxDepth: row.max_depth,
  maxActive: row.max_active,
  scriptsForLeads: bool(row.scripts_for_leads),
  quietAfterMs: row.quiet_after_ms,
  source: row.source,
  revision: row.revision,
  enabledAt: row.enabled_at,
  disabledAt: row.disabled_at,
  deletedAt: row.deleted_at,
  updatedAt: row.updated_at,
});

interface MemberDb {
  readonly thread_id: string;
  readonly root_thread_id: string;
  readonly parent_thread_id: string;
  readonly depth: number;
  readonly kind: MemberKindValue;
  readonly task_id: string | null;
  readonly script_run_id: string | null;
  readonly call_name: string | null;
  readonly attempt: number | null;
  readonly child_run_id: string | null;
  readonly reservation_id: string | null;
  readonly role_slug: string | null;
  readonly role_source: RoleSource | null;
  readonly route_json: string | null;
  readonly source: MemberSource;
  readonly created_at: string;
  readonly ended_at: string | null;
  readonly deleted_at: string | null;
}

const toMember = (row: MemberDb): MemberRow => ({
  threadId: row.thread_id,
  rootThreadId: row.root_thread_id,
  parentThreadId: row.parent_thread_id,
  depth: row.depth,
  kind: row.kind,
  taskId: row.task_id,
  scriptRunId: row.script_run_id,
  callName: row.call_name,
  attempt: row.attempt,
  childRunId: row.child_run_id,
  reservationId: row.reservation_id,
  roleSlug: row.role_slug,
  roleSource: row.role_source,
  routeJson: row.route_json,
  source: row.source,
  createdAt: row.created_at,
  endedAt: row.ended_at,
  deletedAt: row.deleted_at,
});

interface ReservationDb {
  readonly id: string;
  readonly root_thread_id: string;
  readonly parent_thread_id: string;
  readonly kind: ReservationKind;
  readonly request_key: string;
  readonly request_namespace: string | null;
  readonly client_request_id: string | null;
  readonly environment_id: string | null;
  readonly state: ReservationState;
  readonly lease_until: string | null;
  readonly task_id: string | null;
  readonly child_thread_id: string | null;
  readonly child_run_id: string | null;
  readonly role_slug: string | null;
  readonly role_source: string | null;
  readonly route_json: string | null;
  readonly release_reason: ReleaseReason | null;
  readonly created_at: string;
  readonly updated_at: string;
}

const toReservation = (row: ReservationDb): ReservationRow => ({
  id: row.id,
  rootThreadId: row.root_thread_id,
  parentThreadId: row.parent_thread_id,
  kind: row.kind,
  requestKey: row.request_key,
  requestNamespace: row.request_namespace,
  clientRequestId: row.client_request_id,
  environmentId: row.environment_id,
  state: row.state,
  leaseUntil: row.lease_until,
  taskId: row.task_id,
  childThreadId: row.child_thread_id,
  childRunId: row.child_run_id,
  roleSlug: row.role_slug,
  roleSource: row.role_source,
  routeJson: row.route_json,
  releaseReason: row.release_reason,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

interface OutboxDb {
  readonly command_id: string;
  readonly message_id: string;
  readonly thread_id: string;
  readonly kind: OutboxKind;
  readonly dedupe_key: string;
  readonly subject_id: string | null;
  readonly from_revision: number | null;
  readonly title: string | null;
  readonly text: string;
  readonly created_by: "user" | "agent";
  readonly state: OutboxState;
  readonly delivery: OutboxDelivery | null;
  readonly last_error: string | null;
  readonly attempts: number;
  readonly next_at: string;
}

const toOutbox = (row: OutboxDb): OutboxRow => ({
  commandId: row.command_id,
  messageId: row.message_id,
  threadId: row.thread_id,
  kind: row.kind,
  dedupeKey: row.dedupe_key,
  subjectId: row.subject_id,
  fromRevision: row.from_revision,
  title: row.title,
  text: row.text,
  createdBy: row.created_by,
  state: row.state,
  delivery: row.delivery,
  lastError: row.last_error,
  attempts: row.attempts,
  nextAt: row.next_at,
});

interface RouteDb {
  readonly origin_command_id: string;
  readonly root_thread_id: string;
  readonly active_attempt: number;
  readonly active_client_request_id: string;
  readonly active_command_id: string;
  readonly active_reservation_id: string;
  readonly target_json: string;
  readonly route_json: string;
}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const locks = new Map<string, { readonly semaphore: Semaphore.Semaphore; users: number }>();
  const now = Effect.map(DateTime.now, DateTime.formatIso);

  yield* sql
    .withTransaction(
      Effect.gen(function* () {
        const [row] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
        const current = row?.user_version ?? 0;
        if (current > KNOWN_VERSION) {
          return yield* new OrchStoreError({
            message: `orchestration.sqlite is from a newer build (user_version ${current}, this build knows ${KNOWN_VERSION}).`,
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
        error._tag === "OrchStoreError"
          ? error
          : storeError("Could not migrate orchestration.sqlite.")(error),
      ),
    );

  const guard = <A, E>(
    message: string,
    effect: Effect.Effect<A, E>,
  ): Effect.Effect<A, Exclude<E, SqlError> | OrchStoreError> =>
    effect.pipe(
      Effect.mapError((error: E | SqlError): Exclude<E, SqlError> | OrchStoreError =>
        isSqlError(error) ? storeError(message)(error) : (error as Exclude<E, SqlError>),
      ),
    );

  const query = <A>(message: string, effect: Effect.Effect<A, SqlError>): StoreResult<A> =>
    guard(message, effect);

  const withLock = <A, E, R>(key: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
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

  const withThreadLock: OrchStore["Service"]["withThreadLock"] = (threadId, effect) =>
    withLock(`thread\u0000${threadId}`, effect);

  const withRootLock: OrchStore["Service"]["withRootLock"] = (rootThreadId, effect) =>
    withLock(`root\u0000${rootThreadId}`, effect);

  const transaction: OrchStore["Service"]["transaction"] = (effect) =>
    guard("The orchestration store failed.", sql.withTransaction(effect));

  const bump = (threadId: string) =>
    sql<{
      readonly revision: number;
    }>`INSERT INTO fork_orch_threads (thread_id, revision) VALUES (${threadId}, 1)
      ON CONFLICT (thread_id) DO UPDATE SET revision = revision + 1
      RETURNING revision`.pipe(Effect.map((rows) => rows[0]!.revision));

  const readMode = (threadId: string) =>
    sql<ModeDb>`SELECT * FROM fork_orch_modes WHERE thread_id = ${threadId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toMode(rows[0]))),
    );

  const readMember = (threadId: string) =>
    sql<MemberDb>`SELECT * FROM fork_orch_members WHERE thread_id = ${threadId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toMember(rows[0]))),
    );

  const readReservation = (id: string) =>
    sql<ReservationDb>`SELECT * FROM fork_orch_reservations WHERE id = ${id}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toReservation(rows[0]))),
    );

  const readOutbox = (commandId: string) =>
    sql<OutboxDb>`SELECT * FROM fork_orch_outbox WHERE command_id = ${commandId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toOutbox(rows[0]))),
    );

  const countActive = (rootThreadId: string) =>
    sql<{ readonly n: number }>`
      SELECT
        (SELECT count(*) FROM fork_orch_members
          WHERE root_thread_id = ${rootThreadId} AND ended_at IS NULL AND deleted_at IS NULL)
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state = 'reserved')
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state = 'bound' AND r.kind = 'remote_delegate')
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state = 'bound' AND r.kind = 'local_delegate'
              AND NOT EXISTS (SELECT 1 FROM fork_orch_members m WHERE m.thread_id = r.child_thread_id))
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state = 'bound' AND r.kind = 'script_attempt'
              AND NOT EXISTS (SELECT 1 FROM fork_orch_members m WHERE m.child_run_id = r.child_run_id))
        AS n`.pipe(Effect.map((rows) => rows[0]!.n));

  const getMeta: OrchStore["Service"]["getMeta"] = (key) =>
    query(
      "Could not read orchestration metadata.",
      sql<{
        readonly value: string;
      }>`SELECT value FROM fork_orch_meta WHERE key = ${key}`.pipe(
        Effect.map((rows) => rows[0]?.value ?? null),
      ),
    );

  const setMeta: OrchStore["Service"]["setMeta"] = (key, value) =>
    query(
      "Could not write orchestration metadata.",
      sql`INSERT INTO fork_orch_meta (key, value) VALUES (${key}, ${value})
        ON CONFLICT (key) DO UPDATE SET value = excluded.value`.pipe(Effect.asVoid),
    );

  const metaWithPrefix: OrchStore["Service"]["metaWithPrefix"] = (prefix) =>
    query(
      "Could not read orchestration metadata.",
      sql<{ readonly key: string; readonly value: string }>`SELECT key, value FROM fork_orch_meta
        WHERE substr(key, 1, ${prefix.length}) = ${prefix} ORDER BY key`,
    );

  const deleteMeta: OrchStore["Service"]["deleteMeta"] = (key) =>
    query(
      "Could not delete orchestration metadata.",
      sql`DELETE FROM fork_orch_meta WHERE key = ${key}`.pipe(Effect.asVoid),
    );

  const threadRevision: OrchStore["Service"]["threadRevision"] = (threadId) =>
    query(
      "Could not read the orchestration revision.",
      sql<{
        readonly revision: number;
      }>`SELECT revision FROM fork_orch_threads WHERE thread_id = ${threadId}`.pipe(
        Effect.map((rows) => rows[0]?.revision ?? 0),
      ),
    );

  const getMode: OrchStore["Service"]["getMode"] = (threadId) =>
    query("Could not read the mode.", readMode(threadId));

  const listModes: OrchStore["Service"]["listModes"] = () =>
    query(
      "Could not list modes.",
      sql<ModeDb>`SELECT * FROM fork_orch_modes ORDER BY thread_id`.pipe(
        Effect.map((rows) => rows.map(toMode)),
      ),
    );

  const putMode: OrchStore["Service"]["putMode"] = (threadId, patch, expectedRevision) =>
    withLock(
      `thread\u0000${threadId}`,
      guard(
        "Could not write the mode.",
        sql.withTransaction(
          Effect.gen(function* () {
            const current = yield* readMode(threadId);
            const currentRevision = current?.revision ?? 0;
            if (expectedRevision !== null && expectedRevision !== currentRevision) {
              return yield* new OrchStale({ currentRevision });
            }
            const at = yield* now;
            const next: ModeRow = {
              threadId,
              enabled: patch.enabled,
              maxDepth: patch.maxDepth ?? current?.maxDepth ?? MAX_DEPTH_DEFAULT,
              maxActive: patch.maxActive ?? current?.maxActive ?? MAX_ACTIVE_DEFAULT,
              scriptsForLeads: patch.scriptsForLeads ?? current?.scriptsForLeads ?? true,
              quietAfterMs: patch.quietAfterMs ?? current?.quietAfterMs ?? QUIET_AFTER_DEFAULT_MS,
              source: patch.source,
              revision: currentRevision + 1,
              enabledAt: patch.enabled
                ? current?.enabled
                  ? current.enabledAt
                  : at
                : (current?.enabledAt ?? null),
              disabledAt: patch.enabled
                ? null
                : current?.enabled === false
                  ? current.disabledAt
                  : at,
              deletedAt: current?.deletedAt ?? null,
              updatedAt: at,
            };
            yield* sql`INSERT INTO fork_orch_modes (
                thread_id, enabled, max_depth, max_active, scripts_for_leads, quiet_after_ms, source,
                revision, enabled_at, disabled_at, deleted_at, updated_at
              ) VALUES (
                ${threadId}, ${next.enabled ? 1 : 0}, ${next.maxDepth}, ${next.maxActive},
                ${next.scriptsForLeads ? 1 : 0}, ${next.quietAfterMs}, ${next.source}, ${next.revision},
                ${next.enabledAt}, ${next.disabledAt}, ${next.deletedAt}, ${at}
              ) ON CONFLICT (thread_id) DO UPDATE SET
                enabled = excluded.enabled, max_depth = excluded.max_depth,
                max_active = excluded.max_active, scripts_for_leads = excluded.scripts_for_leads,
                quiet_after_ms = excluded.quiet_after_ms, source = excluded.source,
                revision = excluded.revision, enabled_at = excluded.enabled_at,
                disabled_at = excluded.disabled_at, updated_at = excluded.updated_at`;
            yield* bump(threadId);
            return next;
          }),
        ),
      ),
    );

  const deleteRoot: OrchStore["Service"]["deleteRoot"] = (threadId, at) =>
    query(
      "Could not disable the deleted root.",
      sql`UPDATE fork_orch_modes SET enabled = 0, disabled_at = COALESCE(disabled_at, ${at}),
          deleted_at = ${at}, revision = revision + 1, updated_at = ${at}
        WHERE thread_id = ${threadId} AND deleted_at IS NULL`.pipe(
        Effect.flatMap(
          () =>
            sql<{
              readonly n: number;
            }>`SELECT count(*) AS n FROM fork_orch_modes WHERE thread_id = ${threadId} AND deleted_at = ${at}`,
        ),
        Effect.tap(
          () => sql`DELETE FROM fork_orch_request_routes WHERE root_thread_id = ${threadId}`,
        ),
        Effect.map((rows) => rows[0]!.n > 0),
      ),
    );

  const upsertMember: OrchStore["Service"]["upsertMember"] = (input) =>
    query(
      "Could not write the member.",
      Effect.gen(function* () {
        const at = yield* now;
        yield* sql`INSERT INTO fork_orch_members (
            thread_id, root_thread_id, parent_thread_id, depth, kind, task_id, script_run_id, call_name,
            attempt, child_run_id, reservation_id, role_slug, role_source, route_json, source, created_at
          ) VALUES (
            ${input.threadId}, ${input.rootThreadId}, ${input.parentThreadId}, ${input.depth}, ${input.kind},
            ${input.taskId ?? null}, ${input.scriptRunId ?? null}, ${input.callName ?? null},
            ${input.attempt ?? null}, ${input.childRunId ?? null}, ${input.reservationId ?? null},
            ${input.roleSlug ?? null}, ${input.roleSource ?? null}, ${input.routeJson ?? null},
            ${input.source}, ${at}
          ) ON CONFLICT (thread_id) DO UPDATE SET
            root_thread_id = excluded.root_thread_id,
            parent_thread_id = excluded.parent_thread_id,
            depth = MAX(fork_orch_members.depth, excluded.depth),
            task_id = COALESCE(fork_orch_members.task_id, excluded.task_id),
            child_run_id = COALESCE(fork_orch_members.child_run_id, excluded.child_run_id)`;
        return (yield* readMember(input.threadId))!;
      }),
    );

  const getMember: OrchStore["Service"]["getMember"] = (threadId) =>
    query("Could not read the member.", readMember(threadId));

  const membersOfRoot: OrchStore["Service"]["membersOfRoot"] = (rootThreadId, options) =>
    query(
      "Could not list members.",
      sql<MemberDb>`SELECT * FROM fork_orch_members
        WHERE root_thread_id = ${rootThreadId}
          AND (${options?.includeDeleted === true ? 1 : 0} = 1 OR deleted_at IS NULL)
        ORDER BY created_at DESC, thread_id
        LIMIT ${options?.limit ?? 10_000}`.pipe(Effect.map((rows) => rows.map(toMember))),
    );

  const liveMembersOfEnabledRoots: OrchStore["Service"]["liveMembersOfEnabledRoots"] = () =>
    query(
      "Could not list live members.",
      sql<MemberDb>`SELECT m.* FROM fork_orch_members m
        JOIN fork_orch_modes o ON o.thread_id = m.root_thread_id
        WHERE o.enabled = 1 AND o.deleted_at IS NULL AND m.deleted_at IS NULL`.pipe(
        Effect.map((rows) => rows.map(toMember)),
      ),
    );

  const membersByParent: OrchStore["Service"]["membersByParent"] = (parentThreadId) =>
    query(
      "Could not list child members.",
      sql<MemberDb>`SELECT * FROM fork_orch_members
        WHERE parent_thread_id = ${parentThreadId} AND deleted_at IS NULL`.pipe(
        Effect.map((rows) => rows.map(toMember)),
      ),
    );

  const memberByTask: OrchStore["Service"]["memberByTask"] = (taskId) =>
    query(
      "Could not read the member by task.",
      sql<MemberDb>`SELECT * FROM fork_orch_members WHERE task_id = ${taskId} AND deleted_at IS NULL`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toMember(rows[0]))),
      ),
    );

  const memberByChildRun: OrchStore["Service"]["memberByChildRun"] = (childRunId) =>
    query(
      "Could not read the member by run.",
      sql<MemberDb>`SELECT * FROM fork_orch_members WHERE child_run_id = ${childRunId}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toMember(rows[0]))),
      ),
    );

  const markEnded: OrchStore["Service"]["markEnded"] = (threadId, at) =>
    query(
      "Could not mark the member ended.",
      sql<{
        readonly thread_id: string;
      }>`UPDATE fork_orch_members SET ended_at = ${at}
        WHERE thread_id = ${threadId} AND ended_at IS NULL RETURNING thread_id`.pipe(
        Effect.map((rows) => rows.length > 0),
      ),
    );

  const softDeleteMember: OrchStore["Service"]["softDeleteMember"] = (threadId, at) =>
    query(
      "Could not delete the member.",
      Effect.gen(function* () {
        yield* sql`UPDATE fork_orch_members
          SET deleted_at = COALESCE(deleted_at, ${at}), ended_at = COALESCE(ended_at, ${at})
          WHERE thread_id = ${threadId}`;
        return yield* readMember(threadId);
      }),
    );

  const setMemberIdentity: OrchStore["Service"]["setMemberIdentity"] = (threadId, identity) =>
    query(
      "Could not record the member role.",
      sql`UPDATE fork_orch_members SET
          role_slug = COALESCE(role_slug, ${identity.roleSlug}),
          role_source = CASE WHEN role_slug IS NULL THEN ${identity.roleSource} ELSE role_source END,
          route_json = COALESCE(route_json, ${identity.routeJson}),
          reservation_id = COALESCE(reservation_id, ${identity.reservationId})
        WHERE thread_id = ${threadId}`.pipe(Effect.asVoid),
    );

  const reserve: OrchStore["Service"]["reserve"] = (input, limit) =>
    query(
      "Could not reserve a slot.",
      sql.withTransaction(
        Effect.gen(function* () {
          const existing = yield* sql<ReservationDb>`SELECT * FROM fork_orch_reservations
            WHERE kind = ${input.kind} AND request_key = ${input.requestKey}`;
          if (existing[0] !== undefined) {
            return { row: toReservation(existing[0]), created: false } as const;
          }
          if ((yield* countActive(input.rootThreadId)) >= limit) return "full" as const;
          const at = yield* now;
          yield* sql`INSERT INTO fork_orch_reservations (
              id, root_thread_id, parent_thread_id, kind, request_key, request_namespace,
              client_request_id, environment_id, state, lease_until, role_slug, role_source,
              route_json, created_at, updated_at
            ) VALUES (
              ${input.id}, ${input.rootThreadId}, ${input.parentThreadId}, ${input.kind},
              ${input.requestKey}, ${input.requestNamespace ?? null}, ${input.clientRequestId ?? null},
              ${input.environmentId ?? null}, 'reserved', ${input.leaseUntil ?? null},
              ${input.roleSlug ?? null}, ${input.roleSource ?? null}, ${input.routeJson ?? null}, ${at}, ${at}
            )`;
          return { row: (yield* readReservation(input.id))!, created: true } as const;
        }),
      ),
    );

  const getReservation: OrchStore["Service"]["getReservation"] = (id) =>
    query("Could not read the reservation.", readReservation(id));

  const reservationByKey: OrchStore["Service"]["reservationByKey"] = (kind, requestKey) =>
    query(
      "Could not read the reservation.",
      sql<ReservationDb>`SELECT * FROM fork_orch_reservations
        WHERE kind = ${kind} AND request_key = ${requestKey}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toReservation(rows[0]))),
      ),
    );

  const bindReservation: OrchStore["Service"]["bindReservation"] = (id, fields) =>
    query(
      "Could not bind the reservation.",
      Effect.gen(function* () {
        const at = yield* now;
        yield* sql`UPDATE fork_orch_reservations SET state = 'bound',
            task_id = COALESCE(${fields.taskId ?? null}, task_id),
            child_thread_id = COALESCE(${fields.childThreadId ?? null}, child_thread_id),
            child_run_id = COALESCE(${fields.childRunId ?? null}, child_run_id),
            lease_until = NULL, updated_at = ${at}
          WHERE id = ${id} AND state <> 'released'`;
        return yield* readReservation(id);
      }),
    );

  const releaseReservation: OrchStore["Service"]["releaseReservation"] = (id, reason) =>
    query(
      "Could not release the reservation.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly id: string;
        }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = ${reason}, updated_at = ${at}
          WHERE id = ${id} AND state <> 'released' RETURNING id`;
        return rows.length > 0;
      }),
    );

  const reviveReservation: OrchStore["Service"]["reviveReservation"] = (id, leaseUntil, limit) =>
    query(
      "Could not reserve a slot.",
      sql.withTransaction(
        Effect.gen(function* () {
          const row = yield* readReservation(id);
          if (row === null || row.state !== "released") return row;
          if ((yield* countActive(row.rootThreadId)) >= limit) return "full" as const;
          const at = yield* now;
          yield* sql`UPDATE fork_orch_reservations SET state = 'reserved', release_reason = NULL,
              task_id = NULL, child_thread_id = NULL, child_run_id = NULL,
              lease_until = ${leaseUntil}, updated_at = ${at}
            WHERE id = ${id} AND state = 'released'`;
          return yield* readReservation(id);
        }),
      ),
    );

  const releaseByChild: OrchStore["Service"]["releaseByChild"] = (child, reason) =>
    query(
      "Could not release the reservation.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly id: string;
        }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = ${reason}, updated_at = ${at}
          WHERE state <> 'released' AND (
            (${child.taskId ?? null} IS NOT NULL AND task_id = ${child.taskId ?? null})
            OR (${child.threadId ?? null} IS NOT NULL AND child_thread_id = ${child.threadId ?? null})
            OR (${child.runId ?? null} IS NOT NULL AND child_run_id = ${child.runId ?? null})
          ) RETURNING id`;
        return rows.length;
      }),
    );

  const liveReservations: OrchStore["Service"]["liveReservations"] = (rootThreadId) =>
    query(
      "Could not list reservations.",
      sql<ReservationDb>`SELECT * FROM fork_orch_reservations
        WHERE state <> 'released' AND (${rootThreadId ?? null} IS NULL OR root_thread_id = ${rootThreadId ?? null})
        ORDER BY created_at`.pipe(Effect.map((rows) => rows.map(toReservation))),
    );

  const expireLeases: OrchStore["Service"]["expireLeases"] = (nowIso) =>
    query(
      "Could not expire reservation leases.",
      sql<{
        readonly root_thread_id: string;
      }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = 'lease_expired', updated_at = ${nowIso}
        WHERE state = 'reserved' AND kind = 'remote_delegate' AND lease_until IS NOT NULL AND lease_until <= ${nowIso}
        RETURNING root_thread_id`.pipe(
        Effect.map((rows) => [...new Set(rows.map((row) => row.root_thread_id))]),
      ),
    );

  const pruneReleased: OrchStore["Service"]["pruneReleased"] = (beforeIso) =>
    query(
      "Could not prune reservations.",
      sql<{
        readonly id: string;
      }>`DELETE FROM fork_orch_reservations WHERE state = 'released' AND updated_at < ${beforeIso} RETURNING id`.pipe(
        Effect.map((rows) => rows.length),
      ),
    );

  const activeCount: OrchStore["Service"]["activeCount"] = (rootThreadId) =>
    query("Could not count active agents.", countActive(rootThreadId));

  const getRoute: OrchStore["Service"]["getRoute"] = (originCommandId) =>
    query(
      "Could not read the request route.",
      sql<RouteDb>`SELECT * FROM fork_orch_request_routes WHERE origin_command_id = ${originCommandId}`.pipe(
        Effect.map((rows) => {
          const row = rows[0];
          return row === undefined
            ? null
            : {
                originCommandId: row.origin_command_id,
                rootThreadId: row.root_thread_id,
                activeAttempt: row.active_attempt,
                activeClientRequestId: row.active_client_request_id,
                activeCommandId: row.active_command_id,
                activeReservationId: row.active_reservation_id,
                targetJson: row.target_json,
                routeJson: row.route_json,
              };
        }),
      ),
    );

  const putRoute: OrchStore["Service"]["putRoute"] = (route) =>
    query(
      "Could not write the request route.",
      Effect.gen(function* () {
        const at = yield* now;
        yield* sql`INSERT INTO fork_orch_request_routes (
            origin_command_id, root_thread_id, active_attempt, active_client_request_id,
            active_command_id, active_reservation_id, target_json, route_json, updated_at
          ) VALUES (
            ${route.originCommandId}, ${route.rootThreadId}, ${route.activeAttempt},
            ${route.activeClientRequestId}, ${route.activeCommandId}, ${route.activeReservationId},
            ${route.targetJson}, ${route.routeJson}, ${at}
          ) ON CONFLICT (origin_command_id) DO UPDATE SET
            active_attempt = excluded.active_attempt,
            active_client_request_id = excluded.active_client_request_id,
            active_command_id = excluded.active_command_id,
            active_reservation_id = excluded.active_reservation_id,
            target_json = excluded.target_json, route_json = excluded.route_json,
            updated_at = excluded.updated_at`;
      }),
    );

  const enqueueOutbox: OrchStore["Service"]["enqueueOutbox"] = (input) =>
    query(
      "Could not queue the note.",
      Effect.gen(function* () {
        const at = yield* now;
        yield* sql`INSERT INTO fork_orch_outbox (
            command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state,
            attempts, next_at, created_at, updated_at
          ) VALUES (
            ${input.commandId}, ${input.messageId}, ${input.threadId}, ${input.kind}, ${input.dedupeKey},
            ${input.text}, ${input.createdBy}, 'pending', 0, ${at}, ${at}, ${at}
          ) ON CONFLICT (dedupe_key) DO NOTHING`;
        const rows =
          yield* sql<OutboxDb>`SELECT * FROM fork_orch_outbox WHERE dedupe_key = ${input.dedupeKey}`;
        return toOutbox(rows[0]!);
      }),
    );

  const getOutbox: OrchStore["Service"]["getOutbox"] = (commandId) =>
    query("Could not read the note.", readOutbox(commandId));

  const pendingOutbox: OrchStore["Service"]["pendingOutbox"] = (nowIso, limit) =>
    query(
      "Could not list pending notes.",
      sql<OutboxDb>`SELECT * FROM fork_orch_outbox
        WHERE state = 'pending' AND next_at <= ${nowIso} ORDER BY next_at LIMIT ${limit}`.pipe(
        Effect.map((rows) => rows.map(toOutbox)),
      ),
    );

  const markOutbox: OrchStore["Service"]["markOutbox"] = (commandId, outcome) =>
    query(
      "Could not update the note.",
      Effect.gen(function* () {
        const at = yield* now;
        if (outcome._tag === "Sent") {
          yield* sql`UPDATE fork_orch_outbox SET state = 'sent', delivery = ${outcome.delivery},
              last_error = NULL, attempts = attempts + 1, updated_at = ${at}
            WHERE command_id = ${commandId} AND state = 'pending'`;
        } else if (outcome._tag === "Failed") {
          yield* sql`UPDATE fork_orch_outbox SET last_error = ${outcome.error}, attempts = attempts + 1,
              next_at = ${outcome.nextAt}, updated_at = ${at}
            WHERE command_id = ${commandId} AND state = 'pending'`;
        } else {
          yield* sql`UPDATE fork_orch_outbox SET state = 'abandoned', last_error = ${outcome.reason},
              updated_at = ${at}
            WHERE command_id = ${commandId} AND state = 'pending'`;
        }
        return yield* readOutbox(commandId);
      }),
    );

  return OrchStore.of({
    getMeta,
    setMeta,
    metaWithPrefix,
    deleteMeta,
    transaction,
    withThreadLock,
    withRootLock,
    reviveReservation,
    threadRevision,
    getMode,
    listModes,
    putMode,
    deleteRoot,
    upsertMember,
    getMember,
    membersOfRoot,
    liveMembersOfEnabledRoots,
    membersByParent,
    memberByTask,
    memberByChildRun,
    markEnded,
    softDeleteMember,
    setMemberIdentity,
    reserve,
    getReservation,
    reservationByKey,
    bindReservation,
    releaseReservation,
    releaseByChild,
    liveReservations,
    expireLeases,
    pruneReleased,
    activeCount,
    getRoute,
    putRoute,
    enqueueOutbox,
    getOutbox,
    pendingOutbox,
    markOutbox,
  });
});

export const layerFile = (filename: string) =>
  Layer.effect(OrchStore, make).pipe(Layer.provide(NodeSqliteClient.layer({ filename })));

export const layerMemory = layerFile(":memory:");

const orchestrationDbPath = (stateDir: string, path: Path.Path) =>
  path.join(stateDir, "fork", "orchestration.sqlite");

/** One constant, so the MCP layer, the routes and the daemons share one store and one connection. */
export const storeLayer = Layer.unwrap(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fileSystem.makeDirectory(path.join(config.stateDir, "fork"), { recursive: true });
    return layerFile(orchestrationDbPath(config.stateDir, path));
  }),
).pipe(Layer.orDie);
