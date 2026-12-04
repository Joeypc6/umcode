import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import { KNOWN_VERSION, layerFile, layerMemory, OrchStale, OrchStore } from "./store.ts";

const inMemory = <A, E>(body: Effect.Effect<A, E, OrchStore>) =>
  body.pipe(Effect.provide(layerMemory));

const reservation = (
  key: string,
  over: Partial<Parameters<OrchStore["Service"]["reserve"]>[0]> = {},
) => ({
  id: `id-${key}`,
  rootThreadId: "root",
  parentThreadId: "root",
  kind: "local_delegate" as const,
  requestKey: key,
  requestNamespace: "ns",
  clientRequestId: key,
  ...over,
});

const tempFile = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-store-" });
  return path.join(directory, "orchestration.sqlite");
});

it.effect("migrates a fresh file to version 3 and reopens it", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
    }).pipe(Effect.provide(layerFile(filename)));
    const seen = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const store = yield* OrchStore;
      const [version] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
      return { version: version?.user_version, mode: yield* store.getMode("root") };
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), NodeSqliteClient.layer({ filename }))),
    );
    expect(seen.version).toBe(KNOWN_VERSION);
    expect(KNOWN_VERSION).toBe(3);
    expect(seen.mode).toMatchObject({ enabled: true, maxDepth: 3, maxActive: 24, revision: 1 });
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("refuses a file from a newer build", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe("CREATE TABLE x (a)");
      yield* sql.unsafe("PRAGMA user_version = 9");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const outcome = yield* Effect.asVoid(OrchStore).pipe(
      Effect.provide(layerFile(filename)),
      Effect.result,
    );
    expect(outcome._tag).toBe("Failure");
    expect(JSON.stringify(outcome)).toContain("newer build");
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("enforces the schema CHECKs", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const bad = (statement: string) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        return yield* sql.unsafe(statement).pipe(Effect.result);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const results = yield* Effect.all([
      bad(
        `INSERT INTO fork_orch_modes (thread_id, enabled, max_depth, source, revision, updated_at) VALUES ('a', 1, 9, 'owner', 1, 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_modes (thread_id, enabled, quiet_after_ms, source, revision, updated_at) VALUES ('b', 1, 10, 'owner', 1, 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, source, created_at) VALUES ('c', 'r', 'r', 65, 'subagent', 'delegate', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, role_slug, source, created_at) VALUES ('d', 'r', 'r', 1, 'subagent', 'reviewer', 'delegate', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, source, created_at) VALUES ('e', 'r', 'r', 1, 'script_worker', 'delegate', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, source, created_at, deleted_at) VALUES ('f', 'r', 'r', 1, 'subagent', 'delegate', 'x', 'y')`,
      ),
      bad(
        `INSERT INTO fork_orch_reservations (id, root_thread_id, parent_thread_id, kind, request_key, state, created_at, updated_at) VALUES ('g', 'r', 'r', 'local_delegate', 'k', 'reserved', 'x', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at) VALUES ('h', 'm', 't', 'unpark', 'd', 't', 'user', 'pending', 'x', 'x', 'x')`,
      ),
    ]);
    expect(results.map((result) => result._tag)).toEqual(Array(8).fill("Failure"));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("rejects a stale mode revision and keeps the first write", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const first = yield* store.putMode("root", { enabled: true, source: "owner" }, 0);
      const stale = yield* store
        .putMode("root", { enabled: false, source: "owner" }, 0)
        .pipe(Effect.flip);
      expect(first.revision).toBe(1);
      expect(stale).toBeInstanceOf(OrchStale);
      expect(stale).toMatchObject({ currentRevision: 1 });
      const next = yield* store.putMode(
        "root",
        { enabled: false, source: "owner", maxDepth: 2 },
        1,
      );
      expect(next).toMatchObject({ enabled: false, maxDepth: 2, revision: 2 });
      expect(next.enabledAt).toBe(first.enabledAt);
    }),
  ),
);

it.effect("keeps role and reservation when a scan upserts a member again", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-1",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        reservationId: "res-1",
        source: "delegate",
      });
      const again = yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 3,
        kind: "subagent",
        source: "boot",
      });
      expect(again).toMatchObject({
        depth: 3,
        taskId: "task-1",
        roleSlug: "reviewer",
        reservationId: "res-1",
        source: "delegate",
      });
    }),
  ),
);

it.effect("soft-deletes a member, ending it and keeping the row", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      const row = yield* store.softDeleteMember("c1", "2026-01-01T00:00:00.000Z");
      expect(row).toMatchObject({
        deletedAt: "2026-01-01T00:00:00.000Z",
        endedAt: "2026-01-01T00:00:00.000Z",
      });
      expect(yield* store.membersOfRoot("root")).toHaveLength(0);
      expect(yield* store.membersOfRoot("root", { includeDeleted: true })).toHaveLength(1);
    }),
  ),
);

it.effect("reserves up to the limit, replays a key and revives a released one", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const a = yield* store.reserve(reservation("a"), 2);
      const replay = yield* store.reserve(reservation("a"), 2);
      yield* store.reserve(reservation("b"), 2);
      const full = yield* store.reserve(reservation("c"), 2);
      expect(a).toMatchObject({ created: true });
      expect(replay).toMatchObject({ created: false });
      expect(full).toBe("full");
      expect(yield* store.activeCount("root")).toBe(2);
      yield* store.releaseReservation("id-a", "refused");
      expect(yield* store.reserve(reservation("a"), 2)).toMatchObject({
        created: true,
        row: { id: "id-a", state: "reserved", releaseReason: null },
      });
    }),
  ),
);

it.effect("counts a bound reservation through its child, not twice", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.reserve(reservation("a"), 5);
      yield* store.bindReservation("id-a", { taskId: "t", childThreadId: "c1" });
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "t",
        source: "delegate",
      });
      expect(yield* store.activeCount("root")).toBe(1);
      yield* store.markEnded("c1", "2026-01-01T00:00:00.000Z");
      yield* store.releaseByChild({ threadId: "c1" }, "terminal");
      expect(yield* store.activeCount("root")).toBe(0);
    }),
  ),
);

it.effect("expires only unbound remote leases", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.reserve(
        reservation("r1", {
          kind: "remote_delegate",
          environmentId: "environment:peer",
          leaseUntil: "2026-01-01T00:00:00.000Z",
        }),
        5,
      );
      yield* store.reserve(
        reservation("r2", {
          kind: "remote_delegate",
          environmentId: "environment:peer",
          leaseUntil: "2026-01-01T00:00:00.000Z",
        }),
        5,
      );
      yield* store.bindReservation("id-r2", { taskId: "t" });
      expect(yield* store.expireLeases("2026-06-01T00:00:00.000Z")).toEqual(["root"]);
      expect((yield* store.getReservation("id-r1"))?.releaseReason).toBe("lease_expired");
      expect((yield* store.getReservation("id-r2"))?.state).toBe("bound");
    }),
  ),
);

it.effect("dedupes an outbox note by its key and marks delivery", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const input = {
        commandId: "cmd-1",
        messageId: "msg-1",
        threadId: "owner",
        kind: "ancestor_cancel" as const,
        dedupeKey: "ancestor_cancel:t",
        text: "note",
        createdBy: "agent" as const,
      };
      const first = yield* store.enqueueOutbox(input);
      const second = yield* store.enqueueOutbox({
        ...input,
        commandId: "cmd-2",
        messageId: "msg-2",
      });
      expect(second.commandId).toBe(first.commandId);
      yield* store.markOutbox("cmd-1", { _tag: "Sent", delivery: "queued" });
      expect(yield* store.pendingOutbox("2999-01-01T00:00:00.000Z", 10)).toHaveLength(0);
    }),
  ),
);
