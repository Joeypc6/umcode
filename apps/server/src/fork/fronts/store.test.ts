import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../../config.ts";
import * as Store from "./store.ts";

const THREAD = "thread-a";

const front = (id: string, over: Partial<Store.FrontUpsert> = {}): Store.FrontUpsert => ({
  id,
  title: `Title ${id}`,
  state: "parked",
  why: "because",
  unparkCondition: "when ready",
  ref: undefined,
  ...over,
});

const tempFile = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-fronts-test-" });
  return path.join(directory, "fronts.sqlite");
});

const withFile = <A, E>(
  filename: string,
  body: Effect.Effect<A, E, Store.FrontsStore | SqlClient.SqlClient>,
) =>
  body.pipe(
    Effect.provide(
      Layer.mergeAll(Store.layerFile(filename)).pipe(
        Layer.provideMerge(NodeSqliteClient.layer({ filename })),
      ),
    ),
  );

it.layer(NodeServices.layer)("FrontsStore", (it) => {
  it.effect("migrates once and sets user_version", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const filename = yield* tempFile;
        yield* Effect.scoped(Layer.build(Store.layerFile(filename)));
        yield* Effect.scoped(Layer.build(Store.layerFile(filename)));
        yield* withFile(
          filename,
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const [version] = yield* sql.unsafe<{ user_version: number }>("PRAGMA user_version");
            expect(version?.user_version).toBe(1);
            const tables = yield* sql.unsafe<{ name: string }>(
              "SELECT name FROM sqlite_master WHERE name LIKE 'fork_fronts%' AND type = 'table'",
            );
            expect(tables.map((table) => table.name).sort()).toEqual([
              "fork_fronts",
              "fork_fronts_notify",
              "fork_fronts_threads",
            ]);
          }),
        );
      }),
    ),
  );

  it.effect("two builds racing on one file both succeed", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const filename = yield* tempFile;
        yield* Effect.all(
          [
            Effect.scoped(Layer.build(Store.layerFile(filename))),
            Effect.scoped(Layer.build(Store.layerFile(filename))),
          ],
          { concurrency: 2 },
        );
        yield* withFile(
          filename,
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const [version] = yield* sql.unsafe<{ user_version: number }>("PRAGMA user_version");
            expect(version?.user_version).toBe(1);
          }),
        );
      }),
    ),
  );

  it.effect("refuses a file from a newer build", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const filename = yield* tempFile;
        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* sql.unsafe("PRAGMA user_version = 99");
        }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
        const error = yield* Effect.flip(Effect.scoped(Layer.build(Store.layerFile(filename))));
        expect(error).toMatchObject({
          _tag: "FrontsStoreError",
          message: expect.stringContaining("newer build"),
        });
      }),
    ),
  );

  it.effect("inserts, updates, revives and bumps revisions", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const first = yield* store.upsert(THREAD, front("a"));
      expect(first.revision).toBe(1);
      expect((yield* store.list(THREAD)).revision).toBe(1);
      const second = yield* store.upsert(THREAD, front("a", { title: "Changed" }));
      expect(second).toMatchObject({ revision: 2, title: "Changed", createdAt: first.createdAt });
      expect((yield* store.list(THREAD)).revision).toBe(2);
      expect(yield* store.retireByAgent(THREAD, "a", "done")).toMatchObject({ revision: 3 });
      expect((yield* store.list(THREAD)).items).toEqual([]);
      expect(yield* store.retireByAgent(THREAD, "a", null)).toBeNull();
      expect(yield* store.retireByAgent(THREAD, "missing", null)).toBeNull();
      const revived = yield* store.upsert(THREAD, front("a"));
      expect(revived).toMatchObject({ revision: 4, createdAt: first.createdAt });
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("sorts needs_owner first and keeps threads apart", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      yield* store.upsert(THREAD, front("p"));
      yield* store.upsert(THREAD, front("n", { state: "needs_owner" }));
      yield* store.upsert("thread-b", front("other"));
      expect((yield* store.list(THREAD)).items.map((item) => item.id)).toEqual(["n", "p"]);
      expect((yield* store.list("thread-b")).items.map((item) => item.id)).toEqual(["other"]);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("caps open fronts at 50 for inserts and revivals but not for updates", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      for (let index = 0; index < 50; index++) yield* store.upsert(THREAD, front(`f${index}`));
      expect(yield* Effect.flip(store.upsert(THREAD, front("extra")))).toMatchObject({
        _tag: "FrontsLimitError",
        limit: 50,
      });
      yield* store.upsert(THREAD, front("f0", { title: "Edited" }));
      yield* store.retireByAgent(THREAD, "f1", null);
      yield* store.upsert(THREAD, front("extra"));
      expect(yield* Effect.flip(store.upsert(THREAD, front("f1")))).toMatchObject({
        _tag: "FrontsLimitError",
      });
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("two connections racing at 49 open fronts admit exactly one insert", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const filename = yield* tempFile;
        const first = yield* Layer.build(Store.layerFile(filename)).pipe(
          Effect.map((context) => Effect.provide(Effect.service(Store.FrontsStore), context)),
        );
        const second = yield* Layer.build(Store.layerFile(filename)).pipe(
          Effect.map((context) => Effect.provide(Effect.service(Store.FrontsStore), context)),
        );
        const storeA = yield* first;
        const storeB = yield* second;
        for (let index = 0; index < 49; index++) yield* storeA.upsert(THREAD, front(`f${index}`));
        const results = yield* Effect.all(
          [
            Effect.result(storeA.upsert(THREAD, front("race-a"))),
            Effect.result(storeB.upsert(THREAD, front("race-b"))),
          ],
          { concurrency: 2 },
        );
        expect(results.filter((result) => result._tag === "Success")).toHaveLength(1);
        expect((yield* storeA.list(THREAD)).items).toHaveLength(50);
      }),
    ),
  );

  it.effect("owner actions check the revision and replay safely", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const item = yield* store.upsert(THREAD, front("a"));
      const retired = yield* store.ownerAction(THREAD, "a", item.revision, { _tag: "Retire" });
      expect(retired).toMatchObject({ replayed: false, notify: null });
      expect(retired.item.revision).toBe(item.revision + 1);
      const revision = (yield* store.list(THREAD)).revision;
      const again = yield* store.ownerAction(THREAD, "a", item.revision, { _tag: "Retire" });
      expect(again.replayed).toBe(true);
      expect((yield* store.list(THREAD)).revision).toBe(revision);
      expect(
        yield* Effect.flip(store.ownerAction(THREAD, "a", 99, { _tag: "Retire" })),
      ).toMatchObject({ _tag: "FrontStale", currentRevision: item.revision + 1 });
      expect(
        yield* Effect.flip(store.ownerAction(THREAD, "nope", 1, { _tag: "Retire" })),
      ).toMatchObject({ _tag: "FrontNotFound" });
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("concurrent identical clicks retire once and replay once", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const item = yield* store.upsert(THREAD, front("a"));
      const results = yield* Effect.all(
        [
          store.ownerAction(THREAD, "a", item.revision, { _tag: "Retire" }),
          store.ownerAction(THREAD, "a", item.revision, { _tag: "Retire" }),
        ],
        { concurrency: 2 },
      );
      expect(results.map((result) => result.replayed).sort()).toEqual([false, true]);
      expect(results.every((result) => result.item.revision === item.revision + 1)).toBe(true);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("a revival abandons the pending note and makes the old click stale", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const item = yield* store.upsert(THREAD, front("a"));
      const unparked = yield* store.ownerAction(THREAD, "a", item.revision, {
        _tag: "Unpark",
        notify: true,
      });
      expect(unparked.notify).toMatchObject({ state: "pending", fromRevision: item.revision });
      expect((yield* store.list(THREAD)).undelivered).toHaveLength(1);
      const revived = yield* store.upsert(THREAD, front("a"));
      expect(revived.revision).toBe(item.revision + 2);
      expect(
        yield* Effect.flip(
          store.ownerAction(THREAD, "a", item.revision, { _tag: "Unpark", notify: true }),
        ),
      ).toMatchObject({ _tag: "FrontStale", currentRevision: item.revision + 2 });
      expect((yield* store.list(THREAD)).undelivered).toEqual([]);
      expect(yield* store.pendingNotifies()).toEqual([]);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("an agent edit makes the owner click stale and writes nothing", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const item = yield* store.upsert(THREAD, front("a"));
      yield* store.upsert(THREAD, front("a", { why: "new reason" }));
      expect(
        yield* Effect.flip(
          store.ownerAction(THREAD, "a", item.revision, { _tag: "Unpark", notify: true }),
        ),
      ).toMatchObject({ _tag: "FrontStale", currentRevision: item.revision + 1 });
      const snapshot = yield* store.list(THREAD);
      expect(snapshot.items).toHaveLength(1);
      expect(snapshot.undelivered).toEqual([]);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("markNotify records outcomes and leaves settled rows alone", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const item = yield* store.upsert(THREAD, front("a"));
      const { notify } = yield* store.ownerAction(THREAD, "a", item.revision, {
        _tag: "Unpark",
        notify: true,
      });
      const commandId = notify!.commandId;
      expect(yield* store.markNotify(commandId, { _tag: "Failed", error: "boom" })).toMatchObject({
        state: "pending",
        attempts: 1,
        lastError: "boom",
      });
      expect(
        yield* store.markNotify(commandId, { _tag: "Sent", delivery: "queued" }),
      ).toMatchObject({ state: "sent", delivery: "queued" });
      expect(
        yield* store.markNotify(commandId, { _tag: "Abandoned", reason: "late" }),
      ).toMatchObject({ state: "sent" });
      expect(yield* store.markNotify("unknown", { _tag: "Failed", error: "x" })).toBeNull();
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("changes emit the current revision, then the newest committed write", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      yield* store.upsert(THREAD, front("a"));
      const fiber = yield* store.changes(THREAD).pipe(
        Stream.takeUntil((revision) => revision >= 3),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* store.upsert(THREAD, front("b"));
      yield* store.upsert(THREAD, front("c"));
      const seen = [...(yield* Fiber.join(fiber))];
      expect(seen[0]).toBe(1);
      expect(seen.at(-1)).toBe(3);
      expect(seen).toEqual([...seen].sort((left, right) => left - right));
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("a stalled reader keeps only the newest revision and never sees other threads", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      yield* store.upsert(THREAD, front("a"));
      const seen: Array<number> = [];
      const stalled = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const caughtUp = yield* Deferred.make<void>();
      const fiber = yield* store.changes(THREAD).pipe(
        Stream.runForEach((revision) =>
          Effect.gen(function* () {
            seen.push(revision);
            if (revision === 1) {
              yield* Deferred.succeed(stalled, undefined);
              yield* Deferred.await(release);
            }
            if (revision === 21) yield* Deferred.succeed(caughtUp, undefined);
          }),
        ),
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(stalled);
      for (let index = 0; index < 20; index++) yield* store.upsert("other-thread", front("x"));
      for (let index = 0; index < 20; index++) {
        yield* store.upsert(THREAD, front("a", { why: `edit ${index}` }));
      }
      yield* Deferred.succeed(release, undefined);
      yield* Deferred.await(caughtUp);
      expect(seen).toEqual([1, 21]);
      yield* Fiber.interrupt(fiber);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("drops the subscriber when the reader goes away", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const first = yield* Deferred.make<void>();
      const fiber = yield* store.changes(THREAD).pipe(
        Stream.runForEach(() => Deferred.succeed(first, undefined)),
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      expect(yield* store.subscriberCount(THREAD)).toBe(1);
      yield* Fiber.interrupt(fiber);
      expect(yield* store.subscriberCount(THREAD)).toBe(0);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("drops the subscriber when interrupted immediately during setup", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      for (let index = 0; index < 10; index++) {
        const fiber = yield* store
          .changes(THREAD)
          .pipe(Stream.runDrain, Effect.forkChild({ startImmediately: true }));
        yield* Fiber.interrupt(fiber);
      }
      expect(yield* store.subscriberCount(THREAD)).toBe(0);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("keeps the highest revision monotonic under concurrent commits", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      yield* store.upsert(THREAD, front("a"));
      const seen: Array<number> = [];
      const stalled = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const done = yield* Deferred.make<void>();
      const fiber = yield* store.changes(THREAD).pipe(
        Stream.runForEach((revision) =>
          Effect.gen(function* () {
            seen.push(revision);
            if (revision === 1) {
              yield* Deferred.succeed(stalled, undefined);
              yield* Deferred.await(release);
            }
            if (revision === 11) yield* Deferred.succeed(done, undefined);
          }),
        ),
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(stalled);
      yield* Effect.all(
        Array.from({ length: 10 }, (_, index) =>
          store.upsert(THREAD, front(`c${index}`, { why: `concurrent ${index}` })),
        ),
        { concurrency: "unbounded" },
      );
      yield* Deferred.succeed(release, undefined);
      yield* Deferred.await(done);
      expect(seen).toEqual([1, 11]);
      yield* Fiber.interrupt(fiber);
      expect(yield* store.subscriberCount(THREAD)).toBe(0);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("announces a revision only once the committed row can be read", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      const readable: Array<boolean> = [];
      const done = yield* Deferred.make<void>();
      const reader = yield* store.changes(THREAD).pipe(
        Stream.runForEach((revision) =>
          store.list(THREAD).pipe(
            Effect.flatMap((snapshot) =>
              Effect.suspend(() => {
                readable.push(snapshot.revision >= revision);
                return revision >= 3 ? Deferred.succeed(done, undefined) : Effect.void;
              }),
            ),
          ),
        ),
        Effect.forkChild({ startImmediately: true }),
      );
      yield* store.upsert(THREAD, front("a"));
      yield* store.upsert(THREAD, front("b"));
      yield* store.upsert(THREAD, front("c"));
      yield* Deferred.await(done);
      expect(readable.length).toBeGreaterThan(0);
      expect(readable.every(Boolean)).toBe(true);
      yield* Fiber.interrupt(reader);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("a write rolled back by the cap publishes nothing", () =>
    Effect.gen(function* () {
      const store = yield* Store.FrontsStore;
      for (let index = 0; index < 50; index++) yield* store.upsert(THREAD, front(`f${index}`));
      const before = (yield* store.list(THREAD)).revision;
      const fiber = yield* store
        .changes(THREAD)
        .pipe(Stream.take(2), Stream.runCollect, Effect.forkChild({ startImmediately: true }));
      yield* Effect.flip(store.upsert(THREAD, front("extra")));
      yield* store.upsert(THREAD, front("f0", { why: "edit" }));
      expect([...(yield* Fiber.join(fiber))]).toEqual([before, before + 1]);
    }).pipe(Effect.provide(Store.layerMemory)),
  );

  it.effect("keeps its tables out of an upstream database and files under stateDir/fork", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const config = yield* ServerConfig.ServerConfig;
        yield* Layer.build(Store.storeLayer);
        expect(yield* fileSystem.exists(path.join(config.stateDir, "fork", "fronts.sqlite"))).toBe(
          false,
        );
        expect(
          yield* fileSystem.exists(path.join(config.stateDir, "fork", "orchestration.sqlite")),
        ).toBe(true);
        const upstreamTables = yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          return yield* sql.unsafe<{ name: string }>(
            "SELECT name FROM sqlite_master WHERE name LIKE 'fork_%'",
          );
        }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" })));
        expect(upstreamTables).toEqual([]);
      }).pipe(
        Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fork-fronts-config-" })),
      ),
    ),
  );
});
