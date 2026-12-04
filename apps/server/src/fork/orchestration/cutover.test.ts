import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as Legacy from "../fronts/legacyStore.ts";
import { FrontsStore } from "../fronts/frontsStore.ts";
import { archivePath, FRONTS_IMPORTED_KEY } from "./cutover.ts";
import { makeFrontsFacade } from "./frontsFacade.ts";
import { deliver } from "./outbox.ts";
import { Phase3World } from "./phase3.testkit.ts";
import { layerFile, OrchStore } from "./store.ts";

const T = "thread:cutover";

const front = (id: string) => ({
  id,
  title: `Title ${id}`,
  state: "parked" as const,
  why: "why",
  unparkCondition: "when ready",
  ref: id === "a" ? "https://example.test/a" : undefined,
});

/** A legacy file with open, agent-retired, owner-retired and owner-unparked fronts and pending, sent and abandoned notes. */
const writeFixture = (filename: string) =>
  Effect.gen(function* () {
    const legacy = Context.get(yield* Layer.build(Legacy.layerFile(filename)), FrontsStore);
    for (const id of ["a", "b", "c", "d", "e", "f"]) yield* legacy.upsert(T, front(id));
    yield* legacy.retireByAgent(T, "b", "shipped");
    yield* legacy.ownerAction(T, "c", 1, { _tag: "Retire" });
    yield* legacy.ownerAction(T, "d", 1, { _tag: "Unpark", notify: true });
    const sent = yield* legacy.ownerAction(T, "e", 1, { _tag: "Unpark", notify: true });
    yield* legacy.markNotify(sent.notify!.commandId, { _tag: "Sent", delivery: "queued" });
    const abandoned = yield* legacy.ownerAction(T, "f", 1, { _tag: "Unpark", notify: true });
    yield* legacy.markNotify(abandoned.notify!.commandId, {
      _tag: "Abandoned",
      reason: "thread is gone",
    });
    return (yield* legacy.list(T)).revision;
  }).pipe(Effect.scoped);

const paths = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-cutover-" });
  return {
    fileSystem,
    directory,
    fronts: path.join(directory, "fronts.sqlite"),
    orchestration: path.join(directory, "orchestration.sqlite"),
  };
});

const open = (where: {
  readonly fileSystem: FileSystem.FileSystem;
  readonly fronts: string;
  readonly orchestration: string;
}) =>
  layerFile(where.orchestration, {
    legacyFronts: { path: where.fronts, fileSystem: where.fileSystem },
  });

it.effect("imports every front and note, keeps revisions and retires the old file", () =>
  Effect.gen(function* () {
    const where = yield* paths;
    const legacyRevision = yield* writeFixture(where.fronts);
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const rows = yield* store.todos.list(T, false);
      const byId = new Map(rows.map((row) => [row.id, row] as const));
      expect(byId.get("a")).toMatchObject({
        status: "pending",
        frontState: "parked",
        ref: "https://example.test/a",
        revision: 1,
      });
      expect(byId.get("b")).toMatchObject({
        status: "done",
        closedBy: "agent",
        closeReason: "shipped",
        lastFrontState: "parked",
      });
      expect(byId.get("c")).toMatchObject({
        status: "dropped",
        closedBy: "owner",
        closeReason: "retired",
        revision: 2,
      });
      expect(byId.get("d")).toMatchObject({
        status: "dropped",
        closedBy: "owner",
        closeReason: "unparked",
        revision: 2,
      });
      const notes = yield* store.pendingOutbox("9999", 100);
      expect(notes.map((note) => note.commandId)).toEqual([`fork-fronts-unpark:${T}:d:1`]);
      expect(notes[0]).toMatchObject({
        messageId: `fork-fronts-unpark-message:${T}:d:1`,
        kind: "unpark",
        subjectId: "d",
        fromRevision: 1,
        title: "Title d",
        createdBy: "user",
        dedupeKey: `unpark:${T}:d:1`,
      });
      expect((yield* store.getOutbox(`fork-fronts-unpark:${T}:e:1`))?.state).toBe("sent");
      expect((yield* store.getOutbox(`fork-fronts-unpark:${T}:f:1`))?.state).toBe("abandoned");
      expect(yield* store.threadRevision(T)).toBe(legacyRevision);
      expect(yield* store.getMeta(FRONTS_IMPORTED_KEY)).not.toBeNull();
      const facade = yield* makeFrontsFacade;
      expect((yield* facade.list(T)).revision).toBe(legacyRevision);
      yield* facade.upsert(T, front("g"));
      expect((yield* facade.list(T)).revision).toBe(legacyRevision + 1);
    }).pipe(Effect.provide(open(where)));
    expect(yield* where.fileSystem.exists(where.fronts)).toBe(false);
    const left = yield* where.fileSystem.readDirectory(where.directory);
    expect(left.some((name) => name.startsWith("fronts.sqlite.imported-"))).toBe(true);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("owner Retire and Unpark repeated after the cutover replay without a new note", () =>
  Effect.gen(function* () {
    const where = yield* paths;
    yield* writeFixture(where.fronts);
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const facade = yield* makeFrontsFacade;
      const before = (yield* store.pendingOutbox("9999", 100)).length;
      const retire = yield* facade.ownerAction(T, "c", 1, { _tag: "Retire" });
      expect(retire).toMatchObject({ replayed: true, notify: null });
      const unpark = yield* facade.ownerAction(T, "d", 1, { _tag: "Unpark", notify: true });
      expect(unpark).toMatchObject({
        replayed: true,
        notify: { commandId: `fork-fronts-unpark:${T}:d:1`, state: "pending" },
      });
      expect((yield* store.pendingOutbox("9999", 100)).length).toBe(before);
      const fresh = yield* facade.ownerAction(T, "a", 1, { _tag: "Retire" });
      expect(fresh.replayed).toBe(false);
      expect((yield* facade.ownerAction(T, "a", 1, { _tag: "Retire" })).replayed).toBe(true);
    }).pipe(Effect.provide(open(where)));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("a crash between commit and rename only renames on the next boot", () =>
  Effect.gen(function* () {
    const where = yield* paths;
    yield* writeFixture(where.fronts);
    yield* Effect.scoped(Layer.build(open(where)));
    const imported = (yield* where.fileSystem.readDirectory(where.directory)).find(
      (name) =>
        name.startsWith("fronts.sqlite.imported-") &&
        !name.endsWith("-wal") &&
        !name.endsWith("-shm"),
    )!;
    yield* where.fileSystem.copyFile(`${where.directory}/${imported}`, where.fronts);
    yield* Effect.gen(function* () {
      const legacy = Context.get(yield* Layer.build(Legacy.layerFile(where.fronts)), FrontsStore);
      yield* legacy.upsert(T, front("late"));
    }).pipe(Effect.scoped);
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      expect(yield* store.todos.get(T, "late")).toBeNull();
      expect((yield* store.todos.list(T, false)).length).toBe(6);
    }).pipe(Effect.provide(open(where)));
    expect(yield* where.fileSystem.exists(where.fronts)).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("a crash after fronts.sqlite moved still retires its WAL and SHM on the next boot", () =>
  Effect.gen(function* () {
    const where = yield* paths;
    yield* writeFixture(where.fronts);
    const importedAt = yield* Effect.gen(function* () {
      return (yield* (yield* OrchStore).getMeta(FRONTS_IMPORTED_KEY))!;
    }).pipe(Effect.provide(open(where)));
    const archive = archivePath(where.fronts, importedAt);
    expect(yield* where.fileSystem.exists(archive)).toBe(true);
    for (const extension of ["-wal", "-shm"]) {
      yield* where.fileSystem.remove(`${archive}${extension}`).pipe(Effect.ignore);
      yield* where.fileSystem.writeFileString(`${where.fronts}${extension}`, `left${extension}`);
    }
    yield* Effect.scoped(Layer.build(open(where)));
    for (const extension of ["-wal", "-shm"]) {
      expect(yield* where.fileSystem.exists(`${where.fronts}${extension}`)).toBe(false);
      expect(yield* where.fileSystem.readFileString(`${archive}${extension}`)).toBe(
        `left${extension}`,
      );
    }
    expect(yield* where.fileSystem.exists(archive)).toBe(true);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("a fresh install without fronts.sqlite migrates cleanly", () =>
  Effect.gen(function* () {
    const where = yield* paths;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      expect(yield* store.todos.list(T)).toEqual([]);
      expect(yield* store.getMeta(FRONTS_IMPORTED_KEY)).not.toBeNull();
    }).pipe(Effect.provide(open(where)));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "an imported pending note is delivered once with its ids; a sent note is never re-sent",
  () =>
    Effect.gen(function* () {
      const where = yield* paths;
      yield* writeFixture(where.fronts);
      const world = new Phase3World().thread(T);
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const [row] = yield* store.pendingOutbox("9999", 10);
        const both = yield* Effect.all([deliver(row!), deliver(row!)], { concurrency: 2 });
        expect(both.map((result) => result?.state)).toEqual(["sent", "sent"]);
        expect(world.sent).toEqual([
          {
            threadId: T,
            text: row!.text,
            commandId: `fork-fronts-unpark:${T}:d:1`,
            messageId: `fork-fronts-unpark-message:${T}:d:1`,
          },
        ]);
        expect((yield* deliver(row!))?.state).toBe("sent");
        const sent = yield* store.getOutbox(`fork-fronts-unpark:${T}:e:1`);
        yield* deliver(sent!);
        expect(world.sent).toHaveLength(1);
      }).pipe(Effect.provide(Layer.mergeAll(open(where), world.layer)));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "a revival that holds the todo lock during a send abandons the note before it goes out",
  () =>
    Effect.gen(function* () {
      const where = yield* paths;
      yield* writeFixture(where.fronts);
      const world = new Phase3World().thread(T);
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const [row] = yield* store.pendingOutbox("9999", 10);
        const entered = yield* Deferred.make<void>();
        const gate = yield* Deferred.make<void>();
        const revival = yield* store
          .withTodoLock(
            T,
            "d",
            Deferred.succeed(entered, undefined).pipe(
              Effect.andThen(Deferred.await(gate)),
              Effect.andThen(store.todos.abandonUnpark(T, "d", "revived by the agent")),
            ),
          )
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(entered);
        const send = yield* deliver(row!).pipe(Effect.forkChild({ startImmediately: true }));
        yield* Effect.yieldNow;
        yield* Deferred.succeed(gate, undefined);
        yield* Fiber.join(revival);
        const result = yield* Fiber.join(send);
        expect(result?.state).toBe("abandoned");
        expect(world.sent).toEqual([]);
      }).pipe(Effect.provide(Layer.mergeAll(open(where), world.layer)));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
