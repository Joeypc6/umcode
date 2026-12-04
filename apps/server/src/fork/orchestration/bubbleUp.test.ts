import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { WorkflowsJobStore } from "../workflows/store.ts";
import { bubbledKey, reconcile } from "./bubbleUp.ts";
import { putMember } from "./membershipCache.ts";
import { endMember, member, Phase3World, seedTodos } from "./phase3.testkit.ts";
import { layerMemory, OrchStore, OrchStoreError } from "./store.ts";
import { statusNoteFor } from "./status.ts";
import { layerWithRoots } from "./testkit.ts";
import { isOpenTodo } from "./todoStore.ts";
import { afterAgentWrite, logTodo, upsertTodo } from "./todos.ts";

const ROOT = "thread:bub-root";
const CHILD = "thread:bub-child";
const OTHER = "thread:bub-other";
const GRAND = "thread:bub-grand";

const provide = (world: Phase3World, base: typeof layerMemory = layerMemory) =>
  Effect.provide(Layer.mergeAll(layerWithRoots([ROOT], base), world.layer));

const openOn = (threadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    return (yield* store.todos.list(threadId)).filter(isOpenTodo);
  });

const pendingNotes = Effect.gen(function* () {
  const store = yield* OrchStore;
  return yield* store.pendingOutbox("9999", 100);
});

const ended = (
  world: Phase3World,
  threadId: string,
  taskId: string,
  over: { result?: string | null; wake?: string } = {},
) =>
  world.idle(threadId).task(ROOT, {
    id: taskId,
    childThreadId: threadId,
    status: "completed",
    result: "did it",
    ...over,
  });

it.effect(
  "fires once per terminal episode, never while the child is live, and without waiting for member.endedAt",
  () => {
    const world = new Phase3World()
      .idle(ROOT)
      .idle(CHILD)
      .run(CHILD, { id: "run-c", ordinal: 1, status: "running" })
      .task(ROOT, { id: "task-c", childThreadId: CHILD, status: "running" })
      .task(CHILD, { id: "task-g", childThreadId: GRAND, status: "running" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(GRAND, CHILD, ROOT, { taskId: "task-g" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* upsertTodo(store, CHILD, { id: "b", title: "B" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.task(ROOT, { id: "task-c", childThreadId: CHILD, status: "completed", result: "done" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.run(CHILD, { id: "run-c", ordinal: 1, status: "completed" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.task(CHILD, { id: "task-g", childThreadId: GRAND, status: "completed" });
      expect((yield* store.getMember(CHILD))?.endedAt).toBeNull();
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({
        episode: `${CHILD}:task-c`,
        moved: 2,
        stayed: 0,
        silentExit: false,
      });
      expect(
        (yield* openOn(ROOT)).map((row) => [row.id, row.ownerThreadId, row.originThreadId]),
      ).toEqual([
        ["a", null, CHILD],
        ["b", null, CHILD],
      ]);
      expect((yield* openOn(ROOT))[0]!.journal.at(-1)?.text).toBe(
        `handed up from thread ${CHILD}: child ended completed`,
      );
      expect(yield* openOn(CHILD)).toEqual([]);
      expect(yield* store.getMeta(bubbledKey(`${CHILD}:task-c`))).not.toBeNull();
      expect(world.sent.filter((note) => note.threadId === ROOT)).toHaveLength(1);
      expect(yield* reconcile(ROOT)).toEqual([]);
      expect(world.sent).toHaveLength(1);
    }).pipe(provide(world));
  },
);

it.effect("a held queued run or an open script job holds the episode back", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c");
  world.run(CHILD, { id: "run-1", ordinal: 1, status: "completed" });
  world.run(CHILD, { id: "run-2", ordinal: 2, status: "queued", queueHeld: true });
  const openJobs: Array<unknown> = [{ runId: "run-1" }];
  const jobs = Layer.mock(WorkflowsJobStore)({
    openJobsByCallerThread: () => Effect.succeed(openJobs as never),
  });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
    yield* endMember(CHILD);
    expect(yield* reconcile(ROOT)).toEqual([]);
    world.run(CHILD, { id: "run-2", ordinal: 2, status: "cancelled" });
    expect(yield* reconcile(ROOT)).toEqual([]);
    openJobs.length = 0;
    expect(yield* reconcile(ROOT)).toHaveLength(1);
  }).pipe(provide(world), Effect.provide(jobs));
});

it.effect(
  "renames colliding ids and makes one todo per watched PR across children and passes",
  () => {
    const pr = { url: "https://github.test/o/r/pull/7", number: 7, watch: {} } as never;
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c").thread(CHILD, { pullRequests: [pr] });
    ended(world, OTHER, "task-o").thread(OTHER, { pullRequests: [pr] });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(OTHER, ROOT, ROOT, { taskId: "task-o" });
      yield* upsertTodo(store, ROOT, { id: "a", title: "Parent A" });
      yield* upsertTodo(store, ROOT, { id: "thread-bub-child-a", title: "Taken" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "Child A" });
      yield* endMember(CHILD);
      yield* endMember(OTHER);
      yield* reconcile(ROOT);
      yield* reconcile(ROOT);
      const ids = (yield* openOn(ROOT)).map((row) => row.id);
      expect(ids).toContain("thread-bub-child-a-2");
      expect((yield* store.todos.get(ROOT, "thread-bub-child-a-2"))?.title).toBe("Child A");
      const prTodos = (yield* openOn(ROOT)).filter(
        (row) => row.ref === "https://github.test/o/r/pull/7",
      );
      expect(prTodos).toHaveLength(1);
      expect(prTodos[0]!.title).toMatch(
        /^Watch PR #7 \(was watched by thread thread:bub-(child|other)\)$/,
      );
    }).pipe(provide(world));
  },
);

it.effect(
  "p = 150, n = 80 moves 49 plus one overflow todo; a real second episode on the reused child updates that todo",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* seedTodos(ROOT, 150, "p");
      yield* seedTodos(CHILD, 80, "c");
      yield* endMember(CHILD);
      const [first] = yield* reconcile(ROOT);
      expect(first).toMatchObject({ moved: 49, stayed: 31 });
      expect(yield* openOn(ROOT)).toHaveLength(200);
      const overflow = yield* store.todos.get(ROOT, "handed-up-thread-bub-child");
      expect(overflow).toMatchObject({
        title: `31 more open todos from thread ${CHILD}`,
        ref: `thread ${CHILD}`,
        handedUpFrom: CHILD,
      });
      const stayed = yield* openOn(CHILD);
      expect(stayed).toHaveLength(31);
      expect(stayed.every((row) => row.handedUpFrom === ROOT)).toBe(true);
      for (let n = 1; n <= 10; n++) {
        const row = (yield* store.todos.get(ROOT, `p-${n}`))!;
        yield* store.todos.write({
          ...row,
          status: "done",
          closedAt: row.updatedAt,
          closedBy: "agent",
        });
      }
      world.task(ROOT, { id: "task-c2", childThreadId: CHILD, status: "running" });
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c2" });
      expect(yield* store.getMember(CHILD)).toMatchObject({ taskId: "task-c2", endedAt: null });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.task(ROOT, {
        id: "task-c2",
        childThreadId: CHILD,
        status: "completed",
        result: "again",
      });
      const [second] = yield* reconcile(ROOT);
      expect(second).toMatchObject({ episode: `${CHILD}:task-c2`, moved: 10, stayed: 21 });
      expect(yield* openOn(ROOT)).toHaveLength(200);
      expect((yield* openOn(ROOT)).filter((row) => row.id.startsWith("handed-up-"))).toHaveLength(
        1,
      );
      expect((yield* store.todos.get(ROOT, "handed-up-thread-bub-child"))?.title).toBe(
        `21 more open todos from thread ${CHILD}`,
      );
    }).pipe(provide(world));
  },
);

it.effect(
  "a child todo that owns the generated overflow id moves under a fresh id and nothing is lost",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* seedTodos(ROOT, 198, "p");
      yield* upsertTodo(store, CHILD, { id: "handed-up-thread-bub-child", title: "Collide" });
      yield* upsertTodo(store, CHILD, { id: "x", title: "X" });
      yield* upsertTodo(store, CHILD, { id: "y", title: "Y" });
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({ moved: 1, stayed: 2 });
      const parent = yield* openOn(ROOT);
      expect(parent).toHaveLength(200);
      const moved = parent.find((row) => row.title === "Collide");
      const overflow = parent.find((row) => row.handedUpFrom === CHILD);
      expect(moved).toBeDefined();
      expect(overflow?.title).toBe(`2 more open todos from thread ${CHILD}`);
      expect(moved!.id).not.toBe(overflow!.id);
      expect((yield* openOn(CHILD)).map((row) => row.title)).toEqual(["X", "Y"]);
    }).pipe(provide(world));
  },
);

it.effect("a parent at 50 fronts never takes a 51st; the front stays on the child", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c");
  const front = { state: "parked" as const, why: "w", unparkCondition: "u" };
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    for (let n = 1; n <= 50; n++)
      yield* upsertTodo(store, ROOT, { id: `f-${n}`, title: `F ${n}`, front });
    yield* upsertTodo(store, CHILD, { id: "cf", title: "Child front", front });
    yield* upsertTodo(store, CHILD, { id: "cp", title: "Child plain" });
    const [result] = yield* reconcile(ROOT);
    expect(result).toMatchObject({ moved: 1, stayed: 1 });
    expect((yield* store.todos.openCounts(ROOT)).fronts).toBe(50);
    expect((yield* openOn(ROOT)).map((row) => row.title)).toContain("Child plain");
    const stayed = yield* openOn(CHILD);
    expect(stayed.map((row) => [row.title, row.frontState, row.handedUpFrom])).toEqual([
      ["Child front", "parked", ROOT],
    ]);
    expect((yield* openOn(ROOT)).find((row) => row.handedUpFrom === CHILD)?.title).toBe(
      `1 more open todos from thread ${CHILD}`,
    );
  }).pipe(provide(world));
});

it.effect(
  "p = 199 moves nothing and carries the count in the note; p = 199, n = 1 moves it",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    world.task(ROOT, { id: "task-o", childThreadId: OTHER, status: "running" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(OTHER, ROOT, ROOT, { taskId: "task-o" });
      yield* seedTodos(ROOT, 199, "p");
      yield* seedTodos(CHILD, 5, "c");
      yield* seedTodos(OTHER, 1, "o");
      yield* endMember(CHILD);
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({ moved: 0, stayed: 5 });
      expect(yield* openOn(ROOT)).toHaveLength(199);
      expect(yield* store.todos.get(ROOT, "handed-up-thread-bub-child")).toBeNull();
      expect((yield* pendingNotes).length + world.sent.length).toBeGreaterThan(0);
      expect(world.sent.at(-1)?.text).toContain("5 more stay on its list");
      ended(world, OTHER, "task-o");
      const [single] = yield* reconcile(ROOT);
      expect(single).toMatchObject({ moved: 1, stayed: 0 });
      expect(yield* openOn(ROOT)).toHaveLength(200);
    }).pipe(provide(world));
  },
);

it.effect("a crash mid-episode leaves all or nothing", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c");
  const failing = Layer.effect(
    OrchStore,
    Effect.map(OrchStore, (inner) =>
      OrchStore.of({
        ...inner,
        setMeta: (key, value) =>
          key.startsWith("bubbled:")
            ? Effect.fail(new OrchStoreError({ message: "disk full" }))
            : inner.setMeta(key, value),
      }),
    ),
  ).pipe(Layer.provide(layerMemory));
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
    yield* endMember(CHILD);
    expect(yield* reconcile(ROOT)).toEqual([]);
    expect((yield* openOn(CHILD)).map((row) => row.id)).toEqual(["a"]);
    expect(yield* openOn(ROOT)).toEqual([]);
    expect(yield* pendingNotes).toEqual([]);
    expect(world.sent).toEqual([]);
  }).pipe(provide(world, failing));
});

it.effect(
  "a silent exit flags once per episode and clears when the parent touches every handed-up todo",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c", { result: null });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* upsertTodo(store, CHILD, { id: "b", title: "B" });
      yield* endMember(CHILD);
      const [result] = yield* reconcile(ROOT);
      expect(result?.silentExit).toBe(true);
      yield* reconcile(ROOT);
      const flags = (yield* store.todos.openFlags([CHILD])).filter(
        (flag) => flag.kind === "silent_exit",
      );
      expect(flags).toHaveLength(1);
      expect(flags[0]).toMatchObject({
        episode: `${CHILD}:task-c`,
        detail: { count: 2, parentThreadId: ROOT },
      });
      expect(flags[0]!.notifiedAt).not.toBeNull();
      expect(world.sent.filter((note) => note.text.includes("Silent exit"))).toHaveLength(1);
      yield* logTodo(store, ROOT, "a", "looked at it");
      yield* afterAgentWrite(store, ROOT, ["a"]);
      expect(yield* store.todos.openFlags([CHILD])).toHaveLength(1);
      yield* logTodo(store, ROOT, "b", "looked at it");
      yield* afterAgentWrite(store, ROOT, ["b"]);
      expect(yield* store.todos.openFlags([CHILD])).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "no note while the parent works or a completion wake is pending; the move still happens",
  () => {
    const world = new Phase3World();
    ended(world, CHILD, "task-c");
    world.task(ROOT, { id: "task-o", childThreadId: OTHER, status: "running" });
    world.working(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(OTHER, ROOT, ROOT, { taskId: "task-o" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* upsertTodo(store, OTHER, { id: "b", title: "B" });
      yield* endMember(CHILD);
      yield* reconcile(ROOT);
      expect((yield* openOn(ROOT)).map((row) => row.id)).toEqual(["a"]);
      world.idle(ROOT);
      ended(world, OTHER, "task-o", { wake: "pending" });
      yield* reconcile(ROOT);
      expect((yield* openOn(ROOT)).map((row) => row.id).sort()).toEqual(["a", "b"]);
      expect(world.sent).toEqual([]);
      expect(yield* pendingNotes).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "the final run's assistant message counts as a summary when the task result is empty",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c", { result: null });
    world.thread(CHILD, { latestVisibleMessage: null });
    world.run(CHILD, { id: "run-1", ordinal: 1, status: "completed" });
    world.message(CHILD, {
      id: "m-1",
      runId: "run-1",
      role: "assistant",
      text: "Shipped the fix.",
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({ moved: 1, silentExit: false });
      expect(yield* store.todos.openFlags([CHILD])).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect("an empty result and a final run with no assistant text flag a silent exit", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c", { result: "" });
  world.run(CHILD, { id: "run-1", ordinal: 1, status: "completed" });
  world.run(CHILD, { id: "run-2", ordinal: 2, status: "completed" });
  world.message(CHILD, { id: "m-1", runId: "run-1", role: "assistant", text: "Earlier words." });
  world.message(CHILD, { id: "m-2", runId: "run-2", role: "assistant", text: "  " });
  world.message(CHILD, { id: "m-3", runId: "run-2", role: "user", text: "go on" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
    const [result] = yield* reconcile(ROOT);
    expect(result?.silentExit).toBe(true);
    expect(
      (yield* store.todos.openFlags([CHILD])).map((flag) => [flag.kind, flag.episode]),
    ).toEqual([["silent_exit", `${CHILD}:task-c`]]);
  }).pipe(provide(world));
});

it.effect("the status note still goes out when holds are the only outstanding work", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  return Effect.gen(function* () {
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    putMember(CHILD, { rootThreadId: ROOT, depth: 1, kind: "subagent", parentThreadId: ROOT });
    const note = yield* statusNoteFor(ROOT);
    expect(note?.text).toContain("Open todos here: 0");
    expect(note?.text).toContain("Tree holds: 1 running, 0 waiting.");
  }).pipe(provide(world));
});
