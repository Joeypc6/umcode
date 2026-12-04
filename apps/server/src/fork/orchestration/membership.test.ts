import * as NodeSqlite from "node:sqlite";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { grandfather, handleStoredEvent, resolveMembership } from "./membership.ts";
import {
  MAX_WALK_HOPS,
  membershipOf,
  negativeSize,
  putRoot,
  resetForTests,
  walkToRoot,
  type ThreadFacts,
} from "./membershipCache.ts";
import { FakeWorld, layerWithRoots, withProjection } from "./testkit.ts";
import { OrchStore } from "./store.ts";

const rootMode = {
  enabledAt: "2026-01-01T00:00:00.000Z",
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: true,
  quietAfterMs: 540_000,
};

const facts = (over: Partial<ThreadFacts> = {}): ThreadFacts => ({
  deleted: false,
  parent: null,
  relationship: null,
  sideChat: false,
  workflowStep: false,
  runId: null,
  nodeId: null,
  rootThreadId: null,
  ...over,
});

const chainFacts =
  (parents: Record<string, string | null>) =>
  (id: string): ThreadFacts | undefined =>
    id in parents
      ? facts({ parent: parents[id]!, relationship: parents[id] === null ? null : "subagent" })
      : undefined;

it("walks a subagent chain to an enabled root", () => {
  resetForTests();
  putRoot("root", rootMode);
  const walked = walkToRoot(
    "c2",
    chainFacts({ root: null, c1: "root", c2: "c1" }),
    () => undefined,
  );
  expect(walked?.chain.map((node) => node.id)).toEqual(["c2", "c1"]);
  expect(walked?.base).toMatchObject({ rootThreadId: "root", depth: 0 });
});

it("stops on a cycle and on a chain longer than 64 hops", () => {
  resetForTests();
  putRoot("root", rootMode);
  expect(walkToRoot("a", chainFacts({ a: "b", b: "a" }), () => undefined)).toBeUndefined();
  const deep: Record<string, string | null> = { root: null };
  let previous = "root";
  for (let index = 1; index <= MAX_WALK_HOPS + 6; index++) {
    deep[`n${index}`] = previous;
    previous = `n${index}`;
  }
  expect(walkToRoot(previous, chainFacts(deep), () => undefined)).toBeUndefined();
  expect(walkToRoot("n5", chainFacts(deep), () => undefined)?.chain).toHaveLength(5);
});

it("does not walk to a deleted or disabled root", () => {
  resetForTests();
  putRoot("root", rootMode);
  const deletedRoot = (id: string) =>
    id === "root" ? facts({ deleted: true }) : chainFacts({ c1: "root" })(id);
  expect(walkToRoot("c1", deletedRoot, () => undefined)).toBeUndefined();
  resetForTests();
  expect(walkToRoot("c1", chainFacts({ root: null, c1: "root" }), () => undefined)).toBeUndefined();
});

it("resolves a script worker through its caller", () => {
  resetForTests();
  putRoot("root", rootMode);
  const origin = { callerThreadId: "root", scriptRunId: "run", callName: "a", attempt: 0 };
  const lookup = (id: string) =>
    id === "w1"
      ? facts({ workflowStep: true, runId: "child-run" })
      : id === "root"
        ? facts()
        : undefined;
  const walked = walkToRoot("w1", lookup, (runId) => (runId === "child-run" ? origin : undefined));
  expect(walked?.chain[0]).toMatchObject({ kind: "script_worker", childRunId: "child-run" });
});

const sub = (parent: string, nodeId = "node") => ({
  lineage: { parentThreadId: parent, relationshipToParent: "subagent" },
  forkedFrom: { type: "node", nodeId },
});

it.effect("answers from the projection on a cache miss, and remembers a miss", () =>
  withProjection(
    [
      { id: "root", payload: { lineage: { parentThreadId: null, relationshipToParent: null } } },
      { id: "c1", payload: sub("root") },
      {
        id: "stranger",
        payload: { lineage: { parentThreadId: null, relationshipToParent: null } },
      },
    ],
    () =>
      Effect.sync(() => {
        resetForTests();
        putRoot("root", rootMode);
        expect(membershipOf("c1")).toMatchObject({
          rootThreadId: "root",
          depth: 1,
          kind: "subagent",
        });
        expect(membershipOf("stranger")).toBeUndefined();
        expect(negativeSize()).toBe(1);
        putRoot("stranger", rootMode);
        expect(negativeSize()).toBe(0);
        expect(membershipOf("stranger")).toMatchObject({ kind: "root" });
      }),
  ),
);

it.effect("does not grant membership under a deleted root", () =>
  withProjection(
    [
      { id: "root", payload: { lineage: { parentThreadId: null } }, deleted: true },
      { id: "c1", payload: sub("root") },
    ],
    () =>
      Effect.sync(() => {
        resetForTests();
        putRoot("root", rootMode);
        expect(membershipOf("c1")).toBeUndefined();
      }),
  ),
);

it.effect("resolves membership authoritatively and refuses deleted threads", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "c1", "task-1");
  world.child("c1", "c2", "task-2");
  world.add("outsider");
  return Effect.gen(function* () {
    expect(yield* resolveMembership("root")).toMatchObject({ kind: "root", depth: 0 });
    expect(yield* resolveMembership("c2")).toMatchObject({ rootThreadId: "root", depth: 2 });
    expect(yield* resolveMembership("outsider")).toBeNull();
    world.threads.get("c1")!.deleted = true;
    expect(yield* resolveMembership("c2")).toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

const created = (id: string, parent: string, commandId: string | null = null) =>
  ({
    sequence: 1,
    commandId,
    event: {
      type: "thread.created",
      occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
      payload: { id, ...sub(parent, `task-${id}`) },
    },
  }) as never;

it.effect("records a created subagent and binds its reservation by command id", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: "res",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "command:mcp:ns:delegate-task:k",
        requestNamespace: "ns",
        clientRequestId: "k",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
      },
      5,
    );
    const handled = yield* handleStoredEvent(
      created("c1", "root", "command:mcp:ns:delegate-task:k"),
    );
    expect(handled).toBe(true);
    expect(membershipOf("c1")).toMatchObject({ depth: 1, rootThreadId: "root" });
    expect(yield* store.getMember("c1")).toMatchObject({
      taskId: "task-c1",
      source: "follower",
      roleSlug: "reviewer",
      reservationId: "res",
    });
    expect(yield* store.getReservation("res")).toMatchObject({
      state: "bound",
      childThreadId: "c1",
    });
    expect(yield* handleStoredEvent(created("x", "nobody"))).toBe(false);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("evicts the whole tree when a root thread is deleted", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    expect(membershipOf("c1")).toBeDefined();
    yield* handleStoredEvent({
      sequence: 2,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId: "root",
        occurredAt: DateTime.makeUnsafe("2026-01-02T00:00:00.000Z"),
      },
    } as never);
    expect(yield* store.getMode("root")).toMatchObject({
      enabled: false,
      deletedAt: "2026-01-02T00:00:00.000Z",
    });
    expect(membershipOf("c1")).toBeUndefined();
    expect(membershipOf("root")).toBeUndefined();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("soft-deletes a deleted member and frees its reservation", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    yield* store.reserve(
      {
        id: "res",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "k",
        requestNamespace: "ns",
        clientRequestId: "k",
      },
      5,
    );
    yield* store.bindReservation("res", { childThreadId: "c1", taskId: "task-c1" });
    yield* handleStoredEvent({
      sequence: 3,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId: "c1",
        occurredAt: DateTime.makeUnsafe("2026-01-03T00:00:00.000Z"),
      },
    } as never);
    expect(yield* store.getMember("c1")).toMatchObject({ deletedAt: "2026-01-03T00:00:00.000Z" });
    expect((yield* store.getReservation("res"))?.state).toBe("released");
    expect(membershipOf("c1")).toBeUndefined();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("grandfathers threads that use fronts or scripts once", () =>
  withProjection(
    [
      { id: "root", payload: { lineage: { parentThreadId: null, relationshipToParent: null } } },
      { id: "kid", payload: sub("root") },
      { id: "plain", payload: { lineage: { parentThreadId: null, relationshipToParent: null } } },
    ],
    (projection) =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const fileSystem = yield* FileSystem.FileSystem;
        const directory = path.dirname(projection);
        const fronts = new NodeSqlite.DatabaseSync(path.join(directory, "fronts.sqlite"));
        fronts.exec("CREATE TABLE fork_fronts (thread_id TEXT, retired_at TEXT)");
        fronts.exec("CREATE TABLE fork_fronts_notify (thread_id TEXT, state TEXT)");
        fronts.exec("INSERT INTO fork_fronts VALUES ('kid', NULL)");
        fronts.close();
        const flows = new NodeSqlite.DatabaseSync(path.join(directory, "workflows.sqlite"));
        flows.exec("CREATE TABLE fork_wf_jobs (caller_thread_id TEXT)");
        flows.exec("INSERT INTO fork_wf_jobs VALUES ('root')");
        flows.close();
        expect(yield* fileSystem.exists(directory)).toBe(true);
        const store = yield* OrchStore;
        const first = yield* grandfather(directory, path.join);
        expect(first).toEqual(["root"]);
        expect(yield* store.getMode("root")).toMatchObject({ enabled: true, source: "migration" });
        expect(yield* store.getMode("plain")).toBeNull();
        expect(yield* grandfather(directory, path.join)).toEqual([]);
      }).pipe(Effect.provide(layerWithRoots([]))),
  ),
);
