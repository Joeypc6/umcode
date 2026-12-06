import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { buildTree } from "./tree.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";
import { TREE_NODE_LIMIT } from "./wire.ts";

const env = (fake: FakeWorld) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

it.effect("returns the subtree with role identity, status and token objects only", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.child("lead", "leaf", "task-leaf");
  fake.threads.get("root")!.tasks[0]!.status = "completed";
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "lead",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-lead",
      roleSlug: "implementer",
      roleSource: "delegate_role",
      source: "delegate",
    });
    yield* store.upsertMember({
      threadId: "leaf",
      rootThreadId: "root",
      parentThreadId: "lead",
      depth: 2,
      kind: "subagent",
      taskId: "task-leaf",
      source: "delegate",
    });
    const all = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(all.nodes.map((node) => [node.threadId, node.depth, node.kind, node.status])).toEqual([
      ["root", 0, "root", "working"],
      ["lead", 1, "subagent", "completed"],
      ["leaf", 2, "subagent", "working"],
    ]);
    const lead = all.nodes[1]!;
    expect(lead.role).toMatchObject({ slug: "implementer", label: "Implementer" });
    expect(lead.role?.glyph).toEqual(expect.any(String));
    expect(lead.role?.tint).toEqual(expect.any(String));
    expect(all.nodes[2]!.role).toBeNull();
    expect(lead.tokens).toEqual({ total: 0, unknown: true });
    expect(Object.keys(lead)).not.toContain("prompt");
    expect(all.active).toBe(2);
    const leads = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "leads" });
    expect(leads.nodes.map((node) => node.threadId)).toEqual(["root", "lead"]);
    const below = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "lead",
      focus: "subtree",
    });
    expect(below.nodes.map((node) => node.threadId)).toEqual(["lead", "leaf"]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("caps the answer at 200 nodes and says so", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const count = TREE_NODE_LIMIT + 15;
  for (let index = 0; index < count; index++) fake.add(`m${index}`, { parent: "root" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < count; index++) {
      yield* store.upsertMember({
        threadId: `m${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
    }
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(tree.nodes).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.truncated).toBe(true);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a live grandchild and its parent when completed history fills the cap", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const count = TREE_NODE_LIMIT + 5;
  for (let index = 0; index < count; index++) {
    fake.child("root", `done${index}`, `task-done${index}`);
    fake.threads.get("root")!.tasks[index]!.status = "completed";
  }
  fake.child("done0", "live", "task-live");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < count; index++) {
      yield* store.upsertMember({
        threadId: `done${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: `task-done${index}`,
        source: "delegate",
      });
      yield* store.markEnded(`done${index}`, "2026-01-01T00:00:00.000Z");
    }
    yield* store.upsertMember({
      threadId: "live",
      rootThreadId: "root",
      parentThreadId: "done0",
      depth: 2,
      kind: "subagent",
      taskId: "task-live",
      source: "delegate",
    });
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const ids = tree.nodes.map((node) => node.threadId as string);
    expect(tree.nodes).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.truncated).toBe(true);
    expect(ids).toContain("live");
    expect(ids).toContain("done0");
    expect(ids[0]).toBe("root");
    expect(tree.nodes.find((node) => node.threadId === "live")?.status).toBe("working");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a completed member with an open flag or question when history is cut", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const count = TREE_NODE_LIMIT + 5;
  for (let index = 0; index < count; index++) fake.add(`m${index}`, { parent: "root" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < count; index++) {
      yield* store.upsertMember({
        threadId: `m${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      yield* store.markEnded(`m${index}`, "2026-01-01T00:00:00.000Z");
    }
    yield* store.todos.raiseFlag({
      threadId: `m${count - 1}`,
      kind: "silent_exit",
      episode: "e1",
      detail: {},
      raisedAt: "2026-01-01T00:00:00.000Z",
    } as never);
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(tree.nodes).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.nodes.map((node) => node.threadId as string)).toContain(`m${count - 1}`);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps an older live agent when more than the read limit of history is newer", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "zold", "task-zold");
  fake.threads.get("root")!.tasks[0]!.status = "completed";
  fake.child("zold", "zlive", "task-zlive");
  const count = 1_005;
  for (let index = 0; index < count; index++) fake.add(`m${index}`, { parent: "root" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const seed = (threadId: string, parentThreadId: string, depth: number, taskId?: string) =>
      store.upsertMember({
        threadId,
        rootThreadId: "root",
        parentThreadId,
        depth,
        kind: "subagent",
        ...(taskId === undefined ? {} : { taskId }),
        source: "delegate",
      });
    yield* seed("zold", "root", 1, "task-zold");
    yield* store.markEnded("zold", "2026-01-01T00:00:00.000Z");
    yield* seed("zlive", "zold", 2, "task-zlive");
    for (let index = 0; index < count; index++) {
      yield* seed(`m${index}`, "root", 1);
      yield* store.markEnded(`m${index}`, "2026-01-01T00:00:00.000Z");
    }
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const ids = tree.nodes.map((node) => node.threadId as string);
    expect(ids).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.truncated).toBe(true);
    expect(ids).toEqual(expect.arrayContaining(["root", "zold", "zlive"]));
    expect(tree.nodes.find((node) => node.threadId === "zlive")?.status).toBe("working");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a live grandchild when flagged completed children could fill the cap", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const flagged = TREE_NODE_LIMIT - 1;
  for (let index = 0; index < flagged; index++) fake.add(`m${index}`, { parent: "root" });
  fake.child("m0", "live", "task-live");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < flagged; index++) {
      yield* store.upsertMember({
        threadId: `m${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      yield* store.markEnded(`m${index}`, "2026-01-01T00:00:00.000Z");
      yield* store.todos.raiseFlag({
        threadId: `m${index}`,
        kind: "silent_exit",
        episode: "e1",
        detail: {},
        raisedAt: "2026-01-01T00:00:00.000Z",
      } as never);
    }
    yield* store.upsertMember({
      threadId: "live",
      rootThreadId: "root",
      parentThreadId: "m0",
      depth: 2,
      kind: "subagent",
      taskId: "task-live",
      source: "delegate",
    });
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const ids = tree.nodes.map((node) => node.threadId as string);
    expect(ids).toHaveLength(TREE_NODE_LIMIT);
    expect(ids).toEqual(expect.arrayContaining(["root", "m0", "live"]));
    expect(tree.nodes.find((node) => node.threadId === "live")?.status).toBe("working");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a finished member in the tree from its stored row", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "done", "task-done");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "done",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-done",
      source: "delegate",
    });
    yield* store.markEnded("done", "2026-01-01T00:00:00.000Z");
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(tree.nodes[1]).toMatchObject({ threadId: "done", endedAt: "2026-01-01T00:00:00.000Z" });
    expect(tree.active).toBe(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("shows an open blocking question as waiting and counts what a parent must answer", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.child("lead", "leaf", "task-leaf");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (const [threadId, parent, depth] of [
      ["lead", "root", 1],
      ["leaf", "lead", 2],
    ] as const) {
      yield* store.upsertMember({
        threadId,
        rootThreadId: "root",
        parentThreadId: parent,
        depth,
        kind: "subagent",
        taskId: `task-${threadId}`,
        source: "delegate",
      });
    }
    const seed = (id: string, blocking: boolean) =>
      store.questions.ask({
        questionId: id,
        rootThreadId: "root",
        askerThreadId: "leaf",
        askerDepth: 2,
        targetThreadId: "lead",
        question: `question ${id}`,
        context: null,
        options: [],
        blocking,
        requestNamespace: "provider:leaf",
        clientRequestId: undefined,
        noteText: "note",
      });
    yield* seed("q-quiet", false);
    const quiet = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(quiet.nodes.find((node) => node.threadId === "leaf")).toMatchObject({
      status: "working",
      openQuestion: { questionId: "q-quiet", blocking: false },
    });
    expect(quiet.nodes.find((node) => node.threadId === "lead")).toMatchObject({
      questionsToAnswer: 1,
      openQuestion: null,
    });
    fake.threads.get("lead")!.tasks[0]!.status = "completed";
    yield* store.questions.cancelAsked(["leaf"], "test", "all");
    yield* seed("q-block", true);
    yield* store.markEnded("leaf", "2026-01-01T00:00:00.000Z");
    const blocked = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(blocked.nodes.find((node) => node.threadId === "leaf")).toMatchObject({
      status: "waiting",
      openQuestion: { questionId: "q-block", toThreadId: "lead", blocking: true },
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("reports the kind of a pending runtime request and lets it outrank waiting", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "kid", "task-kid");
  fake.pendingRequests.set("kid", "user_input");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "kid",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-kid",
      source: "delegate",
    });
    const input = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(input.nodes[1]).toMatchObject({
      status: "input",
      pendingQuestion: true,
      pendingRequestKind: "user_input",
    });
    fake.pendingRequests.set("kid", "approval");
    const approval = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
    });
    expect(approval.nodes[1]).toMatchObject({ pendingRequestKind: "approval" });
    fake.pendingRequests.delete("kid");
    const none = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(none.nodes[1]).toMatchObject({ pendingQuestion: false, pendingRequestKind: null });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("a bloat flag carries its tokens and items and ignores malformed numbers", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "worker", "task-worker");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "worker",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-worker",
      source: "delegate",
    });
    yield* store.todos.raiseFlag({
      threadId: "worker",
      kind: "worker_bloat",
      episode: "b1",
      detail: { tokens: 260_000, items: "many" as never, context: "ctx" },
    });
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const flags = tree.nodes.find((node) => node.threadId === "worker")?.flags;
    expect(flags).toEqual([
      expect.objectContaining({
        kind: "worker_bloat",
        tokens: 260_000,
        sinceMs: expect.any(Number),
      }),
    ]);
    expect(flags?.[0]).not.toHaveProperty("items");
  }).pipe(Effect.provide(env(fake)));
});
