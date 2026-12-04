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
