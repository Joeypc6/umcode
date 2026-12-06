import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import {
  BLOAT_ITEMS,
  BLOAT_TOKENS,
  bloatMetricText,
  bloatNoteText,
  isLeafWorker,
  parseBloatSeq,
} from "./bloat.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { OrchStore, OrchStoreError, type MemberRow } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";
import { noteActivity, quietPass, resetWatchdogForTests } from "./watchdog.ts";

const ROOT = "thread:bloat-root";
const WORKER = "thread:bloat-worker";
const KIND = "worker_bloat";

const provide = (world: Phase3World) =>
  Effect.provide(Layer.mergeAll(layerWithRoots([ROOT]), world.layer));

const identity = (roleSlug: string | null) => ({
  roleSlug,
  roleSource: roleSlug === null ? null : ("delegate_role" as const),
});

const setup = (over: Partial<Parameters<typeof member>[3]> = {}) =>
  Effect.gen(function* () {
    resetWatchdogForTests();
    resetLiveRolesForTests();
    const row = yield* member(WORKER, ROOT, ROOT, {
      taskId: "task-bloat",
      ...identity("implementer"),
      ...over,
    });
    noteActivity(WORKER, 1);
    return row;
  });

interface Observed {
  readonly context?: string;
  readonly items?: number;
  readonly tokens?: number | null;
  readonly idle?: boolean;
}

const observe = (world: Phase3World, seen: Observed) => {
  const context = seen.context ?? "ctx-1";
  const over = {
    activeProviderThreadId: context as never,
    itemCount: seen.items ?? 0,
  };
  if (seen.idle === true) world.idle(WORKER, over);
  else world.working(WORKER, over);
  if (seen.tokens === undefined || seen.tokens === null) world.providerTurns.delete(WORKER);
  else world.providerTurns.set(WORKER, [{ tokenUsage: { usedTokens: seen.tokens } }]);
};

const latest = Effect.gen(function* () {
  const store = yield* OrchStore;
  return yield* store.todos.latestFlag(WORKER, KIND);
});

const openBloat = Effect.gen(function* () {
  const store = yield* OrchStore;
  return (yield* store.todos.openFlags([WORKER])).filter((flag) => flag.kind === KIND);
});

const baseline = Effect.gen(function* () {
  const store = yield* OrchStore;
  const raw = yield* store.getMeta(`bloat_ctx:${WORKER}`);
  return raw === null ? null : (JSON.parse(raw) as { context: string; baseItemCount: number });
});

const bloatNotes = (world: Phase3World) =>
  world.sent.filter((entry) => entry.commandId.includes(":worker_bloat:"));

it.effect("an implementer at 260k tokens raises b1 and sends exactly one subagent note", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 260_000, items: 10 });
    yield* quietPass();
    const flag = yield* latest;
    expect(flag).toMatchObject({
      episode: "b1",
      clearedAt: null,
      detail: {
        tokens: 260_000,
        items: 10,
        context: "ctx-1",
        message: "260k tokens · 10 items",
      },
    });
    expect(flag?.notifiedAt).not.toBeNull();
    expect(world.sent).toEqual([
      expect.objectContaining({
        threadId: ROOT,
        commandId: `command:umcode-orch:worker_bloat:${WORKER}:b1`,
        messageId: `message:umcode-orch:worker_bloat:${WORKER}:b1`,
        text: `[Umcode watchdog] thread ${WORKER} is running heavy (260k tokens · 10 items) and is still working. Consider steering it to wrap up, splitting the remaining work into a new task, or stopping it with task_cancel task-bloat. No action is needed if this is expected.`,
      }),
    ]);
    yield* quietPass();
    expect(world.sent).toHaveLength(1);
    expect(yield* openBloat).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("items alone fire at 150 and not at 149, also without any token usage", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    expect([BLOAT_TOKENS, BLOAT_ITEMS]).toEqual([250_000, 150]);
    observe(world, { items: 149 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    world.providerTurns.set(WORKER, [{ tokenUsage: null }]);
    yield* quietPass();
    expect(yield* latest).toBeNull();
    observe(world, { items: 150 });
    world.providerTurns.set(WORKER, [{ tokenUsage: null }]);
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b1",
      detail: { items: 150, message: "150 items" },
    });
    expect((yield* latest)?.detail).not.toHaveProperty("tokens");
    expect(bloatNotes(world)).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("a lead is skipped: no baseline, no flag, no note", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup(identity("lead"));
    observe(world, { tokens: 300_000, items: 400 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    expect(yield* baseline).toBeNull();
    expect(world.sent).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a lead at max depth is a leaf worker and fires", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup({ ...identity("lead"), depth: 3 });
    observe(world, { tokens: 300_000 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
    expect(bloatNotes(world)).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("a null role follows unassignedCanDelegate: skipped when true, fires when false", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup(identity(null));
    observe(world, { tokens: 300_000 });
    const mode = (yield* store.getMode(ROOT))!;
    const on = yield* store.putMode(
      ROOT,
      { enabled: true, unassignedCanDelegate: true, source: "owner" },
      mode.revision,
    );
    yield* quietPass();
    expect(yield* latest).toBeNull();
    yield* store.putMode(
      ROOT,
      { enabled: true, unassignedCanDelegate: false, source: "owner" },
      on.revision,
    );
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
  }).pipe(provide(world));
});

it.effect("a script worker fires with the script text and never task_cancel", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup({
      kind: "script_worker",
      taskId: null,
      scriptRunId: "run-7",
      callName: "review",
      attempt: 1,
      ...identity("lead"),
    });
    observe(world, { tokens: 251_000, items: 20 });
    yield* quietPass();
    expect(world.sent).toHaveLength(1);
    expect(world.sent[0]!.text).toBe(
      `[Umcode watchdog] thread ${WORKER} (worker review (attempt 1) of script run-7) is running heavy (251k tokens · 20 items). Inspect with t3_thread_read; stop the script with t3_workflow_script action=stop runId=run-7 if it should not continue (this stops the whole script). No action is needed if this is expected.`,
    );
    expect(world.sent[0]!.text).not.toContain("task_cancel");
    expect(bloatNoteText({ link: "x", metric: "m", taskId: null, worker: null })).not.toContain(
      "task_cancel",
    );
  }).pipe(provide(world));
});

it.effect("a custom role is judged from the store, not from a hydrated cache", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  const write = {
    slug: "scout",
    label: "Scout",
    kind: "custom" as const,
    glyph: "bot",
    tint: "slate",
    inheritsFrom: null,
    upstreamRole: "general",
    chainJson: "[]",
    maxConcurrent: null,
    poolName: null,
    canDelegate: true,
  };
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup(identity("scout"));
    const created = yield* store.putRole(write, 0);
    observe(world, { tokens: 300_000 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    yield* store.putRole({ ...write, canDelegate: false }, created.revision);
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
    expect(bloatNotes(world)).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("an owner dismissal while still over neither re-raises nor notes again", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    observe(world, { tokens: 260_000 });
    yield* quietPass();
    yield* store.todos.clearFlags({ threadId: WORKER, kind: KIND, episode: "b1" });
    yield* quietPass();
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect((yield* latest)?.episode).toBe("b1");
    expect(bloatNotes(world)).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("a dismissed flag re-arms after recovery so a new crossing raises b2 and notes", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    observe(world, { tokens: 260_000 });
    yield* quietPass();
    yield* store.todos.clearFlags({ threadId: WORKER, kind: KIND, episode: "b1" });
    observe(world, { tokens: 80_000, items: 40 });
    yield* quietPass();
    expect((yield* latest)?.detail.recovered).toBe(true);
    observe(world, { tokens: 270_000, items: 41 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b2", clearedAt: null });
    expect(bloatNotes(world)).toHaveLength(2);
  }).pipe(provide(world));
});

it.effect(
  "an open flag is cleared as recovered when the worker drops under, then b2 on crossing",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup();
      observe(world, { tokens: 260_000 });
      yield* quietPass();
      observe(world, { tokens: 60_000 });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
      expect((yield* latest)?.clearedAt).not.toBeNull();
      observe(world, { tokens: 255_000 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({ episode: "b2", clearedAt: null });
      expect(bloatNotes(world)).toHaveLength(2);
    }).pipe(provide(world));
  },
);

it.effect("a new context counts items from its own start and fires b2 150 items later", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { items: 180 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
    observe(world, { items: 400 });
    yield* quietPass();
    observe(world, { context: "ctx-2", items: 401 });
    yield* quietPass();
    expect(yield* baseline).toEqual({ context: "ctx-2", baseItemCount: 401 });
    expect(yield* openBloat).toEqual([]);
    observe(world, { context: "ctx-2", items: 401 + 149 });
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(bloatNotes(world)).toHaveLength(1);
    observe(world, { context: "ctx-2", items: 401 + 150 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b2",
      detail: { items: 150, context: "ctx-2" },
    });
    expect(bloatNotes(world)).toHaveLength(2);
  }).pipe(provide(world));
});

it.effect("a fresh context before any flag takes its starting item count as the base", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { context: "ctx-1", items: 20 });
    yield* quietPass();
    observe(world, { context: "ctx-2", items: 500 });
    yield* quietPass();
    expect(yield* baseline).toEqual({ context: "ctx-2", baseItemCount: 500 });
    expect(yield* latest).toBeNull();
    observe(world, { context: "ctx-2", items: 649 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a context change while idle lets the sweep clear the prior-context open flag", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 260_000 });
    yield* quietPass();
    expect(yield* openBloat).toHaveLength(1);
    observe(world, { context: "ctx-2", items: 5, idle: true });
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* latest).toMatchObject({
      episode: "b1",
      detail: { recovered: true, context: "ctx-1" },
    });
  }).pipe(provide(world));
});

it.effect(
  "an idle pass keeps the open flag and a later run in the same context adds no note",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup();
      observe(world, { tokens: 260_000 });
      yield* quietPass();
      observe(world, { tokens: 260_000, idle: true });
      yield* quietPass();
      expect(yield* openBloat).toHaveLength(1);
      observe(world, { tokens: 261_000 });
      yield* quietPass();
      expect(yield* openBloat).toHaveLength(1);
      expect((yield* latest)?.episode).toBe("b1");
      expect(bloatNotes(world)).toHaveLength(1);
    }).pipe(provide(world));
  },
);

it.effect("a null or deleted shell clears the flag and its baseline", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 260_000 });
    yield* quietPass();
    expect(yield* baseline).not.toBeNull();
    world.shells.delete(WORKER);
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* baseline).toBeNull();
    observe(world, { tokens: 260_000 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b2" });
    world.thread(WORKER, { deletedAt: "2026-12-05T00:00:00.000Z" as never });
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* baseline).toBeNull();
  }).pipe(provide(world));
});

it.effect("a transient shell read failure preserves the flag and the baseline", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 260_000, items: 12 });
    yield* quietPass();
    world.shellFailOnce.add(WORKER);
    yield* quietPass();
    expect(world.shellFailOnce.size).toBe(0);
    expect(yield* openBloat).toHaveLength(1);
    expect(yield* baseline).toEqual({ context: "ctx-1", baseItemCount: 0 });
    expect(bloatNotes(world)).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("an ended member's sweep clears its flag and deletes its baseline", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    observe(world, { tokens: 260_000 });
    yield* quietPass();
    expect(yield* baseline).not.toBeNull();
    yield* store.markEnded(WORKER, "2026-12-05T00:00:00.000Z");
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* baseline).toBeNull();
    expect((yield* latest)?.detail.recovered).toBe(true);
  }).pipe(provide(world));
});

it.effect(
  "a role edit that makes the worker a lead and back re-raises b2 on the original baseline",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    const write = {
      slug: "scout",
      label: "Scout",
      kind: "custom" as const,
      glyph: "bot",
      tint: "slate",
      inheritsFrom: null,
      upstreamRole: "general",
      chainJson: "[]",
      maxConcurrent: null,
      poolName: null,
      canDelegate: false,
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setup(identity("scout"));
      const created = yield* store.putRole(write, 0);
      observe(world, { tokens: 260_000, items: 30 });
      yield* quietPass();
      const original = yield* baseline;
      expect(original).toEqual({ context: "ctx-1", baseItemCount: 0 });
      const asLead = yield* store.putRole({ ...write, canDelegate: true }, created.revision);
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
      expect(yield* baseline).toEqual(original);
      yield* store.putRole({ ...write, canDelegate: false }, asLead.revision);
      yield* quietPass();
      expect(yield* latest).toMatchObject({
        episode: "b2",
        clearedAt: null,
        detail: { items: 30 },
      });
      expect(bloatNotes(world)).toHaveLength(2);
      expect(yield* baseline).toEqual(original);
    }).pipe(provide(world));
  },
);

it.effect("episodes b9, b10 and b11 sort numerically and the next one is b12", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    for (const episode of ["b9", "b10", "b11"]) {
      yield* store.todos.raiseFlag({
        threadId: WORKER,
        kind: KIND,
        episode,
        detail: { context: "old", recovered: true },
      });
      expect((yield* latest)?.episode).toBe(episode);
      yield* store.todos.clearFlags({ threadId: WORKER, kind: KIND, episode });
    }
    expect([parseBloatSeq("b11"), parseBloatSeq("bx"), parseBloatSeq("b")]).toEqual([11, 0, 0]);
    observe(world, { tokens: 260_000 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b12", clearedAt: null });
  }).pipe(provide(world));
});

it.effect("a failed outbox enqueue rolls the flag back so the next pass retries", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const row: MemberRow = yield* setup();
    observe(world, { tokens: 260_000 });
    const broken = {
      ...store,
      enqueueOutbox: () => Effect.fail(new OrchStoreError({ message: "disk full" })),
    };
    yield* quietPass().pipe(Effect.provideService(OrchStore, broken));
    expect(row.threadId).toBe(WORKER);
    expect(yield* latest).toBeNull();
    expect(world.sent).toEqual([]);
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
    expect(bloatNotes(world)).toHaveLength(1);
  }).pipe(provide(world));
});

it("formats metrics and leaf eligibility without any store", () => {
  expect(bloatMetricText({ tokens: null, items: 183 })).toBe("183 items");
  expect(bloatMetricText({ tokens: 412_400, items: 183 })).toBe("412k tokens · 183 items");
  const mode = { maxDepth: 3, unassignedCanDelegate: false } as never;
  const worker = { kind: "subagent", depth: 1, roleSlug: null } as never;
  expect(isLeafWorker(worker, mode, new Map())).toBe(true);
});
