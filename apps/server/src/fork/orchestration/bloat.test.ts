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
  readonly threadId?: string;
  readonly context?: string;
  readonly runId?: string;
  readonly items?: number;
  readonly tokens?: number | null;
  readonly idle?: boolean;
}

const observe = (world: Phase3World, seen: Observed) => {
  const threadId = seen.threadId ?? WORKER;
  const context = seen.context ?? "ctx-1";
  const over = {
    activeProviderThreadId: context as never,
    itemCount: seen.items ?? 0,
    ...(seen.runId === undefined ? {} : { activeRunId: seen.runId as never }),
  };
  if (seen.idle === true) world.idle(threadId, over);
  else world.working(threadId, over);
  if (seen.tokens === undefined || seen.tokens === null) world.providerTurns.delete(threadId);
  else world.providerTurns.set(threadId, [{ tokenUsage: { usedTokens: seen.tokens } }]);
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
  return raw === null
    ? null
    : (JSON.parse(raw) as {
        context: string;
        runId: string | null;
        baseItemCount: number;
        baseTokens: number;
      });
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
    expect(yield* baseline).toEqual({
      context: "ctx-2",
      runId: `run:${WORKER}`,
      baseItemCount: 401,
      baseTokens: 0,
    });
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
    expect(yield* baseline).toEqual({
      context: "ctx-2",
      runId: `run:${WORKER}`,
      baseItemCount: 500,
      baseTokens: 0,
    });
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
  "an idle pass keeps the open flag and a quiet later run in the same context clears it without adding a note",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup();
      observe(world, { runId: "run-1", tokens: 260_000 });
      yield* quietPass();
      observe(world, { tokens: 260_000, idle: true });
      yield* quietPass();
      expect(yield* openBloat).toHaveLength(1);
      observe(world, { runId: "run-2", tokens: 261_000 });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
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
    expect(yield* baseline).toEqual({
      context: "ctx-1",
      runId: `run:${WORKER}`,
      baseItemCount: 0,
      baseTokens: 0,
    });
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
      expect(original).toEqual({
        context: "ctx-1",
        runId: `run:${WORKER}`,
        baseItemCount: 0,
        baseTokens: 0,
      });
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

it.effect(
  "a persistent reviewer finishing round 1 at 380k tokens and 160 items does not false-alarm in round 2",
  () => {
    const world = new Phase3World().idle(ROOT).idle(WORKER);
    return Effect.gen(function* () {
      yield* setup(identity("reviewer"));
      observe(world, { tokens: 380_000, items: 160, idle: true });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: null,
        baseItemCount: 160,
        baseTokens: 380_000,
      });
      expect(bloatNotes(world)).toEqual([]);

      // Round 2 launches on the same provider thread: stale 380k/160 must not alarm.
      observe(world, { runId: "run-2", tokens: 380_000, items: 160 });
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);

      // Normal round 2 (+30k tokens, +20 items) stays quiet.
      observe(world, { runId: "run-2", tokens: 410_000, items: 180 });
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);

      // Back-to-back round 3 without an idle pass snapshots round 3's start and stays quiet.
      observe(world, { runId: "run-3", tokens: 415_000, items: 185 });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-3",
        baseItemCount: 185,
        baseTokens: 415_000,
      });
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "a persistent reviewer whose round 2 genuinely runs heavy fires with the current-run delta",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup(identity("reviewer"));
      // Round 1 bloats and raises b1.
      observe(world, { runId: "run-1", tokens: 380_000, items: 160 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({ episode: "b1", clearedAt: null });
      expect(bloatNotes(world)).toHaveLength(1);

      // Round 1 ends idle; no delayed note is sent.
      observe(world, { tokens: 380_000, items: 160, idle: true });
      yield* quietPass();
      expect(bloatNotes(world)).toHaveLength(1);

      // Round 2 starts light (+10k tokens, +5 items), clearing b1 as recovered.
      observe(world, { runId: "run-2", tokens: 390_000, items: 165 });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(bloatNotes(world)).toHaveLength(1);

      // Round 2 then burns +250k tokens inside round 2 -> raises b2 with current-run delta.
      observe(world, { runId: "run-2", tokens: 630_000, items: 195 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({
        episode: "b2",
        clearedAt: null,
        detail: {
          tokens: 250_000,
          items: 35,
          context: "ctx-1",
          message: "250k tokens · 35 items",
        },
      });
      expect(bloatNotes(world)).toHaveLength(2);

      // Round 2 ends idle, then round 3 immediately runs +150 items before the first tick -> raises b3.
      observe(world, { tokens: 630_000, items: 195, idle: true });
      yield* quietPass();
      observe(world, { runId: "run-3", tokens: 650_000, items: 345 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({
        episode: "b3",
        clearedAt: null,
        detail: {
          tokens: 20_000,
          items: 150,
          context: "ctx-1",
          message: "20k tokens · 150 items",
        },
      });
      expect(bloatNotes(world)).toHaveLength(3);
    }).pipe(provide(world));
  },
);

it.effect(
  "four persistent reviewers starting new rounds simultaneously produce zero wakeups",
  () => {
    const reviewers = ["thread:rev-1", "thread:rev-2", "thread:rev-3", "thread:rev-4"] as const;
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      resetWatchdogForTests();
      resetLiveRolesForTests();
      for (const [idx, threadId] of reviewers.entries()) {
        yield* member(threadId, ROOT, ROOT, {
          taskId: `task-rev-${idx + 1}`,
          ...identity("reviewer"),
        });
        noteActivity(threadId, 1);
        observe(world, {
          threadId,
          context: `ctx-rev-${idx + 1}`,
          tokens: 347_000 + idx * 25_000,
          items: 160 + idx * 15,
          idle: true,
        });
      }
      yield* quietPass();
      expect(bloatNotes(world)).toEqual([]);

      for (const [idx, threadId] of reviewers.entries()) {
        observe(world, {
          threadId,
          context: `ctx-rev-${idx + 1}`,
          runId: `run-13-${idx + 1}`,
          tokens: 347_000 + idx * 25_000 + 28_000,
          items: 160 + idx * 15 + 18,
        });
      }
      yield* quietPass();
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "legacy bloat_ctx JSON without runId or baseTokens upgrades without double-alerting",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setup();
      yield* store.setMeta(
        `bloat_ctx:${WORKER}`,
        JSON.stringify({ context: "ctx-1", baseItemCount: 0 }),
      );
      yield* store.todos.raiseFlag({
        threadId: WORKER,
        kind: KIND,
        episode: "b1",
        detail: { tokens: 260_000, items: 10, context: "ctx-1", message: "260k tokens · 10 items" },
      });
      observe(world, { runId: "run-legacy", tokens: 270_000, items: 15 });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-legacy",
        baseItemCount: 0,
        baseTokens: 0,
      });
      expect((yield* latest)?.episode).toBe("b1");
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect("mid-run compaction lowers baseTokens so subsequent +250k growth still fires", () => {
  const world = new Phase3World().idle(ROOT).idle(WORKER);
  return Effect.gen(function* () {
    yield* setup(identity("reviewer"));
    observe(world, { tokens: 380_000, items: 160, idle: true });
    yield* quietPass();
    observe(world, { runId: "run-2", tokens: 60_000, items: 165 });
    yield* quietPass();
    expect(yield* baseline).toEqual({
      context: "ctx-1",
      runId: "run-2",
      baseItemCount: 160,
      baseTokens: 60_000,
    });
    expect(bloatNotes(world)).toEqual([]);
    observe(world, { runId: "run-2", tokens: 310_000, items: 180 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b1",
      detail: { tokens: 250_000, items: 20, message: "250k tokens · 20 items" },
    });
    expect(bloatNotes(world)).toHaveLength(1);
  }).pipe(provide(world));
});
