import { describe, expect, it } from "@effect/vitest";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";

import {
  makeThreadCache,
  nativeProgressCache,
  noteTreeEvent,
  resetTreeCache,
  resetTreeCacheForTests,
  shellFactsCache,
  shellFactsOf,
  treeCacheRetainedForTests,
  type NodeShellFacts,
  type UnitCount,
} from "./treeCache.ts";

const sampleFacts: NodeShellFacts = {
  title: "Worker",
  providerInstanceId: "claudeAgent",
  model: "claude-sonnet",
  status: "running",
  activityRunStatus: "running",
  pendingRequestKind: null,
  activeBackground: 0,
};

const sampleProgress: UnitCount = { done: 2, total: 5 };

const eventFor = (
  threadId: string,
  type: OrchestrationV2DomainEvent["type"],
  payload: Record<string, unknown> = {},
): OrchestrationV2DomainEvent =>
  ({ threadId, type, payload }) as unknown as OrchestrationV2DomainEvent;

describe("makeThreadCache", () => {
  it.effect("returns cached value on hit without calling read again", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<number>();
      let reads = 0;
      const read = Effect.sync(() => {
        reads += 1;
        return 42;
      });

      const first = yield* cache.get("t1", read, () => true);
      const second = yield* cache.get("t1", read, () => true);

      expect(first).toBe(42);
      expect(second).toBe(42);
      expect(reads).toBe(1);
      expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
    }),
  );

  it.effect("drops stale result when invalidate runs while a read is in flight", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string>();
      const started = yield* Deferred.make<void>();
      const release = yield* Deferred.make<string>();
      let reads = 0;

      const fiber = yield* Effect.forkChild(
        cache.get(
          "t1",
          Effect.gen(function* () {
            reads += 1;
            yield* Deferred.succeed(started, undefined);
            return yield* Deferred.await(release);
          }),
          () => true,
        ),
      );

      yield* Deferred.await(started);
      expect(cache.retained()).toEqual({ entries: 0, inFlight: 1 });

      cache.invalidate("t1");
      yield* Deferred.succeed(release, "stale");
      expect(yield* Fiber.join(fiber)).toBe("stale");
      expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });

      const fresh = yield* cache.get(
        "t1",
        Effect.sync(() => {
          reads += 1;
          return "fresh";
        }),
        () => true,
      );
      expect(fresh).toBe("fresh");
      expect(reads).toBe(2);
      expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
    }),
  );

  it.effect(
    "drops stale result when clear runs while a read is in flight and cleans up inFlight",
    () =>
      Effect.gen(function* () {
        const cache = makeThreadCache<string>();
        const started = yield* Deferred.make<void>();
        const release = yield* Deferred.make<string>();
        let reads = 0;

        const fiber = yield* Effect.forkChild(
          cache.get(
            "t1",
            Effect.gen(function* () {
              reads += 1;
              yield* Deferred.succeed(started, undefined);
              return yield* Deferred.await(release);
            }),
            () => true,
          ),
        );

        yield* Deferred.await(started);
        expect(cache.retained()).toEqual({ entries: 0, inFlight: 1 });

        cache.clear();
        expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });

        yield* Deferred.succeed(release, "stale-before-clear");
        expect(yield* Fiber.join(fiber)).toBe("stale-before-clear");
        expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });

        const next = yield* cache.get(
          "t1",
          Effect.sync(() => {
            reads += 1;
            return "after-clear";
          }),
          () => true,
        );
        expect(next).toBe("after-clear");
        expect(reads).toBe(2);
        expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
      }),
  );

  it.effect("evicts least recently used entry when exceeding maxEntries", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string>(2);
      const reads: Array<string> = [];
      const readKey = (k: string) =>
        cache.get(
          k,
          Effect.sync(() => {
            reads.push(k);
            return `val-${k}`;
          }),
          () => true,
        );

      yield* readKey("A");
      yield* readKey("B");
      // Hit A to refresh its recency so B is oldest.
      yield* readKey("A");
      // Insert C; should evict B, keeping A and C.
      yield* readKey("C");

      expect(reads).toEqual(["A", "B", "C"]);
      expect(cache.retained()).toEqual({ entries: 2, inFlight: 0 });

      // A is still cached; B must be re-read.
      yield* readKey("A");
      expect(reads).toEqual(["A", "B", "C"]);

      yield* readKey("B");
      expect(reads).toEqual(["A", "B", "C", "B"]);
    }),
  );

  it.effect("does not store value when keep returns false", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string | null>();
      let reads = 0;

      const first = yield* cache.get(
        "t1",
        Effect.sync(() => {
          reads += 1;
          return null;
        }),
        (value) => value !== null,
      );
      const second = yield* cache.get(
        "t1",
        Effect.sync(() => {
          reads += 1;
          return "ok";
        }),
        (value) => value !== null,
      );

      expect(first).toBeNull();
      expect(second).toBe("ok");
      expect(reads).toBe(2);
      expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
    }),
  );

  it.effect("propagates error on failed read, stores nothing, and clears inFlight", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string>();
      const exit = yield* Effect.exit(cache.get("t1", Effect.fail("boom"), () => true));

      expect(Exit.isFailure(exit)).toBe(true);
      expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });
    }),
  );
});

describe("noteTreeEvent", () => {
  const cases: ReadonlyArray<{
    readonly name: string;
    readonly event: OrchestrationV2DomainEvent;
    readonly dropsNative: boolean;
  }> = [
    {
      name: "plan.updated with kind proposed_plan drops both caches",
      event: eventFor("t1", "plan.updated", { kind: "proposed_plan" }),
      dropsNative: true,
    },
    {
      name: "turn-item.updated with payload.type todo_list drops both caches",
      event: eventFor("t1", "turn-item.updated", { type: "todo_list" }),
      dropsNative: true,
    },
    {
      name: "turn-item.updated with payload.type assistant_message drops shell only",
      event: eventFor("t1", "turn-item.updated", { type: "assistant_message" }),
      dropsNative: false,
    },
    {
      name: "run.created drops both caches",
      event: eventFor("t1", "run.created"),
      dropsNative: true,
    },
    {
      name: "run.updated drops both caches",
      event: eventFor("t1", "run.updated"),
      dropsNative: true,
    },
    {
      name: "thread.deleted drops both caches",
      event: eventFor("t1", "thread.deleted"),
      dropsNative: true,
    },
    {
      name: "provider-thread.updated drops shell only",
      event: eventFor("t1", "provider-thread.updated"),
      dropsNative: false,
    },
  ];

  it.effect.each(cases)("$name", (tc) =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* shellFactsCache.get("t1", Effect.succeed(sampleFacts), () => true);
      yield* nativeProgressCache.get("t1", Effect.succeed(sampleProgress), () => true);
      expect(treeCacheRetainedForTests()).toEqual({
        shell: { entries: 1, inFlight: 0 },
        native: { entries: 1, inFlight: 0 },
      });

      noteTreeEvent(tc.event);

      expect(treeCacheRetainedForTests()).toEqual({
        shell: { entries: 0, inFlight: 0 },
        native: { entries: tc.dropsNative ? 0 : 1, inFlight: 0 },
      });
    }),
  );

  it.effect("resetTreeCache clears both caches", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* shellFactsCache.get("t1", Effect.succeed(sampleFacts), () => true);
      yield* nativeProgressCache.get("t1", Effect.succeed(sampleProgress), () => true);
      resetTreeCache();
      expect(treeCacheRetainedForTests()).toEqual({
        shell: { entries: 0, inFlight: 0 },
        native: { entries: 0, inFlight: 0 },
      });
    }),
  );
});

describe("shellFactsOf", () => {
  it("extracts shell facts including pendingRequestKind and activeBackground", () => {
    const base = {
      title: "Lead",
      providerInstanceId: "claudeAgent",
      modelSelection: { model: "claude-opus" },
      status: "running",
      activityRunStatus: "waiting",
      pendingRuntimeRequest: null,
      pendingBackgroundTasks: [{ id: "bg-1" }, { id: "bg-2" }],
    };

    expect(shellFactsOf(base as never)).toEqual({
      title: "Lead",
      providerInstanceId: "claudeAgent",
      model: "claude-opus",
      status: "running",
      activityRunStatus: "waiting",
      pendingRequestKind: null,
      activeBackground: 2,
    });

    expect(
      shellFactsOf({ ...base, pendingRuntimeRequest: { kind: "user_input" } } as never)
        .pendingRequestKind,
    ).toBe("user_input");

    expect(
      shellFactsOf({ ...base, pendingRuntimeRequest: { kind: "command_approval" } } as never)
        .pendingRequestKind,
    ).toBe("approval");
  });
});
