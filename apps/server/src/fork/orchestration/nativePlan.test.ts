import { describe, expect, it } from "@effect/vitest";
import {
  NodeId,
  PlanId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2PlanArtifact,
  type OrchestrationV2PlanStep,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { pickLatestTodoList, readNativeProgress, unitsOf } from "./nativePlan.ts";
import { FakeWorld } from "./testkit.ts";
import { noteTreeEvent, resetTreeCacheForTests } from "./treeCache.ts";

const THREAD_ID = ThreadId.make("thread-native-1");
const NODE_ID = NodeId.make("node-1");
const NOW = DateTime.makeUnsafe("2026-12-01T00:00:00.000Z");

const makeSteps = (
  statuses: ReadonlyArray<OrchestrationV2PlanStep["status"]>,
): ReadonlyArray<OrchestrationV2PlanStep> =>
  statuses.map((status, index) => ({
    id: `step-${index + 1}` as OrchestrationV2PlanStep["id"],
    text: `Step ${index + 1}` as OrchestrationV2PlanStep["text"],
    status,
  }));

const makeTodoPlan = (input: {
  readonly id: string;
  readonly runId: string | null;
  readonly status?: OrchestrationV2PlanArtifact["status"];
  readonly steps?: ReadonlyArray<OrchestrationV2PlanStep["status"]>;
}): OrchestrationV2PlanArtifact => ({
  id: PlanId.make(input.id),
  threadId: THREAD_ID,
  runId: input.runId === null ? null : RunId.make(input.runId),
  nodeId: NODE_ID,
  kind: "todo_list",
  status: input.status ?? "active",
  steps: makeSteps(input.steps ?? ["pending"]),
});

const makeProposedPlan = (input: {
  readonly id: string;
  readonly runId: string | null;
}): OrchestrationV2PlanArtifact => ({
  id: PlanId.make(input.id),
  threadId: THREAD_ID,
  runId: input.runId === null ? null : RunId.make(input.runId),
  nodeId: NODE_ID,
  kind: "proposed_plan",
  status: "active",
  markdown: "# Plan",
});

const makeRun = (input: {
  readonly id: string;
  readonly ordinal: number;
  readonly status?: OrchestrationV2Run["status"];
}): Pick<OrchestrationV2Run, "id" | "ordinal" | "status"> => ({
  id: RunId.make(input.id),
  ordinal: input.ordinal,
  status: input.status ?? "completed",
});

const makeTodoItem = (input: {
  readonly id: string;
  readonly runId: string | null;
  readonly planId: string;
  readonly ordinal: number;
}): OrchestrationV2TurnItem =>
  ({
    id: TurnItemId.make(input.id),
    threadId: THREAD_ID,
    runId: input.runId === null ? null : RunId.make(input.runId),
    nodeId: NODE_ID,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    status: "completed",
    title: null,
    startedAt: NOW,
    completedAt: NOW,
    updatedAt: NOW,
    type: "todo_list",
    planId: PlanId.make(input.planId),
    steps: [],
  }) as unknown as OrchestrationV2TurnItem;

describe("pickLatestTodoList and unitsOf", () => {
  it("breaks same-run ties by todo_list turn-item ordinal even when plan_id order is reversed", () => {
    const planA = makeTodoPlan({ id: "plan-a", runId: "run-1", steps: ["completed", "pending"] });
    const planZ = makeTodoPlan({ id: "plan-z", runId: "run-1", steps: ["pending"] });

    const picked = pickLatestTodoList({
      plans: [planZ, planA],
      runs: [makeRun({ id: "run-1", ordinal: 1 })],
      runTodoItems: [
        makeTodoItem({ id: "item-1", runId: "run-1", planId: "plan-z", ordinal: 1 }),
        makeTodoItem({ id: "item-2", runId: "run-1", planId: "plan-a", ordinal: 2 }),
      ],
    });

    expect(picked?.id).toBe("plan-a");
    expect(unitsOf(picked)).toEqual({ done: 1, total: 2 });
  });

  it("falls back to highest plan_id on a same-run tie when no matching todo_list turn item exists", () => {
    const planA = makeTodoPlan({ id: "plan-a", runId: "run-1", steps: ["completed"] });
    const planZ = makeTodoPlan({ id: "plan-z", runId: "run-1", steps: ["pending", "pending"] });

    const picked = pickLatestTodoList({
      plans: [planA, planZ],
      runs: [makeRun({ id: "run-1", ordinal: 1 })],
      runTodoItems: [
        // Item from a different run must be ignored.
        makeTodoItem({ id: "item-other", runId: "run-other", planId: "plan-a", ordinal: 1 }),
      ],
    });

    expect(picked?.id).toBe("plan-z");
    expect(unitsOf(picked)).toEqual({ done: 0, total: 2 });
  });

  it("returns null units for an empty latest todo_list without falling back to an older run", () => {
    const older = makeTodoPlan({ id: "plan-1", runId: "run-1", steps: ["completed", "pending"] });
    const newerEmpty = makeTodoPlan({ id: "plan-2", runId: "run-2", steps: [] });

    const picked = pickLatestTodoList({
      plans: [older, newerEmpty],
      runs: [makeRun({ id: "run-1", ordinal: 1 }), makeRun({ id: "run-2", ordinal: 2 })],
      runTodoItems: [],
    });

    expect(picked?.id).toBe("plan-2");
    expect(unitsOf(picked)).toBeNull();
  });

  it("skips superseded plans and non-todo_list plans", () => {
    const older = makeTodoPlan({ id: "plan-1", runId: "run-1", steps: ["completed", "pending"] });
    const superseded = makeTodoPlan({
      id: "plan-2",
      runId: "run-2",
      status: "superseded",
      steps: ["pending"],
    });
    const proposed = makeProposedPlan({ id: "plan-3", runId: "run-3" });

    const picked = pickLatestTodoList({
      plans: [older, superseded, proposed],
      runs: [
        makeRun({ id: "run-1", ordinal: 1 }),
        makeRun({ id: "run-2", ordinal: 2 }),
        makeRun({ id: "run-3", ordinal: 3 }),
      ],
      runTodoItems: [],
    });

    expect(picked?.id).toBe("plan-1");
    expect(unitsOf(picked)).toEqual({ done: 1, total: 2 });
  });

  it("keeps plans from rolled_back runs eligible (rollback parity)", () => {
    const older = makeTodoPlan({ id: "plan-1", runId: "run-1", steps: ["completed"] });
    const rolledBack = makeTodoPlan({
      id: "plan-2",
      runId: "run-2",
      steps: ["completed", "running", "pending"],
    });

    const picked = pickLatestTodoList({
      plans: [older, rolledBack],
      runs: [
        makeRun({ id: "run-1", ordinal: 1, status: "completed" }),
        makeRun({ id: "run-2", ordinal: 2, status: "rolled_back" }),
      ],
      runTodoItems: [],
    });

    expect(picked?.id).toBe("plan-2");
    expect(unitsOf(picked)).toEqual({ done: 1, total: 3 });
  });

  it("selects highest plan_id active run-less plan when no run-owned list exists, and ignores completed run-less plans", () => {
    const runlessA = makeTodoPlan({
      id: "plan-a",
      runId: null,
      status: "active",
      steps: ["pending"],
    });
    const runlessZ = makeTodoPlan({
      id: "plan-z",
      runId: null,
      status: "active",
      steps: ["completed", "pending"],
    });
    const runlessCompleted = makeTodoPlan({
      id: "plan-zz",
      runId: null,
      status: "completed",
      steps: ["completed"],
    });

    const pickedActive = pickLatestTodoList({
      plans: [runlessA, runlessZ, runlessCompleted],
      runs: [],
      runTodoItems: [],
    });
    expect(pickedActive?.id).toBe("plan-z");

    const pickedOnlyCompleted = pickLatestTodoList({
      plans: [runlessCompleted],
      runs: [],
      runTodoItems: [],
    });
    expect(pickedOnlyCompleted).toBeNull();
    expect(unitsOf(pickedOnlyCompleted)).toBeNull();
  });

  it("counts only completed steps as done; running and pending count as not done", () => {
    const plan = makeTodoPlan({
      id: "plan-1",
      runId: "run-1",
      steps: ["completed", "running", "pending", "completed", "running"],
    });

    expect(
      unitsOf(plan as Extract<OrchestrationV2PlanArtifact, { readonly kind: "todo_list" }>),
    ).toEqual({
      done: 2,
      total: 5,
    });
  });
});

describe("readNativeProgress", () => {
  it.effect("makes no turnItems call for a single run-owned plan", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      const world = new FakeWorld();
      world.add(THREAD_ID);
      world.records.set(THREAD_ID, {
        plans: [makeTodoPlan({ id: "plan-1", runId: "run-1", steps: ["completed", "pending"] })],
        runs: [makeRun({ id: "run-1", ordinal: 1 })],
        turnItems: [],
      });

      const progress = yield* readNativeProgress(THREAD_ID).pipe(Effect.provide(world.layer));

      expect(progress).toEqual({ done: 1, total: 2 });
      expect(world.calls).toEqual([
        `getThreadRecords:${THREAD_ID}:plans`,
        `getThreadRecords:${THREAD_ID}:runs`,
      ]);
    }),
  );

  it.effect(
    "fetches turnItems with turnItemTypes: ['todo_list'] on a same-run tie and picks by item ordinal",
    () =>
      Effect.gen(function* () {
        resetTreeCacheForTests();
        const world = new FakeWorld();
        world.add(THREAD_ID);
        world.records.set(THREAD_ID, {
          plans: [
            makeTodoPlan({ id: "plan-z", runId: "run-1", steps: ["pending"] }),
            makeTodoPlan({
              id: "plan-a",
              runId: "run-1",
              steps: ["completed", "completed", "pending"],
            }),
          ],
          runs: [makeRun({ id: "run-1", ordinal: 1 })],
          turnItems: [
            makeTodoItem({ id: "item-1", runId: "run-1", planId: "plan-z", ordinal: 1 }),
            makeTodoItem({ id: "item-2", runId: "run-1", planId: "plan-a", ordinal: 2 }),
          ],
        });

        const seenFilters: Array<{
          readonly fields: ReadonlyArray<string> | undefined;
          readonly filter: unknown;
        }> = [];
        const spyLayer = Layer.effect(
          ThreadManagementService.ThreadManagementService,
          Effect.gen(function* () {
            const base = yield* ThreadManagementService.ThreadManagementService;
            return {
              ...base,
              getThreadRecords: (id, fields, filter) => {
                seenFilters.push({ fields, filter });
                return base.getThreadRecords(id, fields, filter);
              },
            };
          }),
        ).pipe(Layer.provide(world.layer));

        const progress = yield* readNativeProgress(THREAD_ID).pipe(Effect.provide(spyLayer));

        expect(progress).toEqual({ done: 2, total: 3 });
        expect(world.calls).toEqual([
          `getThreadRecords:${THREAD_ID}:plans`,
          `getThreadRecords:${THREAD_ID}:runs`,
          `getThreadRecords:${THREAD_ID}:turnItems`,
        ]);
        expect(seenFilters[2]).toEqual({
          fields: ["turnItems"],
          filter: { turnItemRunId: RunId.make("run-1"), turnItemTypes: ["todo_list"] },
        });
      }),
  );

  it.effect("caches the result across repeated reads and invalidates on run.updated", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      const world = new FakeWorld();
      world.add(THREAD_ID);
      world.records.set(THREAD_ID, {
        plans: [makeTodoPlan({ id: "plan-1", runId: "run-1", steps: ["completed", "pending"] })],
        runs: [makeRun({ id: "run-1", ordinal: 1 })],
        turnItems: [],
      });

      const first = yield* readNativeProgress(THREAD_ID).pipe(Effect.provide(world.layer));
      const second = yield* readNativeProgress(THREAD_ID).pipe(Effect.provide(world.layer));

      expect(first).toEqual({ done: 1, total: 2 });
      expect(second).toEqual({ done: 1, total: 2 });
      expect(
        world.calls.filter((call) => call === `getThreadRecords:${THREAD_ID}:plans`),
      ).toHaveLength(1);

      noteTreeEvent({
        threadId: THREAD_ID,
        type: "run.updated",
        payload: {},
      } as unknown as OrchestrationV2DomainEvent);

      world.records.set(THREAD_ID, {
        plans: [makeTodoPlan({ id: "plan-1", runId: "run-1", steps: ["completed", "completed"] })],
        runs: [makeRun({ id: "run-1", ordinal: 1 })],
        turnItems: [],
      });

      const third = yield* readNativeProgress(THREAD_ID).pipe(Effect.provide(world.layer));
      expect(third).toEqual({ done: 2, total: 2 });
      expect(
        world.calls.filter((call) => call === `getThreadRecords:${THREAD_ID}:plans`),
      ).toHaveLength(2);
    }),
  );

  it.effect("returns null on a failing getThreadRecords call without caching the failure", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      const world = new FakeWorld();
      world.add(THREAD_ID);
      world.records.set(THREAD_ID, {
        plans: [makeTodoPlan({ id: "plan-1", runId: "run-1", steps: ["completed", "pending"] })],
        runs: [makeRun({ id: "run-1", ordinal: 1 })],
        turnItems: [],
      });
      world.failing.add(`getThreadRecords:${THREAD_ID}`);

      const failedResult = yield* readNativeProgress(THREAD_ID).pipe(Effect.provide(world.layer));
      expect(failedResult).toBeNull();

      world.failing.delete(`getThreadRecords:${THREAD_ID}`);
      const recovered = yield* readNativeProgress(THREAD_ID).pipe(Effect.provide(world.layer));
      expect(recovered).toEqual({ done: 1, total: 2 });
      expect(
        world.calls.filter((call) => call === `getThreadRecords:${THREAD_ID}:plans`),
      ).toHaveLength(2);
    }),
  );
});
