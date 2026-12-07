import {
  ThreadId,
  type OrchestrationV2PlanArtifact,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type RunId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { nativeProgressCache, type UnitCount } from "./treeCache.ts";

export type TodoListPlan = Extract<OrchestrationV2PlanArtifact, { readonly kind: "todo_list" }>;

const isEligibleTodoList = (plan: OrchestrationV2PlanArtifact): plan is TodoListPlan =>
  plan.kind === "todo_list" && plan.status !== "superseded";

interface WinningRun {
  readonly runId: RunId;
  readonly candidates: ReadonlyArray<TodoListPlan>;
  readonly highestIdPlan: TodoListPlan;
}

const findWinningRun = (
  eligible: ReadonlyArray<TodoListPlan>,
  runs: ReadonlyArray<Pick<OrchestrationV2Run, "id" | "ordinal">>,
): WinningRun | null => {
  const ordinalByRun = new Map<RunId, number>(runs.map((run) => [run.id, run.ordinal]));
  let winningPlan: TodoListPlan | null = null;
  let winningOrdinal = -Infinity;

  for (const plan of eligible) {
    if (plan.runId === null) continue;
    const ordinal = ordinalByRun.get(plan.runId);
    if (ordinal === undefined) continue;
    if (
      winningPlan === null ||
      ordinal > winningOrdinal ||
      (ordinal === winningOrdinal && plan.id > winningPlan.id)
    ) {
      winningPlan = plan;
      winningOrdinal = ordinal;
    }
  }

  if (winningPlan === null || winningPlan.runId === null) return null;
  const runId = winningPlan.runId;
  const candidates = eligible.filter((plan) => plan.runId === runId);
  return { runId, candidates, highestIdPlan: winningPlan };
};

/** Pure: mirrors windowed ProjectionStore latestTodoList + findLatestTaskList for run-owned lists, plus active run-less fallback. */
export const pickLatestTodoList = (input: {
  readonly plans: ReadonlyArray<OrchestrationV2PlanArtifact>;
  readonly runs: ReadonlyArray<Pick<OrchestrationV2Run, "id" | "ordinal">>;
  readonly runTodoItems: ReadonlyArray<OrchestrationV2TurnItem>;
}): TodoListPlan | null => {
  const eligible = input.plans.filter(isEligibleTodoList);
  if (eligible.length === 0) return null;

  const winner = findWinningRun(eligible, input.runs);
  if (winner !== null) {
    if (winner.candidates.length === 1) return winner.candidates[0]!;
    const candidateById = new Map(winner.candidates.map((plan) => [plan.id, plan]));
    let matched: TodoListPlan | null = null;
    for (const item of input.runTodoItems) {
      if (item.type !== "todo_list" || item.runId !== winner.runId) continue;
      const candidate = candidateById.get(item.planId);
      if (candidate !== undefined) matched = candidate;
    }
    return matched ?? winner.highestIdPlan;
  }

  let bestRunless: TodoListPlan | null = null;
  for (const plan of eligible) {
    if (plan.runId !== null || plan.status !== "active") continue;
    if (bestRunless === null || plan.id > bestRunless.id) {
      bestRunless = plan;
    }
  }
  return bestRunless;
};

export const unitsOf = (list: TodoListPlan | null): UnitCount | null => {
  if (list === null || list.steps.length === 0) return null;
  let done = 0;
  for (const step of list.steps) {
    if (step.status === "completed") done += 1;
  }
  return { done, total: list.steps.length };
};

const readNativeProgressUncached = Effect.fn("OrchNativePlan.read")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const id = ThreadId.make(threadId);
  const { plans } = yield* threads.getThreadRecords(id, ["plans"]);
  const eligible = plans.filter(isEligibleTodoList);
  if (eligible.length === 0) return null;

  const runIds = [
    ...new Set(
      eligible.map((plan) => plan.runId).filter((runId): runId is RunId => runId !== null),
    ),
  ];
  if (runIds.length === 0) {
    return unitsOf(pickLatestTodoList({ plans, runs: [], runTodoItems: [] }));
  }

  const { runs } = yield* threads.getThreadRecords(id, ["runs"], { runIds });
  const winner = findWinningRun(eligible, runs);
  if (winner === null) {
    return unitsOf(pickLatestTodoList({ plans, runs, runTodoItems: [] }));
  }

  const runTodoItems =
    winner.candidates.length >= 2
      ? (yield* threads.getThreadRecords(id, ["turnItems"], {
          turnItemRunId: winner.runId,
          turnItemTypes: ["todo_list"],
        })).turnItems
      : [];

  return unitsOf(pickLatestTodoList({ plans, runs, runTodoItems }));
});

/** Cached in nativeProgressCache; never fails (a failed read returns null and is not cached). */
export const readNativeProgress = (
  threadId: string,
): Effect.Effect<UnitCount | null, never, ThreadManagementService.ThreadManagementService> =>
  nativeProgressCache
    .get(threadId, readNativeProgressUncached(threadId), () => true)
    .pipe(Effect.orElseSucceed(() => null));
