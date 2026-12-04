import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { resetBurnForTests } from "../orchestration/usage/burn.ts";
import * as Store from "./store.ts";
import { buildScriptTimeline } from "./timeline.ts";

const RUN = "run-timeline";
const THREAD = "thread-caller";

const childThreads: Record<string, string> = {
  "child-p0": "thread-p0",
  "child-p1": "thread-p1",
  "child-l": "thread-l",
  "child-r": "thread-r",
};

const turnsOf: Record<string, ReadonlyArray<Record<string, unknown>>> = {
  "thread-p0": [usageTurn("p0", 60, 40)],
  "thread-p1": [usageTurn("p1", 30, 10)],
  "thread-l": [usageTurn("l", 5, 2)],
  "thread-r": [{ id: "r", runAttemptId: null, model: null, status: "running" }],
};

function usageTurn(id: string, inputTokens: number, outputTokens: number) {
  return {
    id,
    runAttemptId: null,
    model: null,
    status: "completed",
    turnTokenUsage: { usageStatus: "complete", inputTokens, outputTokens },
  };
}

const model = (name: string) => JSON.stringify({ instanceId: "codex", model: name });

const workflows = (parentEndedAt: string | null, parentMissing = false) =>
  Layer.mock(Workflows.Workflows)({
    get: (runId) => {
      if (runId === RUN) {
        return parentMissing
          ? Effect.fail(new Workflows.WorkflowRunNotFoundError({ runId }))
          : Effect.succeed({
              run: {
                runId,
                status: parentEndedAt === null ? "running" : "completed",
                startedAt: "2026-01-01T00:00:00.000Z",
                endedAt: parentEndedAt,
              },
              steps: [],
              references: [],
            } as never);
      }
      const threadId = childThreads[runId];
      return threadId === undefined
        ? Effect.fail(new Workflows.WorkflowRunNotFoundError({ runId }))
        : Effect.succeed({
            run: { runId, status: "running" },
            steps: [{ kind: "agent", threadId }],
            references: [],
          } as never);
    },
  });

const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadShell: () => Effect.succeed(null as never),
  getThreadRecords: (threadId) =>
    Effect.succeed({ providerTurns: turnsOf[threadId] ?? [], attempts: [], runs: [] } as never),
});

const attempt = (callName: string, over: Partial<Store.AttemptInput> = {}): Store.AttemptInput => ({
  runId: RUN,
  callName,
  payloadJson: "{}",
  payloadHash: `hash-${callName}`,
  reservationId: `res-${callName}`,
  ...over,
});

const seed = Effect.gen(function* () {
  const store = yield* Store.WorkflowsJobStore;
  yield* store.admit({
    startKey: "key",
    hostVersion: 1,
    callerThreadId: THREAD,
    projectId: "project",
    payloadJson: JSON.stringify({ meta: { name: "timeline" }, concurrency: 3 }),
  });
  yield* store.started("key", RUN);

  yield* store.appendCall(RUN, "plan", { label: "Plan", phase: "review", call: {} });
  yield* store.journalAttempt(attempt("plan", { modelJson: model("gpt-a") }));
  yield* store.bindAttemptChild(RUN, "plan", "child-p0");
  yield* store.appendAttempt({
    runId: RUN,
    callName: "plan",
    attemptIndex: 1,
    attemptKey: "plan~a1",
    payloadJson: "{}",
    payloadHash: "hash-plan-1",
    modelJson: model("gpt-b"),
    routeJson: null,
    decisionJson: "{}",
    failed: { attemptKey: "plan", tokenDelta: 100, tokenUnknown: false },
  });
  yield* store.bindAttemptChild(RUN, "plan~a1", "child-p1");
  yield* store.closeAttempt(RUN, "plan~a1", "settled");
  yield* store.appendBudget(RUN, "plan", {
    delta: 999,
    usageUnknown: false,
    threadId: "thread-p1",
  });
  yield* store.appendSettle(RUN, "plan", { outcome: { ok: true } });

  yield* store.appendCall(RUN, "fix", { label: "Fix", phase: "fix", call: {} });
  yield* store.decideAttempt({ ...attempt("fix"), capacity: { _tag: "Full" } });

  yield* store.appendCall(RUN, "again", { label: null, phase: "review", call: {} });
  yield* store.refuseAttempt(attempt("again", { reservationId: null }), {
    kind: "refused",
    reason: "no",
  });

  yield* store.appendCall(RUN, "halted", { call: {} });
  yield* store.journalAttempt(attempt("halted"));
  yield* store.bindAttemptChild(RUN, "halted", "child-gone");
  yield* store.closeAttempt(RUN, "halted", "stopped");

  yield* store.appendCall(RUN, "legacy", {
    phase: "review",
    call: { model: { instanceId: "codex", model: "gpt-old" } },
  });
  yield* store.setChild(RUN, "legacy", "child-l");
  yield* store.appendSettle(RUN, "legacy", { outcome: { ok: false, reason: "bad" } });

  yield* store.appendCall(RUN, "reused", { reused: { fromRunId: "old" }, call: {} });
  yield* store.appendSettle(RUN, "reused", { outcome: { ok: true } });

  yield* store.appendCall(RUN, "refusedOld", { refused: { name: "LimitError", message: "x" } });
  yield* store.appendCall(RUN, "startRefusedOld", { startRefused: { reason: "x" } });

  yield* store.appendCall(RUN, "running", { call: {} });
  yield* store.journalAttempt(attempt("running", { modelJson: model("gpt-r") }));
  yield* store.bindAttemptChild(RUN, "running", "child-r");
  return store;
});

const build = (
  options: {
    readonly parentEndedAt?: string | null;
    readonly parentMissing?: boolean;
    readonly seedMore?: (
      store: Store.WorkflowsJobStore["Service"],
    ) => Effect.Effect<unknown, Store.WorkflowsStoreError>;
  } = {},
) =>
  Effect.gen(function* () {
    resetBurnForTests();
    const store = yield* seed;
    if (options.seedMore !== undefined) yield* options.seedMore(store);
    const snapshot = (yield* store.readSnapshot(RUN, 10))!;
    return yield* buildScriptTimeline(snapshot);
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        Store.layerMemory,
        workflows(options.parentEndedAt ?? null, options.parentMissing),
        threads,
      ),
    ),
  );

const callOf = (
  timeline: { readonly calls: ReadonlyArray<{ readonly callName: string }> },
  name: string,
) => timeline.calls.find((call) => call.callName === name) as Record<string, any>;

it.effect("keeps repeated phases apart and leaves unphased calls without a phase", () =>
  Effect.gen(function* () {
    const timeline = yield* build();
    expect(timeline).toMatchObject({
      version: 1,
      runId: RUN,
      startedAt: "2026-01-01T00:00:00.000Z",
      endedAt: null,
      concurrency: 3,
    });
    expect(timeline.phases.map(({ phase, seq }) => [phase, seq])).toEqual([
      ["review", 0],
      ["fix", 1],
      ["review", 2],
    ]);
    expect(timeline.calls.map((call) => [call.callName, call.phase, call.phaseSeq])).toEqual([
      ["plan", "review", 0],
      ["fix", "fix", 1],
      ["again", "review", 2],
      ["halted", null, null],
      ["legacy", "review", 2],
      ["reused", null, null],
      ["refusedOld", null, null],
      ["startRefusedOld", null, null],
      ["running", null, null],
    ]);
  }),
);

it.effect(
  "keeps each attempt of a retried call with its worker's own tokens, not budget events",
  () =>
    Effect.gen(function* () {
      const plan = callOf(yield* build(), "plan");
      expect(plan.label).toBe("Plan");
      expect(plan.attempts).toEqual([
        {
          attempt: 0,
          childRunId: "child-p0",
          threadId: "thread-p0",
          model: "gpt-a",
          startedAt: expect.any(String),
          endedAt: expect.any(String),
          outcome: "failed",
          tokens: { total: 100, unknown: false },
        },
        {
          attempt: 1,
          childRunId: "child-p1",
          threadId: "thread-p1",
          model: "gpt-b",
          startedAt: expect.any(String),
          endedAt: expect.any(String),
          outcome: "completed",
          tokens: { total: 40, unknown: false },
        },
      ]);
    }),
);

it.effect("reports held, refused, stopped and running attempts", () =>
  Effect.gen(function* () {
    const timeline = yield* build();
    expect(callOf(timeline, "fix").attempts).toEqual([
      expect.objectContaining({
        childRunId: null,
        threadId: null,
        endedAt: null,
        outcome: "held",
        tokens: { total: 0, unknown: false },
      }),
    ]);
    expect(callOf(timeline, "again").attempts[0]).toMatchObject({
      outcome: "refused",
      endedAt: expect.any(String),
      tokens: { total: 0, unknown: false },
    });
    expect(callOf(timeline, "halted").attempts[0]).toMatchObject({
      childRunId: "child-gone",
      threadId: null,
      outcome: "failed",
      tokens: { total: 0, unknown: true },
    });
    expect(callOf(timeline, "running").attempts[0]).toMatchObject({
      threadId: "thread-r",
      model: "gpt-r",
      endedAt: null,
      outcome: null,
      tokens: { total: 0, unknown: true },
    });
  }),
);

it.effect("rebuilds one attempt for calls journaled before attempts were recorded", () =>
  Effect.gen(function* () {
    const timeline = yield* build();
    expect(callOf(timeline, "legacy").attempts).toEqual([
      {
        attempt: 0,
        childRunId: "child-l",
        threadId: "thread-l",
        model: "gpt-old",
        startedAt: expect.any(String),
        endedAt: expect.any(String),
        outcome: "failed",
        tokens: { total: 7, unknown: false },
      },
    ]);
    expect(callOf(timeline, "reused").attempts[0]).toMatchObject({
      attempt: 0,
      outcome: "reused",
      tokens: { total: 0, unknown: false },
    });
    expect(callOf(timeline, "refusedOld").attempts[0]).toMatchObject({
      outcome: "refused",
      tokens: { total: 0, unknown: false },
    });
    expect(callOf(timeline, "startRefusedOld").attempts[0]).toMatchObject({
      outcome: "failed",
      tokens: { total: 0, unknown: false },
    });
  }),
);

it.effect("reads the span from the upstream run, or from the journal when it is gone", () =>
  Effect.gen(function* () {
    const ended = yield* build({ parentEndedAt: "2026-01-01T00:09:00.000Z" });
    expect(ended.endedAt).toBe("2026-01-01T00:09:00.000Z");
    const missing = yield* build({ parentMissing: true });
    expect(missing.startedAt).not.toBe("2026-01-01T00:00:00.000Z");
    expect(missing.startedAt <= missing.calls[0]!.attempts[0]!.startedAt).toBe(true);
    expect(missing.endedAt).toBeNull();
  }),
);

it.effect("carries each steer with its reconciled state and landed run", () =>
  Effect.gen(function* () {
    expect((yield* build()).steers).toEqual([]);
    const steer = (store: Store.WorkflowsJobStore["Service"], seq: number) =>
      store.insertSteer({
        runId: RUN,
        callName: "running",
        attemptIndex: 0,
        childRunId: "child-r",
        childThreadId: "thread-r",
        targetRunId: "turn-r",
        text: `steer ${seq}`,
        by: "owner",
        seq,
      });
    const timeline = yield* build({
      seedMore: (store) =>
        Effect.gen(function* () {
          yield* steer(store, 1);
          yield* store.updateSteer(RUN, 1, { state: "queued" });
          yield* store.updateSteer(RUN, 1, { state: "started_followup", landedRunId: "followup" });
          yield* steer(store, 2);
          yield* store.updateSteer(RUN, 2, { state: "rejected", error: "Run turn-r is stopping." });
          yield* steer(store, 3);
          yield* store.updateSteer(RUN, 3, { state: "queued" });
        }),
    });
    expect(timeline.steers).toEqual([
      {
        seq: 1,
        callName: "running",
        attemptIndex: 0,
        childThreadId: "thread-r",
        targetRunId: "turn-r",
        state: "started_followup",
        landedRunId: "followup",
        message: "the worker's turn had just ended; your text started a follow-up turn",
        error: null,
        at: expect.any(String),
        updatedAt: expect.any(String),
      },
      expect.objectContaining({
        seq: 2,
        state: "rejected",
        landedRunId: null,
        message: "Run turn-r is stopping.",
        error: "Run turn-r is stopping.",
      }),
      expect.objectContaining({
        seq: 3,
        state: "queued",
        message: "queued to steer or follow up when the worker accepts input",
      }),
    ]);
  }),
);
