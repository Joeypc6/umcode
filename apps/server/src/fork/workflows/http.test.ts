import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import type * as Scope from "effect/Scope";
import { HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { resetBurnForTests } from "../orchestration/usage/burn.ts";
import { routeLayer } from "./http.ts";
import * as Store from "./store.ts";

const THREAD = "thread-http";
const RUN = "run-http";
const OTHER_RUN = "run-other";
const OTHER_THREAD = "thread-other";

interface Options {
  readonly runStatus?: "running" | "completed" | "stopped";
  readonly getFails?: boolean;
  readonly workerTurn?: string;
}

const seedJob = (
  store: Store.WorkflowsJobStore["Service"],
  runId: string,
  callerThreadId: string,
) =>
  Effect.gen(function* () {
    const startKey = `script:${runId}`;
    yield* store.admit({
      startKey,
      hostVersion: 1,
      callerThreadId,
      projectId: "project-a",
      payloadJson: JSON.stringify({ meta: { name: "review", tokenBudget: 500 } }),
    });
    yield* store.started(startKey, runId);
  });

const harness = (options: Options = {}) =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = path.join(config.stateDir, "fork");
    yield* fileSystem.makeDirectory(directory, { recursive: true });
    const seedContext = yield* Layer.build(
      Store.layerFile(path.join(directory, "workflows.sqlite")),
    );
    const seedStore = Context.get(seedContext, Store.WorkflowsJobStore);
    yield* seedJob(seedStore, RUN, THREAD);
    yield* seedJob(seedStore, OTHER_RUN, OTHER_THREAD);
    yield* seedStore.appendCall(RUN, "a·1", { label: "A", phase: "Plan", callHash: "h", call: {} });
    yield* seedStore.setChild(RUN, "a·1", "child-a");
    yield* seedStore.appendBudget(RUN, "a·1", { delta: 120, usageUnknown: false });
    yield* seedStore.appendLog(RUN, { n: 1, text: "hello", phase: "Plan" });

    const workflows = Layer.mock(Workflows.Workflows)({
      get: (runId) =>
        options.getFails === true && runId === RUN
          ? Effect.fail(new Workflows.WorkflowRunNotFoundError({ runId }))
          : Effect.succeed({
              run: {
                runId,
                status: options.runStatus ?? "running",
                detail: options.runStatus === "stopped" ? "boom" : null,
                result: null,
                startedAt: "2026-01-01T00:00:00.000Z",
                updatedAt: "2026-01-01T00:00:05.000Z",
                endedAt:
                  options.runStatus === undefined || options.runStatus === "running"
                    ? null
                    : "2026-01-01T00:00:09.000Z",
              },
              steps: [{ kind: "agent", threadId: "thread-child" }],
              references: [],
            } as never),
    });
    const scopesOf = (header: string | undefined) =>
      header === "read"
        ? [AuthOrchestrationReadScope]
        : header === "operate"
          ? [AuthOrchestrationOperateScope]
          : [AuthOrchestrationReadScope, AuthOrchestrationOperateScope];
    const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
      authenticateHttpRequest: (request) =>
        request.headers["x-test-session"] === "none"
          ? Effect.fail(new EnvironmentAuth.ServerAuthMissingCredentialError())
          : Effect.succeed({ scopes: scopesOf(request.headers["x-test-session"]) } as never),
    });
    const sessions = Layer.mock(SessionStore.SessionStore, {
      cookieName: "test",
      legacyCookieName: undefined,
      awaitInvalidation: () => Effect.never,
    });
    const landed = new Map<string, string>();
    const dispatched: Array<{ readonly threadId: string; readonly messageId: string }> = [];
    const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
      getThreadShell: (id) =>
        Effect.succeed(
          options.workerTurn === undefined
            ? (null as never)
            : liveThreadShell(ThreadId.make(id), { activeRunId: RunId.make(options.workerTurn) }),
        ),
      dispatch: (command) =>
        Effect.sync(() => {
          if (command.type === "message.dispatch" && command.dispatchMode.type === "steer_active") {
            dispatched.push({ threadId: command.threadId, messageId: command.messageId });
            landed.set(command.messageId, command.dispatchMode.targetRunId);
          }
          return { replayed: false, storedEvents: [] } as never;
        }),
      getThreadRecords: (_id, _fields, filter) =>
        Effect.succeed({
          messages: [...landed]
            .filter(([id]) => filter?.messageIds?.some((wanted) => wanted === id) === true)
            .map(([id, runId]) => ({ id, runId })),
          providerTurns: [
            {
              id: "turn-1",
              runAttemptId: null,
              model: null,
              status: "completed",
              turnTokenUsage: { usageStatus: "complete", inputTokens: 30, outputTokens: 12 },
            },
          ],
          attempts: [],
          runs: [],
        } as never),
    });
    resetBurnForTests();
    const services = Layer.mergeAll(workflows, auth, sessions, threads);
    const requestContext = yield* Layer.build(services);
    const { handler, dispose } = HttpRouter.toWebHandler(
      routeLayer.pipe(
        Layer.provide(services),
        Layer.provide(Layer.succeed(ServerConfig.ServerConfig, config)),
        Layer.provide(NodeServices.layer),
      ),
      { disableLogger: true },
    );
    yield* Effect.addFinalizer(() => Effect.promise(dispose));
    const call = (
      route: string,
      init: {
        readonly session?: string;
        readonly method?: "GET" | "POST";
        readonly body?: unknown;
        readonly raw?: string;
        readonly headers?: Record<string, string>;
      } = {},
    ) =>
      Effect.promise(async () => {
        const hasBody = init.body !== undefined || init.raw !== undefined;
        const response = await handler(
          new Request(`http://localhost/api/fork/workflows/${route}`, {
            method: init.method ?? "GET",
            headers: {
              ...(init.session === undefined ? {} : { "x-test-session": init.session }),
              ...(hasBody ? { "content-type": "application/json" } : {}),
              ...init.headers,
            },
            ...(hasBody ? { body: init.raw ?? JSON.stringify(init.body) } : {}),
          }),
          requestContext,
        );
        if (response.headers.get("content-type")?.includes("text/event-stream") === true) {
          await response.body?.cancel();
          return { status: response.status, json: null };
        }
        const text = await response.text();
        return {
          status: response.status,
          json: text === "" ? null : (JSON.parse(text) as Record<string, any>),
        };
      });
    return { call, seedStore, dispatched };
  });

const run = <A, E>(
  body: Effect.Effect<
    A,
    E,
    FileSystem.FileSystem | Path.Path | ServerConfig.ServerConfig | Scope.Scope
  >,
) =>
  Effect.scoped(
    body.pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "wf-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer));

const EVENTS = `runs/${RUN}/events?threadId=${THREAD}`;

it.live("rejects missing credentials and missing scopes on every route", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      for (const route of [EVENTS, `threads/${THREAD}/runs`, `threads/${THREAD}/events/stream`]) {
        expect((yield* call(route, { session: "none" })).status).toBe(401);
        const denied = yield* call(route, { session: "operate" });
        expect(denied.status).toBe(403);
        expect(denied.json?.error).toBe("forbidden");
      }
    }),
  ),
);

it.live("serves no stop route and no per-run stream", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      expect((yield* call(`runs/${RUN}/events/stream?threadId=${THREAD}`)).status).toBe(404);
      expect((yield* call(`runs/${RUN}/stop`)).status).toBe(404);
    }),
  ),
);

it.live("answers 400 for a missing threadId", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      expect((yield* call(`runs/${RUN}/events`)).status).toBe(400);
    }),
  ),
);

it.live("answers the same 404 for a missing run and for another thread's run", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      const missing = yield* call(`runs/nope/events?threadId=${THREAD}`);
      expect(missing.status).toBe(404);
      expect(missing.json?.error).toBe("run_not_found");
      const other = yield* call(`runs/${OTHER_RUN}/events?threadId=${THREAD}`);
      expect(other).toEqual(missing);
    }),
  ),
);

it.live("reads the job, logs, budget and phases of the caller's own run", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      const response = yield* call(EVENTS);
      expect(response.status).toBe(200);
      expect(response.json).toMatchObject({
        runId: RUN,
        job: {
          name: "review",
          status: "running",
          state: "running",
          outcome: null,
          paused: false,
          pausedBy: null,
          held: { paused: 0, capacity: 0 },
        },
        logs: [{ phase: "Plan", text: "hello" }],
        budget: { total: 500, spent: 120, usageUnknown: false },
        phases: [
          {
            phase: "Plan",
            children: [
              { callName: "a·1", label: "A", childRunId: "child-a", threadId: "thread-child" },
            ],
          },
        ],
      });
      expect(Object.keys(response.json!).sort()).toEqual([
        "budget",
        "job",
        "logs",
        "phases",
        "runId",
        "version",
      ]);
    }),
  ),
);

it.live("reports the error of a run that ended without a result", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness({ runStatus: "stopped" });
      const response = yield* call(EVENTS);
      expect(response.json?.job).toMatchObject({ status: "stopped", error: "boom" });
    }),
  ),
);

it.live("lists the thread's script runs from upstream and no other thread's", () =>
  run(
    Effect.gen(function* () {
      const { call, seedStore } = yield* harness();
      yield* seedJob(seedStore, "run-second", THREAD);
      const response = yield* call(`threads/${THREAD}/runs`);
      expect(response.status).toBe(200);
      expect(response.json?.version).toBe(1);
      const runs = response.json?.runs as Array<Record<string, unknown>>;
      expect(runs.map((entry) => entry.runId).toSorted()).toEqual([RUN, "run-second"]);
      expect(runs[0]).toEqual({
        runId: expect.any(String),
        name: "review",
        status: "running",
        state: "running",
        outcome: null,
        paused: false,
        startedAt: "2026-01-01T00:00:00.000Z",
        endedAt: null,
        updatedAt: "2026-01-01T00:00:05.000Z",
      });
      const other = yield* call(`threads/${OTHER_THREAD}/runs`);
      const otherRuns = (other.json?.runs ?? []) as Array<{ runId: string }>;
      expect(otherRuns.map((entry) => entry.runId)).toEqual([OTHER_RUN]);
      expect((yield* call("threads/thread-empty/runs")).json).toEqual({ version: 1, runs: [] });
    }),
  ),
);

it.live("lists a run from its job row when upstream no longer has it", () =>
  run(
    Effect.gen(function* () {
      const { call, seedStore } = yield* harness({ getFails: true });
      yield* seedStore.stopping(RUN, ["running"], "completed", "null");
      yield* seedStore.finish(RUN);
      yield* seedStore.ended(RUN, "completed", null, {
        commandId: "c",
        messageId: "m",
        threadId: THREAD,
        projectId: "project-a",
        text: "done",
      });
      const runs = (yield* call(`threads/${THREAD}/runs`)).json?.runs as Array<
        Record<string, unknown>
      >;
      expect(runs).toHaveLength(1);
      expect(runs[0]).toMatchObject({
        runId: RUN,
        name: "review",
        status: "completed",
        state: "ended",
        outcome: "completed",
        endedAt: expect.any(String),
      });
    }),
  ),
);

const post = (body: unknown, session?: string) =>
  ({ method: "POST", body, ...(session === undefined ? {} : { session }) }) as const;

const PHASE_4_POSTS = ["pause", "resume", "steer"] as const;
const steerBody = { threadId: THREAD, label: "A", text: "focus on tests" };
const bodyOf = (action: (typeof PHASE_4_POSTS)[number]) =>
  action === "steer" ? steerBody : { threadId: THREAD };

it.live(
  "guards the Phase 4 routes with the operate scope for writes and read for the timeline",
  () =>
    run(
      Effect.gen(function* () {
        const { call } = yield* harness();
        for (const action of PHASE_4_POSTS) {
          const route = `runs/${RUN}/${action}`;
          expect((yield* call(route, post(bodyOf(action), "none"))).status).toBe(401);
          const denied = yield* call(route, post(bodyOf(action), "read"));
          expect(denied.status).toBe(403);
          expect(denied.json?.error).toBe("forbidden");
        }
        const timeline = `runs/${RUN}/timeline?threadId=${THREAD}`;
        expect((yield* call(timeline, { session: "none" })).status).toBe(401);
        expect((yield* call(timeline, { session: "operate" })).status).toBe(403);
      }),
    ),
);

it.live("answers the same 404 to a Phase 4 route for a missing run and another thread's run", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      for (const action of PHASE_4_POSTS) {
        const missing = yield* call(`runs/nope/${action}`, post(bodyOf(action)));
        expect(missing.status, action).toBe(404);
        expect(missing.json?.error).toBe("run_not_found");
        const other = yield* call(`runs/${OTHER_RUN}/${action}`, post(bodyOf(action)));
        expect(other, action).toEqual(missing);
      }
      expect((yield* call(`runs/${OTHER_RUN}/timeline?threadId=${THREAD}`)).status).toBe(404);
      expect((yield* call(`runs/${RUN}/timeline`)).status).toBe(400);
    }),
  ),
);

it.live("refuses oversized, non-JSON and mismatched bodies before touching the run", () =>
  run(
    Effect.gen(function* () {
      const { call, seedStore } = yield* harness();
      for (const action of PHASE_4_POSTS) {
        const route = `runs/${RUN}/${action}`;
        const huge = yield* call(route, post({ ...bodyOf(action), text: "x".repeat(17 * 1024) }));
        expect(huge.status, action).toBe(413);
        expect(huge.json?.error).toBe("bad_request");
        expect((yield* call(route, { method: "POST", raw: "{nope" })).status).toBe(400);
        expect((yield* call(route, post({ threadId: 7 }))).status).toBe(400);
        const plain = yield* call(route, {
          method: "POST",
          raw: JSON.stringify(bodyOf(action)),
          headers: { "content-type": "text/plain" },
        });
        expect(plain.status).toBe(415);
      }
      expect((yield* call(`runs/${RUN}/steer`, post({ threadId: THREAD }))).status).toBe(400);
      expect((yield* seedStore.jobByRun(RUN))?.pausedAt).toBeNull();
    }),
  ),
);

it.live("pauses and resumes the caller's run and shows it on /events and /runs", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      const paused = yield* call(`runs/${RUN}/pause`, post({ threadId: THREAD }));
      expect(paused.status).toBe(200);
      expect(paused.json).toEqual({
        version: 1,
        runId: RUN,
        paused: true,
        pausedBy: "owner",
        pauseSeq: 1,
      });
      expect((yield* call(`runs/${RUN}/pause`, post({ threadId: THREAD }))).json?.pauseSeq).toBe(1);
      expect((yield* call(EVENTS)).json?.job).toMatchObject({
        paused: true,
        pausedBy: "owner",
        held: { paused: 0, capacity: 0 },
      });
      const runs = (yield* call(`threads/${THREAD}/runs`)).json?.runs as Array<
        Record<string, unknown>
      >;
      expect(runs.find((entry) => entry.runId === RUN)?.paused).toBe(true);
      const resumed = yield* call(`runs/${RUN}/resume`, post({ threadId: THREAD }));
      expect(resumed.json).toEqual({
        version: 1,
        runId: RUN,
        paused: false,
        pausedBy: null,
        pauseSeq: 2,
      });
      expect((yield* call(EVENTS)).json?.job).toMatchObject({ paused: false, pausedBy: null });
    }),
  ),
);

it.live("refuses to pause or resume a run that has ended", () =>
  run(
    Effect.gen(function* () {
      const { call, seedStore } = yield* harness();
      yield* seedStore.stopping(RUN, ["running"], "completed", "null");
      yield* seedStore.finish(RUN);
      yield* seedStore.ended(RUN, "completed", null, {
        commandId: "c",
        messageId: "m",
        threadId: THREAD,
        projectId: "project-a",
        text: "done",
      });
      for (const action of ["pause", "resume"] as const) {
        const response = yield* call(`runs/${RUN}/${action}`, post({ threadId: THREAD }));
        expect(response.status, action).toBe(400);
        expect(response.json?.error).toBe("bad_request");
      }
    }),
  ),
);

it.live("serves the run's timeline with worker tokens per attempt", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      const response = yield* call(`runs/${RUN}/timeline?threadId=${THREAD}`);
      expect(response.status).toBe(200);
      expect(response.json).toMatchObject({
        version: 1,
        runId: RUN,
        startedAt: "2026-01-01T00:00:00.000Z",
        endedAt: null,
        phases: [{ phase: "Plan", seq: 0 }],
        calls: [
          {
            callName: "a·1",
            label: "A",
            phase: "Plan",
            phaseSeq: 0,
            attempts: [
              {
                attempt: 0,
                childRunId: "child-a",
                threadId: "thread-child",
                outcome: null,
                tokens: { total: 42, unknown: false },
              },
            ],
          },
        ],
      });
    }),
  ),
);

const seedWorker = (store: Store.WorkflowsJobStore["Service"], name: string, childRunId: string) =>
  Effect.gen(function* () {
    yield* store.appendCall(RUN, name, { label: "worker", callHash: name, call: {} });
    yield* store.journalAttempt({
      runId: RUN,
      callName: name,
      payloadJson: "{}",
      payloadHash: name,
      reservationId: `res-${name}`,
    });
    yield* store.bindAttemptChild(RUN, name, childRunId);
  });

it.live("steers the pinned worker and refuses a settled one instead of its namesake", () =>
  run(
    Effect.gen(function* () {
      const { call, seedStore, dispatched } = yield* harness({ workerTurn: "turn-worker" });
      yield* seedWorker(seedStore, "w·1", "child-w1");
      yield* seedWorker(seedStore, "w·2", "child-w2");
      yield* seedStore.appendSettle(RUN, "w·1", { outcome: { ok: true } });
      const route = `runs/${RUN}/steer`;
      const pinned = { threadId: THREAD, label: "worker", text: "focus" };
      const settled = yield* call(route, post({ ...pinned, callName: "w·1", attemptIndex: 0 }));
      expect(settled.status).toBe(400);
      expect(settled.json).toMatchObject({
        error: "bad_request",
        message: "worker is not running",
      });
      const stale = yield* call(route, post({ ...pinned, callName: "w·2", attemptIndex: 3 }));
      expect(stale.status).toBe(400);
      expect(dispatched).toEqual([]);
      const steered = yield* call(route, post({ ...pinned, callName: "w·2", attemptIndex: 0 }));
      expect(steered.status).toBe(200);
      expect(steered.json).toEqual({
        version: 1,
        runId: RUN,
        seq: 1,
        callName: "w·2",
        attemptIndex: 0,
        childThreadId: "thread-child",
        targetRunId: "turn-worker",
        state: "steered",
        landedRunId: "turn-worker",
        message: "steered the active turn",
        error: null,
      });
      expect(dispatched).toEqual([
        { threadId: "thread-child", messageId: Store.steerIds(RUN, 1).messageId },
      ]);
      const timeline = yield* call(`runs/${RUN}/timeline?threadId=${THREAD}`);
      expect(timeline.json?.steers).toEqual([
        expect.objectContaining({ seq: 1, callName: "w·2", state: "steered" }),
      ]);
    }),
  ),
);
