import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts";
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
import * as Workflows from "../../workflows/Workflows.ts";
import { routeLayer } from "./http.ts";
import * as Store from "./store.ts";

const THREAD = "thread-http";
const RUN = "run-http";
const OTHER_RUN = "run-other";
const OTHER_THREAD = "thread-other";

interface Options {
  readonly runStatus?: "running" | "completed" | "stopped";
  readonly getFails?: boolean;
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
    const services = Layer.mergeAll(workflows, auth, sessions);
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
    const call = (route: string, init: { readonly session?: string } = {}) =>
      Effect.promise(async () => {
        const response = await handler(
          new Request(`http://localhost/api/fork/workflows/${route}`, {
            method: "GET",
            headers: init.session === undefined ? {} : { "x-test-session": init.session },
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
    return { call, seedStore };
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
        job: { name: "review", status: "running", state: "running", outcome: null },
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
