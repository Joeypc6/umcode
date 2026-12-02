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
  readonly cancelFails?: boolean;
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

    const cancelled: Array<{ readonly runId: string; readonly reason: string | undefined }> = [];
    const workflows = Layer.mock(Workflows.Workflows)({
      get: (runId) =>
        Effect.succeed({
          run: {
            runId,
            status: options.runStatus ?? "running",
            detail: options.runStatus === "stopped" ? "boom" : null,
            result: null,
            endedAt:
              options.runStatus === undefined || options.runStatus === "running" ? null : "now",
          },
          steps: [{ kind: "agent", threadId: "thread-child" }],
          references: [],
        } as never),
      cancel: (runId, reason) =>
        Effect.gen(function* () {
          cancelled.push({ runId, reason });
          if (options.cancelFails === true) {
            return yield* new Workflows.WorkflowInputError({
              problem: "secret detail in /srv/worktrees",
            });
          }
        }),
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
    const services = Layer.mergeAll(workflows, auth);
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
      method: "GET" | "POST",
      route: string,
      init: { readonly session?: string; readonly body?: unknown; readonly raw?: string } = {},
    ) =>
      Effect.promise(async () => {
        const response = await handler(
          new Request(`http://localhost/api/fork/workflows/runs/${route}`, {
            method,
            headers: {
              ...(init.session === undefined ? {} : { "x-test-session": init.session }),
              ...(method === "POST" ? { "content-type": "application/json" } : {}),
            },
            ...(method === "POST" ? { body: init.raw ?? JSON.stringify(init.body ?? {}) } : {}),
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
    return { call, cancelled, seedStore };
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

it.live("rejects missing credentials and missing scopes on every route", () =>
  run(
    Effect.gen(function* () {
      const { call, cancelled } = yield* harness();
      for (const [method, route] of [
        ["GET", `${RUN}/events?threadId=${THREAD}`],
        ["GET", `${RUN}/events/stream?threadId=${THREAD}`],
        ["POST", `${RUN}/stop`],
      ] as const) {
        expect((yield* call(method, route, { session: "none" })).status).toBe(401);
        const wrong = method === "GET" ? "operate" : "read";
        const denied = yield* call(method, route, { session: wrong, body: { threadId: THREAD } });
        expect(denied.status).toBe(403);
        expect(denied.json?.error).toBe("forbidden");
      }
      expect(cancelled).toEqual([]);
    }),
  ),
);

it.live("answers 400 for a missing threadId or a bad stop body", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      expect((yield* call("GET", `${RUN}/events`)).status).toBe(400);
      expect((yield* call("GET", `${RUN}/events/stream`)).status).toBe(400);
      expect((yield* call("POST", `${RUN}/stop`, { raw: "not json" })).status).toBe(400);
      expect((yield* call("POST", `${RUN}/stop`, { body: { nope: true } })).json?.error).toBe(
        "bad_request",
      );
    }),
  ),
);

it.live("answers the same 404 for a missing run and for another thread's run", () =>
  run(
    Effect.gen(function* () {
      const { call, cancelled } = yield* harness();
      const missing = yield* call("GET", `nope/events?threadId=${THREAD}`);
      expect(missing.status).toBe(404);
      const other = yield* call("GET", `${OTHER_RUN}/events?threadId=${THREAD}`);
      expect(other).toEqual(missing);
      expect((yield* call("GET", `${OTHER_RUN}/events/stream?threadId=${THREAD}`)).status).toBe(
        404,
      );
      const stop = yield* call("POST", `${OTHER_RUN}/stop`, { body: { threadId: THREAD } });
      expect(stop.status).toBe(404);
      expect(stop.json).toEqual(missing.json);
      expect(cancelled).toEqual([]);
    }),
  ),
);

it.live("reads the job, logs, budget and phases of the caller's own run", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness();
      const response = yield* call("GET", `${RUN}/events?threadId=${THREAD}`);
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
      const response = yield* call("GET", `${RUN}/events?threadId=${THREAD}`);
      expect(response.json?.job).toMatchObject({ status: "stopped", error: "boom" });
    }),
  ),
);

it.live("stop cancels the caller's run once with the panel reason", () =>
  run(
    Effect.gen(function* () {
      const { call, cancelled } = yield* harness();
      const response = yield* call("POST", `${RUN}/stop`, { body: { threadId: THREAD } });
      expect(response.status).toBe(200);
      expect(response.json).toEqual({ version: 1, runId: RUN, status: "cancelling" });
      expect(cancelled).toEqual([{ runId: RUN, reason: "stopped from thread panel" }]);
    }),
  ),
);

it.live("stop on a run whose job ended cancels nothing", () =>
  run(
    Effect.gen(function* () {
      const { call, cancelled, seedStore } = yield* harness();
      yield* seedStore.stopping(RUN, ["running"], "completed", "null");
      yield* seedStore.finish(RUN);
      yield* seedStore.ended(RUN, "completed", null, {
        commandId: "c",
        messageId: "m",
        threadId: THREAD,
        projectId: "project-a",
        text: "done",
      });
      const response = yield* call("POST", `${RUN}/stop`, { body: { threadId: THREAD } });
      expect(response.json).toEqual({ version: 1, runId: RUN, status: "ended" });
      expect(cancelled).toEqual([]);
    }),
  ),
);

it.live("a failing cancel answers a generic 500 without the engine's text", () =>
  run(
    Effect.gen(function* () {
      const { call } = yield* harness({ cancelFails: true });
      const response = yield* call("POST", `${RUN}/stop`, { body: { threadId: THREAD } });
      expect(response.status).toBe(500);
      expect(JSON.stringify(response.json)).not.toContain("/srv/worktrees");
    }),
  ),
);
