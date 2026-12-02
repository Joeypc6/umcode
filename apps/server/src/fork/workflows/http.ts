import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ThreadId,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import { eventStreamResponse } from "../../eventStreamResponse.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import {
  ScriptRunChange,
  ScriptRunStopRequest,
  type ScriptRunEvents,
  type ScriptRunStopResponse,
  type ScriptRunsErrorResponse,
} from "./httpWire.ts";
import { scriptStatus } from "./status.ts";
import { type JobRow, storeLayer, WorkflowsJobStore } from "./store.ts";

const SCRIPT_RUNS_API_VERSION = 1;
const RUNS_ROUTE = "/api/fork/workflows/runs/:runId";
const BODY_LIMIT_BYTES = 16 * 1024;
const NO_STORE = { "cache-control": "no-store" };
const STOP_REASON = "stopped from thread panel";

const fail = (status: number, error: ScriptRunsErrorResponse["error"], message: string) =>
  HttpServerResponse.jsonUnsafe({ error, message }, { status, headers: NO_STORE });

const ok = (body: ScriptRunEvents | ScriptRunStopResponse) =>
  HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const NOT_FOUND = () => fail(404, "run_not_found", "That script run does not exist.");

const encodeChange = Schema.encodeEffect(Schema.fromJsonString(ScriptRunChange));
const decodeStop = Schema.decodeUnknownEffect(ScriptRunStopRequest);
const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);

const authorize = Effect.fn("forkWorkflows.http.authorize")(function* (
  scope: typeof AuthOrchestrationReadScope | typeof AuthOrchestrationOperateScope,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* auth.authenticateHttpRequest(request).pipe(
    Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, () =>
      Effect.fail(fail(401, "unauthorized", "Sign in again.")),
    ),
    Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, () =>
      Effect.fail(fail(500, "internal", "Could not check the session.")),
    ),
  );
  if (!session.scopes.includes(scope)) {
    return yield* Effect.fail(fail(403, "forbidden", `This session lacks ${scope}.`));
  }
});

const readBody = Effect.fn("forkWorkflows.http.readBody")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!/^application\/json\s*(;|$)/i.test(request.headers["content-type"] ?? "")) {
    return yield* Effect.fail(
      fail(415, "unsupported_media_type", "Send the body as application/json."),
    );
  }
  const tooLarge = fail(413, "too_large", "The request body is too large.");
  if (Number(request.headers["content-length"] ?? "0") > BODY_LIMIT_BYTES) {
    return yield* Effect.fail(tooLarge);
  }
  return yield* request.json.pipe(
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(BODY_LIMIT_BYTES)),
    Effect.mapError((error) =>
      error.reason._tag === "RequestParseError" && error.reason.reason === "BodyTooLarge"
        ? tooLarge
        : fail(400, "bad_request", "The body is not valid JSON."),
    ),
  );
});

const queryThreadId = Effect.fn("forkWorkflows.http.queryThreadId")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const raw = new URLSearchParams(request.url.split("?", 2)[1] ?? "").get("threadId");
  return yield* decodeThreadId(raw).pipe(
    Effect.mapError(() => fail(400, "bad_request", "threadId is required.")),
  );
});

const pathRunId = Effect.fn("forkWorkflows.http.runId")(function* () {
  const runId = (yield* HttpRouter.params).runId;
  return runId === undefined || runId === ""
    ? yield* Effect.fail(fail(400, "bad_request", "runId is required."))
    : runId;
});

/** A caller reads and stops only its own thread's runs; any other answer is the same 404. */
const ownedJob = Effect.fn("forkWorkflows.http.ownedJob")(function* (
  store: WorkflowsJobStore["Service"],
  runId: string,
  threadId: string,
) {
  const job = yield* store
    .jobByRun(runId)
    .pipe(Effect.mapError(() => fail(500, "internal", "Could not read the script run.")));
  return job === null || job.callerThreadId !== threadId ? yield* Effect.fail(NOT_FOUND()) : job;
});

const eventsOf = Effect.fn("forkWorkflows.http.eventsOf")(function* (
  store: WorkflowsJobStore["Service"],
  job: JobRow,
) {
  const status = yield* scriptStatus(job).pipe(
    Effect.provideService(WorkflowsJobStore, store),
    Effect.mapError(() => fail(500, "internal", "Could not read the script run.")),
  );
  return {
    version: SCRIPT_RUNS_API_VERSION,
    runId: status.runId,
    job: {
      name: status.name,
      status: status.status,
      state: job.state,
      outcome: job.outcome,
      ...("error" in status ? { error: status.error } : {}),
    },
    logs: status.logs,
    budget: status.budget,
    phases: status.phases,
  } satisfies ScriptRunEvents;
});

// Route handlers run with request-level services, so the job store is captured at build.
const guarded =
  (store: WorkflowsJobStore["Service"]) =>
  <R>(
    handler: (
      store: WorkflowsJobStore["Service"],
    ) => Effect.Effect<
      HttpServerResponse.HttpServerResponse,
      HttpServerResponse.HttpServerResponse,
      R
    >,
  ) =>
    handler(store).pipe(Effect.catch((response) => Effect.succeed(response)));

const eventsRoute = (store: WorkflowsJobStore["Service"]) =>
  HttpRouter.add(
    "GET",
    `${RUNS_ROUTE}/events`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const job = yield* ownedJob(jobs, yield* pathRunId(), yield* queryThreadId());
        return ok(yield* eventsOf(jobs, job));
      }),
    ),
  );

const streamRoute = (store: WorkflowsJobStore["Service"]) =>
  HttpRouter.add(
    "GET",
    `${RUNS_ROUTE}/events/stream`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const runId = yield* pathRunId();
        yield* ownedJob(jobs, runId, yield* queryThreadId());
        return eventStreamResponse(
          jobs.changes(runId).pipe(Stream.map((revision) => ({ runId, revision }))),
          encodeChange,
        );
      }),
    ),
  );

const stopRoute = (store: WorkflowsJobStore["Service"]) =>
  HttpRouter.add(
    "POST",
    `${RUNS_ROUTE}/stop`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const runId = yield* pathRunId();
        const body = yield* readBody().pipe(
          Effect.flatMap((raw) =>
            decodeStop(raw).pipe(
              Effect.mapError(() =>
                fail(400, "bad_request", "The body does not match the request."),
              ),
            ),
          ),
        );
        const job = yield* ownedJob(jobs, runId, body.threadId);
        if (job.state === "ended") {
          return ok({ version: SCRIPT_RUNS_API_VERSION, runId, status: "ended" });
        }
        const workflows = yield* Workflows.Workflows;
        yield* workflows
          .cancel(runId, STOP_REASON)
          .pipe(Effect.mapError(() => fail(500, "internal", "Could not stop the script.")));
        return ok({ version: SCRIPT_RUNS_API_VERSION, runId, status: "cancelling" });
      }),
    ),
  );

export const routesLayer = Layer.unwrap(
  Effect.gen(function* () {
    const store = yield* WorkflowsJobStore;
    return Layer.mergeAll(eventsRoute(store), streamRoute(store), stopRoute(store));
  }),
);

export const routeLayer = routesLayer.pipe(Layer.provide(storeLayer));
