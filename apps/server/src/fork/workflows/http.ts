import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ThreadId,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import { eventStreamResponse } from "../../eventStreamResponse.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { subscribeThread } from "./changes.ts";
import { pauseScriptRun, resumeScriptRun } from "./driver.ts";
import {
  ScriptPauseRequest,
  ScriptSteerRequest,
  ScriptThreadSignal,
  type ScriptPauseResponse,
  type ScriptRunEvents,
  type ScriptRunsErrorResponse,
  type ScriptSteerResponse,
  type ScriptThreadRun,
  type ScriptThreadRuns,
  type ScriptTimeline,
} from "./httpWire.ts";
import { parseJson } from "./names.ts";
import { attemptsByCall, scriptStatus } from "./status.ts";
import { type SteerError, steerScriptWorker } from "./steer.ts";
import { buildScriptTimeline } from "./timeline.ts";
import {
  type JobRow,
  type PauseState,
  type Snapshot,
  storeLayer,
  WorkflowsJobStore,
} from "./store.ts";
import { type ScriptPayload, STATUS_LOG_LINES } from "./wire.ts";

const SCRIPT_RUNS_API_VERSION = 1;
const RUNS_ROUTE = "/api/fork/workflows/runs/:runId";
const THREADS_ROUTE = "/api/fork/workflows/threads/:threadId";
const THREAD_RUN_LIMIT = 100;
const BODY_LIMIT_BYTES = 16 * 1024;
const NO_STORE = { "cache-control": "no-store" };

const fail = (status: number, error: ScriptRunsErrorResponse["error"], message: string) =>
  HttpServerResponse.jsonUnsafe({ error, message }, { status, headers: NO_STORE });

const ok = (
  body:
    | ScriptRunEvents
    | ScriptThreadRuns
    | ScriptPauseResponse
    | ScriptSteerResponse
    | ScriptTimeline,
) => HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const NOT_FOUND = () => fail(404, "run_not_found", "That script run does not exist.");
const UNREADABLE = () => fail(500, "internal", "Could not read the script run.");

const encodeSignal = Schema.encodeEffect(Schema.fromJsonString(ScriptThreadSignal));
const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);
const decodePause = Schema.decodeUnknownEffect(ScriptPauseRequest);
const decodeSteer = Schema.decodeUnknownEffect(ScriptSteerRequest);

const authorize = Effect.fn("forkWorkflows.http.authorize")(function* (
  scope:
    | typeof AuthOrchestrationReadScope
    | typeof AuthOrchestrationOperateScope = AuthOrchestrationReadScope,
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
  return session;
});

const readBody = Effect.fn("forkWorkflows.http.readBody")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!/^application\/json\s*(;|$)/i.test(request.headers["content-type"] ?? "")) {
    return yield* Effect.fail(fail(415, "bad_request", "Send the body as application/json."));
  }
  const tooLarge = fail(413, "bad_request", "The request body is too large.");
  // A declared length over the cap is refused before reading; chunked bodies hit the reader cap.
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

const decodeBody = <A>(decode: (input: unknown) => Effect.Effect<A, Schema.SchemaError>) =>
  readBody().pipe(
    Effect.flatMap((body) =>
      decode(body).pipe(
        Effect.mapError(() => fail(400, "bad_request", "The body does not match the request.")),
      ),
    ),
  );

const queryThreadId = Effect.fn("forkWorkflows.http.queryThreadId")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const raw = new URLSearchParams(request.url.split("?", 2)[1] ?? "").get("threadId");
  return yield* decodeThreadId(raw).pipe(
    Effect.mapError(() => fail(400, "bad_request", "threadId is required.")),
  );
});

const pathThreadId = Effect.fn("forkWorkflows.http.pathThreadId")(function* () {
  const raw = (yield* HttpRouter.params).threadId;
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

// Routes use T3's environment-scoped read scope, so a run is matched on (runId, threadId) and any miss is the same 404.
const ownedSnapshot = Effect.fn("forkWorkflows.http.ownedSnapshot")(function* (
  store: WorkflowsJobStore["Service"],
  runId: string,
  threadId: string,
) {
  const snapshot = yield* store
    .readSnapshotForThread(runId, threadId, STATUS_LOG_LINES)
    .pipe(Effect.mapError(UNREADABLE));
  return snapshot === null ? yield* Effect.fail(NOT_FOUND()) : snapshot;
});

// The same 404 as a read: a run is operated only through the thread that started it.
const ownedJob = Effect.fn("forkWorkflows.http.ownedJob")(function* (
  store: WorkflowsJobStore["Service"],
  runId: string,
  threadId: string,
) {
  const job = yield* store.jobByRun(runId).pipe(Effect.mapError(UNREADABLE));
  return job === null || job.callerThreadId !== threadId ? yield* Effect.fail(NOT_FOUND()) : job;
});

const eventsOf = Effect.fn("forkWorkflows.http.eventsOf")(function* (
  store: WorkflowsJobStore["Service"],
  snapshot: Snapshot,
) {
  const status = yield* scriptStatus(snapshot).pipe(
    Effect.provideService(WorkflowsJobStore, store),
    Effect.mapError(UNREADABLE),
  );
  const { job } = snapshot;
  return {
    version: SCRIPT_RUNS_API_VERSION,
    runId: status.runId,
    job: {
      name: status.name,
      status: status.status,
      state: job.state,
      outcome: job.outcome,
      ...("error" in status ? { error: status.error } : {}),
      paused: status.paused,
      pausedBy: status.pausedBy,
      held: status.held,
    },
    logs: status.logs,
    budget: status.budget,
    phases: status.phases,
  } satisfies ScriptRunEvents;
});

const jobStatus = (job: JobRow): string =>
  job.state === "ended" ? (job.outcome ?? "stopped") : "running";

const threadRunsOf = Effect.fn("forkWorkflows.http.threadRuns")(function* (
  store: WorkflowsJobStore["Service"],
  threadId: string,
) {
  const workflows = yield* Workflows.Workflows;
  const jobs = yield* store
    .jobsByCallerThread(threadId, THREAD_RUN_LIMIT)
    .pipe(Effect.mapError(UNREADABLE));
  const runs = yield* Effect.forEach(
    jobs,
    Effect.fn("forkWorkflows.http.threadRun")(function* (job): Effect.fn.Return<ScriptThreadRun> {
      const runId = job.runId!;
      const name = (parseJson(job.payloadJson) as ScriptPayload).meta.name;
      const found = yield* workflows.get(runId).pipe(Effect.result);
      const base = {
        runId,
        name,
        state: job.state,
        outcome: job.outcome,
        paused: job.pausedAt !== null,
      };
      return Result.isSuccess(found)
        ? {
            ...base,
            status: found.success.run.status,
            startedAt: found.success.run.startedAt,
            endedAt: found.success.run.endedAt,
            updatedAt: found.success.run.updatedAt,
          }
        : {
            ...base,
            status: jobStatus(job),
            startedAt: job.createdAt,
            endedAt: job.state === "ended" ? job.updatedAt : null,
            updatedAt: job.updatedAt,
          };
    }),
    { concurrency: 8 },
  );
  return { version: SCRIPT_RUNS_API_VERSION, runs } satisfies ScriptThreadRuns;
});

// What upstream says of a script and of its unsettled children, which the fork's own writes never announce.
const upstreamSignature = Effect.fn("forkWorkflows.http.signature")(function* (
  store: WorkflowsJobStore["Service"],
  workflows: Workflows.Workflows["Service"],
  runId: string,
) {
  const parent = yield* workflows.get(runId).pipe(Effect.result);
  const calls = yield* store.calls(runId);
  const settled = new Set((yield* store.settleSummaries(runId)).map((row) => row.callName));
  const latest = attemptsByCall(yield* store.allAttemptsOfRun(runId));
  // A retry binds a new child to the call, so the latest attempt's child is the one watched.
  const open = calls.flatMap((call) => {
    const childRunId = latest.get(call.callName!)?.at(-1)?.childRunId ?? call.childRunId;
    return childRunId === null || settled.has(call.callName!) ? [] : [childRunId];
  });
  const children = yield* Effect.forEach(
    open,
    (childRunId) =>
      workflows.get(childRunId).pipe(
        Effect.result,
        Effect.map((child) =>
          Result.isFailure(child)
            ? `${childRunId}|gone`
            : [
                childRunId,
                child.success.run.status,
                child.success.run.detail ?? "",
                child.success.steps.find((step) => step.threadId !== null)?.threadId ?? "",
              ].join("|"),
        ),
      ),
    { concurrency: 8 },
  );
  const head = Result.isFailure(parent)
    ? "gone"
    : `${parent.success.run.status}|${parent.success.run.updatedAt}`;
  return [head, ...children].join("\n");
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
        yield* authorize();
        const snapshot = yield* ownedSnapshot(jobs, yield* pathRunId(), yield* queryThreadId());
        return ok(yield* eventsOf(jobs, snapshot));
      }),
    ),
  );

const threadRunsRoute = (store: WorkflowsJobStore["Service"]) =>
  HttpRouter.add(
    "GET",
    `${THREADS_ROUTE}/runs`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        yield* authorize();
        return ok(yield* threadRunsOf(jobs, yield* pathThreadId()));
      }),
    ),
  );

const threadStreamRoute = (store: WorkflowsJobStore["Service"]) =>
  HttpRouter.add(
    "GET",
    `${THREADS_ROUTE}/events/stream`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        const session = yield* authorize();
        const threadId = yield* pathThreadId();
        const sessions = yield* SessionStore.SessionStore;
        const workflows = yield* Workflows.Workflows;
        const signals = Stream.unwrap(
          Effect.gen(function* () {
            const written = yield* subscribeThread(threadId);
            const seen = new Map<string, string>();
            // Only runs that can still change upstream are looked at; the rest are announced by the fork's own writes.
            const changedRuns = Effect.gen(function* () {
              const open = yield* jobs.openJobsByCallerThread(threadId);
              const changed: Array<string> = [];
              for (const job of open) {
                const runId = job.runId!;
                const signature = yield* upstreamSignature(jobs, workflows, runId);
                if (seen.get(runId) !== signature) changed.push(runId);
                seen.set(runId, signature);
              }
              const live = new Set(open.map((job) => job.runId));
              for (const runId of seen.keys()) if (!live.has(runId)) seen.delete(runId);
              return changed;
            }).pipe(Effect.orElseSucceed((): Array<string> => []));
            yield* changedRuns;
            const fromUpstream = workflows.watch.pipe(
              Stream.mapEffect(() => changedRuns),
              Stream.flattenIterable,
            );
            return Stream.make<[ScriptThreadSignal]>({ type: "ready" }).pipe(
              Stream.concat(
                Stream.merge(written, fromUpstream).pipe(
                  Stream.map((runId): ScriptThreadSignal => ({ type: "changed", runId })),
                ),
              ),
            );
          }),
        );
        const revoked = sessions
          .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
          .pipe(Effect.ignore);
        return eventStreamResponse(signals.pipe(Stream.interruptWhen(revoked)), encodeSignal);
      }),
    ),
  );

const ENDED = () => fail(400, "bad_request", "That script run has ended.");

const pauseResponse = (runId: string, state: PauseState | null) =>
  state === null
    ? Effect.fail(ENDED())
    : Effect.succeed(
        ok({
          version: SCRIPT_RUNS_API_VERSION,
          runId,
          paused: state.paused,
          pausedBy: state.pausedBy,
          pauseSeq: state.pauseSeq,
        }),
      );

const pauseRoute = (store: WorkflowsJobStore["Service"], action: "pause" | "resume") =>
  HttpRouter.add(
    "POST",
    `${RUNS_ROUTE}/${action}`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const runId = yield* pathRunId();
        const body = yield* decodeBody(decodePause);
        yield* ownedJob(jobs, runId, body.threadId);
        const state = yield* (
          action === "pause" ? pauseScriptRun(runId, "owner") : resumeScriptRun(runId)
        ).pipe(
          Effect.provideService(WorkflowsJobStore, jobs),
          Effect.mapError(() => fail(500, "internal", `Could not ${action} the script run.`)),
        );
        return yield* pauseResponse(runId, state);
      }),
    ),
  );

const steerFailure = (error: SteerError) => {
  switch (error.code) {
    case "not_found":
      return NOT_FOUND();
    case "denied":
      return fail(403, "forbidden", error.message);
    case "internal":
      return fail(500, "internal", error.message);
    case "not_running":
    case "ambiguous":
    case "between_turns":
    case "invalid":
      return fail(400, "bad_request", error.message);
  }
};

const steerRoute = (store: WorkflowsJobStore["Service"]) =>
  HttpRouter.add(
    "POST",
    `${RUNS_ROUTE}/steer`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const runId = yield* pathRunId();
        const body = yield* decodeBody(decodeSteer);
        yield* ownedJob(jobs, runId, body.threadId);
        const outcome = yield* steerScriptWorker({
          runId,
          label: body.label,
          text: body.text,
          by: "owner",
          callerLink: "owner",
          callName: body.callName,
          attemptIndex: body.attemptIndex,
        }).pipe(Effect.provideService(WorkflowsJobStore, jobs), Effect.mapError(steerFailure));
        return ok({ version: SCRIPT_RUNS_API_VERSION, ...outcome });
      }),
    ),
  );

const timelineRoute = (store: WorkflowsJobStore["Service"]) =>
  HttpRouter.add(
    "GET",
    `${RUNS_ROUTE}/timeline`,
    guarded(store)((jobs) =>
      Effect.gen(function* () {
        yield* authorize();
        const snapshot = yield* ownedSnapshot(jobs, yield* pathRunId(), yield* queryThreadId());
        const timeline = yield* buildScriptTimeline(snapshot).pipe(
          Effect.provideService(WorkflowsJobStore, jobs),
          Effect.mapError(UNREADABLE),
        );
        return ok(timeline);
      }),
    ),
  );

export const routesLayer = Layer.unwrap(
  Effect.gen(function* () {
    const store = yield* WorkflowsJobStore;
    return Layer.mergeAll(
      eventsRoute(store),
      threadRunsRoute(store),
      threadStreamRoute(store),
      pauseRoute(store, "pause"),
      pauseRoute(store, "resume"),
      steerRoute(store),
      timelineRoute(store),
    );
  }),
);

export const routeLayer = routesLayer.pipe(Layer.provide(storeLayer));
