import { AuthOrchestrationReadScope, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import { eventStreamResponse } from "../../eventStreamResponse.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { subscribeThread } from "./changes.ts";
import {
  ScriptThreadSignal,
  type ScriptRunEvents,
  type ScriptRunsErrorResponse,
  type ScriptThreadRun,
  type ScriptThreadRuns,
} from "./httpWire.ts";
import { parseJson } from "./names.ts";
import { scriptStatus } from "./status.ts";
import { type JobRow, type Snapshot, storeLayer, WorkflowsJobStore } from "./store.ts";
import { type ScriptPayload, STATUS_LOG_LINES } from "./wire.ts";

const SCRIPT_RUNS_API_VERSION = 1;
const RUNS_ROUTE = "/api/fork/workflows/runs/:runId";
const THREADS_ROUTE = "/api/fork/workflows/threads/:threadId";
const THREAD_RUN_LIMIT = 100;
const NO_STORE = { "cache-control": "no-store" };

const fail = (status: number, error: ScriptRunsErrorResponse["error"], message: string) =>
  HttpServerResponse.jsonUnsafe({ error, message }, { status, headers: NO_STORE });

const ok = (body: ScriptRunEvents | ScriptThreadRuns) =>
  HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const NOT_FOUND = () => fail(404, "run_not_found", "That script run does not exist.");
const UNREADABLE = () => fail(500, "internal", "Could not read the script run.");

const encodeSignal = Schema.encodeEffect(Schema.fromJsonString(ScriptThreadSignal));
const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);

const authorize = Effect.fn("forkWorkflows.http.authorize")(function* () {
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
  if (!session.scopes.includes(AuthOrchestrationReadScope)) {
    return yield* Effect.fail(
      fail(403, "forbidden", `This session lacks ${AuthOrchestrationReadScope}.`),
    );
  }
  return session;
});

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

const eventsOf = Effect.fn("forkWorkflows.http.eventsOf")(function* (snapshot: Snapshot) {
  const status = yield* scriptStatus(snapshot);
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
      const base = { runId, name, state: job.state, outcome: job.outcome };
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
  const open = calls.filter((call) => call.childRunId !== null && !settled.has(call.callName!));
  const children = yield* Effect.forEach(
    open,
    (call) =>
      workflows.get(call.childRunId!).pipe(
        Effect.result,
        Effect.map((child) =>
          Result.isFailure(child)
            ? `${call.childRunId}|gone`
            : [
                call.childRunId,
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
        return ok(yield* eventsOf(snapshot));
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
              const open = (yield* jobs.jobsByCallerThread(threadId, THREAD_RUN_LIMIT)).filter(
                (job) => job.state !== "ended",
              );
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

export const routesLayer = Layer.unwrap(
  Effect.gen(function* () {
    const store = yield* WorkflowsJobStore;
    return Layer.mergeAll(eventsRoute(store), threadRunsRoute(store), threadStreamRoute(store));
  }),
);

export const routeLayer = routesLayer.pipe(Layer.provide(storeLayer));
