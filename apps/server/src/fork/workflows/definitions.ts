import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import {
  RunContext,
  step,
  stop,
  subject,
  tags,
  title,
  wait,
  workflow,
} from "../../workflows/workflow.ts";
import { agent } from "../../workflows/workflowAgent.ts";
import type { AgentLaunch } from "../../workflows/WorkflowAgents.ts";
import { doneWait, hashOf, parseJson, splitAttemptKey } from "./names.ts";
import { compileOrNull, type JsonObject } from "./schema.ts";
import { scriptHooks } from "./scriptHooks.ts";
import type { WorkflowsJobStore } from "./store.ts";
import {
  Admission,
  AGENT_CONCURRENCY,
  AgentCall,
  AgentOutcome,
  DoneSignal,
  HOST_AGENT,
  HOST_AGENT_VERSION,
  HOST_SCRIPT,
  HOST_SCRIPT_VERSION,
  ScriptAdmission,
  ScriptDone,
  ScriptPayload,
} from "./wire.ts";

const DIRECT = "Direct start of fork host definition is not allowed";

const decodePayload = Schema.decodeUnknownResult(ScriptPayload);
const decodeCall = Schema.decodeUnknownResult(AgentCall);

const refuse = (reason: string) => ({ ok: false, reason }) as const;
const OK: Admission = { ok: true };

export const makeDefinitions = (store: WorkflowsJobStore["Service"]) => {
  const script = workflow(
    HOST_SCRIPT,
    { version: HOST_SCRIPT_VERSION, payload: Schema.Json, returns: Schema.Json },
    (input) =>
      Effect.gen(function* () {
        const decoded = decodePayload(input);
        if (Result.isFailure(decoded)) return yield* stop("bad payload");
        const payload = decoded.success;
        const run = yield* RunContext;
        const admitted = yield* step(
          "admitted",
          { returns: ScriptAdmission, retry: { times: 3 } },
          Effect.gen(function* () {
            const job = yield* store.job(payload.startKey);
            if (job === null) return refuse("no job was admitted for this run");
            const own = yield* run.store.run(run.runId);
            if (own?.idempotency_key !== job.startKey)
              return refuse("the run key is not the job's");
            if (job.runId !== null && job.runId !== run.runId)
              return refuse("the job belongs to another run");
            if (hashOf(payload) !== hashOf(parseJson(job.payloadJson))) {
              return refuse("the payload is not the one admitted");
            }
            if (job.hostVersion !== HOST_SCRIPT_VERSION) return refuse("the host version differs");
            return { ok: true, wait: doneWait(job.doneToken) } as const;
          }),
        );
        if (!admitted.ok) return yield* stop(`${DIRECT}: ${admitted.reason}`);
        // Existing v1 admissions stored { ok: true } without wait; resolve the wait name once.
        const waitBase =
          admitted.wait ??
          (yield* step(
            "wait-name",
            { returns: Schema.String, retry: { times: 3 } },
            store
              .job(payload.startKey)
              .pipe(Effect.map((job) => (job === null ? "done" : doneWait(job.doneToken)))),
          ));
        yield* subject({ threadId: payload.callerThreadId });
        yield* title(payload.meta.name);
        yield* tags([HOST_SCRIPT]);
        for (let attempt = 0; ; attempt++) {
          const waitName = attempt === 0 ? waitBase : `${waitBase}:${attempt}`;
          const signal = yield* wait(waitName, { returns: DoneSignal });
          if (Option.isNone(signal)) return yield* stop("the script's result never arrived");
          const verified = yield* step(
            attempt === 0 ? "verified" : `verified:${attempt}`,
            { returns: Schema.NullOr(ScriptDone), retry: { times: 3 } },
            Effect.gen(function* () {
              const job = yield* store.job(payload.startKey);
              if (job === null || job.runId !== run.runId) return null;
              if (job.state !== "stopping" && job.state !== "finishing") return null;
              if (job.drainReason === "cancelled" || job.resultJson === null) return null;
              if (job.doneToken !== signal.value.token) return null;
              const recorded = parseJson(job.resultJson) as ScriptDone;
              return hashOf(recorded) === hashOf(signal.value.done) ? recorded : null;
            }),
          );
          if (verified !== null) {
            return verified.ok ? verified.result : yield* stop(verified.error);
          }
        }
      }),
  );

  const agentRun = workflow(
    HOST_AGENT,
    {
      version: HOST_AGENT_VERSION,
      payload: Schema.Json,
      returns: AgentOutcome,
      concurrency: AGENT_CONCURRENCY,
    },
    (input) =>
      Effect.gen(function* () {
        const decoded = decodeCall(input);
        if (Result.isFailure(decoded)) return { ok: false, reason: "bad call" } as AgentOutcome;
        const call = decoded.success;
        const run = yield* RunContext;
        const admitted = yield* step(
          "admitted",
          { returns: Admission, retry: { times: 3 } },
          Effect.gen(function* () {
            const key = call.attemptKey ?? call.name;
            const retry = call.attemptKey !== undefined;
            const job = yield* store.jobByRun(call.scriptRunId);
            const event = yield* store.call(call.scriptRunId, call.name);
            const attempt = yield* store.attempt(call.scriptRunId, key);
            if (job === null || event === null) return refuse("no recorded call");
            if (retry && attempt === null) return refuse("no journaled attempt");
            const body = event.body as {
              readonly refused?: unknown;
              readonly startRefused?: unknown;
              readonly callHash?: string;
            };
            if (body.refused !== undefined || body.startRefused !== undefined) {
              return refuse("the call was refused");
            }
            const own = yield* run.store.run(run.runId);
            if (own?.idempotency_key !== `${call.scriptRunId}/${key}`) {
              return refuse("the run key is not the call's");
            }
            if (own.parent_run_id !== call.scriptRunId)
              return refuse("the parent is not the script");
            if (!retry && hashOf(input) !== body.callHash) {
              return refuse("the call is not the one recorded");
            }
            if (attempt !== null) {
              if (attempt.payloadHash !== hashOf(input)) {
                return refuse("the call is not the attempt journaled");
              }
              if (attempt.status === "settled" || attempt.status === "refused") {
                return refuse("the attempt is closed");
              }
              if (attempt.childRunId !== null && attempt.childRunId !== run.runId) {
                return refuse("the attempt belongs to another run");
              }
            }
            const ownChild = event.childRunId === run.runId || attempt?.childRunId === run.runId;
            if (job.state !== "running" && !ownChild) {
              return refuse("the script is no longer running");
            }
            if (
              attempt !== null &&
              !(yield* store.bindAttemptChild(call.scriptRunId, key, run.runId))
            ) {
              if (attempt.childRunId !== run.runId) return refuse("the attempt is no longer open");
            }
            if (!retry) yield* store.setChild(call.scriptRunId, call.name, run.runId);
            return OK;
          }),
        );
        if (!admitted.ok) return yield* stop(`${DIRECT}: ${admitted.reason}`);
        const attemptKey = call.attemptKey ?? call.name;
        yield* scriptHooks.bind(
          {
            callerThreadId: call.callerThreadId,
            scriptRunId: call.scriptRunId,
            attemptKey,
            attemptIndex: splitAttemptKey(attemptKey).attempt,
          },
          run.runId,
        );
        yield* subject({ threadId: call.callerThreadId });
        yield* title(call.label ?? call.brief.slice(0, 60));
        yield* tags([
          `script:${call.scriptRunId}`,
          `call:${call.name}`,
          ...(call.attemptKey === undefined ? [] : [`attempt:${call.attemptKey}`]),
          `phase:${call.phase ?? ""}`,
        ]);
        const codec =
          call.schema === undefined ? undefined : compileOrNull(call.schema as JsonObject);
        if (call.schema !== undefined && codec === null) {
          return { ok: false, reason: "schema not supported" } as AgentOutcome;
        }
        const tried = yield* agent.try("agent", {
          brief: call.brief,
          project: call.projectId,
          ...(call.model === undefined ? {} : { model: call.model }),
          ...(call.workspace === undefined
            ? {}
            : { workspace: call.workspace as AgentLaunch["workspace"] }),
          runtimeMode: call.runtimeMode,
          interactionMode: call.interactionMode,
          ...(codec === undefined || codec === null ? {} : { returns: codec }),
        });
        return tried.outcome === "done"
          ? ({ ok: true, value: tried.value as Schema.Json } as AgentOutcome)
          : ({ ok: false, reason: tried.reason } as AgentOutcome);
      }),
  );

  return [script, agentRun] as const;
};
