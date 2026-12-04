import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";

import * as Workflows from "../../workflows/Workflows.ts";
import { type AttemptRow, WorkflowsJobStore } from "../workflows/store.ts";

export interface WorkerRef {
  readonly scriptRunId: string;
  readonly callName: string;
  readonly childRunId?: string | null | undefined;
}

export type WorkerProbe = "live" | "terminal" | "missing" | "failed";

export interface WorkerTerminalState {
  readonly probe: WorkerProbe;
  readonly childRunId: string | null;
  readonly attempt: AttemptRow | null;
  readonly failure?: string | undefined;
}

export interface TerminalSources {
  readonly jobs: WorkflowsJobStore["Service"] | undefined;
  readonly workflows: Workflows.Workflows["Service"] | undefined;
}

const CLOSED = new Set(["settled", "refused", "stopped"]);

export const terminalSourcesFromContext = Effect.gen(function* () {
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const workflows = yield* Effect.serviceOption(Workflows.Workflows);
  return {
    jobs: Option.getOrUndefined(jobs),
    workflows: Option.getOrUndefined(workflows),
  } satisfies TerminalSources;
});

/** The one answer to "is this script worker over": attempt journal, script job, child run and legacy settle event. */
export const resolveWorkerTerminalState = Effect.fn("OrchWorker.terminalState")(function* (
  sources: TerminalSources,
  worker: WorkerRef,
) {
  const { jobs, workflows } = sources;
  if (jobs === undefined) {
    const childRunId = worker.childRunId ?? null;
    return {
      probe: childRunId === null ? "missing" : "live",
      childRunId,
      attempt: null,
    } satisfies WorkerTerminalState;
  }
  const { scriptRunId, callName } = worker;
  const attempt = yield* jobs.attempt(scriptRunId, callName);
  const childRunId =
    worker.childRunId ??
    attempt?.childRunId ??
    (yield* jobs.call(scriptRunId, callName))?.childRunId ??
    null;
  const state = (probe: WorkerProbe, failure?: string): WorkerTerminalState => ({
    probe,
    childRunId,
    attempt,
    failure,
  });
  if (attempt !== null && CLOSED.has(attempt.status)) return state("terminal");
  if ((yield* jobs.settleOf(scriptRunId, callName)) !== null) return state("terminal");
  if ((yield* jobs.jobByRun(scriptRunId))?.state === "ended") return state("terminal");
  if (childRunId === null) return state("missing");
  if (workflows === undefined) return state("live");
  const detail = yield* workflows.get(childRunId).pipe(Effect.result);
  if (Result.isSuccess(detail))
    return state(detail.success.run.endedAt === null ? "live" : "terminal");
  return detail.failure._tag === "WorkflowRunNotFoundError"
    ? state("missing")
    : state("failed", detail.failure.message);
});
