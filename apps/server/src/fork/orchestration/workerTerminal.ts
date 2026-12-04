import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";

import * as Workflows from "../../workflows/Workflows.ts";
import { attemptKeyOf } from "../workflows/names.ts";
import { exitUnlessInterrupted } from "../workflows/scriptHooks.ts";
import { type AttemptRow, WorkflowsJobStore } from "../workflows/store.ts";

/** `callName` is the logical call; `attempt` picks its `name~a{n}` row, so a live fallback is never read as attempt 0. */
export interface WorkerRef {
  readonly scriptRunId: string;
  readonly callName: string;
  readonly attempt?: number | undefined;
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

const probeWorker = Effect.fn("OrchWorker.probe")(function* (
  jobs: WorkflowsJobStore["Service"],
  workflows: Workflows.Workflows["Service"] | undefined,
  worker: WorkerRef,
) {
  const { scriptRunId, callName } = worker;
  const index = worker.attempt ?? 0;
  const attempt = yield* jobs.attempt(scriptRunId, attemptKeyOf(callName, index));
  const childRunId =
    worker.childRunId ??
    attempt?.childRunId ??
    (index === 0 ? (yield* jobs.call(scriptRunId, callName))?.childRunId : null) ??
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
  const detail = yield* exitUnlessInterrupted(workflows.get(childRunId));
  if (Exit.isSuccess(detail)) return state(detail.value.run.endedAt === null ? "live" : "terminal");
  const gone = Cause.findErrorOption(detail.cause).pipe(
    Option.exists((error) => error._tag === "WorkflowRunNotFoundError"),
  );
  return gone ? state("missing") : state("failed", Cause.pretty(detail.cause));
});

/** The one answer to "is this script worker over": attempt journal, script job, child run and legacy settle event; any failed read, a defect included, is `failed`. */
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
  const probed = yield* exitUnlessInterrupted(probeWorker(jobs, workflows, worker));
  if (Exit.isSuccess(probed)) return probed.value;
  return {
    probe: "failed",
    childRunId: worker.childRunId ?? null,
    attempt: null,
    failure: Cause.pretty(probed.cause),
  } satisfies WorkerTerminalState;
});
