import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as Workflows from "../../workflows/Workflows.ts";
import { type AttemptRow, WorkflowsJobStore } from "../workflows/store.ts";

export interface WorkerRef {
  readonly scriptRunId: string;
  readonly callName: string;
  readonly childRunId?: string | null | undefined;
}

export interface WorkerTerminalState {
  readonly terminal: boolean;
  readonly childRunId: string | null;
  readonly attempt: AttemptRow | null;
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
    return {
      terminal: false,
      childRunId: worker.childRunId ?? null,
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
  const state = (terminal: boolean): WorkerTerminalState => ({ terminal, childRunId, attempt });
  if (attempt !== null && CLOSED.has(attempt.status)) return state(true);
  if ((yield* jobs.settleOf(scriptRunId, callName)) !== null) return state(true);
  if ((yield* jobs.jobByRun(scriptRunId))?.state === "ended") return state(true);
  if (childRunId === null || workflows === undefined) return state(false);
  const detail = yield* workflows.get(childRunId).pipe(Effect.option);
  return state(Option.isSome(detail) && detail.value.run.endedAt !== null);
});
