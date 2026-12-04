/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Effect from "effect/Effect";
import { Atom } from "effect/reactivity";

import * as PrimaryEnvironmentHttpLayer from "../../environments/primary/httpLayer";
import { resolvePrimaryEnvironmentHttpUrl } from "../../environments/primary/target";
import type { Mutated } from "../orchestration/client";
import {
  createScriptSheet,
  fetchThreadRunsWithRetry,
  postPauseAt,
  postResumeAt,
  postSteerAt,
  type ScriptSheet,
  type ThreadRunsFetch,
} from "./client";
import type { ScriptThreadRun } from "./wire";

const API = "/api/fork/workflows";

const scriptRunsRuntime = Atom.runtime(PrimaryEnvironmentHttpLayer.layer);

const threadUrl = (threadId: string, suffix: string) =>
  resolvePrimaryEnvironmentHttpUrl(`${API}/threads/${encodeURIComponent(threadId)}/${suffix}`);

const runUrl = (threadId: string, runId: string, leaf = "events") =>
  resolvePrimaryEnvironmentHttpUrl(`${API}/runs/${encodeURIComponent(runId)}/${leaf}`, {
    threadId,
  });

/** The fork's own list of a thread's scripts, which upstream's capped list can push a running script out of. */
export const scriptThreadRunsAtomFamily = Atom.family((threadId: string) => {
  let lastOk: ReadonlyArray<ScriptThreadRun> | null = null;
  return scriptRunsRuntime
    .atom(
      Effect.try({
        try: () => threadUrl(threadId, "runs"),
        catch: () => "primary environment off" as const,
      }).pipe(
        Effect.flatMap((url) => fetchThreadRunsWithRetry(url)),
        Effect.map((result): ThreadRunsFetch => {
          if (result._tag === "Ok") {
            lastOk = result.data;
            return result;
          }
          if (result._tag === "Unsupported") {
            lastOk = null;
            return result;
          }
          return lastOk === null ? result : { _tag: "Ok", data: lastOk };
        }),
        // The primary environment may be off; then there is nothing to show.
        Effect.orElseSucceed((): ThreadRunsFetch => ({ _tag: "Unsupported" })),
      ),
    )
    .pipe(Atom.withLabel(`fork-script-thread-runs:${threadId}`));
});

const runActionUrl = (runId: string, action: string) =>
  resolvePrimaryEnvironmentHttpUrl(`${API}/runs/${encodeURIComponent(runId)}/${action}`);

const OFF = { _tag: "Failed", message: "The primary environment is off." } as const;

const orOff = <A, R>(
  build: () => string,
  run: (url: string) => Effect.Effect<Mutated<A>, never, R>,
) =>
  Effect.try({ try: build, catch: () => OFF }).pipe(
    Effect.flatMap(run),
    Effect.orElseSucceed((): Mutated<A> => OFF),
  );

interface RunActionInput {
  readonly threadId: string;
  readonly runId: string;
}

export const scriptPauseAtom = scriptRunsRuntime.fn<RunActionInput>()(({ threadId, runId }) =>
  orOff(
    () => runActionUrl(runId, "pause"),
    (url) => postPauseAt(url, { threadId }),
  ),
);

export const scriptResumeAtom = scriptRunsRuntime.fn<RunActionInput>()(({ threadId, runId }) =>
  orOff(
    () => runActionUrl(runId, "resume"),
    (url) => postResumeAt(url, { threadId }),
  ),
);

interface SteerInput extends RunActionInput {
  readonly label: string;
  readonly text: string;
  readonly callName?: string;
  readonly attemptIndex?: number;
}

export const scriptSteerAtom = scriptRunsRuntime.fn<SteerInput>()(
  ({ threadId, runId, label, text, callName, attemptIndex }) =>
    orOff(
      () => runActionUrl(runId, "steer"),
      (url) =>
        postSteerAt(url, {
          threadId,
          label,
          text,
          ...(callName === undefined ? {} : { callName }),
          ...(attemptIndex === undefined ? {} : { attemptIndex }),
        }),
    ),
);

/** A sheet for one thread, or null while the primary environment is off. It does nothing until it has targets. */
export function createThreadSheet(threadId: string, onRunsStale: () => void): ScriptSheet | null {
  try {
    const streamUrl = threadUrl(threadId, "events/stream");
    return createScriptSheet(PrimaryEnvironmentHttpLayer.layer, {
      readUrl: (runId) => runUrl(threadId, runId),
      timelineUrl: (runId) => runUrl(threadId, runId, "timeline"),
      streamUrl,
      onRunsStale,
    });
  } catch {
    return null;
  }
}
