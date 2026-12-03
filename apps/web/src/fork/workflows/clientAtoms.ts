import * as Effect from "effect/Effect";
import { Atom } from "effect/reactivity";

import * as PrimaryEnvironmentHttpLayer from "../../environments/primary/httpLayer";
import { resolvePrimaryEnvironmentHttpUrl } from "../../environments/primary/target";
import {
  createScriptSheet,
  fetchThreadRunsWithRetry,
  type ScriptSheet,
  type ThreadRunsFetch,
} from "./client";
import type { ScriptThreadRun } from "./wire";

const API = "/api/fork/workflows";

const scriptRunsRuntime = Atom.runtime(PrimaryEnvironmentHttpLayer.layer);

const threadUrl = (threadId: string, suffix: string) =>
  resolvePrimaryEnvironmentHttpUrl(`${API}/threads/${encodeURIComponent(threadId)}/${suffix}`);

const runUrl = (threadId: string, runId: string) =>
  resolvePrimaryEnvironmentHttpUrl(`${API}/runs/${encodeURIComponent(runId)}/events`, {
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

/** A sheet for one thread, or null while the primary environment is off. It does nothing until it has targets. */
export function createThreadSheet(threadId: string, onRunsStale: () => void): ScriptSheet | null {
  try {
    const streamUrl = threadUrl(threadId, "events/stream");
    return createScriptSheet(PrimaryEnvironmentHttpLayer.layer, {
      readUrl: (runId) => runUrl(threadId, runId),
      streamUrl,
      onRunsStale,
    });
  } catch {
    return null;
  }
}
