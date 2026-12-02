/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import { Atom } from "effect/reactivity";

import * as PrimaryEnvironmentHttpLayer from "../../environments/primary/httpLayer";
import { resolvePrimaryEnvironmentHttpUrl } from "../../environments/primary/target";
import { eventsStreamAt, stopRunAt, type StopResult } from "./client";

const RUNS_PATH = "/api/fork/workflows/runs";

const scriptRunsRuntime = Atom.runtime(PrimaryEnvironmentHttpLayer.layer);

export const runKey = (threadId: string, runId: string) => JSON.stringify([threadId, runId]);

const runUrl = (runId: string, suffix: string, threadId?: string) =>
  resolvePrimaryEnvironmentHttpUrl(
    `${RUNS_PATH}/${encodeURIComponent(runId)}/${suffix}`,
    threadId === undefined ? undefined : { threadId },
  );

export const scriptRunEventsAtomFamily = Atom.family((key: string) => {
  const [threadId, runId] = JSON.parse(key) as [string, string];
  // The primary environment may be off; then there is nothing to show.
  const stream = Effect.try({
    try: () => ({
      read: runUrl(runId, "events", threadId),
      changes: runUrl(runId, "events/stream", threadId),
    }),
    catch: () => "primary environment off" as const,
  }).pipe(
    Effect.map(eventsStreamAt),
    Effect.orElseSucceed(() => Stream.empty),
    Stream.unwrap,
  );
  return scriptRunsRuntime.atom(stream).pipe(Atom.withLabel(`fork-script-run:${key}`));
});

export const stopScriptRunAtom = scriptRunsRuntime.fn<{
  readonly threadId: string;
  readonly runId: string;
}>()(({ threadId, runId }) =>
  Effect.try({
    try: () => runUrl(runId, "stop"),
    catch: () => "primary environment off" as const,
  }).pipe(
    Effect.flatMap((url) => stopRunAt(url, { threadId })),
    Effect.orElseSucceed((): StopResult => ({
      _tag: "Failed",
      message: "The primary environment is off.",
    })),
  ),
);
