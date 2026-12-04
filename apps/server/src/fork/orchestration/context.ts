import { formatThreadLink } from "@t3tools/shared/threadLinks";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { environmentIdOf, membershipOf, rootModeOf } from "./membershipCache.ts";
import { memberNote, NOTE_KEY, rootNote } from "./instructions.ts";

export interface ContextNote {
  readonly key: string;
  readonly text: string;
  readonly updatedAt: string;
}

export const linkOf = (threadId: string): string => {
  const environment = environmentIdOf();
  return environment === undefined
    ? `thread ${threadId}`
    : formatThreadLink({
        environmentId: EnvironmentId.make(environment),
        threadId: ThreadId.make(threadId),
      });
};

/** Never fails the turn: a non-member, a missing cache or any error yields no notes. */
export const forkOrchestrationNotes = Effect.fn("OrchContext.notes")(function* (threadId: string) {
  return yield* Effect.sync((): ReadonlyArray<ContextNote> => {
    const membership = membershipOf(threadId);
    if (membership === undefined) return [];
    const mode = rootModeOf(membership.rootThreadId);
    if (mode === undefined) return [];
    const text =
      membership.kind === "root"
        ? rootNote(mode)
        : memberNote({
            depth: membership.depth,
            maxDepth: mode.maxDepth,
            rootLink: linkOf(membership.rootThreadId),
          });
    return [{ key: NOTE_KEY, text, updatedAt: mode.enabledAt }];
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Orchestration notes failed; sending none.", { cause }).pipe(
        Effect.as([] as ReadonlyArray<ContextNote>),
      ),
    ),
  );
});
