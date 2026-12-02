import * as Effect from "effect/Effect";

import type { AcpHeldTurn } from "@t3tools/provider-acp/server/adapter";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

import { readAntigravityPendingReply } from "../../provider/acp/AntigravityChildWork.ts";

export const formatPendingBackgroundTaskFailure = (ids: ReadonlyArray<string>) =>
  ids.length === 0
    ? "Child ended its turn with a background task still running."
    : `Child ended its turn with a background task still running: ${ids.join(", ")}`;

const PENDING_WAKE_MESSAGE =
  "Child ended its turn with a pending background task wake that never replied.";

export interface AntigravityHeldTurnTestHooks {
  readonly beforeSettleDecision?: Effect.Effect<void>;
}

export const antigravitySettleHeldTurn =
  (profileDirectory: string | undefined, testHooks?: AntigravityHeldTurnTestHooks) =>
  (turn: AcpHeldTurn): Effect.Effect<Effect.Effect<void> | undefined> => {
    if (!turn.delegatedChild) return Effect.undefined;
    const decide = Effect.suspend((): Effect.Effect<Effect.Effect<void> | undefined> => {
      if (turn.reason === "command_hold_expired") {
        return Effect.succeed(
          Effect.gen(function* () {
            const ids = yield* turn.failRunningCommands();
            yield* turn.finalize(
              "failed",
              makeProviderFailure({
                class: "provider_error",
                message: formatPendingBackgroundTaskFailure(ids),
              }),
            );
          }),
        );
      }
      if (profileDirectory === undefined) return Effect.undefined;
      return readAntigravityPendingReply({ profileDirectory, sessionId: turn.sessionId }).pipe(
        Effect.map((pending) =>
          pending
            ? turn.finalize(
                "failed",
                makeProviderFailure({ class: "provider_error", message: PENDING_WAKE_MESSAGE }),
              )
            : undefined,
        ),
      );
    });
    return (testHooks?.beforeSettleDecision ?? Effect.void).pipe(Effect.andThen(decide));
  };
