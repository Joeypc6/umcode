import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as EffectAcpErrors from "effect-acp/errors";

import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";

import type {
  AntigravityPromptEntry,
  AntigravityRecovery,
  AntigravityRuntimeRecord,
} from "./antigravityRuntimeRecord.ts";

const ANTIGRAVITY_ORPHAN_SETTLE_TIMEOUT = Duration.seconds(15);

export interface AntigravityOrphanRecoveryInput {
  readonly record: AntigravityRuntimeRecord;
  readonly error: EffectAcpErrors.AcpRequestError;
  readonly orphans: ReadonlyArray<AntigravityPromptEntry>;
  readonly cancel: Effect.Effect<void, EffectAcpErrors.AcpError>;
  readonly scope: Scope.Closeable;
  readonly onTermination: NonNullable<AcpSessionRuntime.AcpSessionRuntimeOptions["onTermination"]>;
}

const retirementError = () =>
  new EffectAcpErrors.AcpTransportError({
    method: "session/cancel",
    detail: "Antigravity did not finish an orphaned prompt after cancel. Its process was stopped.",
    cause: undefined,
  });

export const startAntigravityOrphanRecovery = (input: AntigravityOrphanRecoveryInput) =>
  Effect.suspend(() => {
    const { record } = input;
    const recovery: AntigravityRecovery = {
      error: input.error,
      done: Deferred.makeUnsafe<void>(),
      reported: false,
    };
    record.recovery = recovery;
    // Runs from the fiber's exit and its observer, so a fiber forked into a closed scope still ends it.
    const finish = () => {
      if (record.recovery === recovery) {
        record.recovery = undefined;
        // The completed abandon signal stays through the recovery so late requests answer cancelled.
        if (record.retirement === undefined && Deferred.isDoneUnsafe(record.abandon)) {
          record.abandon = Deferred.makeUnsafe<void>();
        }
      }
      Deferred.doneUnsafe(recovery.done, Effect.void);
    };
    return Effect.gen(function* () {
      yield* input.cancel.pipe(Effect.ignore);
      yield* Deferred.succeed(record.abandon, undefined);
      const settled = yield* Effect.forEach(
        input.orphans,
        (orphan) => Deferred.await(orphan.settled),
        { discard: true },
      ).pipe(Effect.timeoutOption(ANTIGRAVITY_ORPHAN_SETTLE_TIMEOUT));
      if (Option.isSome(settled)) return;
      const retirement = retirementError();
      record.retirement = retirement;
      yield* input.onTermination(retirement);
      // Closing the scope interrupts this fiber, so the close runs detached.
      yield* Effect.forkDetach(Scope.close(input.scope, Exit.void));
    }).pipe(
      Effect.ensuring(Effect.sync(finish)),
      Effect.forkIn(input.scope),
      Effect.tap((fiber) => Effect.sync(() => void fiber.addObserver(finish))),
      Effect.asVoid,
    );
  });
