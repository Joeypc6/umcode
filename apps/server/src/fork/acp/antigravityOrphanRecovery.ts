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
    return Effect.gen(function* () {
      yield* input.cancel.pipe(Effect.ignore);
      const previous = record.abandon;
      record.abandon = yield* Deferred.make<void>();
      yield* Deferred.succeed(previous, undefined);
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
      Effect.ensuring(
        Effect.sync(() => {
          if (record.recovery === recovery) record.recovery = undefined;
        }).pipe(Effect.andThen(Deferred.succeed(recovery.done, undefined))),
      ),
      Effect.forkIn(input.scope),
      Effect.asVoid,
    );
  });
