import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import type * as EffectAcpErrors from "effect-acp/errors";

import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";

import { startAntigravityOrphanRecovery } from "./antigravityOrphanRecovery.ts";

type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];

export interface AntigravityPromptEntry {
  readonly sequence: number;
  readonly settled: Deferred.Deferred<void>;
  readonly released: Deferred.Deferred<void> | undefined;
  readonly entered: Deferred.Deferred<void>;
  readonly cancelled: Deferred.Deferred<void>;
}

export interface AntigravityRecovery {
  readonly error: EffectAcpErrors.AcpRequestError;
  readonly done: Deferred.Deferred<void>;
  reported: boolean;
}

export interface AntigravityCancelInFlight {
  readonly done: Deferred.Deferred<void, EffectAcpErrors.AcpError>;
  fiber: Fiber.Fiber<void, EffectAcpErrors.AcpError> | undefined;
}

export interface AntigravityRuntimeRecord {
  openRequests: number;
  promptSequence: number;
  prompts: Array<AntigravityPromptEntry>;
  abandon: Deferred.Deferred<void>;
  cancelInFlight: AntigravityCancelInFlight | undefined;
  recovery: AntigravityRecovery | undefined;
  retirement: EffectAcpErrors.AcpTransportError | undefined;
  readonly boundSessionIds: Set<string>;
}

export interface AntigravityRegistry {
  readonly sessions: Map<string, AntigravityRuntimeRecord>;
  readonly orphanErrors: WeakMap<EffectAcpErrors.AcpRequestError, AntigravityRuntimeRecord>;
}

export const makeAntigravityRegistry = (): AntigravityRegistry => ({
  sessions: new Map(),
  orphanErrors: new WeakMap(),
});

export const makeAntigravityRuntimeRecord = (): AntigravityRuntimeRecord => ({
  openRequests: 0,
  promptSequence: 0,
  prompts: [],
  abandon: Deferred.makeUnsafe<void>(),
  cancelInFlight: undefined,
  recovery: undefined,
  retirement: undefined,
  boundSessionIds: new Set(),
});

const CANCELLED_PERMISSION = { outcome: { outcome: "cancelled" } } as const;
const CANCELLED_ELICITATION = { action: "cancel" } as const;

const guardRequest = <A, E, R>(
  record: AntigravityRuntimeRecord,
  handled: Effect.Effect<A, E, R>,
  cancelled: A,
): Effect.Effect<A, E, R> =>
  Effect.suspend(() => {
    // Late requests arriving after cancel starts or abandon completes must not block recovery.
    if (Deferred.isDoneUnsafe(record.abandon) || record.cancelInFlight !== undefined) {
      return Effect.succeed(cancelled);
    }
    record.openRequests += 1;
    return Effect.raceFirst(
      handled,
      Deferred.await(record.abandon).pipe(Effect.as(cancelled)),
    ).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          record.openRequests -= 1;
        }),
      ),
    );
  });

// Stop and orphan recovery share one detached cancel fiber, so interrupting Stop never sends two.
const runSharedAntigravityCancel = (
  record: AntigravityRuntimeRecord,
  cancel: Effect.Effect<void, EffectAcpErrors.AcpError>,
): Effect.Effect<void, EffectAcpErrors.AcpError> =>
  Effect.suspend(() => {
    const existing = record.cancelInFlight;
    if (existing !== undefined) return Deferred.await(existing.done);
    const inFlight: AntigravityCancelInFlight = {
      done: Deferred.makeUnsafe<void, EffectAcpErrors.AcpError>(),
      fiber: undefined,
    };
    record.cancelInFlight = inFlight;
    const finish = (exit: Exit.Exit<void, EffectAcpErrors.AcpError>) => {
      if (record.cancelInFlight === inFlight) record.cancelInFlight = undefined;
      Deferred.doneUnsafe(inFlight.done, exit);
    };
    return cancel.pipe(
      Effect.onExit((exit) => Effect.sync(() => finish(exit))),
      Effect.forkDetach({ startImmediately: true }),
      Effect.tap((fiber) =>
        Effect.sync(() => {
          inFlight.fiber = fiber;
          fiber.addObserver(finish);
        }),
      ),
      Effect.andThen(Deferred.await(inFlight.done)),
    );
  });

const isBusyRejection = (error: EffectAcpErrors.AcpRequestError) =>
  error.errorMessage.startsWith("Agent is already processing");

export const makeTrackAntigravityRuntime =
  (registry: AntigravityRegistry) =>
  (scope: Scope.Closeable, onTermination: AntigravityTermination) =>
  (runtime: RuntimeService): Effect.Effect<RuntimeService> =>
    Effect.gen(function* () {
      const record = makeAntigravityRuntimeRecord();
      const bind = (sessionId: string) =>
        Effect.sync(() => {
          registry.sessions.set(sessionId, record);
          record.boundSessionIds.add(sessionId);
        });
      yield* Scope.addFinalizer(
        scope,
        Effect.suspend(() => {
          for (const sessionId of record.boundSessionIds) {
            if (registry.sessions.get(sessionId) === record) registry.sessions.delete(sessionId);
          }
          const inFlight = record.cancelInFlight;
          return inFlight?.fiber === undefined
            ? Effect.void
            : Fiber.interrupt(inFlight.fiber).pipe(Effect.forkDetach, Effect.asVoid);
        }),
      );
      // A pending recovery either hands the first rejection on or holds the prompt until it ends.
      const admit: Effect.Effect<void, EffectAcpErrors.AcpError> = Effect.suspend(() => {
        const recovery = record.recovery;
        if (recovery !== undefined) {
          return recovery.reported
            ? Deferred.await(recovery.done).pipe(Effect.andThen(admit))
            : Effect.fail(recovery.error);
        }
        return record.retirement === undefined ? Effect.void : Effect.fail(record.retirement);
      });
      const handedOver = (other: AntigravityPromptEntry) =>
        Effect.raceFirst(
          Deferred.await(other.settled),
          Deferred.await(other.entered).pipe(
            Effect.andThen(
              other.released === undefined ? Effect.never : Deferred.await(other.released),
            ),
          ),
        );
      const awaitRecovery = (recovery: AntigravityRecovery) =>
        Deferred.await(recovery.done).pipe(
          Effect.andThen(
            Effect.suspend(() =>
              record.retirement === undefined ? Effect.void : Effect.fail(record.retirement),
            ),
          ),
        );
      const prompt: RuntimeService["prompt"] = Effect.fn("AntigravityRuntimeRecord.prompt")(
        function* (payload, promptOptions) {
          const ahead = record.prompts.slice();
          const entry: AntigravityPromptEntry = {
            sequence: ++record.promptSequence,
            settled: yield* Deferred.make<void>(),
            released: promptOptions?.released,
            entered: yield* Deferred.make<void>(),
            cancelled: yield* Deferred.make<void>(),
          };
          record.prompts.push(entry);
          return yield* Effect.gen(function* () {
            const cancelledBeforeDispatch = yield* Effect.raceFirst(
              Effect.gen(function* () {
                yield* admit;
                if (ahead.length > 0) {
                  // A prompt ahead may still be rejected, so each must hand over or end before this one goes.
                  yield* Effect.forEach(ahead, handedOver, { discard: true });
                  yield* admit;
                }
                return false as const;
              }),
              Deferred.await(entry.cancelled).pipe(Effect.as(true as const)),
            );
            if (cancelledBeforeDispatch || Deferred.isDoneUnsafe(entry.cancelled)) {
              return { stopReason: "cancelled" } as const;
            }
            yield* Deferred.succeed(entry.entered, undefined);
            return yield* runtime.prompt(payload, promptOptions).pipe(
              Effect.tapError((error) =>
                Effect.suspend(() => {
                  if (error._tag !== "AcpRequestError" || isBusyRejection(error)) {
                    return Effect.void;
                  }
                  if (record.recovery !== undefined) return Effect.void;
                  const orphans = record.prompts.filter(
                    (other) =>
                      other.sequence < entry.sequence &&
                      Deferred.isDoneUnsafe(other.entered) &&
                      !Deferred.isDoneUnsafe(other.settled),
                  );
                  if (orphans.length === 0) return Effect.void;
                  registry.orphanErrors.set(error, record);
                  // Capture any cancel already started by Stop before this prompt exits and unblocks it.
                  const existingCancel = record.cancelInFlight;
                  return startAntigravityOrphanRecovery({
                    record,
                    error,
                    orphans,
                    cancel:
                      existingCancel !== undefined
                        ? Deferred.await(existingCancel.done)
                        : runSharedAntigravityCancel(record, runtime.cancel),
                    scope,
                    onTermination,
                  });
                }),
              ),
            );
          }).pipe(
            Effect.onExit(() =>
              Effect.sync(() => {
                record.prompts = record.prompts.filter((other) => other !== entry);
              }).pipe(Effect.andThen(Deferred.succeed(entry.settled, undefined))),
            ),
          );
        },
      );
      const cancel: RuntimeService["cancel"] = Effect.suspend(() => {
        for (const entry of record.prompts) {
          if (!Deferred.isDoneUnsafe(entry.entered)) {
            Deferred.doneUnsafe(entry.cancelled, Effect.void);
          }
        }
        const recovery = record.recovery;
        if (recovery !== undefined) return awaitRecovery(recovery);
        return runSharedAntigravityCancel(record, runtime.cancel).pipe(
          Effect.catchIf(
            (error) =>
              error._tag === "AcpRequestError" && registry.orphanErrors.get(error) === record,
            () =>
              Effect.suspend(() =>
                record.recovery === undefined
                  ? record.retirement === undefined
                    ? Effect.void
                    : Effect.fail(record.retirement)
                  : awaitRecovery(record.recovery),
              ),
          ),
        );
      });
      return {
        ...runtime,
        handleRequestPermission: (handler) =>
          runtime.handleRequestPermission((request, context) =>
            guardRequest(record, handler(request, context), CANCELLED_PERMISSION),
          ),
        handleElicitation: (handler) =>
          runtime.handleElicitation((request, context) =>
            guardRequest(record, handler(request, context), CANCELLED_ELICITATION),
          ),
        start: () => runtime.start().pipe(Effect.tap((started) => bind(started.sessionId))),
        loadSession: (sessionId, options) =>
          runtime.loadSession(sessionId, options).pipe(Effect.tap(() => bind(sessionId))),
        resumeSession: (sessionId, options) =>
          runtime.resumeSession(sessionId, options).pipe(Effect.tap(() => bind(sessionId))),
        forkSession: (sessionId, options, meta) =>
          runtime
            .forkSession(sessionId, options, meta)
            .pipe(Effect.tap((started) => bind(started.sessionId))),
        prompt,
        cancel,
      } satisfies RuntimeService;
    });

export type AntigravityTermination = NonNullable<
  AcpSessionRuntime.AcpSessionRuntimeOptions["onTermination"]
>;

export const antigravityRecordOf = (
  registry: AntigravityRegistry,
  sessionId: string | null | undefined,
) => (sessionId === null || sessionId === undefined ? undefined : registry.sessions.get(sessionId));
