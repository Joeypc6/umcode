import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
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
}

export interface AntigravityRecovery {
  readonly error: EffectAcpErrors.AcpRequestError;
  readonly done: Deferred.Deferred<void>;
  reported: boolean;
}

export interface AntigravityRuntimeRecord {
  openRequests: number;
  promptSequence: number;
  prompts: Array<AntigravityPromptEntry>;
  abandon: Deferred.Deferred<void>;
  cancelInFlight: Deferred.Deferred<void, EffectAcpErrors.AcpError> | undefined;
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
    if (Deferred.isDoneUnsafe(record.abandon)) return Effect.succeed(cancelled);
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

// Stop and orphan recovery share one inner cancel, so the agent never gets two.
const runSharedAntigravityCancel = (
  record: AntigravityRuntimeRecord,
  cancel: Effect.Effect<void, EffectAcpErrors.AcpError>,
): Effect.Effect<void, EffectAcpErrors.AcpError> =>
  Effect.suspend(() => {
    const inFlight = record.cancelInFlight;
    if (inFlight !== undefined) {
      return Deferred.await(inFlight).pipe(
        Effect.catchCauseIf(Cause.hasInterruptsOnly, () =>
          runSharedAntigravityCancel(record, cancel),
        ),
      );
    }
    const done = Deferred.makeUnsafe<void, EffectAcpErrors.AcpError>();
    record.cancelInFlight = done;
    return cancel.pipe(
      Effect.onExit((exit) =>
        Effect.suspend(() => {
          if (record.cancelInFlight === done) record.cancelInFlight = undefined;
          return Deferred.done(done, exit);
        }),
      ),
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
        Effect.sync(() => {
          for (const sessionId of record.boundSessionIds) {
            if (registry.sessions.get(sessionId) === record) registry.sessions.delete(sessionId);
          }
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
      const prompt: RuntimeService["prompt"] = Effect.fn("AntigravityRuntimeRecord.prompt")(
        function* (payload, promptOptions) {
          const ahead = record.prompts.slice();
          const entry: AntigravityPromptEntry = {
            sequence: ++record.promptSequence,
            settled: yield* Deferred.make<void>(),
            released: promptOptions?.released,
            entered: yield* Deferred.make<void>(),
          };
          record.prompts.push(entry);
          return yield* Effect.gen(function* () {
            yield* admit;
            if (ahead.length > 0) {
              // A prompt ahead may still be rejected, so each must hand over or end before this one goes.
              yield* Effect.forEach(ahead, handedOver, { discard: true });
              yield* admit;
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
                  return startAntigravityOrphanRecovery({
                    record,
                    error,
                    orphans,
                    cancel: runSharedAntigravityCancel(record, runtime.cancel),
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
        const recovery = record.recovery;
        if (recovery === undefined) return runSharedAntigravityCancel(record, runtime.cancel);
        return Deferred.await(recovery.done).pipe(
          Effect.andThen(
            Effect.suspend(() =>
              record.retirement === undefined ? Effect.void : Effect.fail(record.retirement),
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
