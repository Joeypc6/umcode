import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Scope from "effect/Scope";
import type * as EffectAcpErrors from "effect-acp/errors";

import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";

import { startAntigravityOrphanRecovery } from "./antigravityOrphanRecovery.ts";

type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];

export interface AntigravityPromptEntry {
  readonly settled: Deferred.Deferred<void>;
}

export interface AntigravityRecovery {
  readonly error: EffectAcpErrors.AcpRequestError;
  readonly done: Deferred.Deferred<void>;
  reported: boolean;
}

export interface AntigravityRuntimeRecord {
  openRequests: number;
  prompts: Array<AntigravityPromptEntry>;
  abandon: Deferred.Deferred<void>;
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
  prompts: [],
  abandon: Deferred.makeUnsafe<void>(),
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
      const prompt: RuntimeService["prompt"] = Effect.fn("AntigravityRuntimeRecord.prompt")(
        function* (payload, promptOptions) {
          const recovery = record.recovery;
          if (recovery !== undefined) {
            if (!recovery.reported) return yield* recovery.error;
            yield* Deferred.await(recovery.done);
          }
          if (record.retirement !== undefined) return yield* record.retirement;
          const entry: AntigravityPromptEntry = { settled: yield* Deferred.make<void>() };
          record.prompts.push(entry);
          return yield* runtime.prompt(payload, promptOptions).pipe(
            Effect.tapError((error) =>
              Effect.suspend(() => {
                if (error._tag !== "AcpRequestError" || isBusyRejection(error)) return Effect.void;
                if (record.recovery !== undefined) return Effect.void;
                const orphans = record.prompts.filter(
                  (other) => other !== entry && !Deferred.isDoneUnsafe(other.settled),
                );
                if (orphans.length === 0) return Effect.void;
                registry.orphanErrors.set(error, record);
                return startAntigravityOrphanRecovery({
                  record,
                  error,
                  orphans,
                  cancel: runtime.cancel,
                  scope,
                  onTermination,
                });
              }),
            ),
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
        if (recovery === undefined) return runtime.cancel;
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
