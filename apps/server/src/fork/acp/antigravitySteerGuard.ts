import * as Effect from "effect/Effect";

import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import { antigravityRecordOf, type AntigravityRegistry } from "./antigravityRuntimeRecord.ts";

type SessionRuntime = ProviderAdapter.ProviderAdapterV2SessionRuntime;

const guardSession = (registry: AntigravityRegistry, session: SessionRuntime): SessionRuntime => ({
  ...session,
  // The ACP session runtime exposes a live getter, so a spread alone would freeze it.
  get providerSession() {
    return session.providerSession;
  },
  steerTurn: (input) =>
    Effect.suspend(() => {
      const record = antigravityRecordOf(registry, input.providerThread.nativeThreadRef?.nativeId);
      return record !== undefined && (record.openRequests > 0 || record.recovery !== undefined)
        ? Effect.fail(
            new ProviderAdapter.ProviderAdapterSteerDeclinedError({
              driver: session.driver,
              providerThreadId: input.providerThread.id,
              providerTurnId: input.providerTurnId,
            }),
          )
        : session.steerTurn(input);
    }),
});

export const makeGuardAntigravitySteers =
  (registry: AntigravityRegistry) =>
  <A extends Pick<ProviderAdapter.ProviderAdapterV2["Service"], "openSession">>(adapter: A): A => ({
    ...adapter,
    openSession: (input) =>
      adapter.openSession(input).pipe(Effect.map((session) => guardSession(registry, session))),
  });
