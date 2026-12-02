import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import {
  ProviderDriverKind,
  ProviderTurnId,
  ProviderThreadId,
  type OrchestrationV2ProviderThread,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import {
  makeAntigravityRegistry,
  makeAntigravityRuntimeRecord,
} from "./antigravityRuntimeRecord.ts";
import { makeGuardAntigravitySteers } from "./antigravitySteerGuard.ts";

const DRIVER = ProviderDriverKind.make("antigravity");
const isDeclined = Schema.is(ProviderAdapter.ProviderAdapterSteerDeclinedError);

const providerThread = (nativeId: string | null) =>
  ({
    id: ProviderThreadId.make("provider-thread-1"),
    nativeThreadRef: nativeId === null ? null : { driver: DRIVER, nativeId, strength: "strong" },
  }) as unknown as OrchestrationV2ProviderThread;

const steerInput = (nativeId: string | null) =>
  ({
    providerThread: providerThread(nativeId),
    providerTurnId: ProviderTurnId.make("provider-turn-1"),
  }) as unknown as ProviderAdapter.ProviderAdapterV2SteerInput;

const makeGuarded = Effect.fn("makeGuarded")(function* (
  registry: ReturnType<typeof makeAntigravityRegistry>,
) {
  const steers: Array<ProviderAdapter.ProviderAdapterV2SteerInput> = [];
  let current = { label: "first" };
  const adapter = {
    instanceId: "antigravity-test",
    driver: DRIVER,
    openSession: () =>
      Effect.succeed({
        driver: DRIVER,
        get providerSession() {
          return current;
        },
        steerTurn: (input: ProviderAdapter.ProviderAdapterV2SteerInput) =>
          Effect.sync(() => void steers.push(input)),
      }),
  } as unknown as ProviderAdapter.ProviderAdapterV2["Service"];
  const guarded = makeGuardAntigravitySteers(registry)(adapter);
  const scope = yield* Scope.make();
  const session = yield* guarded
    .openSession({} as never)
    .pipe(Effect.provideService(Scope.Scope, scope));
  return { session, steers, update: (next: { label: string }) => void (current = next) };
});

const bind = (registry: ReturnType<typeof makeAntigravityRegistry>, id: string) => {
  const record = makeAntigravityRuntimeRecord();
  registry.sessions.set(id, record);
  record.boundSessionIds.add(id);
  return record;
};

describe("antigravity steer guard", () => {
  it.effect("declines a steer while the bound runtime holds an open request", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      bind(registry, "s1").openRequests = 1;
      const { session, steers } = yield* makeGuarded(registry);
      const error = yield* session.steerTurn(steerInput("s1")).pipe(Effect.flip);
      assert.instanceOf(error, ProviderAdapter.ProviderAdapterSteerDeclinedError);
      assert.deepEqual(
        isDeclined(error) ? [error.driver, error.providerThreadId, error.providerTurnId] : [],
        [DRIVER, "provider-thread-1", "provider-turn-1"],
      );
      assert.lengthOf(steers, 0);
    }),
  );

  it.effect("declines a steer while the bound runtime recovers an orphaned prompt", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      bind(registry, "s1").recovery = {
        error: undefined as never,
        done: Deferred.makeUnsafe<void>(),
        reported: false,
      };
      const { session, steers } = yield* makeGuarded(registry);
      const error = yield* session.steerTurn(steerInput("s1")).pipe(Effect.flip);
      assert.instanceOf(error, ProviderAdapter.ProviderAdapterSteerDeclinedError);
      assert.lengthOf(steers, 0);
    }),
  );

  it.effect("delegates when nothing is open, another runtime is busy, or no record is bound", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      bind(registry, "idle");
      bind(registry, "other").openRequests = 2;
      const { session, steers } = yield* makeGuarded(registry);
      yield* session.steerTurn(steerInput("idle"));
      yield* session.steerTurn(steerInput("unbound"));
      yield* session.steerTurn(steerInput(null));
      assert.lengthOf(steers, 3);
    }),
  );

  it.effect(
    "ignores the leftover requests of a stale runtime once a replacement binds the id",
    () =>
      Effect.gen(function* () {
        const registry = makeAntigravityRegistry();
        bind(registry, "s1").openRequests = 1;
        bind(registry, "s1");
        const { session, steers } = yield* makeGuarded(registry);
        yield* session.steerTurn(steerInput("s1"));
        assert.lengthOf(steers, 1);
      }),
  );

  it.effect("keeps the session's live providerSession getter", () =>
    Effect.gen(function* () {
      const { session, update } = yield* makeGuarded(makeAntigravityRegistry());
      assert.deepEqual(session.providerSession, { label: "first" } as never);
      update({ label: "second" });
      assert.deepEqual(session.providerSession, { label: "second" } as never);
    }),
  );
});
