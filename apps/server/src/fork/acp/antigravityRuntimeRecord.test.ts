import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/compat";

import { makeAntigravityRegistry } from "./antigravityRuntimeRecord.ts";
import {
  ELICITATION_FOR_SESSION,
  FORM_ELICITATION,
  flush,
  makeTrackedFake,
} from "./testing/fakeAntigravityRuntime.ts";

const SELECTED = { outcome: { outcome: "selected", optionId: "main" } } as const;
const ACCEPTED = { action: "accept" } as const;

describe("antigravity runtime record", () => {
  it.effect("counts permission requests in flight and lowers the count on every exit", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      const tracked = yield* makeTrackedFake({ registry, sessionId: "s1" });
      const gates = [
        yield* Deferred.make<EffectAcpSchema.RequestPermissionResponse, EffectAcpErrors.AcpError>(),
        yield* Deferred.make<EffectAcpSchema.RequestPermissionResponse, EffectAcpErrors.AcpError>(),
        yield* Deferred.make<EffectAcpSchema.RequestPermissionResponse, EffectAcpErrors.AcpError>(),
      ];
      let next = 0;
      yield* tracked.wrapped.handleRequestPermission(() => Deferred.await(gates[next++]!));
      const record = tracked.record();

      const first = yield* tracked
        .askPermission()
        .pipe(Effect.forkScoped({ startImmediately: true }));
      const second = yield* tracked
        .askPermission()
        .pipe(Effect.forkScoped({ startImmediately: true }));
      const third = yield* tracked
        .askPermission()
        .pipe(Effect.forkScoped({ startImmediately: true }));
      assert.equal(record.openRequests, 3);

      yield* Deferred.succeed(gates[0]!, SELECTED);
      assert.deepEqual(yield* Fiber.join(first), SELECTED);
      assert.equal(record.openRequests, 2);

      yield* Deferred.fail(gates[1]!, EffectAcpErrors.AcpRequestError.internalError("failed"));
      assert.isTrue(Exit.isFailure(yield* Fiber.await(second)));
      assert.equal(record.openRequests, 1);

      yield* Fiber.interrupt(third);
      assert.equal(record.openRequests, 0);
    }),
  );

  it.effect("counts an elicitation that names only a request id and one for a child session", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      const tracked = yield* makeTrackedFake({ registry, sessionId: "s1" });
      const gate = yield* Deferred.make<EffectAcpSchema.CreateElicitationResponse>();
      yield* tracked.wrapped.handleElicitation(() => Deferred.await(gate));
      const record = tracked.record();

      const byRequestId = yield* tracked
        .askElicitation(FORM_ELICITATION)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      const byChild = yield* tracked
        .askElicitation(ELICITATION_FOR_SESSION)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      assert.equal(record.openRequests, 2);

      yield* Deferred.succeed(gate, ACCEPTED);
      yield* Fiber.join(byRequestId);
      yield* Fiber.join(byChild);
      assert.equal(record.openRequests, 0);
    }),
  );

  it.effect("points the registry at the latest runtime and only its owner unbinds", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      const earlier = yield* makeTrackedFake({ registry, sessionId: "s1" });
      const earlierRecord = earlier.record();
      const later = yield* makeTrackedFake({ registry, sessionId: "s1" });
      assert.notStrictEqual(later.record(), earlierRecord);
      assert.strictEqual(registry.sessions.get("s1"), later.record());

      yield* Scope.close(earlier.scope, Exit.void);
      assert.strictEqual(registry.sessions.get("s1"), later.record());

      yield* Scope.close(later.scope, Exit.void);
      assert.isFalse(registry.sessions.has("s1"));
    }),
  );

  it.effect("binds the session ids a load, resume or fork returns", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      const tracked = yield* makeTrackedFake({ registry, sessionId: "s1" });
      yield* tracked.wrapped.loadSession("loaded");
      yield* tracked.wrapped.resumeSession("resumed");
      yield* tracked.wrapped.forkSession("s1");
      for (const id of ["s1", "loaded", "resumed", "s1-fork"]) {
        assert.strictEqual(registry.sessions.get(id), tracked.record(), id);
      }
      yield* Scope.close(tracked.scope, Exit.void);
      assert.equal(registry.sessions.size, 0);
    }),
  );

  it.effect(
    "answers in-flight requests as cancelled when abandoned and interrupts the originals",
    () =>
      Effect.gen(function* () {
        const registry = makeAntigravityRegistry();
        const tracked = yield* makeTrackedFake({ registry, sessionId: "s1" });
        let interrupted = 0;
        const never = Effect.never.pipe(
          Effect.onInterrupt(() =>
            Effect.sync(() => {
              interrupted += 1;
            }),
          ),
        );
        yield* tracked.wrapped.handleRequestPermission(() => never);
        yield* tracked.wrapped.handleElicitation(() => never);
        const record = tracked.record();

        const permission = yield* tracked
          .askPermission()
          .pipe(Effect.forkScoped({ startImmediately: true }));
        const elicitation = yield* tracked
          .askElicitation(FORM_ELICITATION)
          .pipe(Effect.forkScoped({ startImmediately: true }));
        yield* flush;
        assert.equal(record.openRequests, 2);

        yield* Deferred.succeed(record.abandon, undefined);
        assert.deepEqual(yield* Fiber.join(permission), { outcome: { outcome: "cancelled" } });
        assert.deepEqual(yield* Fiber.join(elicitation), { action: "cancel" });
        assert.equal(interrupted, 2);
        assert.equal(record.openRequests, 0);
      }),
  );
});
