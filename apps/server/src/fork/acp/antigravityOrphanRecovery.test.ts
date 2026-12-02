import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import * as EffectAcpErrors from "effect-acp/errors";

import { makeAntigravityPromptFailure } from "./antigravityPromptFailure.ts";
import { makeAntigravityRegistry } from "./antigravityRuntimeRecord.ts";
import { FORM_ELICITATION, flush, makeTrackedFake } from "./testing/fakeAntigravityRuntime.ts";

const PAYLOAD = { prompt: [{ type: "text", text: "go" }] } as const;
const busyError = () =>
  new EffectAcpErrors.AcpRequestError({
    code: -32603,
    errorMessage: "busy waiting for user input",
  });

const setup = Effect.fn("setup")(function* (options?: { readonly gated?: boolean }) {
  const registry = makeAntigravityRegistry();
  const cancelGate = options?.gated === true ? yield* Deferred.make<void>() : undefined;
  const tracked = yield* makeTrackedFake({
    registry,
    sessionId: "s1",
    ...(cancelGate === undefined ? {} : { cancelGate }),
  });
  const p1 = yield* tracked.wrapped
    .prompt(PAYLOAD, { released: yield* Deferred.make<void>() })
    .pipe(Effect.forkScoped({ startImmediately: true }));
  yield* flush;
  return { registry, tracked, cancelGate, p1, failure: makeAntigravityPromptFailure(registry) };
});

// The adapter releases the prompt ahead once the steer is queued, which lets the steer go out.
const releaseFirst = Effect.fn("releaseFirst")(function* (
  tracked: Effect.Success<ReturnType<typeof makeTrackedFake>>,
) {
  yield* Deferred.succeed(tracked.calls[0]!.released!, undefined);
  yield* flush;
});

const rejectSecondPrompt = Effect.fn("rejectSecondPrompt")(function* (
  tracked: Effect.Success<ReturnType<typeof makeTrackedFake>>,
  error: EffectAcpErrors.AcpError = busyError(),
) {
  const p2 = yield* tracked.wrapped
    .prompt(PAYLOAD)
    .pipe(Effect.forkScoped({ startImmediately: true }));
  yield* releaseFirst(tracked);
  yield* Deferred.fail(tracked.calls[1]!.result, error);
  return { p2, error };
});

describe("antigravity orphan recovery", () => {
  it.effect(
    "re-raises the rejection at once, then cancels, abandons and clears when P1 settles",
    () =>
      Effect.gen(function* () {
        const { tracked, cancelGate, p1 } = yield* setup({ gated: true });
        yield* tracked.wrapped.handleRequestPermission(() => Effect.never);
        const waiting = yield* tracked
          .askPermission()
          .pipe(Effect.forkScoped({ startImmediately: true }));
        const { p2, error } = yield* rejectSecondPrompt(tracked);

        const exit = yield* Fiber.await(p2);
        assert.isTrue(Exit.isFailure(exit));
        assert.equal(tracked.cancels(), 0, "the rejection is raised before the cancel is written");
        assert.isDefined(tracked.record().recovery, "recovery is on record before anything yields");
        assert.strictEqual(tracked.record().recovery?.error, error);

        yield* flush;
        assert.equal(tracked.cancels(), 1);
        assert.isUndefined(
          waiting.pollUnsafe(),
          "the request stays open until the cancel is written",
        );
        yield* Deferred.succeed(cancelGate!, undefined);
        assert.deepEqual(yield* Fiber.join(waiting), { outcome: { outcome: "cancelled" } });
        assert.deepEqual(tracked.events.slice(-1), ["cancel"]);

        yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
        yield* Fiber.join(p1);
        yield* flush;
        assert.isUndefined(tracked.record().recovery);
        assert.equal(tracked.cancels(), 1);
        assert.lengthOf(tracked.terminations, 0);
      }),
  );

  it.effect("fails the second prompt with the very error instance the agent sent", () =>
    Effect.gen(function* () {
      const { tracked } = yield* setup();
      const { p2, error } = yield* rejectSecondPrompt(tracked);
      assert.strictEqual(yield* Fiber.join(p2).pipe(Effect.flip), error);
    }),
  );

  it.effect("leaves a rejection alone while only one prompt is open", () =>
    Effect.gen(function* () {
      const registry = makeAntigravityRegistry();
      const tracked = yield* makeTrackedFake({ registry, sessionId: "s1" });
      const only = yield* tracked.wrapped
        .prompt(PAYLOAD)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* flush;
      yield* Deferred.fail(tracked.calls[0]!.result, busyError());
      assert.isTrue(Exit.isFailure(yield* Fiber.await(only)));
      yield* flush;
      assert.isUndefined(tracked.record().recovery);
      assert.equal(tracked.cancels(), 0);
    }),
  );

  it.effect.each([
    {
      name: "a busy rejection the adapter retries itself",
      error: new EffectAcpErrors.AcpRequestError({
        code: -32603,
        errorMessage: "Agent is already processing a prompt",
      }),
    },
    {
      name: "a transport failure",
      error: new EffectAcpErrors.AcpTransportError({ detail: "closed", cause: undefined }),
    },
  ])("does not recover from $name", ({ error }) =>
    Effect.gen(function* () {
      const { tracked } = yield* setup();
      yield* rejectSecondPrompt(tracked, error);
      yield* flush;
      assert.isUndefined(tracked.record().recovery);
      assert.equal(tracked.cancels(), 0);
    }),
  );

  it.effect("retires the process when the orphan never settles", () =>
    Effect.gen(function* () {
      const { tracked } = yield* setup();
      yield* rejectSecondPrompt(tracked);
      yield* flush;
      assert.equal(tracked.cancels(), 1);
      assert.lengthOf(tracked.terminations, 0);

      yield* TestClock.adjust("14 seconds");
      assert.lengthOf(tracked.terminations, 0);
      yield* TestClock.adjust("1 second");
      yield* Deferred.await(tracked.closed);
      assert.lengthOf(tracked.terminations, 1);
      const retirement = tracked.terminations[0];
      assert.instanceOf(retirement, EffectAcpErrors.AcpTransportError);
      assert.include(retirement?.message, "did not finish an orphaned prompt");
      assert.isUndefined(tracked.record().recovery);
    }),
  );

  it.effect("fails a steer that slipped past the guard with the first rejection's error", () =>
    Effect.gen(function* () {
      const { tracked } = yield* setup({ gated: true });
      const { error } = yield* rejectSecondPrompt(tracked);
      const calls = tracked.calls.length;
      const third = yield* tracked.wrapped.prompt(PAYLOAD).pipe(Effect.flip);
      assert.strictEqual(third, error);
      assert.equal(tracked.calls.length, calls, "the third prompt never reaches the agent");
    }),
  );

  it.effect("holds a later prompt until recovery clears, then sends it", () =>
    Effect.gen(function* () {
      const { tracked, cancelGate, failure } = yield* setup({ gated: true });
      const { error } = yield* rejectSecondPrompt(tracked);
      failure(error);
      const third = yield* tracked.wrapped
        .prompt(PAYLOAD)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* flush;
      assert.equal(tracked.calls.length, 2);

      yield* Deferred.succeed(cancelGate!, undefined);
      yield* flush;
      assert.equal(tracked.calls.length, 2, "recovery waits for the orphan");
      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* flush;
      assert.equal(tracked.calls.length, 3);
      assert.deepEqual(
        tracked.events.filter((event) => event === "cancel"),
        ["cancel"],
      );
      yield* Deferred.succeed(tracked.calls[2]!.result, { stopReason: "end_turn" });
      assert.deepEqual(yield* Fiber.join(third), { stopReason: "end_turn" });
    }),
  );

  it.effect("fails a later prompt with the retirement error after the process is retired", () =>
    Effect.gen(function* () {
      const { tracked, failure } = yield* setup();
      const { error } = yield* rejectSecondPrompt(tracked);
      failure(error);
      const third = yield* tracked.wrapped
        .prompt(PAYLOAD)
        .pipe(Effect.flip, Effect.forkScoped({ startImmediately: true }));
      yield* flush;
      yield* TestClock.adjust("15 seconds");
      const thirdError = yield* Fiber.join(third);
      assert.strictEqual(thirdError, tracked.terminations[0]);
      assert.equal(tracked.calls.length, 2);
    }),
  );

  it.effect("joins the recovery when Stop cancels instead of writing a second cancel", () =>
    Effect.gen(function* () {
      const { tracked, cancelGate } = yield* setup({ gated: true });
      yield* rejectSecondPrompt(tracked);
      yield* flush;
      const stop = yield* tracked.wrapped.cancel.pipe(
        Effect.forkScoped({ startImmediately: true }),
      );
      yield* flush;
      assert.isUndefined(stop.pollUnsafe());
      yield* Deferred.succeed(cancelGate!, undefined);
      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(stop);
      assert.equal(tracked.cancels(), 1);
    }),
  );

  it.effect("never takes a newer prompt that already went out for an orphan", () =>
    Effect.gen(function* () {
      const { tracked, p1 } = yield* setup();
      yield* tracked.wrapped
        .prompt(PAYLOAD, { released: yield* Deferred.make<void>() })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* releaseFirst(tracked);
      yield* tracked.wrapped.prompt(PAYLOAD).pipe(Effect.forkScoped({ startImmediately: true }));
      yield* Deferred.succeed(tracked.calls[1]!.released!, undefined);
      yield* flush;
      assert.equal(tracked.calls.length, 3, "the newest prompt is on the wire behind the second");

      yield* Deferred.fail(tracked.calls[1]!.result, busyError());
      yield* flush;
      assert.equal(tracked.cancels(), 1);
      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(p1);
      yield* flush;
      assert.isUndefined(tracked.record().recovery);
      yield* TestClock.adjust("15 seconds");
      assert.lengthOf(tracked.terminations, 0, "recovery did not wait on the newest prompt");
    }),
  );

  it.effect("holds a newer prompt back from the agent until the rejection is handed on", () =>
    Effect.gen(function* () {
      const { tracked } = yield* setup({ gated: true });
      const p2 = yield* tracked.wrapped
        .prompt(PAYLOAD)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* releaseFirst(tracked);
      const newer = yield* tracked.wrapped
        .prompt(PAYLOAD)
        .pipe(Effect.flip, Effect.forkScoped({ startImmediately: true }));
      yield* flush;
      assert.equal(tracked.calls.length, 2, "the newer prompt waits behind the second");

      const error = busyError();
      yield* Deferred.fail(tracked.calls[1]!.result, error);
      yield* flush;
      assert.strictEqual(yield* Fiber.join(newer), error);
      assert.isTrue(Exit.isFailure(yield* Fiber.await(p2)));
      assert.equal(tracked.calls.length, 2, "the newer prompt never reaches the agent");
    }),
  );

  it.effect("joins a Stop that is already writing the cancel instead of sending another", () =>
    Effect.gen(function* () {
      const { tracked, cancelGate, p1 } = yield* setup({ gated: true });
      const stop = yield* tracked.wrapped.cancel.pipe(
        Effect.forkScoped({ startImmediately: true }),
      );
      yield* flush;
      assert.equal(tracked.cancels(), 1);
      const { p2 } = yield* rejectSecondPrompt(tracked);
      yield* flush;
      assert.isDefined(tracked.record().recovery);
      assert.equal(tracked.cancels(), 1, "recovery waits on the Stop's cancel");
      assert.isUndefined(stop.pollUnsafe());

      yield* Deferred.succeed(cancelGate!, undefined);
      yield* Fiber.join(stop);
      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(p1);
      yield* Fiber.await(p2);
      yield* flush;
      assert.equal(tracked.cancels(), 1);
      assert.isUndefined(tracked.record().recovery);
      assert.lengthOf(tracked.terminations, 0);
    }),
  );

  it.effect("answers a request that arrives after the cancel as cancelled at once", () =>
    Effect.gen(function* () {
      const { tracked, cancelGate, p1 } = yield* setup({ gated: true });
      yield* tracked.wrapped.handleRequestPermission(() => Effect.never);
      yield* tracked.wrapped.handleElicitation(() => Effect.never);
      yield* rejectSecondPrompt(tracked);
      yield* flush;
      yield* Deferred.succeed(cancelGate!, undefined);
      yield* flush;
      assert.isDefined(tracked.record().recovery, "the orphan has not settled yet");

      const permission = yield* tracked
        .askPermission()
        .pipe(Effect.forkScoped({ startImmediately: true }));
      const elicitation = yield* tracked
        .askElicitation(FORM_ELICITATION)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      assert.deepEqual(permission.pollUnsafe() && (yield* Fiber.join(permission)), {
        outcome: { outcome: "cancelled" },
      });
      assert.deepEqual(elicitation.pollUnsafe() && (yield* Fiber.join(elicitation)), {
        action: "cancel",
      });
      assert.equal(tracked.record().openRequests, 0);

      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(p1);
      yield* flush;
      assert.isUndefined(tracked.record().recovery);
      const later = yield* tracked
        .askPermission()
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* flush;
      assert.isUndefined(later.pollUnsafe(), "requests are handled normally once recovery ends");
    }),
  );

  it.effect("clears the recovery when its scope was already closed", () =>
    Effect.gen(function* () {
      const { tracked, p1 } = yield* setup();
      const p2 = yield* tracked.wrapped
        .prompt(PAYLOAD)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* releaseFirst(tracked);
      yield* Scope.close(tracked.scope, Exit.void);
      const error = busyError();
      yield* Deferred.fail(tracked.calls[1]!.result, error);
      yield* flush;
      assert.strictEqual(yield* Fiber.join(p2).pipe(Effect.flip), error);
      assert.isUndefined(tracked.record().recovery);
      yield* tracked.wrapped.cancel;
      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(p1);
    }),
  );

  it.effect("cancels a prompt queued on recovery instead of dispatching it after Stop", () =>
    Effect.gen(function* () {
      const { tracked, p1, failure } = yield* setup();
      const { p2, error } = yield* rejectSecondPrompt(tracked);
      yield* Fiber.await(p2);
      failure(error);
      yield* flush;
      const queued = yield* tracked.wrapped
        .prompt(PAYLOAD)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* flush;
      assert.equal(tracked.calls.length, 2, "the queued prompt waits for recovery");

      const stop = yield* tracked.wrapped.cancel.pipe(
        Effect.forkScoped({ startImmediately: true }),
      );
      yield* flush;
      assert.deepEqual(yield* Fiber.join(queued), { stopReason: "cancelled" });

      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(p1);
      yield* Fiber.join(stop);
      yield* flush;
      assert.equal(tracked.calls.length, 2, "the cancelled prompt never reaches the agent");
    }),
  );

  it.effect("keeps one cancel when Stop is interrupted while cancel is already in flight", () =>
    Effect.gen(function* () {
      const { tracked, cancelGate, p1 } = yield* setup({ gated: true });
      const stop = yield* tracked.wrapped.cancel.pipe(
        Effect.forkScoped({ startImmediately: true }),
      );
      yield* flush;
      assert.equal(tracked.cancels(), 1);
      yield* Fiber.interrupt(stop);

      const { p2 } = yield* rejectSecondPrompt(tracked);
      yield* Fiber.await(p2);
      yield* flush;
      assert.equal(tracked.cancels(), 1, "recovery reuses the cancel already on the wire");

      yield* Deferred.succeed(cancelGate!, undefined);
      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(p1);
      yield* flush;
      assert.equal(tracked.cancels(), 1);
      assert.isUndefined(tracked.record().recovery);
    }),
  );

  it.effect("cancels a late request that arrives while cancel is still waiting on a prompt", () =>
    Effect.gen(function* () {
      const { tracked, cancelGate, p1 } = yield* setup({ gated: true });
      yield* tracked.wrapped.handleRequestPermission(() => Effect.never);
      yield* tracked.wrapped.handleElicitation(() => Effect.never);
      const { p2 } = yield* rejectSecondPrompt(tracked);
      yield* Fiber.await(p2);
      yield* flush;
      assert.equal(tracked.cancels(), 1);

      const latePermission = yield* tracked
        .askPermission()
        .pipe(Effect.forkScoped({ startImmediately: true }));
      const lateElicitation = yield* tracked
        .askElicitation(FORM_ELICITATION)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      assert.deepEqual(yield* Fiber.join(latePermission), { outcome: { outcome: "cancelled" } });
      assert.deepEqual(yield* Fiber.join(lateElicitation), { action: "cancel" });

      yield* Deferred.succeed(cancelGate!, undefined);
      yield* Deferred.succeed(tracked.calls[0]!.result, { stopReason: "cancelled" });
      yield* Fiber.join(p1);
      yield* flush;
      assert.isUndefined(tracked.record().recovery);
    }),
  );
});
