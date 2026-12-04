import { expect, it } from "@effect/vitest";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import {
  awaitScriptHooks,
  capacityFreed,
  expectScriptHooks,
  installScriptHooks,
  offerAdmitHeld,
  offerAdmitHeldForCallers,
  openScriptHooks,
  openScriptHooksAfter,
  optOutOfScriptHooks,
  readinessTuning,
  registerHeldRun,
  scriptHooks,
  type ScriptHooks,
} from "./scriptHooks.ts";

const noop: ScriptHooks = {
  admit: () => Effect.succeed({ ok: true }),
  fence: () => Effect.succeed({ ok: true }),
  bind: () => Effect.void,
  release: () => Effect.void,
};

it.effect("runs unchecked when orchestration is not expected", () =>
  Effect.gen(function* () {
    optOutOfScriptHooks();
    yield* awaitScriptHooks;
    expect(
      yield* scriptHooks.admit({ callerThreadId: "t", scriptRunId: "r", attemptKey: "a" }),
    ).toEqual({
      ok: true,
    });
    expect(
      yield* scriptHooks.fence({ callerThreadId: "t", scriptRunId: "r", attemptKey: "a" }),
    ).toEqual({
      ok: true,
    });
  }),
);

it.effect("holds the driver until expected hooks are installed", () =>
  Effect.gen(function* () {
    expectScriptHooks();
    const waiting = yield* awaitScriptHooks.pipe(Effect.forkChild({ startImmediately: true }));
    yield* Effect.yieldNow;
    expect(waiting.pollUnsafe()).toBeUndefined();
    installScriptHooks(noop);
    yield* Fiber.join(waiting);
    yield* awaitScriptHooks;
  }).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        installScriptHooks(undefined);
        optOutOfScriptHooks();
      }),
    ),
  ),
);

const reset = Effect.sync(() => {
  installScriptHooks(undefined);
  optOutOfScriptHooks();
});

it.effect("keeps the driver waiting past a minute until every daemon has opened its hold", () =>
  Effect.gen(function* () {
    expectScriptHooks("membership");
    installScriptHooks(noop);
    const waiting = yield* awaitScriptHooks.pipe(Effect.forkChild({ startImmediately: true }));
    yield* TestClock.adjust("10 minutes");
    expect(waiting.pollUnsafe()).toBeUndefined();
    openScriptHooks("membership");
    yield* Fiber.join(waiting);
  }).pipe(Effect.ensuring(reset)),
);

it.effect("holds the driver while hydration fails, then opens once it succeeds", () =>
  Effect.gen(function* () {
    readinessTuning.baseMs = 10;
    expectScriptHooks("membership");
    installScriptHooks(noop);
    let attempts = 0;
    const failures: Array<number> = [];
    const waiting = yield* awaitScriptHooks.pipe(Effect.forkChild({ startImmediately: true }));
    yield* Effect.forkChild(
      openScriptHooksAfter(
        "membership",
        Effect.suspend(() => (++attempts < 3 ? Effect.fail("projection down") : Effect.void)),
        (_error, count) => Effect.sync(() => void failures.push(count)),
      ),
      { startImmediately: true },
    );
    yield* TestClock.adjust("5 millis");
    expect(waiting.pollUnsafe()).toBeUndefined();
    yield* TestClock.adjust("1 minute");
    yield* Fiber.join(waiting);
    expect(attempts).toBe(3);
    expect(failures).toEqual([1, 2]);
  }).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        readinessTuning.baseMs = 250;
      }),
    ),
    Effect.ensuring(reset),
  ),
);

it.effect("ends the wait cleanly when the waiting fiber is interrupted", () =>
  Effect.gen(function* () {
    expectScriptHooks("membership");
    installScriptHooks(noop);
    const waiting = yield* awaitScriptHooks.pipe(Effect.forkChild({ startImmediately: true }));
    yield* Fiber.interrupt(waiting);
    openScriptHooks("membership");
    yield* awaitScriptHooks;
  }).pipe(Effect.ensuring(reset)),
);

it.effect(
  "retries readiness after a SQLITE_BUSY defect in hydration and opens on the next try",
  () =>
    Effect.gen(function* () {
      readinessTuning.baseMs = 10;
      expectScriptHooks("membership");
      installScriptHooks(noop);
      let attempts = 0;
      const failures: Array<string> = [];
      const waiting = yield* awaitScriptHooks.pipe(Effect.forkChild({ startImmediately: true }));
      const opening = yield* Effect.forkChild(
        openScriptHooksAfter(
          "membership",
          Effect.suspend(() =>
            ++attempts === 1
              ? Effect.die(new Error("SQLITE_BUSY: database is locked"))
              : Effect.void,
          ),
          (cause, count) =>
            Effect.sync(() => void failures.push(`${count}:${Cause.pretty(cause)}`)),
        ),
        { startImmediately: true },
      );
      yield* TestClock.adjust("1 minute");
      yield* Fiber.join(opening);
      yield* Fiber.join(waiting);
      expect(attempts).toBe(2);
      expect(failures).toHaveLength(1);
      expect(failures[0]).toContain("SQLITE_BUSY");
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          readinessTuning.baseMs = 250;
        }),
      ),
      Effect.ensuring(reset),
    ),
);

it.effect.each([["hydration"], ["backoff"]] as const)(
  "stops at once, without retrying, when interrupted during %s",
  ([during]) =>
    Effect.gen(function* () {
      expectScriptHooks("membership");
      installScriptHooks(noop);
      let attempts = 0;
      const failures: Array<number> = [];
      const entered = yield* Deferred.make<void>();
      const opening = yield* Effect.forkChild(
        openScriptHooksAfter(
          "membership",
          Effect.suspend(() => {
            attempts += 1;
            return during === "hydration"
              ? Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never))
              : Effect.fail("projection down");
          }),
          (_cause, count) =>
            Effect.sync(() => void failures.push(count)).pipe(
              Effect.andThen(Deferred.succeed(entered, undefined)),
            ),
        ),
        { startImmediately: true },
      );
      yield* Deferred.await(entered);
      yield* Fiber.interrupt(opening);
      yield* TestClock.adjust("10 minutes");
      expect(attempts).toBe(1);
      expect(failures).toEqual(during === "hydration" ? [] : [1]);
      const waiting = yield* awaitScriptHooks.pipe(Effect.forkChild({ startImmediately: true }));
      yield* Effect.yieldNow;
      expect(waiting.pollUnsafe()).toBeUndefined();
      yield* Fiber.interrupt(waiting);
    }).pipe(Effect.ensuring(reset)),
);

it("routes admitHeld offers by run, by caller and by the tree that freed a slot", () => {
  const offers: Array<string> = [];
  const run = (id: string, callerThreadId: string) =>
    registerHeldRun(id, { callerThreadId, offer: () => void offers.push(id) });
  const stopA = run("run-a", "thread-a");
  const stopB = run("run-b", "thread-b");
  offerAdmitHeld("run-a");
  offerAdmitHeld("run-missing");
  offerAdmitHeldForCallers(["thread-b", "thread-x"]);
  capacityFreed((caller) => caller === "thread-a");
  capacityFreed();
  expect(offers).toEqual(["run-a", "run-b", "run-a", "run-a", "run-b"]);
  const stale = stopA;
  const stopA2 = run("run-a", "thread-a");
  stale();
  offers.length = 0;
  offerAdmitHeld("run-a");
  expect(offers).toEqual(["run-a"]);
  stopA2();
  stopB();
  offers.length = 0;
  capacityFreed();
  expect(offers).toEqual([]);
});
