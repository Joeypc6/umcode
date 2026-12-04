import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import {
  awaitScriptHooks,
  expectScriptHooks,
  installScriptHooks,
  openScriptHooks,
  openScriptHooksAfter,
  optOutOfScriptHooks,
  readinessTuning,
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
