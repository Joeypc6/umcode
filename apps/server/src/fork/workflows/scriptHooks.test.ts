import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import {
  awaitScriptHooks,
  expectScriptHooks,
  installScriptHooks,
  optOutOfScriptHooks,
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
