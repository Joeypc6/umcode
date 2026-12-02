import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";

import { publishRun, runChanges, runSubscriberCount } from "./changes.ts";

const RUN = "run-changes";

it.live("announces the current revision, then each newer one for its own run only", () =>
  Effect.gen(function* () {
    const seen: Array<number> = [];
    const fiber = yield* runChanges(RUN).pipe(
      Stream.runForEach((revision) => Effect.sync(() => seen.push(revision))),
      Effect.forkChild({ startImmediately: true }),
    );
    yield* Effect.yieldNow;
    expect(runSubscriberCount(RUN)).toBe(1);
    publishRun("run-elsewhere");
    publishRun(RUN);
    yield* Effect.yieldNow;
    yield* Effect.yieldNow;
    expect(seen).toHaveLength(2);
    expect(seen[1]).toBeGreaterThan(seen[0]!);
    yield* Fiber.interrupt(fiber);
    expect(runSubscriberCount(RUN)).toBe(0);
  }),
);

it.live("a subscriber whose reader's scope closes after one pull leaves nothing behind", () =>
  Effect.gen(function* () {
    yield* Effect.scoped(
      Effect.gen(function* () {
        const pull = yield* Stream.toPull(runChanges(RUN));
        yield* pull;
        expect(runSubscriberCount(RUN)).toBe(1);
      }),
    );
    expect(runSubscriberCount(RUN)).toBe(0);
  }),
);

it.live("a stream interrupted while it sets up leaves nothing behind", () =>
  Effect.gen(function* () {
    const fiber = yield* runChanges(RUN).pipe(
      Stream.take(1),
      Stream.runDrain,
      Effect.forkChild({ startImmediately: true }),
    );
    yield* Fiber.interrupt(fiber);
    expect(runSubscriberCount(RUN)).toBe(0);
  }),
);
