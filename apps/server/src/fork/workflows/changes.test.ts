import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";

import { publishThreadRun, subscribeThread, threadSubscriberCount } from "./changes.ts";

const THREAD = "thread-changes";

it.live("announces each run written for its own thread once, coalesced between pulls", () =>
  Effect.gen(function* () {
    const seen: Array<string> = [];
    const fiber = yield* Effect.scoped(
      Effect.flatMap(subscribeThread(THREAD), (changes) =>
        Stream.runForEach(changes, (runId) => Effect.sync(() => seen.push(runId))),
      ),
    ).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Effect.yieldNow;
    expect(threadSubscriberCount(THREAD)).toBe(1);
    publishThreadRun("thread-elsewhere", "run-elsewhere");
    publishThreadRun(THREAD, "run-a");
    publishThreadRun(THREAD, "run-a");
    publishThreadRun(THREAD, "run-b");
    yield* Effect.yieldNow;
    yield* Effect.yieldNow;
    expect(seen.toSorted()).toEqual(["run-a", "run-b"]);
    yield* Fiber.interrupt(fiber);
    expect(threadSubscriberCount(THREAD)).toBe(0);
  }),
);

it.live("a subscriber is registered as soon as its scope opens and leaves when it closes", () =>
  Effect.gen(function* () {
    yield* Effect.scoped(
      Effect.gen(function* () {
        yield* Effect.asVoid(subscribeThread(THREAD));
        expect(threadSubscriberCount(THREAD)).toBe(1);
        yield* Effect.asVoid(subscribeThread(THREAD));
        expect(threadSubscriberCount(THREAD)).toBe(2);
      }),
    );
    expect(threadSubscriberCount(THREAD)).toBe(0);
  }),
);

it.live("a subscription interrupted while it sets up leaves nothing behind", () =>
  Effect.gen(function* () {
    const fiber = yield* Effect.scoped(
      Effect.flatMap(subscribeThread(THREAD), (changes) => Stream.runDrain(changes)),
    ).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Fiber.interrupt(fiber);
    expect(threadSubscriberCount(THREAD)).toBe(0);
  }),
);
