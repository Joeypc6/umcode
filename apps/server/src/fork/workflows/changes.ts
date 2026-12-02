import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

interface Subscriber {
  readonly queue: Queue.Queue<number>;
}

// Process-wide, so the driver's store and the HTTP route's store share one feed whichever layer built them.
const subscribers = new Map<string, Set<Subscriber>>();
let clock = 0;

/** Called after a write to a run's job or events has committed. */
export const publishRun = (runId: string): void => {
  clock += 1;
  for (const subscriber of subscribers.get(runId) ?? []) Queue.offerUnsafe(subscriber.queue, clock);
};

export const runSubscriberCount = (runId: string): number => subscribers.get(runId)?.size ?? 0;

/** The feed's current revision first, then each newer one; only the newest is kept for a slow reader. */
export const runChanges = (runId: string): Stream.Stream<number> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const unsubscribe = (entry: Subscriber) =>
        Effect.sync(() => {
          const forRun = subscribers.get(runId);
          if (forRun === undefined) return;
          forRun.delete(entry);
          if (forRun.size === 0) subscribers.delete(runId);
        });
      const subscriber = yield* Effect.acquireRelease(
        Effect.map(Queue.sliding<number>(1), (queue) => {
          const entry: Subscriber = { queue };
          const forRun = subscribers.get(runId) ?? new Set<Subscriber>();
          forRun.add(entry);
          subscribers.set(runId, forRun);
          return entry;
        }),
        unsubscribe,
      );
      // Registered before the clock is read, so a write between the two is announced, not lost.
      const current = clock;
      return Stream.concat(
        Stream.make(current),
        Stream.fromQueue(subscriber.queue).pipe(Stream.filter((revision) => revision > current)),
      ).pipe(Stream.ensuring(unsubscribe(subscriber)));
    }),
  );
