import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

interface Subscriber {
  readonly pending: Set<string>;
  readonly wake: Queue.Queue<void>;
}

// Process-wide, so the driver's store and the HTTP route's store share one feed whichever layer built them.
const subscribers = new Map<string, Set<Subscriber>>();

/** Called after a write to a run's job or events has committed; `callerThreadId` is the thread the run belongs to. */
export const publishThreadRun = (callerThreadId: string, runId: string): void => {
  for (const subscriber of subscribers.get(callerThreadId) ?? []) {
    subscriber.pending.add(runId);
    Queue.offerUnsafe(subscriber.wake, undefined);
  }
};

const jobListeners = new Set<(callerThreadId: string) => void>();

/** Fires after a script job is admitted, refused, started or ended; orchestration listens through this. */
export const onJobChange = (listener: (callerThreadId: string) => void): (() => void) => {
  jobListeners.add(listener);
  return () => void jobListeners.delete(listener);
};

export const publishJobChange = (callerThreadId: string): void => {
  for (const listener of jobListeners) {
    try {
      listener(callerThreadId);
    } catch {
      // a listener must never break a store write
    }
  }
};

export const threadSubscriberCount = (callerThreadId: string): number =>
  subscribers.get(callerThreadId)?.size ?? 0;

/** Subscribes now and until the scope closes; the stream yields the run ids written since its last pull, coalesced per run. */
export const subscribeThread = Effect.fn("forkWorkflows.subscribeThread")(function* (
  callerThreadId: string,
): Effect.fn.Return<Stream.Stream<string>, never, Scope.Scope> {
  const unsubscribe = (entry: Subscriber) =>
    Effect.sync(() => {
      const forThread = subscribers.get(callerThreadId);
      if (forThread === undefined) return;
      forThread.delete(entry);
      if (forThread.size === 0) subscribers.delete(callerThreadId);
    });
  const subscriber = yield* Effect.acquireRelease(
    Effect.map(Queue.sliding<void>(1), (wake) => {
      const entry: Subscriber = { pending: new Set(), wake };
      const forThread = subscribers.get(callerThreadId) ?? new Set<Subscriber>();
      forThread.add(entry);
      subscribers.set(callerThreadId, forThread);
      return entry;
    }),
    unsubscribe,
  );
  return Stream.fromQueue(subscriber.wake).pipe(
    Stream.map(() => {
      const runs = [...subscriber.pending];
      subscriber.pending.clear();
      return runs;
    }),
    Stream.flattenIterable,
  );
});
