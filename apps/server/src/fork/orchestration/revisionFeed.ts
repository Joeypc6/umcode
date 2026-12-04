import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

interface Subscriber {
  readonly queue: Queue.Queue<number>;
  highest: number;
}

// Process-wide, so every writer of a thread's revision reaches every reader whichever layer built them.
const subscribers = new Map<string, Set<Subscriber>>();

/** Called after a commit that bumped `fork_orch_threads.revision`. */
export const publishRevision = (threadId: string, revision: number): void => {
  for (const sub of subscribers.get(threadId) ?? []) {
    if (revision <= sub.highest) continue;
    sub.highest = revision;
    Queue.offerUnsafe(sub.queue, revision);
  }
};

export const subscriberCount = (threadId: string): number => subscribers.get(threadId)?.size ?? 0;

/** The current revision, then each newer committed one; a slow reader keeps only the newest. */
export const revisionChanges = <E>(
  threadId: string,
  current: Effect.Effect<number, E>,
): Stream.Stream<number, E> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const unsubscribe = (entry: Subscriber) =>
        Effect.sync(() => {
          const forThread = subscribers.get(threadId);
          if (forThread === undefined) return;
          forThread.delete(entry);
          if (forThread.size === 0) subscribers.delete(threadId);
        });
      const sub = yield* Effect.acquireRelease(
        Effect.map(Queue.sliding<number>(1), (queue) => {
          const entry: Subscriber = { queue, highest: -1 };
          const forThread = subscribers.get(threadId) ?? new Set<Subscriber>();
          forThread.add(entry);
          subscribers.set(threadId, forThread);
          return entry;
        }),
        unsubscribe,
      );
      const revision = yield* current.pipe(Effect.onError(() => unsubscribe(sub)));
      return Stream.concat(
        Stream.make(revision),
        Stream.fromQueue(sub.queue).pipe(Stream.filter((next) => next > revision)),
      ).pipe(Stream.ensuring(unsubscribe(sub)));
    }),
  );
