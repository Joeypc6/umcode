import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

export type BusEvent =
  | { readonly type: "mode"; readonly threadId: string; readonly enabled: boolean }
  | {
      readonly type: "members";
      readonly rootThreadId: string;
      readonly threadIds: ReadonlyArray<string>;
    }
  | {
      readonly type: "ops";
      readonly rootThreadId: string;
      readonly sections: ReadonlyArray<string>;
    }
  | { readonly type: "summary"; readonly rootThreadId: string }
  | { readonly type: "roles"; readonly rootThreadId?: string };

// Process-wide, so the follower, the handlers and every route share one feed whichever layer built them.
const subscribers = new Set<Queue.Queue<BusEvent>>();

export const publish = (event: BusEvent): void => {
  for (const queue of subscribers) Queue.offerUnsafe(queue, event);
};

export const subscribe: Effect.Effect<Stream.Stream<BusEvent>, never, Scope.Scope> = Effect.gen(
  function* () {
    const queue = yield* Effect.acquireRelease(
      Effect.map(Queue.sliding<BusEvent>(256), (created) => {
        subscribers.add(created);
        return created;
      }),
      (created) => Effect.sync(() => void subscribers.delete(created)),
    );
    return Stream.fromQueue(queue);
  },
);
