import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";

export type WaiterSignal = "closed" | "timeout";

const waiters = new Map<string, Deferred.Deferred<WaiterSignal>>();

/** The asker's inline wait for one question; the first signal wins, so an answer and a timeout never both claim it. */
export const registerWaiter = (questionId: string): Deferred.Deferred<WaiterSignal> => {
  const waiter = Deferred.makeUnsafe<WaiterSignal>();
  waiters.set(questionId, waiter);
  return waiter;
};

export const unregisterWaiter = (
  questionId: string,
  waiter: Deferred.Deferred<WaiterSignal>,
): void => {
  if (waiters.get(questionId) === waiter) waiters.delete(questionId);
};

/** True while an inline wait is registered, so the outbox leaves the answer note to it. */
export const hasWaiter = (questionId: string): boolean => waiters.has(questionId);

/** True when this call ended the wait; false when no wait is live or it already timed out. */
export const signalWaiter = (questionId: string, signal: WaiterSignal): boolean => {
  const waiter = waiters.get(questionId);
  return waiter !== undefined && Deferred.doneUnsafe(waiter, Effect.succeed(signal));
};

export const resetWaitersForTests = (): void => waiters.clear();
