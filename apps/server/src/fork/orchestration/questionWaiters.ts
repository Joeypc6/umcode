import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";

export type WaiterSignal = "closed" | "timeout";

export interface Waiter {
  readonly deferred: Deferred.Deferred<WaiterSignal>;
  claimed: WaiterSignal | null;
}

const waiters = new Map<string, Set<Waiter>>();

/** An asker's inline wait for one question; each waiter's first signal wins, so an answer and its own timeout never both claim it. */
export const registerWaiter = (questionId: string): Waiter => {
  const waiter: Waiter = { deferred: Deferred.makeUnsafe<WaiterSignal>(), claimed: null };
  const live = waiters.get(questionId);
  if (live === undefined) waiters.set(questionId, new Set([waiter]));
  else live.add(waiter);
  return waiter;
};

export const unregisterWaiter = (questionId: string, waiter: Waiter): void => {
  const live = waiters.get(questionId);
  if (live === undefined) return;
  live.delete(waiter);
  if (live.size === 0) waiters.delete(questionId);
};

/** True while an inline wait that has not timed out is registered, so the outbox leaves the answer note to it. */
export const hasWaiter = (questionId: string): boolean => {
  for (const waiter of waiters.get(questionId) ?? []) if (waiter.claimed !== "timeout") return true;
  return false;
};

/** Claims this waiter for `signal`; false when it was already claimed. */
export const claimWaiter = (waiter: Waiter, signal: WaiterSignal): boolean => {
  if (waiter.claimed !== null) return false;
  waiter.claimed = signal;
  Deferred.doneUnsafe(waiter.deferred, Effect.succeed(signal));
  return true;
};

/** True when a live waiter now holds the close, so the answer is consumed inline and no note is sent. */
export const signalClosed = (questionId: string): boolean => {
  let inline = false;
  for (const waiter of waiters.get(questionId) ?? []) {
    claimWaiter(waiter, "closed");
    if (waiter.claimed === "closed") inline = true;
  }
  return inline;
};

export const resetWaitersForTests = (): void => waiters.clear();
