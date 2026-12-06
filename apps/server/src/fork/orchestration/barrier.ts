import { cachedMembership } from "./membershipCache.ts";

const MAX_ANCESTORS = 64;

const cancelling = new Map<string, Set<string>>();

export const raiseBarrier = (threadIds: Iterable<string>, token: string): void => {
  for (const id of threadIds) {
    let tokens = cancelling.get(id);
    if (tokens === undefined) {
      tokens = new Set<string>();
      cancelling.set(id, tokens);
    }
    tokens.add(token);
  }
};

export const lowerBarrier = (threadIds: Iterable<string>, token: string): void => {
  for (const id of threadIds) {
    const tokens = cancelling.get(id);
    if (tokens === undefined) continue;
    tokens.delete(token);
    if (tokens.size === 0) cancelling.delete(id);
  }
};

/** The first thread on the caller's own chain (itself included) whose subtree is being cancelled. */
export const barrierOver = (threadId: string): string | undefined => {
  let current: string | null = threadId;
  for (let hops = 0; current !== null && hops <= MAX_ANCESTORS; hops++) {
    if (cancelling.has(current)) return current;
    current = cachedMembership(current)?.parentThreadId ?? null;
  }
  return undefined;
};

export const resetBarriers = (): void => cancelling.clear();
