export const queued = new Set<string>();
let wake: (() => void) | undefined;

/** Asks the bubble daemon to reconcile this parent soon; safe to call from anywhere, never blocks. */
export const requestBubble = (parentThreadId: string): void => {
  queued.add(parentThreadId);
  wake?.();
};

export const armBubbleWake = (resume: () => void): void => {
  wake = () => {
    wake = undefined;
    resume();
  };
  if (queued.size > 0) wake();
};
