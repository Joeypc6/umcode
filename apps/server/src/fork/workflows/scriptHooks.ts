import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";

export interface ScriptAttempt {
  readonly callerThreadId: string;
  readonly scriptRunId: string;
  readonly attemptKey: string;
}

export type ScriptAdmission =
  | { readonly ok: true; readonly reservationId?: string }
  | { readonly ok: false; readonly reason: string };

export interface ScriptHooks {
  readonly admit: (attempt: ScriptAttempt) => Effect.Effect<ScriptAdmission>;
  /** Runs right before the agent dispatch; a refusal has already released the reservation. */
  readonly fence: (
    attempt: ScriptAttempt,
    reservationId?: string | null,
  ) => Effect.Effect<ScriptAdmission>;
  readonly bind: (attempt: ScriptAttempt, childRunId: string) => Effect.Effect<void>;
  readonly release: (
    attempt: Pick<ScriptAttempt, "scriptRunId" | "attemptKey">,
    reason: "terminal" | "refused" | "stopped" | "cancelling",
  ) => Effect.Effect<void>;
}

const open: ScriptAdmission = { ok: true };

/** Retry pacing for the work that holds the hooks closed; tests shorten it. */
export const readinessTuning = { baseMs: 250, capMs: 30_000 };

/** The driver reaches orchestration through this module only, so workflows never import it. */
let installed: ScriptHooks | undefined;
let expected = false;
const holds = new Set<string>();
let waiters: Array<() => void> = [];

const isReady = () => installed !== undefined && holds.size === 0;

const wakeWaiters = () => {
  if (!isReady()) return;
  const release = waiters;
  waiters = [];
  for (const wake of release) wake();
};

export const installScriptHooks = (hooks: ScriptHooks | undefined): void => {
  installed = hooks;
  wakeWaiters();
};

/** Orchestration declares at import time that it will install hooks, and which daemons must hydrate first. */
export const expectScriptHooks = (...daemons: ReadonlyArray<string>): void => {
  expected = true;
  for (const daemon of daemons) holds.add(daemon);
};

/** Tests that run the driver without orchestration opt out of the wait. */
export const optOutOfScriptHooks = (): void => {
  expected = false;
  holds.clear();
  wakeWaiters();
};

/** A daemon (re)mounted: scripts wait again until it has hydrated. */
export const holdScriptHooks = (daemon: string): void => {
  holds.add(daemon);
};

export const openScriptHooks = (daemon: string): void => {
  holds.delete(daemon);
  wakeWaiters();
};

/** Runs the hydration until it succeeds, then opens the hold; a failing hydration never lets scripts through. */
export const openScriptHooksAfter = Effect.fn("ScriptHooks.openAfter")(function* <E, R>(
  daemon: string,
  hydrate: Effect.Effect<void, E, R>,
  onFailure: (error: E, failures: number) => Effect.Effect<void>,
) {
  for (let failures = 1; ; failures++) {
    const done = yield* Effect.result(hydrate);
    if (Result.isSuccess(done)) return openScriptHooks(daemon);
    yield* onFailure(done.failure, failures);
    yield* Effect.sleep(
      Duration.millis(
        Math.min(readinessTuning.capMs, readinessTuning.baseMs * 2 ** Math.min(failures, 16)),
      ),
    );
  }
});

/** Holds the driver until the hooks exist and every daemon has hydrated; it never gives up, only shutdown ends the wait. */
export const awaitScriptHooks: Effect.Effect<void> = Effect.suspend(() => {
  if (isReady() || (installed === undefined && !expected)) return Effect.void;
  return Effect.callback<void>((resume) => {
    const wake = () => resume(Effect.void);
    waiters.push(wake);
    return Effect.sync(() => void (waiters = waiters.filter((waiter) => waiter !== wake)));
  });
});

export const scriptHooks: ScriptHooks = {
  admit: (attempt) => (installed === undefined ? Effect.succeed(open) : installed.admit(attempt)),
  fence: (attempt, reservationId) =>
    installed === undefined ? Effect.succeed(open) : installed.fence(attempt, reservationId),
  bind: (attempt, childRunId) =>
    installed === undefined ? Effect.void : installed.bind(attempt, childRunId),
  release: (attempt, reason) =>
    installed === undefined ? Effect.void : installed.release(attempt, reason),
};
