import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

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
  readonly fence: (attempt: ScriptAttempt) => Effect.Effect<ScriptAdmission>;
  readonly bind: (attempt: ScriptAttempt, childRunId: string) => Effect.Effect<void>;
  readonly release: (
    attempt: Pick<ScriptAttempt, "scriptRunId" | "attemptKey">,
    reason: "terminal" | "refused" | "stopped" | "cancelling",
  ) => Effect.Effect<void>;
}

const open: ScriptAdmission = { ok: true };
const READY_FALLBACK = Duration.seconds(60);

/** The driver reaches orchestration through this module only, so workflows never import it. */
let installed: ScriptHooks | undefined;
let expected = false;
let waiters: Array<() => void> = [];

export const installScriptHooks = (hooks: ScriptHooks | undefined): void => {
  installed = hooks;
  if (hooks === undefined) return;
  const release = waiters;
  waiters = [];
  for (const wake of release) wake();
};

/** Orchestration declares at import time that it will install hooks, so the driver waits for them. */
export const expectScriptHooks = (): void => {
  expected = true;
};

/** Tests that run the driver without orchestration opt out of the wait. */
export const optOutOfScriptHooks = (): void => {
  expected = false;
};

/** Holds the driver until the hooks exist; gives up after a minute so a broken daemon cannot stall scripts. */
export const awaitScriptHooks: Effect.Effect<void> = Effect.suspend(() => {
  if (installed !== undefined || !expected) return Effect.void;
  return Effect.callback<void>((resume) => {
    const wake = () => resume(Effect.void);
    waiters.push(wake);
    return Effect.sync(() => void (waiters = waiters.filter((waiter) => waiter !== wake)));
  }).pipe(
    Effect.timeoutOption(READY_FALLBACK),
    Effect.flatMap((waited) =>
      waited._tag === "None"
        ? Effect.logWarning(
            "Script admission hooks were not installed in time; scripts run unchecked.",
          )
        : Effect.void,
    ),
  );
});

export const scriptHooks: ScriptHooks = {
  admit: (attempt) => (installed === undefined ? Effect.succeed(open) : installed.admit(attempt)),
  fence: (attempt) => (installed === undefined ? Effect.succeed(open) : installed.fence(attempt)),
  bind: (attempt, childRunId) =>
    installed === undefined ? Effect.void : installed.bind(attempt, childRunId),
  release: (attempt, reason) =>
    installed === undefined ? Effect.void : installed.release(attempt, reason),
};
