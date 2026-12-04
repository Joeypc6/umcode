import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import type { AgentCall } from "./wire.ts";

export interface ScriptAttempt {
  readonly callerThreadId: string;
  readonly scriptRunId: string;
  readonly attemptKey: string;
  readonly attemptIndex?: number | undefined;
  readonly roleSlug?: string | null | undefined;
  readonly routeJson?: string | null | undefined;
}

export type ScriptAdmission =
  | { readonly ok: true; readonly reservationId?: string }
  | {
      readonly ok: false;
      readonly reason: string;
      readonly hold?: "capacity";
      /** Set by the launch fence when the caller or a member ancestor is being cancelled. */
      readonly cancelling?: true;
    };

export type ScriptTarget = NonNullable<AgentCall["model"]>;

export interface ScriptFailedTarget {
  readonly providerInstanceId: string;
  readonly model: string;
  readonly reason: "start_refused" | "usage_exhausted" | "cooldown";
  readonly detail?: string | undefined;
}

export interface ScriptRouteRequest {
  readonly callerThreadId: string;
  readonly projectId: string;
  readonly runtimeMode: string;
  readonly roleSlug: string;
  readonly excludeModels?: ReadonlyArray<string> | undefined;
  /** The target the call keeps if the role has no chain, `null` when it is unknown; sent only with `excludeModels`. */
  readonly inherited?: ScriptTarget | null | undefined;
  readonly failed?: ReadonlyArray<ScriptFailedTarget> | undefined;
}

export type ScriptRoute =
  | { readonly kind: "unrouted" }
  | { readonly kind: "refused"; readonly message: string }
  | {
      readonly kind: "routed";
      readonly routeJson: string;
      readonly chainLength: number;
      readonly target: ScriptTarget | null;
    };

/** Why a worker failed, as far as it proves the prompt never reached the provider. */
export interface ScriptFailureClass {
  readonly preExecution: boolean;
  readonly detail?: string | undefined;
}

export interface HeldRun {
  readonly callerThreadId: string;
  /** Offers one `admitHeld` to the run's pump; the pump coalesces repeats. */
  readonly offer: () => void;
}

const heldRuns = new Map<string, HeldRun>();

/** A live script pump registers here so a resume or a freed slot can re-offer its held attempts; returns the unregister. */
export const registerHeldRun = (runId: string, run: HeldRun): (() => void) => {
  heldRuns.set(runId, run);
  return () => {
    if (heldRuns.get(runId) === run) heldRuns.delete(runId);
  };
};

export const offerAdmitHeld = (runId: string): void => heldRuns.get(runId)?.offer();

export const offerAdmitHeldForCallers = (callerThreadIds: ReadonlyArray<string>): void => {
  const callers = new Set(callerThreadIds);
  for (const run of heldRuns.values()) if (callers.has(run.callerThreadId)) run.offer();
};

/** A slot freed: every live run re-decides, since role and pool limits span trees and a hold may not be journaled yet. */
export const capacityFreed = (): void => {
  for (const run of heldRuns.values()) run.offer();
};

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
    reason: "terminal" | "refused" | "stopped" | "cancelling" | "held",
  ) => Effect.Effect<void, { readonly message: string }>;
  readonly route?: (request: ScriptRouteRequest) => Effect.Effect<ScriptRoute>;
  readonly classify?: (workerThreadId: string) => Effect.Effect<ScriptFailureClass>;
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

/** The exit of `effect`, typed failures and defects alike; interruption is raised again, never returned. */
export const exitUnlessInterrupted = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<Exit.Exit<A, E>, never, R> =>
  Effect.exit(effect).pipe(
    Effect.filterOrElse(
      (exit) => !(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)),
      (exit) => Effect.failCause((exit as Exit.Failure<A, E>).cause as Cause.Cause<never>),
    ),
  );

/** Runs the hydration until it succeeds, then opens the hold; a failing hydration, a defect included, never lets scripts through. */
export const openScriptHooksAfter = Effect.fn("ScriptHooks.openAfter")(function* <E, R>(
  daemon: string,
  hydrate: Effect.Effect<void, E, R>,
  onFailure: (cause: Cause.Cause<E>, failures: number) => Effect.Effect<void>,
) {
  for (let failures = 1; ; failures++) {
    const done = yield* exitUnlessInterrupted(hydrate);
    if (Exit.isSuccess(done)) return openScriptHooks(daemon);
    yield* onFailure(done.cause, failures);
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

export const scriptHooks: Omit<Required<ScriptHooks>, "release"> & {
  readonly release: (
    attempt: Pick<ScriptAttempt, "scriptRunId" | "attemptKey">,
    reason: "terminal" | "refused" | "stopped" | "cancelling" | "held",
  ) => Effect.Effect<void>;
  readonly releaseStrict: ScriptHooks["release"];
} = {
  admit: (attempt) => (installed === undefined ? Effect.succeed(open) : installed.admit(attempt)),
  fence: (attempt, reservationId) =>
    installed === undefined ? Effect.succeed(open) : installed.fence(attempt, reservationId),
  bind: (attempt, childRunId) =>
    installed === undefined ? Effect.void : installed.bind(attempt, childRunId),
  release: (attempt, reason) =>
    installed === undefined ? Effect.void : installed.release(attempt, reason).pipe(Effect.ignore),
  releaseStrict: (attempt, reason) =>
    installed === undefined ? Effect.void : installed.release(attempt, reason),
  route: (request) =>
    installed?.route === undefined
      ? Effect.succeed({ kind: "unrouted" })
      : installed.route(request),
  classify: (workerThreadId) =>
    installed?.classify === undefined
      ? Effect.succeed({ preExecution: false })
      : installed.classify(workerThreadId),
};
