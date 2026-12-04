import * as Effect from "effect/Effect";

export interface ScriptAttempt {
  readonly callerThreadId: string;
  readonly scriptRunId: string;
  readonly attemptKey: string;
}

export type ScriptAdmission =
  | { readonly ok: true }
  | { readonly ok: false; readonly reason: string };

export interface ScriptHooks {
  readonly admit: (attempt: ScriptAttempt) => Effect.Effect<ScriptAdmission>;
  readonly bind: (attempt: ScriptAttempt, childRunId: string) => Effect.Effect<void>;
  readonly release: (
    attempt: Pick<ScriptAttempt, "scriptRunId" | "attemptKey">,
    reason: "terminal" | "refused" | "stopped",
  ) => Effect.Effect<void>;
}

const open: ScriptAdmission = { ok: true };

/** The driver reaches orchestration through this module only, so workflows never import it. */
let installed: ScriptHooks | undefined;

export const installScriptHooks = (hooks: ScriptHooks | undefined): void => {
  installed = hooks;
};

export const scriptHooks: ScriptHooks = {
  admit: (attempt) => (installed === undefined ? Effect.succeed(open) : installed.admit(attempt)),
  bind: (attempt, childRunId) =>
    installed === undefined ? Effect.void : installed.bind(attempt, childRunId),
  release: (attempt, reason) =>
    installed === undefined ? Effect.void : installed.release(attempt, reason),
};
