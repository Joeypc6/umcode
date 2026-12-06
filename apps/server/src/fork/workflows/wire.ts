import { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts";
import type * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const WORKFLOW_SCRIPT_TOOL = "t3_workflow_script";
export const HOST_SCRIPT = "umcode-script";
export const HOST_AGENT = "umcode-agent";
export const HOST_SCRIPT_VERSION = 1;
export const HOST_AGENT_VERSION = 1;
export const HOST_TAGS: ReadonlySet<string> = new Set([
  `${HOST_SCRIPT}@${HOST_SCRIPT_VERSION}`,
  `${HOST_AGENT}@${HOST_AGENT_VERSION}`,
]);
export const RESERVED: ReadonlySet<string> = new Set([HOST_SCRIPT, HOST_AGENT]);

export const MAX_SCRIPT_BYTES = 4 * 1024 * 1024;
export const MAX_CALLS = 1000;
export const MAX_ITEMS = 4096;
export const MAX_LOGS = 2000;
export const MAX_LOG_CHARS = 4000;
export const MAX_PHASE_CHARS = 80;
export const MAX_CONCURRENCY = 64;
export const STATUS_LOG_LINES = 50;

export const defaultConcurrency = (cpus: number): number =>
  Number.isFinite(cpus) ? Math.min(16, Math.max(1, Math.trunc(cpus) - 2)) : 1;
export const SLICE_WATCHDOG_MS = 5000;
export const MAX_SCHEMA_CHARS = 32_000;
export const AGENT_CONCURRENCY = 16;
export const CHILD_DRAIN_MS = 120_000;
export const BACKSTOP_MS = 15_000;
export const PAUSE_RETRY_MS = 5_000;
export const WAKE_GIVE_UP_MS = 24 * 60 * 60 * 1000;

const PositiveInt = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1));

export const ScriptMeta = Schema.Struct({
  name: Schema.String,
  description: Schema.optionalKey(Schema.String),
  concurrency: Schema.optionalKey(PositiveInt),
  tokenBudget: Schema.optionalKey(PositiveInt),
});
export type ScriptMeta = typeof ScriptMeta.Type;

export const ScriptTarget = Schema.Struct({
  project: Schema.optional(Schema.String),
  model: Schema.optional(Schema.Struct({ instanceId: Schema.String, model: Schema.String })),
});
export type ScriptTarget = typeof ScriptTarget.Type;

export const ScriptPayload = Schema.Struct({
  startKey: Schema.String,
  callerThreadId: Schema.String,
  projectId: Schema.String,
  script: Schema.String,
  args: Schema.Json,
  meta: ScriptMeta,
  target: Schema.optional(ScriptTarget),
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
  concurrency: Schema.optionalKey(PositiveInt),
  tokenBudget: Schema.optionalKey(PositiveInt),
  resumeFromRunId: Schema.optionalKey(Schema.String),
});
export type ScriptPayload = typeof ScriptPayload.Type;

export const effectiveConcurrency = (payload: ScriptPayload): number | undefined =>
  payload.concurrency ?? payload.meta.concurrency;

export const effectiveBudget = (payload: ScriptPayload): number | undefined =>
  payload.tokenBudget ?? payload.meta.tokenBudget;

export const ScriptDone = Schema.Union([
  Schema.Struct({ ok: Schema.Literal(true), result: Schema.Json }),
  Schema.Struct({ ok: Schema.Literal(false), error: Schema.String }),
]);
export type ScriptDone = typeof ScriptDone.Type;

export const DoneSignal = Schema.Struct({ token: Schema.String, done: ScriptDone });
export type DoneSignal = typeof DoneSignal.Type;
export const AgentCall = Schema.Struct({
  scriptRunId: Schema.String,
  name: Schema.String,
  callerThreadId: Schema.String,
  projectId: Schema.String,
  brief: Schema.String,
  label: Schema.optional(Schema.String),
  phase: Schema.optional(Schema.String),
  schema: Schema.optional(Schema.Json),
  model: Schema.optional(
    Schema.Struct({
      instanceId: Schema.String,
      model: Schema.String,
      options: Schema.optional(
        Schema.Array(
          Schema.Struct({
            id: Schema.String,
            value: Schema.Union([Schema.String, Schema.Boolean]),
          }),
        ),
      ),
    }),
  ),
  workspace: Schema.optional(Schema.Json),
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
  attemptKey: Schema.optional(Schema.String),
});
export type AgentCall = typeof AgentCall.Type;

export interface ModelRef {
  readonly instanceId: string;
  readonly model: string;
  readonly options?: ReadonlyArray<{ readonly id: string; readonly value: unknown }> | undefined;
}

export type DefaultModel = (project: string) => Effect.Effect<ModelRef | undefined>;

export const AgentOutcome = Schema.Union([
  Schema.Struct({ ok: Schema.Literal(true), value: Schema.Json }),
  Schema.Struct({ ok: Schema.Literal(false), reason: Schema.String }),
]);
export type AgentOutcome = typeof AgentOutcome.Type;

export const Admission = Schema.Union([
  Schema.Struct({ ok: Schema.Literal(true) }),
  Schema.Struct({ ok: Schema.Literal(false), reason: Schema.String }),
]);
export type Admission = typeof Admission.Type;

export const ScriptAdmission = Schema.Union([
  Schema.Struct({ ok: Schema.Literal(true), wait: Schema.optionalKey(Schema.String) }),
  Schema.Struct({ ok: Schema.Literal(false), reason: Schema.String }),
]);
export type ScriptAdmission = typeof ScriptAdmission.Type;

export const MAX_START_BYTES = 2 * MAX_SCRIPT_BYTES + 65_536;

export const utf8Bytes = (text: string): number => Buffer.byteLength(text, "utf8");

export const startProblem = (script: string, argsText: string): string | undefined => {
  if (utf8Bytes(script) > MAX_SCRIPT_BYTES) return "The script is larger than 4 MiB.";
  if (utf8Bytes(argsText) > MAX_SCRIPT_BYTES) return "The script's args are larger than 4 MiB.";
  const start = JSON.stringify({ t: "start", script, args: argsText });
  return utf8Bytes(start) > MAX_START_BYTES
    ? "The script and its args together are larger than the worker's message limit."
    : undefined;
};

export type ErrorName = "AgentSchemaError" | "AgentRoleError" | "ScriptStopping" | "LimitError";

export type ToRealm =
  | {
      readonly t: "start";
      readonly script: string;
      readonly args: string;
      readonly concurrency?: number | undefined;
      readonly budget?: number | undefined;
    }
  | {
      readonly t: "settle";
      readonly id: number;
      readonly value: string;
      readonly spent?: number | undefined;
    }
  | {
      readonly t: "reject";
      readonly id: number;
      readonly name: ErrorName;
      readonly message: string;
      readonly spent?: number | undefined;
    }
  | { readonly t: "abort" };

export type FromRealm =
  | {
      readonly t: "call";
      readonly id: number;
      readonly prompt: string;
      readonly opts: unknown;
      readonly phase?: string | undefined;
    }
  | { readonly t: "log"; readonly text: string; readonly phase?: string | undefined }
  | { readonly t: "idle" }
  | { readonly t: "done"; readonly ok: true; readonly result: unknown }
  | { readonly t: "done"; readonly ok: false; readonly error: string }
  | { readonly t: "died"; readonly reason: string };
