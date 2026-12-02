import { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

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
export const SLICE_WATCHDOG_MS = 5000;
export const MAX_SCHEMA_CHARS = 32_000;
export const AGENT_CONCURRENCY = 16;
export const CHILD_DRAIN_MS = 120_000;
export const BACKSTOP_MS = 15_000;
export const WAKE_GIVE_UP_MS = 24 * 60 * 60 * 1000;

export const ScriptMeta = Schema.Struct({ name: Schema.String });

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
});
export type ScriptPayload = typeof ScriptPayload.Type;

export const ScriptDone = Schema.Union([
  Schema.Struct({ ok: Schema.Literal(true), result: Schema.Json }),
  Schema.Struct({ ok: Schema.Literal(false), error: Schema.String }),
]);
export type ScriptDone = typeof ScriptDone.Type;

export const AgentCall = Schema.Struct({
  scriptRunId: Schema.String,
  name: Schema.String,
  callerThreadId: Schema.String,
  projectId: Schema.String,
  brief: Schema.String,
  label: Schema.optional(Schema.String),
  phase: Schema.optional(Schema.String),
  schema: Schema.optional(Schema.Json),
  model: Schema.optional(Schema.Struct({ instanceId: Schema.String, model: Schema.String })),
  workspace: Schema.optional(Schema.Json),
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
});
export type AgentCall = typeof AgentCall.Type;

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

export type ErrorName = "AgentSchemaError" | "ScriptStopping" | "LimitError";

export type ToRealm =
  | { readonly t: "start"; readonly script: string; readonly args: string }
  | { readonly t: "settle"; readonly id: number; readonly value: string }
  | {
      readonly t: "reject";
      readonly id: number;
      readonly name: ErrorName;
      readonly message: string;
    }
  | { readonly t: "abort" };

export type FromRealm =
  | { readonly t: "call"; readonly id: number; readonly prompt: string; readonly opts: unknown }
  | { readonly t: "log"; readonly text: string }
  | { readonly t: "idle" }
  | { readonly t: "done"; readonly ok: true; readonly result: unknown }
  | { readonly t: "done"; readonly ok: false; readonly error: string }
  | { readonly t: "died"; readonly reason: string };
