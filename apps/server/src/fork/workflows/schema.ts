import { jsonSchemaOf } from "../../workflows/workflow.ts";
import * as JsonSchema from "effect/JsonSchema";
import * as Result from "effect/Result";
import type * as Schema from "effect/Schema";
import * as SchemaRepresentation from "effect/SchemaRepresentation";

import { MAX_SCHEMA_CHARS } from "./wire.ts";

export type JsonObject = Readonly<Record<string, Schema.Json>>;

const compile = (schema: JsonObject) =>
  Result.try(
    () =>
      SchemaRepresentation.fromJsonSchemaDocument(
        JsonSchema.fromSchemaDraft2020_12(schema),
      ) as Schema.Codec<unknown>,
  );

const reasonOf = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

const refused = (message: string) => ({ ok: false, message }) as const;

export const compileOrNull = (schema: JsonObject): Schema.Codec<unknown> | null => {
  const compiled = compile(schema);
  return Result.isSuccess(compiled) ? compiled.success : null;
};

export type SchemaCheck =
  | { readonly ok: true; readonly schema: JsonObject; readonly codec: Schema.Codec<unknown> }
  | { readonly ok: false; readonly message: string };

export const checkAgentSchema = (schema: JsonObject): SchemaCheck => {
  if (JSON.stringify(schema).length > MAX_SCHEMA_CHARS) {
    return refused(`size: the schema is larger than ${MAX_SCHEMA_CHARS} characters`);
  }
  const first = compile(schema);
  if (Result.isFailure(first)) return refused(`compile: ${reasonOf(first.failure)}`);
  const round = Result.try(() => jsonSchemaOf(first.success, true));
  if (Result.isFailure(round)) return refused(`round trip: ${reasonOf(round.failure)}`);
  if (JSON.stringify(round.success).length > MAX_SCHEMA_CHARS) {
    return refused(`round trip: the schema grows past ${MAX_SCHEMA_CHARS} characters`);
  }
  const again = compile(round.success);
  if (Result.isFailure(again)) return refused(`round trip: ${reasonOf(again.failure)}`);
  return { ok: true, schema: round.success, codec: again.success };
};

export const schemaHooks = { check: checkAgentSchema };
