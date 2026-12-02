import { expect, it } from "@effect/vitest";

import { checkAgentSchema, compileOrNull, type JsonObject } from "./schema.ts";

const supported: JsonObject = {
  type: "object",
  properties: { verdict: { type: "string", enum: ["ok", "bad"] }, score: { type: "number" } },
  required: ["verdict"],
};

it("round-trips a supported schema into the one the agent sees", () => {
  const checked = checkAgentSchema(supported);
  expect(checked.ok).toBe(true);
  if (!checked.ok) return;
  expect(JSON.stringify(checked.schema)).toContain("verdict");
  expect(checkAgentSchema(checked.schema).ok).toBe(true);
  expect(compileOrNull(checked.schema)).not.toBeNull();
});

it("refuses a schema over 32 KB", () => {
  const checked = checkAgentSchema({
    type: "object",
    properties: { big: { type: "string", description: "x".repeat(40_000) } },
  });
  expect(checked).toMatchObject({ ok: false });
  expect(checked.ok ? "" : checked.message).toContain("32000");
});

it.each([
  // oxlint-disable-next-line unicorn/no-thenable -- `then` is a JSON Schema keyword here.
  ["if/then", { if: { type: "string" }, then: { minLength: 1 } }],
  ["contains", { type: "array", contains: { type: "string" } }],
  ["an external $ref", { $ref: "https://example.com/schema.json" }],
])("refuses %s", (_name, schema) => {
  const checked = checkAgentSchema(schema as JsonObject);
  expect(checked.ok).toBe(false);
  expect(compileOrNull(schema as JsonObject)).toBeNull();
});
