import { expect, it } from "@effect/vitest";

import { parseWorkflowMeta } from "./meta.ts";

const meta = (script: string) => {
  const parsed = parseWorkflowMeta(script);
  if (!parsed.ok) throw new Error(parsed.message);
  return parsed;
};

const problem = (script: string) => {
  const parsed = parseWorkflowMeta(script);
  if (parsed.ok) throw new Error("expected a problem");
  return parsed.message;
};

it("has no meta without a leading export", () => {
  expect(meta("return 1;")).toEqual({ ok: true, meta: null, body: "return 1;" });
  expect(meta("// c\nreturn exports;").meta).toBeNull();
});

it("reads name, description, concurrency and tokenBudget, ignoring other keys", () => {
  const parsed = meta(`  // lead
export const meta = {
  name: " Review ", 'description': \`two\\nlines\`, concurrency: 4, tokenBudget: 1_000,
  phases: [{ title: "a" }], whenToUse: "x", trailing: true,
};
return 1;`);
  expect(parsed.meta).toEqual({
    name: "Review",
    description: "two\nlines",
    concurrency: 4,
    tokenBudget: 1000,
  });
});

it("blanks the meta statement but keeps every newline and the rest of the script", () => {
  const script = `export const meta = {\n  name: "a",\n}\nreturn 1;`;
  const { body } = meta(script);
  expect(body.split("\n")).toHaveLength(script.split("\n").length);
  expect(body.trim()).toBe("return 1;");
  expect(body.length).toBe(script.length);
});

it("never evaluates anything", () => {
  for (const text of [
    `export const meta = { name: process.exit() }`,
    `export const meta = { name: "a" + "b" }`,
    "export const meta = { name: `${1}` }",
    `export const meta = { name: "a", x: () => 1 }`,
    `export const meta = { name: "a" }.x`,
    `export const meta = { name: "a" }(1)`,
    `export const meta = { ...other, name: "a" }`,
    `export const meta = { name: "\\1" }`,
  ]) {
    expect(problem(text)).toBeTypeOf("string");
  }
});

it("rejects malformed or wrong meta with a reason", () => {
  expect(problem("export default 1")).toContain("export const meta");
  expect(problem("export const meta = 1")).toContain("pure literal");
  expect(problem(`export const meta = { }`)).toContain("meta.name");
  expect(problem(`export const meta = { name: "" }`)).toContain("meta.name");
  expect(problem(`export const meta = { name: "a", concurrency: 0 }`)).toContain("concurrency");
  expect(problem(`export const meta = { name: "a", concurrency: 65 }`)).toContain("concurrency");
  expect(problem(`export const meta = { name: "a", concurrency: 1.5 }`)).toContain("concurrency");
  expect(problem(`export const meta = { name: "a", tokenBudget: -1 }`)).toContain("tokenBudget");
  expect(problem(`export const meta = { name: "a", description: 3 }`)).toContain("description");
  expect(problem(`export const meta = { name: "a"`)).toContain("pure literal");
  expect(problem(`export const meta = { name: "a" } return 1`)).toContain("pure literal");
  expect(problem(`export const meta = { name: "a\\u{110000}" }`)).toContain("unicode");
});

it("limits nesting and the script size", () => {
  expect(
    problem(`export const meta = { name: "a", x: ${"[".repeat(100)}${"]".repeat(100)} }`),
  ).toContain("too deeply");
  expect(problem("x".repeat(4 * 1024 * 1024 + 1))).toContain("4 MiB");
});

it("does not take a prototype key as a value", () => {
  expect(problem(`export const meta = { __proto__: { name: "a" } }`)).toContain("meta.name");
});

it("refuses a meta object that a following token continues, and keeps a plain next statement", () => {
  for (const next of [
    "[0]",
    "/foo/",
    "(1)",
    "`x`",
    ".x",
    "?.x",
    "= 1",
    "+ 1",
    "- 1",
    "* 2",
    "in x",
  ]) {
    expect(problem(`export const meta = { name: "x" }\n${next}`)).toContain("pure literal");
    expect(problem(`export const meta = { name: "x" }\n\u2003${next}`)).toContain("pure literal");
  }
  for (const next of ["return 1;", "++count;", "--count;", "let a = 1;", "// c\nreturn 2;"]) {
    expect(meta(`export const meta = { name: "x" }\n${next}`).meta).toEqual({ name: "x" });
  }
  expect(meta(`export const meta = { name: "x" };\n[0]`).meta).toEqual({ name: "x" });
});
