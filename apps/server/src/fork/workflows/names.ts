// @effect-diagnostics-next-line nodeBuiltinImport:off -- hashing is pure and synchronous.
import * as NodeCrypto from "node:crypto";

export const canonicalJson = (value: unknown): string => {
  if (value === undefined) return "null";
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "null";
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const entries = Object.entries(value as Record<string, unknown>)
    .filter(([, field]) => field !== undefined)
    .toSorted(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
    .map(([key, field]) => `${JSON.stringify(key)}:${canonicalJson(field)}`);
  return `{${entries.join(",")}}`;
};

export const sha256 = (text: string): string =>
  NodeCrypto.createHash("sha256").update(text).digest("hex");

export const hashOf = (value: unknown): string => sha256(canonicalJson(value));

export const newToken = (): string => NodeCrypto.randomBytes(32).toString("hex");

export const doneWait = (token: string): string => `done:${sha256(token)}`;

const slugOf = (text: string): string => {
  const base = text
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 32)
    .replace(/-+$/g, "");
  return base === "" ? "agent" : base;
};

export const callName = (
  label: string | undefined,
  prompt: string,
  opts: unknown,
  occurrence: number,
): string => {
  const base = `${slugOf(label ?? prompt)}·${sha256(canonicalJson([prompt, opts])).slice(0, 10)}`;
  return occurrence <= 1 ? base : `${base}#${occurrence}`;
};

export const jsonText = (value: unknown): string => JSON.stringify(value) ?? "null";

export const parseJson = (text: string): unknown => JSON.parse(text);
