import { MAX_CONCURRENCY, type ScriptMeta, utf8Bytes, MAX_SCRIPT_BYTES } from "./wire.ts";

const MAX_DEPTH = 32;
const MAX_NAME = 100;
const IDENT_START = /[\p{ID_Start}_$]/uy;
const IDENT_CONTINUE = /[\p{ID_Continue}$]/uy;
const NUMBER =
  /(?:0[xX][0-9a-fA-F](?:_?[0-9a-fA-F])*|0[bB][01](?:_?[01])*|0[oO][0-7](?:_?[0-7])*|(?:(?:0|[1-9](?:_?[0-9])*)(?:\.(?:[0-9](?:_?[0-9])*)?)?|\.[0-9](?:_?[0-9])*)(?:[eE][+-]?[0-9](?:_?[0-9])*)?)/y;
const HEX = /^[0-9a-fA-F]+$/;
const LINE_END = new RegExp("[\\n\\r\\u2028\\u2029]");
const NOT_LINE_END = new RegExp("[^\\n\\r\\u2028\\u2029]", "g");
const START_TEXT = "Workflow script meta must read `export const meta = { name: ... }`";
const PURE = "meta must be a pure literal";

// @effect-diagnostics-next-line extendsNativeError:off -- the scanner is plain code outside Effect.
class MetaError extends Error {}

const fail = (message: string): never => {
  throw new MetaError(message);
};

const isLineEnd = (ch: string) => ch === "\n" || ch === "\r" || ch === "\u2028" || ch === "\u2029";
const isSpace = (ch: string) =>
  ch === " " ||
  ch === "\t" ||
  ch === "\v" ||
  ch === "\f" ||
  ch === " " ||
  ch === "﻿" ||
  isLineEnd(ch);

class Scanner {
  pos = 0;
  readonly source: string;
  constructor(source: string) {
    this.source = source;
  }

  skipTrivia(): boolean {
    let sawNewline = false;
    while (this.pos < this.source.length) {
      const ch = this.source[this.pos]!;
      if (isSpace(ch)) {
        sawNewline ||= isLineEnd(ch);
        this.pos += 1;
      } else if (ch === "/" && this.source[this.pos + 1] === "/") {
        this.pos += 2;
        while (this.pos < this.source.length && !isLineEnd(this.source[this.pos]!)) this.pos += 1;
      } else if (ch === "/" && this.source[this.pos + 1] === "*") {
        const end = this.source.indexOf("*/", this.pos + 2);
        if (end === -1) return fail("Unterminated block comment in meta");
        sawNewline ||= LINE_END.test(this.source.slice(this.pos + 2, end));
        this.pos = end + 2;
      } else break;
    }
    return sawNewline;
  }

  identifier(): string | null {
    IDENT_START.lastIndex = this.pos;
    const first = IDENT_START.exec(this.source);
    if (first === null) return null;
    const start = this.pos;
    this.pos += first[0].length;
    for (;;) {
      IDENT_CONTINUE.lastIndex = this.pos;
      const next = IDENT_CONTINUE.exec(this.source);
      if (next === null) break;
      this.pos += next[0].length;
    }
    return this.source.slice(start, this.pos);
  }

  keyword(expected: string): boolean {
    const saved = this.pos;
    if (this.identifier() === expected) return true;
    this.pos = saved;
    return false;
  }

  escape(): string {
    const esc = this.source[this.pos];
    if (esc === undefined) return fail("Unterminated string literal in meta");
    this.pos += 1;
    switch (esc) {
      case "\n":
      case "\u2028":
      case "\u2029":
        return "";
      case "\r":
        if (this.source[this.pos] === "\n") this.pos += 1;
        return "";
      case "n":
        return "\n";
      case "r":
        return "\r";
      case "t":
        return "\t";
      case "b":
        return "\b";
      case "f":
        return "\f";
      case "v":
        return "\v";
      case "0": {
        const next = this.source[this.pos];
        return next !== undefined && next >= "0" && next <= "9" ? fail(PURE) : "\0";
      }
      case "1":
      case "2":
      case "3":
      case "4":
      case "5":
      case "6":
      case "7":
        return fail(PURE);
      case "x": {
        const hex = this.source.slice(this.pos, this.pos + 2);
        if (hex.length !== 2 || !HEX.test(hex)) return fail("Invalid hex escape in meta");
        this.pos += 2;
        return String.fromCharCode(Number.parseInt(hex, 16));
      }
      case "u": {
        if (this.source[this.pos] === "{") {
          const close = this.source.indexOf("}", this.pos + 1);
          const hex = close === -1 ? "" : this.source.slice(this.pos + 1, close);
          if (hex === "" || !HEX.test(hex) || Number.parseInt(hex, 16) > 0x10ffff) {
            return fail("Invalid unicode escape in meta");
          }
          this.pos = close + 1;
          return String.fromCodePoint(Number.parseInt(hex, 16));
        }
        const hex = this.source.slice(this.pos, this.pos + 4);
        if (hex.length !== 4 || !HEX.test(hex)) return fail("Invalid unicode escape in meta");
        this.pos += 4;
        return String.fromCharCode(Number.parseInt(hex, 16));
      }
      default:
        return esc;
    }
  }

  quoted(quote: string): string {
    this.pos += 1;
    let out = "";
    while (this.pos < this.source.length) {
      const ch = this.source[this.pos]!;
      if (ch === "\\") {
        this.pos += 1;
        out += this.escape();
      } else if (ch === quote) {
        this.pos += 1;
        return out;
      } else if (ch === "\n" || ch === "\r") {
        return fail("Unterminated string literal in meta");
      } else {
        out += ch;
        this.pos += 1;
      }
    }
    return fail("Unterminated string literal in meta");
  }

  template(): string {
    this.pos += 1;
    let out = "";
    while (this.pos < this.source.length) {
      const ch = this.source[this.pos]!;
      if (ch === "\\") {
        this.pos += 1;
        out += this.escape();
      } else if (ch === "$" && this.source[this.pos + 1] === "{") {
        return fail(PURE);
      } else if (ch === "`") {
        this.pos += 1;
        return out;
      } else {
        out += ch;
        this.pos += 1;
      }
    }
    return fail("Unterminated template literal in meta");
  }

  number(): number | undefined {
    NUMBER.lastIndex = this.pos;
    const match = NUMBER.exec(this.source);
    if (match === null) return undefined;
    const end = this.pos + match[0].length;
    IDENT_START.lastIndex = end;
    if (end < this.source.length && IDENT_START.test(this.source)) return fail(PURE);
    this.pos = end;
    return Number(match[0].replaceAll("_", ""));
  }

  object(depth: number): Record<string, unknown> {
    if (depth > MAX_DEPTH) return fail("meta is nested too deeply");
    if (this.source[this.pos] !== "{") return fail(PURE);
    this.pos += 1;
    const out = Object.create(null) as Record<string, unknown>;
    for (;;) {
      this.skipTrivia();
      const ch = this.source[this.pos];
      if (ch === undefined) return fail("Unterminated object literal in meta");
      if (ch === "}") {
        this.pos += 1;
        return out;
      }
      let key: string;
      if (ch === "'" || ch === '"') key = this.quoted(ch);
      else {
        const ident = this.identifier();
        const num = ident === null ? this.number() : undefined;
        if (ident === null && num === undefined) return fail(PURE);
        key = ident ?? String(num);
      }
      this.skipTrivia();
      if (this.source[this.pos] !== ":") return fail(PURE);
      this.pos += 1;
      Object.defineProperty(out, key, {
        value: this.value(depth + 1),
        writable: true,
        enumerable: true,
        configurable: true,
      });
      this.skipTrivia();
      const sep = this.source[this.pos];
      if (sep === ",") this.pos += 1;
      else if (sep === "}") {
        this.pos += 1;
        return out;
      } else return fail(PURE);
    }
  }

  array(depth: number): Array<unknown> {
    if (depth > MAX_DEPTH) return fail("meta is nested too deeply");
    this.pos += 1;
    const out: Array<unknown> = [];
    for (;;) {
      this.skipTrivia();
      const ch = this.source[this.pos];
      if (ch === undefined) return fail("Unterminated array literal in meta");
      if (ch === "]") {
        this.pos += 1;
        return out;
      }
      out.push(this.value(depth + 1));
      this.skipTrivia();
      const sep = this.source[this.pos];
      if (sep === ",") this.pos += 1;
      else if (sep === "]") {
        this.pos += 1;
        return out;
      } else return fail(PURE);
    }
  }

  value(depth: number): unknown {
    this.skipTrivia();
    const ch = this.source[this.pos];
    if (ch === undefined) return fail(PURE);
    if (ch === "{") return this.object(depth);
    if (ch === "[") return this.array(depth);
    if (ch === "'" || ch === '"') return this.quoted(ch);
    if (ch === "`") return this.template();
    if (ch === "-" || ch === "+") {
      this.pos += 1;
      this.skipTrivia();
      const num = this.number();
      return num === undefined ? fail(PURE) : ch === "-" ? -num : num;
    }
    const num = this.number();
    if (num !== undefined) return num;
    const ident = this.identifier();
    if (ident === "true") return true;
    if (ident === "false") return false;
    if (ident === "null") return null;
    return fail(PURE);
  }
}

const own = (raw: Record<string, unknown>, key: string): unknown =>
  Object.hasOwn(raw, key) ? raw[key] : undefined;

const positive = (raw: Record<string, unknown>, key: string, max: number): number | undefined => {
  const value = own(raw, key);
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1 || value > max) {
    return fail(`meta.${key} must be an integer from 1 to ${max}`);
  }
  return value;
};

const validate = (raw: Record<string, unknown>): ScriptMeta => {
  const name = own(raw, "name");
  if (typeof name !== "string" || name.trim() === "" || name.length > MAX_NAME) {
    return fail(`meta.name must be a non-empty string of at most ${MAX_NAME} characters`);
  }
  const description = own(raw, "description");
  if (description !== undefined && (typeof description !== "string" || description.length > 1000)) {
    return fail("meta.description must be a string of at most 1000 characters");
  }
  const concurrency = positive(raw, "concurrency", MAX_CONCURRENCY);
  const tokenBudget = positive(raw, "tokenBudget", Number.MAX_SAFE_INTEGER);
  return {
    name: name.trim(),
    ...(description === undefined ? {} : { description }),
    ...(concurrency === undefined ? {} : { concurrency }),
    ...(tokenBudget === undefined ? {} : { tokenBudget }),
  };
};

export type MetaParse =
  | { readonly ok: true; readonly meta: ScriptMeta | null; readonly body: string }
  | { readonly ok: false; readonly message: string };

const blank = (text: string) => text.replace(NOT_LINE_END, " ");

const CONTINUES = new Set("[(`./?=+-*%<>&|^,:".split(""));
const CONTINUING_WORD = /(?:in|instanceof)(?![\p{ID_Continue}$])/uy;

// Without a semicolon, a token that continues the expression across a newline means the object is not the whole statement.
const continuesExpression = (script: string, at: number): boolean => {
  const next = script[at]!;
  if ((next === "+" || next === "-") && script[at + 1] === next) return false;
  if (CONTINUES.has(next)) return true;
  if (next === "!") return script[at + 1] === "=";
  CONTINUING_WORD.lastIndex = at;
  return CONTINUING_WORD.test(script);
};

// A script may open with `export const meta = {…}`; it is read as data and blanked, so line numbers hold.
export const parseWorkflowMeta = (script: string): MetaParse => {
  if (utf8Bytes(script) > MAX_SCRIPT_BYTES) {
    return { ok: false, message: "The script is larger than 4 MiB." };
  }
  try {
    const scanner = new Scanner(script);
    scanner.skipTrivia();
    const start = scanner.pos;
    if (!scanner.keyword("export")) return { ok: true, meta: null, body: script };
    scanner.skipTrivia();
    if (!scanner.keyword("const")) return fail(START_TEXT);
    scanner.skipTrivia();
    if (!scanner.keyword("meta")) return fail(START_TEXT);
    scanner.skipTrivia();
    if (script[scanner.pos] !== "=") return fail(START_TEXT);
    scanner.pos += 1;
    scanner.skipTrivia();
    const meta = validate(scanner.object(0));
    const end = scanner.pos;
    const sawNewline = scanner.skipTrivia();
    const next = script[scanner.pos];
    let stop = end;
    if (next === ";") stop = scanner.pos + 1;
    else if (next !== undefined && (!sawNewline || continuesExpression(script, scanner.pos))) {
      return fail(PURE);
    }
    return {
      ok: true,
      meta,
      body: script.slice(0, start) + blank(script.slice(start, stop)) + script.slice(stop),
    };
  } catch (error) {
    if (error instanceof MetaError) return { ok: false, message: error.message };
    throw error;
  }
};
