import { describe, expect, it, vi } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as NodeWorkerThreads from "node:worker_threads";

import {
  isBuiltinApplicablePath,
  POLICY_MAX_INPUT_BYTES,
  POLICY_MAX_VIOLATIONS,
  POLICY_PATTERN_MAX_LENGTH,
  POLICY_VIOLATION_TEXT_MAX_CHARS,
  runPolicyScan,
  validatePolicyRegex,
  validateWorkerResponse,
} from "./planPolicyWorker.ts";

const deferred = <T = void>() => {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((res) => {
    resolve = res;
  });
  return { promise, resolve };
};

describe("validatePolicyRegex", () => {
  it("accepts safe Unicode regex patterns within limits", () => {
    expect(validatePolicyRegex("TODO|FIXME")).toEqual({ ok: true, quantifierCount: 0 });
    expect(validatePolicyRegex("console\\.(log|debug)", "i")).toEqual({
      ok: true,
      quantifierCount: 0,
    });
    expect(validatePolicyRegex("a+b+c+d+")).toEqual({ ok: true, quantifierCount: 4 });
    expect(validatePolicyRegex("a+?b*?c??d{1,3}?")).toEqual({ ok: true, quantifierCount: 4 });
    expect(validatePolicyRegex("[(?=a+)+]")).toEqual({ ok: true, quantifierCount: 0 });
    expect(validatePolicyRegex("\\(a+\\)+")).toEqual({ ok: true, quantifierCount: 2 });
    expect(validatePolicyRegex("(?<word>[a-z]+)")).toEqual({ ok: true, quantifierCount: 1 });
    expect(validatePolicyRegex("(?:foo|bar)+")).toEqual({ ok: true, quantifierCount: 1 });
    expect(validatePolicyRegex("\\\\1")).toEqual({ ok: true, quantifierCount: 0 });
    expect(validatePolicyRegex("a".repeat(POLICY_PATTERN_MAX_LENGTH))).toEqual({
      ok: true,
      quantifierCount: 0,
    });
  });

  it("rejects empty, overlong, invalid flags, and invalid syntax patterns", () => {
    expect(validatePolicyRegex("")).toMatchObject({ ok: false, code: "empty_pattern" });
    expect(validatePolicyRegex("a".repeat(POLICY_PATTERN_MAX_LENGTH + 1))).toMatchObject({
      ok: false,
      code: "pattern_too_long",
    });
    for (const badFlags of ["g", "m", "s", "u", "gi", "ii"]) {
      expect(validatePolicyRegex("abc", badFlags)).toMatchObject({
        ok: false,
        code: "invalid_flags",
      });
    }
    for (const bad of [
      "[unclosed",
      "(unclosed",
      "a)b",
      "*abc",
      "a++",
      "a{5,2}",
      "foo\\",
      "(?i:abc)",
      "a{foo}",
    ]) {
      expect(validatePolicyRegex(bad)).toMatchObject({ ok: false, code: "invalid_syntax" });
    }
  });

  it("rejects numeric and named backreferences", () => {
    for (const pattern of [
      "(a)\\1",
      "\\1",
      "(a)(b)(c)(d)(e)(f)(g)(h)(i)\\9",
      "(?<x>a)\\k<x>",
      "\\k<ref>",
    ]) {
      expect(validatePolicyRegex(pattern)).toMatchObject({ ok: false, code: "backreference" });
    }
  });

  it("rejects all lookaround assertions", () => {
    for (const pattern of ["foo(?=bar)", "foo(?!bar)", "(?<=foo)bar", "(?<!foo)bar"]) {
      expect(validatePolicyRegex(pattern)).toMatchObject({ ok: false, code: "lookaround" });
    }
  });

  it("rejects nested quantifiers and more than 4 quantifiers", () => {
    for (const pattern of [
      "(a+)+",
      "(a*)*",
      "(a+)*",
      "(a*)+",
      "(a?)+",
      "([a-z]+){2,}",
      "([a-z]+){2,5}",
      "((a+))+",
      "((a)+)+",
      "(a|b+)+",
      "(?:[0-9]{1,3})+",
      "(a+?)+",
    ]) {
      expect(validatePolicyRegex(pattern)).toMatchObject({ ok: false, code: "nested_quantifier" });
    }
    expect(validatePolicyRegex("a+b+c+d+e+")).toMatchObject({
      ok: false,
      code: "too_many_quantifiers",
    });
  });
});

describe("runPolicyScan", () => {
  it.live("enforces added_lines vs all_lines scope and per-file ruleIds", () =>
    Effect.gen(function* () {
      const result = yield* runPolicyScan({
        rules: [
          { id: "no-todo", pattern: "TODO", flags: "i", scope: "added_lines" },
          { id: "no-secret", pattern: "SECRET_KEY", scope: "all_lines" },
        ],
        files: [
          {
            path: "src/app.ts",
            lines: [
              "const a = 'todo on untouched line';",
              "const b = 'SECRET_KEY on untouched line';",
              "const c = 'TODO on added line';",
              "const d = 'clean';",
            ],
            addedLines: [3, 4],
          },
          {
            path: "src/mode-only.ts",
            lines: ["// TODO", "const k = 'SECRET_KEY';"],
            addedLines: [],
          },
          {
            path: "src/scoped.ts",
            lines: ["const x = 'TODO SECRET_KEY';"],
            addedLines: "all",
            ruleIds: ["no-todo"],
          },
        ],
      });

      expect(result.truncated).toBe(false);
      expect(result.violations).toEqual([
        {
          ruleId: "no-todo",
          path: "src/app.ts",
          line: 3,
          column: 12,
          text: "const c = 'TODO on added line';",
        },
        {
          ruleId: "no-secret",
          path: "src/app.ts",
          line: 2,
          column: 12,
          text: "const b = 'SECRET_KEY on untouched line';",
        },
        {
          ruleId: "no-secret",
          path: "src/mode-only.ts",
          line: 2,
          column: 12,
          text: "const k = 'SECRET_KEY';",
        },
        {
          ruleId: "no-todo",
          path: "src/scoped.ts",
          line: 1,
          column: 12,
          text: "const x = 'TODO SECRET_KEY';",
        },
      ]);
    }),
  );

  it.live("scans full lines beyond 2,000 chars and catches a match at char 5,000", () =>
    Effect.gen(function* () {
      const longLine = `${"x".repeat(5_000)}FORBIDDEN_TOKEN${"y".repeat(500)}`;
      const result = yield* runPolicyScan({
        rules: [{ id: "long-match", pattern: "FORBIDDEN_TOKEN", scope: "added_lines" }],
        files: [{ path: "src/big.ts", lines: [longLine], addedLines: [1] }],
      });

      expect(result.truncated).toBe(false);
      expect(result.violations).toHaveLength(1);
      const hit = result.violations[0]!;
      expect(hit.ruleId).toBe("long-match");
      expect(hit.line).toBe(1);
      expect(hit.column).toBe(5_001);
      expect(hit.text.length).toBeLessThanOrEqual(POLICY_VIOLATION_TEXT_MAX_CHARS);
      expect(hit.text).toContain("FORBIDDEN_TOKEN");
    }),
  );

  it.live("checks built-in no_multiline_comments accurately on added lines", () =>
    Effect.gen(function* () {
      expect(isBuiltinApplicablePath("no_multiline_comments", "src/foo.ts")).toBe(true);
      expect(isBuiltinApplicablePath("no_multiline_comments", "README.md")).toBe(false);

      const result = yield* runPolicyScan({
        rules: [],
        builtins: ["no_multiline_comments"],
        files: [
          {
            path: "src/comments.ts",
            lines: [
              "// untouched first",
              "// untouched second",
              "// single line allowed",
              "const ok = 1;",
              "/* single line block allowed */",
              'const glob = "/* not a comment";',
              "// explains /* in one line",
              "/* multi-line block",
              " * second line",
              " */",
              "// first consecutive",
              "// second consecutive",
              "// third consecutive",
              "const sep = 2;",
              "// hunk 1 single",
              "const untouchedGap = 3;",
              "// hunk 2 single",
            ],
            addedLines: [3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 17],
          },
          {
            path: "docs/notes.md",
            lines: ["// line one", "// line two", "/* open", "close */"],
            addedLines: "all",
          },
        ],
      });

      expect(result.truncated).toBe(false);
      expect(result.violations).toEqual([
        {
          ruleId: "no_multiline_comments",
          path: "src/comments.ts",
          line: 8,
          column: 1,
          text: "/* multi-line block",
        },
        {
          ruleId: "no_multiline_comments",
          path: "src/comments.ts",
          line: 12,
          column: 1,
          text: "// second consecutive",
        },
      ]);
    }),
  );

  it.live("terminates a slow worker cleanly on timeout without hanging", () =>
    Effect.gen(function* () {
      let exitCode: number | undefined;
      const error = yield* Effect.flip(
        runPolicyScan(
          {
            rules: [{ id: "slow-alt", pattern: "^(a|aa)+$", scope: "all_lines" }],
            files: [{ path: "src/slow.ts", lines: [`${"a".repeat(60)}!`], addedLines: "all" }],
          },
          {
            timeoutMs: 150,
            onWorkerExit: (code) => {
              exitCode = code;
            },
          },
        ),
      );

      expect(error._tag).toBe("PolicyWorkerError");
      expect(error.code).toBe("policy_timeout");
      expect(error.timeoutMs).toBe(150);
      expect(typeof exitCode).toBe("number");
    }),
  );

  it.live("immediately terminates the worker when the Effect fiber is interrupted", () =>
    Effect.gen(function* () {
      const started = deferred<void>();
      let exitCode: number | undefined;

      const fiber = yield* runPolicyScan(
        {
          rules: [{ id: "slow-interrupt", pattern: "^(a|aa)+$", scope: "all_lines" }],
          files: [{ path: "src/hang.ts", lines: [`${"a".repeat(60)}!`], addedLines: "all" }],
        },
        {
          timeoutMs: 30_000,
          onWorkerStart: () => started.resolve(),
          onWorkerExit: (code) => {
            exitCode = code;
          },
        },
      ).pipe(Effect.forkChild({ startImmediately: true }));

      yield* Effect.promise(() => started.promise);
      yield* Fiber.interrupt(fiber);
      const exit = yield* Fiber.await(fiber);

      expect(Exit.isFailure(exit)).toBe(true);
      expect(typeof exitCode).toBe("number");
    }),
  );

  it.live("rejects 4 MiB + 1 input before postMessage and accepts exact 4 MiB input", () =>
    Effect.gen(function* () {
      const postSpy = vi.spyOn(NodeWorkerThreads.Worker.prototype, "postMessage");
      let workerStarted = false;
      try {
        const overLimit = "a".repeat(POLICY_MAX_INPUT_BYTES + 1);
        const error = yield* Effect.flip(
          runPolicyScan(
            {
              rules: [{ id: "needle", pattern: "NEEDLE", scope: "all_lines" }],
              files: [{ path: "src/huge.ts", lines: [overLimit], addedLines: "all" }],
            },
            {
              onWorkerStart: () => {
                workerStarted = true;
              },
            },
          ),
        );
        expect(error.code).toBe("input_too_large");
        expect(error.bytes).toBe(POLICY_MAX_INPUT_BYTES + 1);
        expect(error.limitBytes).toBe(POLICY_MAX_INPUT_BYTES);
        expect(workerStarted).toBe(false);
        expect(postSpy).not.toHaveBeenCalled();

        const exactLimit = `${"a".repeat(POLICY_MAX_INPUT_BYTES - 6)}NEEDLE`;
        const ok = yield* runPolicyScan({
          rules: [{ id: "needle", pattern: "NEEDLE", scope: "all_lines" }],
          files: [{ path: "src/exact.ts", lines: [exactLimit], addedLines: "all" }],
        });
        expect(ok.truncated).toBe(false);
        expect(ok.violations).toHaveLength(1);
        expect(ok.violations[0]!.column).toBe(POLICY_MAX_INPUT_BYTES - 5);
      } finally {
        postSpy.mockRestore();
      }
    }),
  );

  it.live("rejects invalid rules before spawning a worker", () =>
    Effect.gen(function* () {
      let workerStarted = false;
      const error = yield* Effect.flip(
        runPolicyScan(
          {
            rules: [{ id: "bad-nested", pattern: "(a+)+", scope: "all_lines" }],
            files: [{ path: "src/a.ts", lines: ["aaa"], addedLines: "all" }],
          },
          {
            onWorkerStart: () => {
              workerStarted = true;
            },
          },
        ),
      );
      expect(error.code).toBe("invalid_rule");
      expect(error.ruleId).toBe("bad-nested");
      expect(workerStarted).toBe(false);
    }),
  );

  it.live("caps violations count and output bytes inside the worker with truncated flag", () =>
    Effect.gen(function* () {
      const manyLines = Array.from({ length: POLICY_MAX_VIOLATIONS + 25 }, (_, i) => `HIT_${i}`);
      const cappedByCount = yield* runPolicyScan({
        rules: [{ id: "hit", pattern: "HIT_", scope: "all_lines" }],
        files: [{ path: "src/many.ts", lines: manyLines, addedLines: "all" }],
      });
      expect(cappedByCount.violations).toHaveLength(POLICY_MAX_VIOLATIONS);
      expect(cappedByCount.truncated).toBe(true);

      const exactLines = Array.from({ length: 10 }, (_, i) => `HIT_${i}`);
      const notTruncated = yield* runPolicyScan(
        {
          rules: [{ id: "hit", pattern: "HIT_", scope: "all_lines" }],
          files: [{ path: "src/exact10.ts", lines: exactLines, addedLines: "all" }],
        },
        { maxViolations: 10 },
      );
      expect(notTruncated.violations).toHaveLength(10);
      expect(notTruncated.truncated).toBe(false);

      const cappedByBytes = yield* runPolicyScan(
        {
          rules: [{ id: "hit", pattern: "HIT_", scope: "all_lines" }],
          files: [
            {
              path: "src/long-entries.ts",
              lines: Array.from({ length: 20 }, (_, i) => `HIT_${i}_${"z".repeat(180)}`),
              addedLines: "all",
            },
          ],
        },
        { maxViolations: 500, maxOutputBytes: 700 },
      );
      expect(cappedByBytes.truncated).toBe(true);
      expect(cappedByBytes.violations.length).toBeGreaterThan(0);
      expect(cappedByBytes.violations.length).toBeLessThan(20);
    }),
  );

  it("re-checks worker response shape on the main thread", () => {
    expect(validateWorkerResponse(null, 500, 1024)).toBeUndefined();
    expect(validateWorkerResponse({ ok: false, error: "boom" }, 500, 1024)).toBeUndefined();
    expect(
      validateWorkerResponse(
        {
          ok: true,
          truncated: false,
          violations: [
            {
              ruleId: "r",
              path: "a.ts",
              line: 1,
              column: 1,
              text: "x".repeat(POLICY_VIOLATION_TEXT_MAX_CHARS + 1),
            },
          ],
        },
        500,
        4096,
      ),
    ).toBeUndefined();
    expect(
      validateWorkerResponse(
        {
          ok: true,
          truncated: false,
          violations: [
            { ruleId: "r", path: "a.ts", line: 1, column: 1, text: "a" },
            { ruleId: "r", path: "a.ts", line: 2, column: 1, text: "b" },
          ],
        },
        1,
        4096,
      ),
    ).toBeUndefined();
    expect(
      validateWorkerResponse(
        {
          ok: true,
          truncated: true,
          violations: [{ ruleId: "r", path: "a.ts", line: 1, column: 1, text: "ok" }],
        },
        500,
        4096,
      ),
    ).toEqual({
      truncated: true,
      violations: [{ ruleId: "r", path: "a.ts", line: 1, column: 1, text: "ok" }],
    });
  });

  it.live(
    "handles JSDoc, inline-then-multiline blocks, unsorted addedLines, and empty fast-path",
    () =>
      Effect.gen(function* () {
        let spawned = false;
        const empty = yield* runPolicyScan(
          {
            rules: [],
            files: [{ path: "src/empty.ts", lines: ["const a = 1;"], addedLines: "all" }],
          },
          {
            onWorkerStart: () => {
              spawned = true;
            },
          },
        );
        expect(empty).toEqual({ violations: [], truncated: false });
        expect(spawned).toBe(false);

        const result = yield* runPolicyScan({
          rules: [{ id: "hit", pattern: "MATCH", scope: "added_lines" }],
          builtins: ["no_multiline_comments"],
          files: [
            {
              path: "src/added.ts",
              lines: [
                "const s1 = '/* single quote';",
                "const s2 = `/* template`;",
                "/** jsdoc",
                " * body",
                " */",
                "/* ok */ /* starts",
                "ends */",
              ],
              addedLines: "all",
            },
            {
              path: "src/unsorted.ts",
              lines: ["MATCH 1", "MATCH 2", "MATCH 3"],
              addedLines: [3, 1, 3],
            },
          ],
        });

        expect(result.truncated).toBe(false);
        expect(result.violations).toEqual([
          {
            ruleId: "no_multiline_comments",
            path: "src/added.ts",
            line: 3,
            column: 1,
            text: "/** jsdoc",
          },
          {
            ruleId: "no_multiline_comments",
            path: "src/added.ts",
            line: 6,
            column: 10,
            text: "/* ok */ /* starts",
          },
          {
            ruleId: "hit",
            path: "src/unsorted.ts",
            line: 1,
            column: 1,
            text: "MATCH 1",
          },
          {
            ruleId: "hit",
            path: "src/unsorted.ts",
            line: 3,
            column: 1,
            text: "MATCH 3",
          },
        ]);
      }),
  );
});
