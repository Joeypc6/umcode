import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { forkOrchestrationNotes } from "./context.ts";
import {
  briefLine,
  BRIEF_LINE_BUDGET,
  hasBriefLine,
  memberNote,
  NOTE_KEY,
  NOTE_MAX_BYTES,
  PHASE_TOOLS,
  rootNote,
} from "./instructions.ts";
import { putMember, putRoot, resetForTests } from "./membershipCache.ts";

const mode = {
  enabledAt: "2026-01-01T00:00:00.000Z",
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: true,
  quietAfterMs: 540_000,
};

const toolsIn = (text: string) => [
  ...new Set(text.match(/\b(?:t3_[a-z_]+|delegate_task|task_cancel)\b/g) ?? []),
];

it("names only tools this phase ships, and stays under the size cap", () => {
  for (const text of [
    rootNote({ maxDepth: 4, maxActive: 64 }),
    memberNote({ depth: 1, maxDepth: 3, rootLink: "[root](https://example.test/t/1)" }),
    memberNote({ depth: 3, maxDepth: 3, rootLink: "root" }),
  ]) {
    for (const tool of toolsIn(text)) expect(PHASE_TOOLS).toContain(tool);
    expect(new TextEncoder().encode(text).length).toBeLessThan(NOTE_MAX_BYTES);
  }
});

it("tells a member at the limit to do the work itself", () => {
  expect(memberNote({ depth: 3, maxDepth: 3, rootLink: "root" })).toContain("do the work yourself");
  expect(memberNote({ depth: 1, maxDepth: 3, rootLink: "root" })).toContain("may split your task");
});

it("keeps the brief line within its budget and detects it", () => {
  const line = briefLine({ childDepth: 3, maxDepth: 3 });
  expect(line.length).toBeLessThanOrEqual(120);
  expect(line.length).toBeLessThan(BRIEF_LINE_BUDGET);
  expect(line).toContain("may not delegate");
  expect(briefLine({ childDepth: 1, maxDepth: 3 })).toContain("may delegate");
  expect(hasBriefLine(`work${line}`)).toBe(true);
  expect(hasBriefLine("work")).toBe(false);
});

it.effect("adds one note for a root and a member, none for anyone else", () =>
  Effect.gen(function* () {
    resetForTests();
    putRoot("root", mode);
    putMember("kid", { rootThreadId: "root", depth: 1, kind: "subagent", parentThreadId: "root" });
    const root = yield* forkOrchestrationNotes("root");
    expect(root).toEqual([{ key: NOTE_KEY, text: rootNote(mode), updatedAt: mode.enabledAt }]);
    const kid = yield* forkOrchestrationNotes("kid");
    expect(kid).toHaveLength(1);
    expect(kid[0]!.text).toContain("You are depth 1 of 3");
    expect(yield* forkOrchestrationNotes("nobody")).toEqual([]);
  }),
);
