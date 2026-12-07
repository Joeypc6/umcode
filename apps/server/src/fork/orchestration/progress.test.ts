import { describe, expect, it } from "@effect/vitest";

import { rollupProgress, type ProgressMember } from "./progress.ts";
import type { TodoUnits, UnitCount } from "./treeCache.ts";
import type { TreeProgress } from "./wire.ts";

interface RollupCase {
  readonly name: string;
  readonly rootThreadId: string;
  readonly members: ReadonlyArray<ProgressMember>;
  readonly todoUnits: ReadonlyArray<TodoUnits>;
  readonly native?: ReadonlyArray<readonly [string, UnitCount | null]>;
  readonly expected: Readonly<Record<string, TreeProgress>>;
}

const cases: ReadonlyArray<RollupCase> = [
  {
    name: "precedence: uses t3_todos over native when both exist",
    rootThreadId: "root",
    members: [],
    todoUnits: [{ threadId: "root", ownerThreadId: null, done: 1, total: 3 }],
    native: [["root", { done: 4, total: 5 }]],
    expected: {
      root: { done: 1, total: 3, ownDone: 1, ownTotal: 3, childrenDone: 0, childrenTotal: 0 },
    },
  },
  {
    name: "precedence: does not fall back to native when all t3_todos are excluded by direct child",
    rootThreadId: "root",
    members: [{ threadId: "child", parentThreadId: "root" }],
    todoUnits: [
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
      { threadId: "child", ownerThreadId: null, done: 2, total: 4 },
    ],
    native: [["root", { done: 9, total: 10 }]],
    expected: {
      child: { done: 2, total: 4, ownDone: 2, ownTotal: 4, childrenDone: 0, childrenTotal: 0 },
      root: { done: 2, total: 4, ownDone: 0, ownTotal: 0, childrenDone: 2, childrenTotal: 4 },
    },
  },
  {
    name: "assigned row excluded when direct child has own progress",
    rootThreadId: "root",
    members: [{ threadId: "child", parentThreadId: "root" }],
    todoUnits: [
      { threadId: "root", ownerThreadId: null, done: 1, total: 2 },
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
    ],
    native: [["child", { done: 1, total: 3 }]],
    expected: {
      child: { done: 1, total: 3, ownDone: 1, ownTotal: 3, childrenDone: 0, childrenTotal: 0 },
      root: { done: 2, total: 5, ownDone: 1, ownTotal: 2, childrenDone: 1, childrenTotal: 3 },
    },
  },
  {
    name: "assigned row excluded when direct child subtree total > 0 via grandchild only",
    rootThreadId: "root",
    members: [
      { threadId: "child", parentThreadId: "root" },
      { threadId: "grandchild", parentThreadId: "child" },
    ],
    todoUnits: [
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
      { threadId: "grandchild", ownerThreadId: null, done: 2, total: 5 },
    ],
    expected: {
      grandchild: { done: 2, total: 5, ownDone: 2, ownTotal: 5, childrenDone: 0, childrenTotal: 0 },
      child: { done: 2, total: 5, ownDone: 0, ownTotal: 0, childrenDone: 2, childrenTotal: 5 },
      root: { done: 2, total: 5, ownDone: 0, ownTotal: 0, childrenDone: 2, childrenTotal: 5 },
    },
  },
  {
    name: "assigned row counted when direct child subtree total === 0",
    rootThreadId: "root",
    members: [{ threadId: "child", parentThreadId: "root" }],
    todoUnits: [
      { threadId: "root", ownerThreadId: null, done: 1, total: 2 },
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
    ],
    native: [["child", null]],
    expected: {
      root: { done: 1, total: 3, ownDone: 1, ownTotal: 3, childrenDone: 0, childrenTotal: 0 },
    },
  },
  {
    name: "two todos assigned to the same direct child: both excluded when child has progress",
    rootThreadId: "root",
    members: [{ threadId: "child", parentThreadId: "root" }],
    todoUnits: [
      { threadId: "root", ownerThreadId: "child", done: 1, total: 1 },
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
      { threadId: "child", ownerThreadId: null, done: 2, total: 3 },
    ],
    expected: {
      child: { done: 2, total: 3, ownDone: 2, ownTotal: 3, childrenDone: 0, childrenTotal: 0 },
      root: { done: 2, total: 3, ownDone: 0, ownTotal: 0, childrenDone: 2, childrenTotal: 3 },
    },
  },
  {
    name: "two todos assigned to the same direct child: both counted when child has 0 progress",
    rootThreadId: "root",
    members: [{ threadId: "child", parentThreadId: "root" }],
    todoUnits: [
      { threadId: "root", ownerThreadId: "child", done: 1, total: 1 },
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
    ],
    expected: {
      root: { done: 1, total: 2, ownDone: 1, ownTotal: 2, childrenDone: 0, childrenTotal: 0 },
    },
  },
  {
    name: "checklist todo (2/5) assigned to child with nothing of its own counts 2/5 in parent own",
    rootThreadId: "root",
    members: [{ threadId: "child", parentThreadId: "root" }],
    todoUnits: [{ threadId: "root", ownerThreadId: "child", done: 2, total: 5 }],
    expected: {
      root: { done: 2, total: 5, ownDone: 2, ownTotal: 5, childrenDone: 0, childrenTotal: 0 },
    },
  },
  {
    name: "assigned row owned by non-direct child (grandchild or unknown) counts in parent own",
    rootThreadId: "root",
    members: [
      { threadId: "child", parentThreadId: "root" },
      { threadId: "grandchild", parentThreadId: "child" },
    ],
    todoUnits: [
      { threadId: "root", ownerThreadId: "grandchild", done: 1, total: 2 },
      { threadId: "root", ownerThreadId: "unknown-thread", done: 1, total: 1 },
      { threadId: "grandchild", ownerThreadId: null, done: 1, total: 3 },
    ],
    expected: {
      grandchild: { done: 1, total: 3, ownDone: 1, ownTotal: 3, childrenDone: 0, childrenTotal: 0 },
      child: { done: 1, total: 3, ownDone: 0, ownTotal: 0, childrenDone: 1, childrenTotal: 3 },
      root: { done: 3, total: 6, ownDone: 2, ownTotal: 3, childrenDone: 1, childrenTotal: 3 },
    },
  },
  {
    name: "orphan member does not roll into root but still computes its own progress",
    rootThreadId: "root",
    members: [
      { threadId: "orphan-child", parentThreadId: "orphan" },
      { threadId: "orphan", parentThreadId: "missing-parent" },
    ],
    todoUnits: [
      { threadId: "root", ownerThreadId: null, done: 1, total: 2 },
      { threadId: "orphan", ownerThreadId: null, done: 2, total: 4 },
      { threadId: "orphan-child", ownerThreadId: null, done: 1, total: 1 },
    ],
    expected: {
      root: { done: 1, total: 2, ownDone: 1, ownTotal: 2, childrenDone: 0, childrenTotal: 0 },
      "orphan-child": {
        done: 1,
        total: 1,
        ownDone: 1,
        ownTotal: 1,
        childrenDone: 0,
        childrenTotal: 0,
      },
      orphan: { done: 3, total: 5, ownDone: 2, ownTotal: 4, childrenDone: 1, childrenTotal: 1 },
    },
  },
  {
    name: "cyclic parent references (A -> B -> A) terminate cleanly without infinite loop or double-counting",
    rootThreadId: "root",
    members: [
      { threadId: "A", parentThreadId: "B" },
      { threadId: "B", parentThreadId: "A" },
    ],
    todoUnits: [
      { threadId: "A", ownerThreadId: null, done: 1, total: 2 },
      { threadId: "B", ownerThreadId: null, done: 2, total: 3 },
    ],
    expected: {
      B: { done: 2, total: 3, ownDone: 2, ownTotal: 3, childrenDone: 0, childrenTotal: 0 },
      A: { done: 3, total: 5, ownDone: 1, ownTotal: 2, childrenDone: 2, childrenTotal: 3 },
    },
  },
  {
    name: "self-loop member terminates cleanly without self-rollup",
    rootThreadId: "root",
    members: [{ threadId: "self", parentThreadId: "self" }],
    todoUnits: [{ threadId: "self", ownerThreadId: "self", done: 1, total: 2 }],
    expected: {
      self: { done: 1, total: 2, ownDone: 1, ownTotal: 2, childrenDone: 0, childrenTotal: 0 },
    },
  },
  {
    name: "omits threads whose total === 0",
    rootThreadId: "root",
    members: [
      { threadId: "empty-child", parentThreadId: "root" },
      { threadId: "zero-native", parentThreadId: "root" },
    ],
    todoUnits: [{ threadId: "empty-child", ownerThreadId: null, done: 0, total: 0 }],
    native: [
      ["root", null],
      ["zero-native", { done: 0, total: 0 }],
    ],
    expected: {},
  },
  {
    name: "deduplicates member rows, ignores root repeat, and sums duplicate todoUnits rows",
    rootThreadId: "root",
    members: [
      { threadId: "root", parentThreadId: "child" },
      { threadId: "child", parentThreadId: "root" },
      { threadId: "child", parentThreadId: "other" },
    ],
    todoUnits: [
      { threadId: "root", ownerThreadId: null, done: 1, total: 2 },
      { threadId: "root", ownerThreadId: null, done: 2, total: 3 },
      { threadId: "child", ownerThreadId: null, done: 1, total: 1 },
      { threadId: "child", ownerThreadId: null, done: 0, total: 2 },
    ],
    expected: {
      child: { done: 1, total: 3, ownDone: 1, ownTotal: 3, childrenDone: 0, childrenTotal: 0 },
      root: { done: 4, total: 8, ownDone: 3, ownTotal: 5, childrenDone: 1, childrenTotal: 3 },
    },
  },
];

describe("rollupProgress", () => {
  it.each(cases)("$name", (tc) => {
    const actual = rollupProgress({
      rootThreadId: tc.rootThreadId,
      members: tc.members,
      todoUnits: tc.todoUnits,
      native: new Map(tc.native ?? []),
    });
    expect(Object.fromEntries(actual)).toEqual(tc.expected);
  });

  it("restores parent assigned todo when child falls from 3/3 to 0/0", () => {
    const members: ReadonlyArray<ProgressMember> = [{ threadId: "child", parentThreadId: "root" }];
    const parentTodos: ReadonlyArray<TodoUnits> = [
      { threadId: "root", ownerThreadId: null, done: 1, total: 2 },
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
    ];

    const withChildProgress = rollupProgress({
      rootThreadId: "root",
      members,
      todoUnits: [...parentTodos, { threadId: "child", ownerThreadId: null, done: 3, total: 3 }],
      native: new Map(),
    });
    expect(withChildProgress.get("root")).toEqual({
      done: 4,
      total: 5,
      ownDone: 1,
      ownTotal: 2,
      childrenDone: 3,
      childrenTotal: 3,
    });
    expect(withChildProgress.get("child")).toEqual({
      done: 3,
      total: 3,
      ownDone: 3,
      ownTotal: 3,
      childrenDone: 0,
      childrenTotal: 0,
    });

    const afterChildFallsToZero = rollupProgress({
      rootThreadId: "root",
      members,
      todoUnits: parentTodos,
      native: new Map(),
    });
    expect(afterChildFallsToZero.get("root")).toEqual({
      done: 1,
      total: 3,
      ownDone: 1,
      ownTotal: 3,
      childrenDone: 0,
      childrenTotal: 0,
    });
    expect(afterChildFallsToZero.has("child")).toBe(false);
  });

  it("excludes includeInParent: false children from parent rollup while keeping the child's own progress", () => {
    const actual = rollupProgress({
      rootThreadId: "root",
      members: [
        { threadId: "ancient-lead", parentThreadId: "root", includeInParent: false },
        { threadId: "ancient-leaf", parentThreadId: "ancient-lead" },
        { threadId: "live-child", parentThreadId: "root", includeInParent: true },
      ],
      todoUnits: [
        { threadId: "root", ownerThreadId: null, done: 0, total: 1 },
        { threadId: "ancient-lead", ownerThreadId: null, done: 2, total: 2 },
        { threadId: "ancient-leaf", ownerThreadId: null, done: 3, total: 3 },
        { threadId: "live-child", ownerThreadId: null, done: 1, total: 2 },
      ],
      native: new Map(),
    });
    expect(actual.get("ancient-leaf")).toEqual({
      done: 3,
      total: 3,
      ownDone: 3,
      ownTotal: 3,
      childrenDone: 0,
      childrenTotal: 0,
    });
    expect(actual.get("ancient-lead")).toEqual({
      done: 5,
      total: 5,
      ownDone: 2,
      ownTotal: 2,
      childrenDone: 3,
      childrenTotal: 3,
    });
    expect(actual.get("live-child")).toEqual({
      done: 1,
      total: 2,
      ownDone: 1,
      ownTotal: 2,
      childrenDone: 0,
      childrenTotal: 0,
    });
    expect(actual.get("root")).toEqual({
      done: 1,
      total: 3,
      ownDone: 0,
      ownTotal: 1,
      childrenDone: 1,
      childrenTotal: 2,
    });
  });

  it("keeps root's assigned todo when child is excluded, and deduplicates it when child is included", () => {
    const todoUnits: ReadonlyArray<TodoUnits> = [
      { threadId: "root", ownerThreadId: "child", done: 0, total: 1 },
      { threadId: "child", ownerThreadId: null, done: 2, total: 4 },
    ];

    const excluded = rollupProgress({
      rootThreadId: "root",
      members: [{ threadId: "child", parentThreadId: "root", includeInParent: false }],
      todoUnits,
      native: new Map(),
    });
    expect(excluded.get("child")).toEqual({
      done: 2,
      total: 4,
      ownDone: 2,
      ownTotal: 4,
      childrenDone: 0,
      childrenTotal: 0,
    });
    expect(excluded.get("root")).toEqual({
      done: 0,
      total: 1,
      ownDone: 0,
      ownTotal: 1,
      childrenDone: 0,
      childrenTotal: 0,
    });

    const included = rollupProgress({
      rootThreadId: "root",
      members: [{ threadId: "child", parentThreadId: "root", includeInParent: true }],
      todoUnits,
      native: new Map(),
    });
    expect(included.get("root")).toEqual({
      done: 2,
      total: 4,
      ownDone: 0,
      ownTotal: 0,
      childrenDone: 2,
      childrenTotal: 4,
    });
  });
});
