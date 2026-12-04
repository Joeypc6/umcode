import type { ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  buildForest,
  filterFocus,
  type ForestNode,
  formatTokens,
  subtreeOf,
  type TreeFocus,
} from "./tree";
import type { TreeNode } from "./wire";

const node = (
  id: string,
  parent: string | null,
  depth: number,
  over: Partial<TreeNode> = {},
): TreeNode => ({
  threadId: id as ThreadId,
  taskId: null,
  parentThreadId: parent as ThreadId | null,
  depth,
  kind: depth === 0 ? "root" : "subagent",
  title: id,
  link: `/env/${id}`,
  status: "working",
  providerInstanceId: "codex",
  model: null,
  effort: null,
  tokens: { total: 0, unknown: true },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  startedAt: `2026-01-01T00:00:0${depth}.000Z`,
  endedAt: null,
  ...over,
});

const ids = (forest: ReadonlyArray<ForestNode>): Array<string> =>
  forest.flatMap((entry) =>
    entry.kind === "thread"
      ? [entry.node.threadId, ...ids(entry.children)]
      : [`script:${entry.scriptRunId}`, ...ids(entry.children)],
  );

// root → lead → worker → deep, plus a second lead with no children
const NODES = [
  node("deep", "worker", 3),
  node("lead-b", "root", 1, { startedAt: "2026-01-01T00:00:09.000Z" }),
  node("worker", "lead-a", 2),
  node("lead-a", "root", 1, { startedAt: "2026-01-01T00:00:05.000Z" }),
  node("root", null, 0),
];

describe("buildForest", () => {
  it("nests children under their parents, ordered by start", () => {
    expect(ids(buildForest(NODES))).toEqual(["root", "lead-a", "worker", "deep", "lead-b"]);
  });

  it("puts a node whose parent is absent at the top, and puts unstarted nodes last", () => {
    const forest = buildForest([
      node("orphan", "gone", 2, { startedAt: null }),
      node("root", null, 0),
    ]);
    expect(ids(forest)).toEqual(["root", "orphan"]);
  });

  it("survives a parent cycle without looping", () => {
    const forest = buildForest([node("a", "b", 1), node("b", "a", 1)]);
    expect(ids(forest)).toEqual([]);
  });

  it("groups the workers of one script under one script node", () => {
    const worker = (id: string, run: string) =>
      node(id, "root", 1, { kind: "script_worker", scriptRunId: run });
    const forest = buildForest([
      node("root", null, 0),
      worker("w1", "run-1"),
      worker("w2", "run-1"),
      worker("w3", "run-2"),
      node("lead", "root", 1),
    ]);
    expect(ids(forest)).toEqual(["root", "lead", "script:run-1", "w1", "w2", "script:run-2", "w3"]);
  });
});

describe("filterFocus", () => {
  const forest = buildForest(NODES);
  const at = (focus: TreeFocus) => ids(filterFocus(forest, focus));

  it("shows everything for all", () => {
    expect(at("all")).toEqual(["root", "lead-a", "worker", "deep", "lead-b"]);
  });

  it("shows the root and its direct children for root", () => {
    expect(at("root")).toEqual(["root", "lead-a", "lead-b"]);
  });

  it("shows depth one and up plus any node with children for leads", () => {
    expect(at("leads")).toEqual(["root", "lead-a", "worker", "lead-b"]);
  });

  it("keeps a script group only while a worker under it stays visible", () => {
    const worker = (id: string, run: string, depth: number, parent: string) =>
      node(id, parent, depth, { kind: "script_worker", scriptRunId: run });
    const scripted = buildForest([
      node("root", null, 0),
      node("lead", "root", 1),
      worker("w1", "run-1", 2, "lead"),
    ]);
    expect(ids(filterFocus(scripted, "leads"))).toEqual(["root", "lead"]);
    expect(ids(filterFocus(scripted, "root"))).toEqual(["root", "lead"]);
    expect(ids(filterFocus(scripted, "all"))).toEqual(["root", "lead", "script:run-1", "w1"]);
  });

  it("lets a script's workers count as the level of the thread that ran it", () => {
    const scripted = buildForest([
      node("root", null, 0),
      node("w1", "root", 1, { kind: "script_worker", scriptRunId: "run-1" }),
    ]);
    expect(ids(filterFocus(scripted, "root"))).toEqual(["root", "script:run-1", "w1"]);
  });
});

describe("subtreeOf", () => {
  const forest = buildForest(NODES);

  it("returns the shown thread's subtree", () => {
    expect(ids(subtreeOf(forest, "lead-a"))).toEqual(["lead-a", "worker", "deep"]);
  });

  it("returns the whole forest when the thread is not in it", () => {
    expect(subtreeOf(forest, "elsewhere")).toBe(forest);
  });
});

describe("formatTokens", () => {
  it("renders a dash when usage is unknown and nothing is counted", () => {
    expect(formatTokens({ total: 0, unknown: true })).toBe("—");
  });

  it("renders counts compactly", () => {
    expect(formatTokens({ total: 0, unknown: false })).toBe("0");
    expect(formatTokens({ total: 999, unknown: false })).toBe("999");
    expect(formatTokens({ total: 12_400, unknown: false })).toBe("12.4k");
    expect(formatTokens({ total: 3_000, unknown: false })).toBe("3k");
    expect(formatTokens({ total: 2_500_000, unknown: false })).toBe("2.5M");
  });

  it("shows what is known even when some usage is not", () => {
    expect(formatTokens({ total: 4_200, unknown: true })).toBe("4.2k");
  });
});
