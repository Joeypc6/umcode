import type { ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  activePlanScope,
  type AgentViewNode,
  buildForest,
  viewAgentTree,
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

describe("viewAgentTree", () => {
  const history = [
    node("root", null, 0),
    node("lead-live", "root", 1, { status: "working", startedAt: "2026-01-01T00:00:01.000Z" }),
    node("worker-done", "lead-live", 2, {
      status: "completed",
      startedAt: "2026-01-01T00:00:02.000Z",
    }),
    node("lead-done", "root", 1, { status: "completed", startedAt: "2026-01-01T00:00:03.000Z" }),
    node("mid-done", "lead-done", 2, {
      status: "completed",
      startedAt: "2026-01-01T00:00:04.000Z",
    }),
    node("lead-failed", "root", 1, { status: "failed", startedAt: "2026-01-01T00:00:05.000Z" }),
  ];
  const view = (
    nodes: ReadonlyArray<TreeNode>,
    over: Partial<{
      filter: "active" | "failed" | "all";
      query: string;
      expanded: Set<string>;
      plan: ReturnType<typeof activePlanScope>;
    }> = {},
  ) =>
    viewAgentTree(buildForest(nodes), "root", {
      filter: "active",
      query: "",
      expanded: new Set(),
      ...over,
    });
  const keys = (entry: AgentViewNode | null): Array<string> =>
    entry === null ? [] : [entry.key, ...entry.children.flatMap((child) => keys(child))];

  it("hides completed history by default and counts it on the parent", () => {
    const result = view(history);
    expect(keys(result.root)).toEqual(["root", "lead-live"]);
    expect(result.root?.hidden).toBe(3);
    const lead = result.root?.children[0];
    expect(lead?.hidden).toBe(1);
    expect(result.totals).toEqual({ all: 5, active: 1, failed: 1, stopped: 0 });
  });

  it("keeps stopped agents under Active, counts them and leaves them out of hidden", () => {
    const nodes = history.map((entry) =>
      entry.threadId === "lead-done"
        ? { ...entry, status: "interrupted" as const }
        : entry.threadId === "mid-done"
          ? { ...entry, status: "cancelled" as const }
          : entry,
    );
    const result = view(nodes);
    expect(keys(result.root)).toEqual(["root", "lead-live", "lead-done", "mid-done"]);
    expect(result.root?.hidden).toBe(1);
    expect(result.totals.stopped).toBe(2);
  });

  it("keeps a done agent under Active only while its background work runs", () => {
    const withBackground = (count: number) =>
      history.map((entry) =>
        entry.threadId === "lead-done" ? { ...entry, activeBackground: count } : entry,
      );
    const running = view(withBackground(2));
    expect(keys(running.root)).toEqual(["root", "lead-live", "lead-done"]);
    expect(running.totals.active).toBe(2);
    const ended = view(withBackground(0));
    expect(keys(ended.root)).not.toContain("lead-done");
    expect(ended.totals.active).toBe(1);
  });

  it("keeps the whole ancestor chain of a live agent under done parents", () => {
    const nodes = history.map((entry) =>
      entry.threadId === "mid-done" ? { ...entry, status: "working" as const } : entry,
    );
    expect(keys(view(nodes).root)).toEqual(["root", "lead-live", "lead-done", "mid-done"]);
  });

  it("keeps done agents with open questions, owner input or flags", () => {
    const nodes = history.map((entry) => {
      if (entry.threadId === "worker-done") return { ...entry, pendingQuestion: true };
      if (entry.threadId === "lead-done") return { ...entry, questionsToAnswer: 2 };
      return entry;
    });
    expect(keys(view(nodes).root)).toEqual(["root", "lead-live", "worker-done", "lead-done"]);
    const flagged = history.map((entry) =>
      entry.threadId === "mid-done"
        ? { ...entry, flags: [{ kind: "quiet", episode: "e1" } as never] }
        : entry,
    );
    expect(keys(view(flagged).root)).toContain("mid-done");
  });

  it("shows only the failed branch and its ancestors under the Failed filter", () => {
    expect(keys(view(history, { filter: "failed" }).root)).toEqual(["root", "lead-failed"]);
  });

  it("shows everything under All", () => {
    expect(keys(view(history, { filter: "all" }).root)).toHaveLength(6);
    expect(view(history, { filter: "all" }).root?.hidden).toBe(0);
  });

  it("reveals the hidden children of an expanded parent only", () => {
    const result = view(history, { expanded: new Set(["root"]) });
    expect(keys(result.root)).toEqual(["root", "lead-live", "lead-done", "lead-failed"]);
    expect(result.root?.hidden).toBe(0);
    expect(result.root?.children[1]?.hidden).toBe(1);
  });

  it("searches completed agents across every filter and pulls in their ancestors", () => {
    const result = view(history, { query: "MID-done" });
    expect(keys(result.root)).toEqual(["root", "lead-done", "mid-done"]);
    expect(keys(view(history, { filter: "failed", query: "worker" }).root)).toEqual([
      "root",
      "lead-live",
      "worker-done",
    ]);
    expect(keys(view(history, { query: "nothing-matches" }).root)).toEqual(["root"]);
  });

  it("matches a query on role label, model and todo title", () => {
    const nodes = history.map((entry) =>
      entry.threadId === "mid-done"
        ? {
            ...entry,
            model: "claude-haiku",
            role: {
              slug: "reviewer",
              label: "Reviewer",
              glyph: "scan-eye",
              tint: "amber",
            } as never,
            todo: { id: "t1", title: "Tidy the parser", status: "open" },
          }
        : entry,
    );
    for (const query of ["haiku", "reviewer", "parser"]) {
      expect(keys(view(nodes, { query }).root)).toContain("mid-done");
    }
  });

  it("groups script workers and hides a finished script until a worker is live", () => {
    const worker = (id: string, status: TreeNode["status"]) =>
      node(id, "lead-live", 2, {
        kind: "script_worker",
        scriptRunId: "run-1234",
        status,
        startedAt: "2026-01-01T00:00:09.000Z",
      });
    const base = [node("root", null, 0), node("lead-live", "root", 1), worker("w1", "completed")];
    const done = view(base);
    expect(keys(done.root)).toEqual(["root", "lead-live"]);
    expect(done.root?.children[0]?.hidden).toBe(1);
    const live = view([...base, worker("w2", "working")]);
    expect(keys(live.root)).toEqual(["root", "lead-live", "lead-live:run-1234", "w2"]);
    const group = live.root?.children[0]?.children[0];
    expect(group).toMatchObject({ kind: "script", scriptRunId: "run-1234", hidden: 1 });
  });

  it("returns no root when the root is absent from the tree", () => {
    expect(view([node("lead", "root", 1)]).root).toBeNull();
  });

  describe("active plan", () => {
    const planned = (
      threadIds: ReadonlyArray<string | null>,
      createdAt: string,
      state = "active",
    ) =>
      activePlanScope({
        plan: { state, createdAt },
        nodes: threadIds.map((threadId) => ({ threadId })),
      });
    const nodes = [
      node("root", null, 0),
      node("live", "root", 1, { startedAt: "2026-01-01T00:00:50.000Z" }),
      node("old", "root", 1, { status: "completed", startedAt: "2026-01-01T00:00:01.000Z" }),
      node("bound", "root", 1, { status: "completed", startedAt: "2026-01-01T00:00:02.000Z" }),
      node("bound-child", "bound", 2, {
        status: "completed",
        startedAt: "2026-01-01T00:00:03.000Z",
      }),
      node("bound-failed", "bound", 2, {
        status: "failed",
        startedAt: "2026-01-01T00:00:03.500Z",
      }),
      node("late", "root", 1, { status: "completed", startedAt: "2026-01-01T00:00:20.000Z" }),
      node("late-cancelled", "root", 1, {
        status: "cancelled",
        startedAt: "2026-01-01T00:00:21.000Z",
      }),
    ];
    const withPlan = (
      plan: ReturnType<typeof activePlanScope>,
      over: Parameters<typeof view>[1] = {},
    ) => view(nodes, { plan, ...over });

    it("keeps the old behavior without a plan", () => {
      expect(keys(withPlan(null).root)).toEqual(["root", "late-cancelled", "live"]);
      expect(withPlan(null).root?.hidden).toBe(5);
    });

    it("ignores an archived plan and preserves bindings when createdAt is malformed", () => {
      expect(planned(["bound"], "2026-01-01T00:00:10.000Z", "archived")).toBeNull();
      const malformed = planned(["bound"], "not a date");
      expect(malformed).toEqual({ threadIds: new Set(["bound"]), createdAt: null });
      expect(keys(withPlan(malformed).root)).toEqual([
        "root",
        "bound",
        "bound-child",
        "late-cancelled",
        "live",
      ]);
      expect(activePlanScope({ plan: null, nodes: [] })).toBeNull();
      expect(activePlanScope(null)).toBeNull();
    });

    it("keeps completed agents bound to a plan node, under one, or started since the plan", () => {
      const result = withPlan(planned(["bound", null], "2026-01-01T00:00:10.000Z"));
      expect(keys(result.root)).toEqual([
        "root",
        "bound",
        "bound-child",
        "late",
        "late-cancelled",
        "live",
      ]);
      expect(result.root?.hidden).toBe(1);
      expect(result.root?.children.find((child) => child.key === "bound")?.hidden).toBe(1);
    });

    it("folds the previous plan's agents away once a newer plan replaces it", () => {
      const next = withPlan(planned(["live"], "2026-01-01T00:00:40.000Z"));
      expect(keys(next.root)).toEqual(["root", "late-cancelled", "live"]);
      expect(next.root?.hidden).toBe(5);
    });

    it("leaves Failed, All and search as they were", () => {
      const plan = planned(["bound"], "2026-01-01T00:00:10.000Z");
      expect(keys(withPlan(plan, { filter: "failed" }).root)).toEqual([
        "root",
        "bound",
        "bound-failed",
      ]);
      expect(keys(withPlan(plan, { filter: "all" }).root)).toHaveLength(8);
      expect(keys(withPlan(plan, { query: "old" }).root)).toEqual(["root", "old"]);
    });

    it("pulls in the ancestors of a kept agent and counts only what stays hidden", () => {
      const result = withPlan(planned(["bound-child"], "2026-01-01T00:01:00.000Z"));
      expect(keys(result.root)).toEqual(["root", "bound", "bound-child", "late-cancelled", "live"]);
      expect(result.root?.hidden).toBe(2);
    });
  });
});
