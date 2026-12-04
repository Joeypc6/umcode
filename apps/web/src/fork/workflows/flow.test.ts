import { describe, expect, it } from "vite-plus/test";

import { buildFlowGraph, layoutFlow, NODE_HEIGHT, NODE_WIDTH } from "./flow";
import type { ScriptTimeline, ScriptTimelineAttempt, ScriptTimelineCall } from "./wire";

const attempt = (
  index: number,
  outcome: ScriptTimelineAttempt["outcome"],
): ScriptTimelineAttempt => ({
  attempt: index,
  childRunId: null,
  threadId: null,
  model: null,
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  outcome,
  tokens: { total: 0, unknown: false },
});

const call = (
  name: string,
  phaseSeq: number | null,
  outcomes: ScriptTimelineAttempt["outcome"][],
): ScriptTimelineCall => ({
  callName: name,
  label: null,
  phase: phaseSeq === null ? null : "p",
  phaseSeq,
  attempts: outcomes.map((outcome, index) => attempt(index, outcome)),
});

const timeline = (
  names: readonly string[],
  calls: readonly ScriptTimelineCall[] = [],
): ScriptTimeline => ({
  version: 1,
  runId: "r1",
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  concurrency: 2,
  phases: names.map((phase, seq) => ({ phase, seq, firstAt: "2026-01-01T00:00:00.000Z" })),
  calls,
});

describe("buildFlowGraph", () => {
  it("collapses consecutive identical phase names and merges their calls", () => {
    const graph = buildFlowGraph(
      timeline(["plan", "plan", "build"], [call("a", 0, ["completed"]), call("b", 1, [null])]),
    );
    expect(graph.nodes.map((node) => node.phase)).toEqual(["plan", "build"]);
    expect(graph.nodes[0]?.phaseSeqs).toEqual([0, 1]);
    expect(graph.nodes[0]?.counts).toEqual({ done: 1, running: 1, held: 0, failed: 0 });
    expect(graph.edges.map((edge) => [edge.from, edge.to, edge.kind])).toEqual([
      ["phase-0", "phase-1", "forward"],
    ]);
  });

  it("counts the latest attempt, with refused as failed and reused as done", () => {
    const graph = buildFlowGraph(
      timeline(
        ["work"],
        [
          call("retried", 0, ["failed", "completed"]),
          call("reused", 0, ["reused"]),
          call("refused", 0, ["refused"]),
          call("failed", 0, ["failed"]),
          call("held", 0, ["held"]),
          call("running", 0, [null]),
          call("never", 0, []),
        ],
      ),
    );
    expect(graph.nodes[0]?.counts).toEqual({ done: 2, running: 1, held: 1, failed: 2 });
  });

  it("uses the highest attempt index rather than array order", () => {
    const reordered: ScriptTimelineCall = {
      ...call("x", 0, []),
      attempts: [attempt(1, "completed"), attempt(0, "failed")],
    };
    expect(buildFlowGraph(timeline(["work"], [reordered])).nodes[0]?.counts.done).toBe(1);
  });

  it("draws a x2 loop edge from the later review back to the earlier one", () => {
    const graph = buildFlowGraph(timeline(["plan", "review", "fix", "review", "merge"]));
    expect(graph.nodes).toHaveLength(5);
    const loops = graph.edges.filter((edge) => edge.kind === "loop");
    expect(loops).toEqual([
      { id: "phase-3<phase-1", from: "phase-3", to: "phase-1", kind: "loop", iterations: 2 },
    ]);
  });

  it("labels each later occurrence with its own count", () => {
    const graph = buildFlowGraph(timeline(["review", "fix", "review", "fix", "review"]));
    const loops = graph.edges.filter((edge) => edge.kind === "loop");
    expect(loops.map((edge) => [edge.from, edge.to, edge.iterations])).toEqual([
      ["phase-2", "phase-0", 2],
      ["phase-3", "phase-1", 2],
      ["phase-4", "phase-2", 3],
    ]);
  });

  it("orders phases by seq and adds an Unphased node only for unmatched calls", () => {
    const clean = buildFlowGraph(timeline(["a"], [call("x", 0, ["completed"])]));
    expect(clean.nodes.map((node) => node.phase)).toEqual(["a"]);

    const graph = buildFlowGraph({
      ...timeline(["b", "a"], [call("x", null, ["completed"]), call("y", 9, [null])]),
      phases: [
        { phase: "b", seq: 1, firstAt: "2026-01-01T00:00:00.000Z" },
        { phase: "a", seq: 0, firstAt: "2026-01-01T00:00:00.000Z" },
      ],
    });
    expect(graph.nodes.map((node) => node.phase)).toEqual(["a", "b", "Unphased"]);
    expect(graph.nodes[2]?.counts).toEqual({ done: 1, running: 1, held: 0, failed: 0 });
    expect(graph.edges).toHaveLength(1);
  });

  it("is empty for an empty timeline", () => {
    expect(buildFlowGraph(timeline([]))).toEqual({ nodes: [], edges: [] });
  });
});

describe("layoutFlow", () => {
  const graph = buildFlowGraph(timeline(["plan", "review", "fix", "review"]));

  it("stacks nodes downward when vertical", () => {
    const layout = layoutFlow(graph, "vertical");
    const xs = new Set(layout.nodes.map((node) => node.x));
    const ys = layout.nodes.map((node) => node.y);
    expect(xs.size).toBe(1);
    expect(ys).toEqual([...ys].toSorted((a, b) => a - b));
    expect(new Set(ys).size).toBe(4);
    expect(layout.height).toBeGreaterThan(layout.width);
  });

  it("lays nodes in a row when horizontal", () => {
    const layout = layoutFlow(graph, "horizontal");
    const ys = new Set(layout.nodes.map((node) => node.y));
    const xs = layout.nodes.map((node) => node.x);
    expect(ys.size).toBe(1);
    expect(xs).toEqual([...xs].toSorted((a, b) => a - b));
    expect(layout.width).toBeGreaterThan(layout.height);
  });

  it("routes loops to the right when vertical and above the row when horizontal", () => {
    const vertical = layoutFlow(graph, "vertical");
    const loopV = vertical.edges.find((edge) => edge.kind === "loop");
    expect(loopV?.label).toBe("×2");
    expect(loopV?.labelX).toBeGreaterThan((vertical.nodes[0]?.x ?? 0) + NODE_WIDTH);

    const horizontal = layoutFlow(graph, "horizontal");
    const loopH = horizontal.edges.find((edge) => edge.kind === "loop");
    expect(loopH?.labelY).toBeLessThan(horizontal.nodes[0]?.y ?? 0);
    expect(horizontal.height).toBeGreaterThan(NODE_HEIGHT);
  });

  it("keeps every node inside the canvas", () => {
    for (const orientation of ["vertical", "horizontal"] as const) {
      const layout = layoutFlow(graph, orientation);
      for (const node of layout.nodes) {
        expect(node.x + NODE_WIDTH).toBeLessThanOrEqual(layout.width);
        expect(node.y + NODE_HEIGHT).toBeLessThanOrEqual(layout.height);
      }
    }
  });
});
