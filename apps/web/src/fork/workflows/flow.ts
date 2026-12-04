import type { ScriptTimeline, ScriptTimelineCall } from "./wire";

export const FLOW_HORIZONTAL_MIN_WIDTH = 480;
const UNPHASED_ID = "unphased";

type FlowOrientation = "vertical" | "horizontal";

interface FlowCounts {
  readonly done: number;
  readonly running: number;
  readonly held: number;
  readonly failed: number;
}

interface FlowNode {
  readonly id: string;
  readonly phase: string;
  readonly phaseSeqs: readonly number[];
  readonly occurrence: number;
  readonly counts: FlowCounts;
}

interface FlowEdge {
  readonly id: string;
  readonly from: string;
  readonly to: string;
  readonly kind: "forward" | "loop";
  readonly iterations: number | null;
}

export interface FlowGraph {
  readonly nodes: readonly FlowNode[];
  readonly edges: readonly FlowEdge[];
}

interface FlowNodeLayout {
  readonly id: string;
  readonly x: number;
  readonly y: number;
}

interface FlowEdgeLayout {
  readonly id: string;
  readonly kind: FlowEdge["kind"];
  readonly label: string | null;
  readonly path: string;
  readonly labelX: number;
  readonly labelY: number;
}

export interface FlowLayout {
  readonly orientation: FlowOrientation;
  readonly width: number;
  readonly height: number;
  readonly nodes: readonly FlowNodeLayout[];
  readonly edges: readonly FlowEdgeLayout[];
}

export const NODE_WIDTH = 164;
export const NODE_HEIGHT = 68;
const GAP = 44;
const PAD = 12;
const LOOP_BASE = 28;
const LOOP_STEP = 14;
const LOOP_LABEL_ROOM = 40;

const EMPTY_COUNTS: FlowCounts = { done: 0, running: 0, held: 0, failed: 0 };

function classify(call: ScriptTimelineCall): keyof FlowCounts | null {
  let latest: ScriptTimelineCall["attempts"][number] | null = null;
  for (const attempt of call.attempts) {
    if (!latest || attempt.attempt > latest.attempt) latest = attempt;
  }
  if (!latest) return null;
  switch (latest.outcome) {
    case null:
      return "running";
    case "completed":
    case "reused":
      return "done";
    case "held":
      return "held";
    case "failed":
    case "refused":
      return "failed";
  }
}

function countCalls(calls: readonly ScriptTimelineCall[]): FlowCounts {
  const counts = { ...EMPTY_COUNTS };
  for (const call of calls) {
    const kind = classify(call);
    if (kind) counts[kind] += 1;
  }
  return counts;
}

/** Nodes are phase occurrences with consecutive duplicates merged; a recurring name adds a loop edge labelled with its occurrence number. */
export function buildFlowGraph(timeline: ScriptTimeline): FlowGraph {
  const ordered = timeline.phases.toSorted((a, b) => a.seq - b.seq);
  const groups: Array<{ phase: string; seqs: number[] }> = [];
  for (const entry of ordered) {
    const last = groups.at(-1);
    if (last && last.phase === entry.phase) last.seqs.push(entry.seq);
    else groups.push({ phase: entry.phase, seqs: [entry.seq] });
  }

  const seqToGroup = new Map<number, number>();
  groups.forEach((group, index) => {
    for (const seq of group.seqs) seqToGroup.set(seq, index);
  });
  const callsByGroup = groups.map(() => [] as ScriptTimelineCall[]);
  const unphased: ScriptTimelineCall[] = [];
  for (const call of timeline.calls) {
    const index = call.phaseSeq === null ? undefined : seqToGroup.get(call.phaseSeq);
    if (index === undefined) unphased.push(call);
    else callsByGroup[index]?.push(call);
  }

  const seen = new Map<string, number>();
  const nodes: FlowNode[] = groups.map((group, index) => {
    const occurrence = (seen.get(group.phase) ?? 0) + 1;
    seen.set(group.phase, occurrence);
    return {
      id: `phase-${index}`,
      phase: group.phase,
      phaseSeqs: group.seqs,
      occurrence,
      counts: countCalls(callsByGroup[index] ?? []),
    };
  });

  const edges: FlowEdge[] = [];
  const lastByName = new Map<string, FlowNode>();
  for (const [index, node] of nodes.entries()) {
    const previous = nodes[index - 1];
    if (previous) {
      edges.push({
        id: `${previous.id}>${node.id}`,
        from: previous.id,
        to: node.id,
        kind: "forward",
        iterations: null,
      });
    }
    const earlier = lastByName.get(node.phase);
    if (earlier) {
      edges.push({
        id: `${node.id}<${earlier.id}`,
        from: node.id,
        to: earlier.id,
        kind: "loop",
        iterations: node.occurrence,
      });
    }
    lastByName.set(node.phase, node);
  }

  if (unphased.length > 0) {
    nodes.push({
      id: UNPHASED_ID,
      phase: "Unphased",
      phaseSeqs: [],
      occurrence: 1,
      counts: countCalls(unphased),
    });
  }
  return { nodes, edges };
}

/** Loop curves bow out to the right when vertical and above the row when horizontal. */
export function layoutFlow(graph: FlowGraph, orientation: FlowOrientation): FlowLayout {
  const index = new Map(graph.nodes.map((node, position) => [node.id, position]));
  const loopDepth = (edge: FlowEdge) =>
    LOOP_BASE + LOOP_STEP * (Math.abs((index.get(edge.from) ?? 0) - (index.get(edge.to) ?? 0)) - 1);
  const maxDepth = Math.max(0, ...graph.edges.filter((e) => e.kind === "loop").map(loopDepth));
  const loopRoom = maxDepth > 0 ? maxDepth + LOOP_LABEL_ROOM : 0;
  const vertical = orientation === "vertical";

  const nodes = graph.nodes.map((node, position): FlowNodeLayout => {
    const offset = PAD + position * ((vertical ? NODE_HEIGHT : NODE_WIDTH) + GAP);
    return vertical
      ? { id: node.id, x: PAD, y: offset }
      : { id: node.id, x: offset, y: PAD + loopRoom };
  });
  const at = new Map(nodes.map((node) => [node.id, node]));

  const edges = graph.edges.flatMap((edge): FlowEdgeLayout[] => {
    const from = at.get(edge.from);
    const to = at.get(edge.to);
    if (!from || !to) return [];
    if (edge.kind === "forward") {
      const path = vertical
        ? `M${from.x + NODE_WIDTH / 2} ${from.y + NODE_HEIGHT} L${to.x + NODE_WIDTH / 2} ${to.y}`
        : `M${from.x + NODE_WIDTH} ${from.y + NODE_HEIGHT / 2} L${to.x} ${to.y + NODE_HEIGHT / 2}`;
      return [{ id: edge.id, kind: "forward", label: null, path, labelX: 0, labelY: 0 }];
    }
    const depth = loopDepth(edge);
    const label = `×${edge.iterations}`;
    if (vertical) {
      const x1 = from.x + NODE_WIDTH;
      const y1 = from.y + NODE_HEIGHT / 2;
      const y2 = to.y + NODE_HEIGHT / 2;
      const path = `M${x1} ${y1} C${x1 + depth} ${y1} ${x1 + depth} ${y2} ${x1} ${y2}`;
      return [
        {
          id: edge.id,
          kind: "loop",
          label,
          path,
          labelX: x1 + depth * 0.75 + 6,
          labelY: (y1 + y2) / 2 + 4,
        },
      ];
    }
    const x1 = from.x + NODE_WIDTH / 2;
    const x2 = to.x + NODE_WIDTH / 2;
    const path = `M${x1} ${from.y} C${x1} ${from.y - depth} ${x2} ${from.y - depth} ${x2} ${to.y}`;
    return [
      {
        id: edge.id,
        kind: "loop",
        label,
        path,
        labelX: (x1 + x2) / 2,
        labelY: from.y - depth * 0.75 - 6,
      },
    ];
  });

  const count = graph.nodes.length;
  const span = count === 0 ? 0 : count * (vertical ? NODE_HEIGHT : NODE_WIDTH) + (count - 1) * GAP;
  return {
    orientation,
    width: PAD * 2 + (vertical ? NODE_WIDTH + loopRoom : span),
    height: PAD * 2 + (vertical ? span : NODE_HEIGHT + loopRoom),
    nodes,
    edges,
  };
}
