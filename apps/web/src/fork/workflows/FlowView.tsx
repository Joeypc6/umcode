/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useId, useLayoutEffect, useRef, useState } from "react";

import { observeResize } from "~/lib/observeResize";
import {
  FLOW_HORIZONTAL_MIN_WIDTH,
  NODE_HEIGHT,
  NODE_WIDTH,
  buildFlowGraph,
  layoutFlow,
} from "./flow";
import type { ScriptTimeline } from "./wire";

const NAME_LIMIT = 22;

const clip = (name: string) =>
  name.length > NAME_LIMIT ? `${name.slice(0, NAME_LIMIT - 1)}…` : name;

export function FlowView({ timeline }: { readonly timeline: ScriptTimeline }) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const markerId = useId();

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- observes container width for vertical vs horizontal flow layout
  useLayoutEffect(() => {
    const container = containerRef.current;
    if (!container) return;
    const update = () => setWidth(container.getBoundingClientRect().width);
    update();
    return observeResize(container, update);
  }, []);

  const graph = buildFlowGraph(timeline);
  const orientation = width >= FLOW_HORIZONTAL_MIN_WIDTH ? "horizontal" : "vertical";
  const layout = layoutFlow(graph, orientation);

  const nodes = new Map(graph.nodes.map((node) => [node.id, node]));

  const empty = timeline.phases.length === 0 && timeline.calls.length === 0;

  return (
    <div ref={containerRef} className="w-full min-w-0 overflow-x-auto">
      {empty ? (
        <p className="px-1 py-2 text-xs text-muted-foreground">No phases recorded yet.</p>
      ) : (
        <svg
          role="img"
          aria-label="Script phase flow"
          width={layout.width}
          height={layout.height}
          viewBox={`0 0 ${layout.width} ${layout.height}`}
          data-orientation={layout.orientation}
          className="max-w-none text-muted-foreground"
        >
          <defs>
            <marker
              id={markerId}
              viewBox="0 0 10 10"
              refX="9"
              refY="5"
              markerWidth="7"
              markerHeight="7"
              orient="auto-start-reverse"
            >
              <path d="M0 0 L10 5 L0 10 z" fill="currentColor" />
            </marker>
          </defs>
          {layout.edges.map((edge) => (
            <g key={edge.id}>
              <path
                d={edge.path}
                fill="none"
                stroke="currentColor"
                strokeWidth={1.5}
                strokeDasharray={edge.kind === "loop" ? "4 3" : undefined}
                markerEnd={`url(#${markerId})`}
                data-umcode-flow-edge={edge.kind}
              />
              {edge.label ? (
                <text
                  x={edge.labelX}
                  y={edge.labelY}
                  textAnchor={layout.orientation === "vertical" ? "start" : "middle"}
                  fontSize={11}
                  fill="currentColor"
                  data-umcode-flow-loop="true"
                >
                  {edge.label}
                </text>
              ) : null}
            </g>
          ))}
          {layout.nodes.map((placed) => {
            const node = nodes.get(placed.id);
            if (!node) return null;
            const { done, running, held, failed } = node.counts;
            return (
              <g
                key={node.id}
                transform={`translate(${placed.x} ${placed.y})`}
                data-umcode-flow-node={node.phase}
              >
                <title>{node.phase}</title>
                <rect
                  width={NODE_WIDTH}
                  height={NODE_HEIGHT}
                  rx={10}
                  className="fill-card stroke-border"
                  strokeWidth={1}
                />
                <text x={12} y={22} fontSize={13} fontWeight={600} className="fill-foreground">
                  {clip(node.phase)}
                </text>
                <text x={12} y={41} fontSize={11} className="fill-muted-foreground">
                  {`${done} done · ${running} running`}
                </text>
                <text
                  x={12}
                  y={57}
                  fontSize={11}
                  className={failed > 0 ? "fill-destructive" : "fill-muted-foreground"}
                >
                  {held > 0 ? `${failed} failed · ${held} held` : `${failed} failed`}
                </text>
              </g>
            );
          })}
        </svg>
      )}
    </div>
  );
}
