import { describe, expect, it } from "vite-plus/test";

import { render } from "../../../test/render";
import { FlowView } from "./FlowView";
import type { ScriptTimeline, ScriptTimelineAttempt } from "./wire";

const attempt = (outcome: ScriptTimelineAttempt["outcome"]): ScriptTimelineAttempt => ({
  attempt: 0,
  childRunId: null,
  threadId: null,
  model: null,
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  outcome,
  tokens: { total: 0, unknown: false },
});

const timeline = (over: Partial<ScriptTimeline> = {}): ScriptTimeline => ({
  version: 1,
  runId: "r1",
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  concurrency: 2,
  phases: [],
  calls: [],
  ...over,
});

const looping = timeline({
  phases: ["review", "fix", "review"].map((phase, seq) => ({
    phase,
    seq,
    firstAt: "2026-01-01T00:00:00.000Z",
  })),
  calls: [
    { callName: "a", label: null, phase: "review", phaseSeq: 0, attempts: [attempt("completed")] },
    { callName: "b", label: null, phase: "fix", phaseSeq: 1, attempts: [attempt("refused")] },
    { callName: "c", label: null, phase: "fix", phaseSeq: 1, attempts: [attempt("held")] },
    { callName: "d", label: null, phase: "review", phaseSeq: 2, attempts: [attempt(null)] },
  ],
});

const inWidth = (width: number) => {
  const container = document.createElement("div");
  container.style.width = `${width}px`;
  return container;
};

describe("FlowView", () => {
  it("renders phase nodes, counts and the loop label", async () => {
    await using screen = await render(<FlowView timeline={looping} />, {
      container: inWidth(360),
    });
    const svg = screen.container.querySelector("svg");
    expect(svg?.getAttribute("role")).toBe("img");
    expect(svg?.getAttribute("aria-label")).toBe("Script phase flow");
    const nodes = screen.container.querySelectorAll("[data-umcode-flow-node]");
    expect([...nodes].map((node) => node.getAttribute("data-umcode-flow-node"))).toEqual([
      "review",
      "fix",
      "review",
    ]);
    expect(nodes[0]?.textContent).toContain("1 done · 0 running");
    expect(nodes[1]?.textContent).toContain("1 failed · 1 held");
    expect(nodes[2]?.textContent).toContain("0 done · 1 running");
    const loop = screen.container.querySelector('[data-umcode-flow-loop="true"]');
    expect(loop?.textContent).toBe("×2");
  });

  it("switches between vertical and horizontal by container width", async () => {
    await using narrow = await render(<FlowView timeline={looping} />, {
      container: inWidth(360),
    });
    await using wide = await render(<FlowView timeline={looping} />, {
      container: inWidth(720),
    });
    expect(narrow.container.querySelector("svg")?.getAttribute("data-orientation")).toBe(
      "vertical",
    );
    expect(wide.container.querySelector("svg")?.getAttribute("data-orientation")).toBe(
      "horizontal",
    );
  });

  it("lays out horizontally when a wide view mounts empty and calls arrive later", async () => {
    await using screen = await render(<FlowView timeline={timeline()} />, {
      container: inWidth(720),
    });
    expect(screen.container.querySelector("svg")).toBeNull();
    await screen.rerender(<FlowView timeline={looping} />);
    expect(screen.container.querySelector("svg")?.getAttribute("data-orientation")).toBe(
      "horizontal",
    );
  });

  it("shows the empty state without phases or calls", async () => {
    await using screen = await render(<FlowView timeline={timeline()} />);
    expect(screen.container.textContent).toContain("No phases recorded yet.");
    expect(screen.container.querySelector("svg")).toBeNull();
  });
});
