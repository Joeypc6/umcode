import { describe, expect, it } from "vite-plus/test";

import { buildTimelineLayout, formatDuration, formatTokens } from "./timeline";
import type { ScriptTimeline, ScriptTimelineAttempt } from "./wire";

const T0 = Date.parse("2026-01-01T00:00:00.000Z");
const iso = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

const attempt = (
  from: number,
  to: number | null,
  over: Partial<ScriptTimelineAttempt> = {},
): ScriptTimelineAttempt => ({
  attempt: 1,
  childRunId: null,
  threadId: null,
  model: "m1",
  startedAt: iso(from),
  endedAt: to === null ? null : iso(to),
  outcome: to === null ? null : "completed",
  tokens: { total: 10, unknown: false },
  ...over,
});

const timeline = (
  calls: ScriptTimeline["calls"],
  over: Partial<ScriptTimeline> = {},
): ScriptTimeline => ({
  version: 1,
  runId: "s1",
  startedAt: iso(0),
  endedAt: iso(10_000),
  concurrency: 2,
  phases: [],
  calls,
  ...over,
});

const call = (
  callName: string,
  phase: string | null,
  attempts: ScriptTimelineAttempt[],
  label: string | null = callName,
) => ({ callName, label, phase, phaseSeq: phase === null ? null : 0, attempts });

describe("buildTimelineLayout", () => {
  it("reuses a lane once its bar ended and never exceeds concurrency", () => {
    const layout = buildTimelineLayout(
      timeline([
        call("a", "Plan", [attempt(0, 4_000)]),
        call("b", "Plan", [attempt(1_000, 3_000)]),
        call("c", "Plan", [attempt(2_000, 5_000)]),
        call("d", "Plan", [attempt(4_000, 6_000)]),
      ]),
      T0 + 10_000,
    );
    const lanes = Object.fromEntries(layout.bars.map((bar) => [bar.callName, bar.lane]));
    expect(lanes).toEqual({ a: 0, b: 1, c: 1, d: 0 });
    expect(layout.laneCount).toBeLessThanOrEqual(2);
  });

  it("packs overflow into the lane that frees first", () => {
    const layout = buildTimelineLayout(
      timeline(
        [
          call("a", "P", [attempt(0, 9_000)]),
          call("b", "P", [attempt(100, 3_000)]),
          call("c", "P", [attempt(200, 4_000)]),
        ],
        { concurrency: 2 },
      ),
      T0 + 10_000,
    );
    expect(layout.bars.map((bar) => bar.lane)).toEqual([0, 1, 1]);
  });

  it("treats a concurrency below one as one lane", () => {
    const layout = buildTimelineLayout(
      timeline([call("a", "P", [attempt(0, 10)]), call("b", "P", [attempt(5, 20)])], {
        concurrency: 0,
      }),
      T0 + 100,
    );
    expect(layout.laneCount).toBe(1);
  });

  it("orders same-start bars by attempt", () => {
    const layout = buildTimelineLayout(
      timeline([
        call("a", "P", [attempt(0, 100, { attempt: 2 }), attempt(0, 100, { attempt: 1 })]),
      ]),
      T0 + 100,
    );
    expect(layout.bars.map((bar) => bar.attempt)).toEqual([1, 2]);
  });

  it("extends a running bar to now and the wall time of a live run", () => {
    const layout = buildTimelineLayout(
      timeline([call("a", "P", [attempt(1_000, null)])], { endedAt: null }),
      T0 + 7_500,
    );
    const [bar] = layout.bars;
    expect(bar).toMatchObject({ running: true, endMs: T0 + 7_500, durationMs: 6_500 });
    expect(layout.wallMs).toBe(7_500);
  });

  it("never lets a running bar end before it started", () => {
    const layout = buildTimelineLayout(
      timeline([call("a", "P", [attempt(5_000, null)])], { endedAt: null }),
      T0 + 1_000,
    );
    expect(layout.bars[0]).toMatchObject({ endMs: T0 + 5_000, durationMs: 0 });
  });

  it("reports the wall time of an ended run and its longest worker", () => {
    const layout = buildTimelineLayout(
      timeline([
        call("a", "P", [attempt(0, 2_000)], "short"),
        call("b", "P", [attempt(0, 6_000)], "long one"),
      ]),
      T0 + 99_000,
    );
    expect(layout.wallMs).toBe(10_000);
    expect(layout.longest).toEqual({ label: "long one", durationMs: 6_000 });
  });

  it("has no longest worker without attempts", () => {
    expect(buildTimelineLayout(timeline([]), T0).longest).toBeNull();
  });

  it("sums tokens per phase and per model from attempts, flagging unknown", () => {
    const layout = buildTimelineLayout(
      timeline([
        call("a", "Plan", [attempt(0, 1, { tokens: { total: 100, unknown: false } })]),
        call("b", "Plan", [
          attempt(0, 1, { model: null, tokens: { total: 0, unknown: true } }),
          attempt(2, 3, { attempt: 2, model: "m2", tokens: { total: 50, unknown: false } }),
        ]),
        call("c", "Fix", [attempt(0, 1, { model: "m2", tokens: { total: 7, unknown: true } })]),
      ]),
      T0 + 10,
    );
    expect(layout.tokensByPhase).toEqual([
      { phase: "Plan", total: 150, unknown: true },
      { phase: "Fix", total: 7, unknown: true },
    ]);
    expect(layout.tokensByModel).toEqual([
      { model: "m1", total: 100, unknown: false },
      { model: "m2", total: 57, unknown: true },
      { model: "Unknown", total: 0, unknown: true },
    ]);
  });

  it("gives each phase a stable swatch and a call without a phase the no-phase group", () => {
    const calls = [
      call("a", "Plan", [attempt(0, 1)]),
      call("b", "Fix", [attempt(0, 1)]),
      call("c", null, [attempt(0, 1)]),
    ];
    const first = buildTimelineLayout(timeline(calls), T0 + 10);
    const again = buildTimelineLayout(timeline(calls), T0 + 50);
    expect(first.legend).toEqual(again.legend);
    expect(new Set(first.legend.map((entry) => entry.swatch)).size).toBe(3);
    expect(first.bars.find((bar) => bar.callName === "c")?.phase).toBe("(no phase)");
  });
});

describe("formatters", () => {
  it("formats durations", () => {
    expect(formatDuration(120)).toBe("120ms");
    expect(formatDuration(4_200)).toBe("4.2s");
    expect(formatDuration(135_000)).toBe("2m 15s");
    expect(formatDuration(3_900_000)).toBe("1h 5m");
  });

  it("formats tokens, marking unknown usage", () => {
    expect(formatTokens({ total: 1_234, unknown: false })).toBe("1,234");
    expect(formatTokens({ total: 1_234, unknown: true })).toBe("1,234+");
    expect(formatTokens({ total: 0, unknown: true })).toBe("unknown");
  });
});
