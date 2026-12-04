import { NO_PHASE } from "./tree";
import type { ScriptTimeline, ScriptTimelineAttempt } from "./wire";

const UNKNOWN_MODEL = "Unknown";

// Literal class strings so Tailwind sees them; a phase takes the next entry in order of first appearance.
const PHASE_PALETTE = [
  "border-sky-600 bg-sky-500/60",
  "border-emerald-600 bg-emerald-500/60",
  "border-amber-600 bg-amber-500/60",
  "border-violet-600 bg-violet-500/60",
  "border-rose-600 bg-rose-500/60",
  "border-teal-600 bg-teal-500/60",
  "border-orange-600 bg-orange-500/60",
  "border-fuchsia-600 bg-fuchsia-500/60",
] as const;

interface TimelineTokens {
  readonly total: number;
  readonly unknown: boolean;
}

export interface TimelineBar {
  readonly key: string;
  readonly callName: string;
  readonly label: string;
  readonly phase: string;
  readonly phaseSeq: number | null;
  readonly attempt: number;
  readonly childRunId: string | null;
  readonly threadId: string | null;
  readonly model: string | null;
  readonly startMs: number;
  readonly endMs: number;
  readonly durationMs: number;
  readonly running: boolean;
  readonly outcome: ScriptTimelineAttempt["outcome"];
  readonly tokens: TimelineTokens;
  readonly lane: number;
  readonly swatch: string;
}

interface TimelineLayout {
  readonly bars: ReadonlyArray<TimelineBar>;
  readonly laneCount: number;
  readonly originMs: number;
  readonly spanMs: number;
  readonly legend: ReadonlyArray<{ readonly phase: string; readonly swatch: string }>;
  readonly wallMs: number;
  readonly longest: { readonly label: string; readonly durationMs: number } | null;
  readonly tokensByPhase: ReadonlyArray<TimelineTokens & { readonly phase: string }>;
  readonly tokensByModel: ReadonlyArray<TimelineTokens & { readonly model: string }>;
}

const parseMs = (iso: string, fallback: number) => {
  const value = Date.parse(iso);
  return Number.isNaN(value) ? fallback : value;
};

const addTokens = (into: Map<string, TimelineTokens>, key: string, add: TimelineTokens) => {
  const before = into.get(key) ?? { total: 0, unknown: false };
  into.set(key, { total: before.total + add.total, unknown: before.unknown || add.unknown });
};

/** Bars laid out in at most `concurrency` lanes, with the header's wall time, longest worker and token splits. */
export function buildTimelineLayout(timeline: ScriptTimeline, nowMs: number): TimelineLayout {
  const runStart = parseMs(timeline.startedAt, nowMs);
  const runEnd = timeline.endedAt === null ? nowMs : parseMs(timeline.endedAt, nowMs);

  const phaseNames: Array<string> = [];
  const notePhase = (name: string) => {
    if (!phaseNames.includes(name)) phaseNames.push(name);
  };
  for (const phase of timeline.phases) notePhase(phase.phase);
  for (const call of timeline.calls) notePhase(call.phase ?? NO_PHASE);
  const swatchOf = (name: string) =>
    PHASE_PALETTE[phaseNames.indexOf(name) % PHASE_PALETTE.length]!;

  const drafts = timeline.calls.flatMap((call) =>
    call.attempts.map((attempt) => {
      const startMs = parseMs(attempt.startedAt, runStart);
      const running = attempt.endedAt === null;
      const endMs = running
        ? Math.max(startMs, nowMs)
        : Math.max(startMs, parseMs(attempt.endedAt!, startMs));
      const phase = call.phase ?? NO_PHASE;
      return {
        key: `${call.callName}#${attempt.attempt}`,
        callName: call.callName,
        label: call.label ?? call.callName,
        phase,
        phaseSeq: call.phaseSeq,
        attempt: attempt.attempt,
        childRunId: attempt.childRunId,
        threadId: attempt.threadId,
        model: attempt.model,
        startMs,
        endMs,
        durationMs: endMs - startMs,
        running,
        outcome: attempt.outcome,
        tokens: attempt.tokens,
        swatch: swatchOf(phase),
      };
    }),
  );
  drafts.sort((left, right) => left.startMs - right.startMs || left.attempt - right.attempt);

  const maxLanes = Math.max(1, timeline.concurrency);
  const laneEnds: Array<number> = [];
  const bars = drafts.map((draft): TimelineBar => {
    let lane = laneEnds.findIndex((end) => end <= draft.startMs);
    if (lane === -1 && laneEnds.length < maxLanes) lane = laneEnds.length;
    if (lane === -1) lane = laneEnds.indexOf(Math.min(...laneEnds));
    laneEnds[lane] = Math.max(laneEnds[lane] ?? 0, draft.endMs);
    return { ...draft, lane };
  });

  const byPhase = new Map<string, TimelineTokens>();
  const byModel = new Map<string, TimelineTokens>();
  for (const name of phaseNames) byPhase.set(name, { total: 0, unknown: false });
  for (const bar of bars) {
    addTokens(byPhase, bar.phase, bar.tokens);
    addTokens(byModel, bar.model ?? UNKNOWN_MODEL, bar.tokens);
  }

  const originMs = Math.min(runStart, ...bars.map((bar) => bar.startMs));
  const endMs = Math.max(runEnd, ...bars.map((bar) => bar.endMs));
  const longest = bars.reduce<TimelineBar | null>(
    (best, bar) => (best === null || bar.durationMs > best.durationMs ? bar : best),
    null,
  );

  return {
    bars,
    laneCount: laneEnds.length,
    originMs,
    spanMs: Math.max(1, endMs - originMs),
    legend: phaseNames.map((phase) => ({ phase, swatch: swatchOf(phase) })),
    wallMs: Math.max(0, runEnd - runStart),
    longest: longest === null ? null : { label: longest.label, durationMs: longest.durationMs },
    tokensByPhase: [...byPhase].map(([phase, tokens]) => ({ phase, ...tokens })),
    tokensByModel: [...byModel]
      .map(([model, tokens]) => ({ model, ...tokens }))
      .toSorted((left, right) => right.total - left.total || left.model.localeCompare(right.model)),
  };
}

export function formatDuration(ms: number): string {
  if (ms < 1_000) return `${Math.round(ms)}ms`;
  const tenths = Math.round(ms / 100) / 10;
  if (tenths < 60) return `${tenths.toFixed(1)}s`;
  const seconds = Math.round(ms / 1_000);
  if (seconds < 3_600) return `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
  return `${Math.floor(seconds / 3_600)}h ${Math.floor((seconds % 3_600) / 60)}m`;
}

export function formatTokens(tokens: TimelineTokens): string {
  if (tokens.unknown && tokens.total === 0) return "unknown";
  return `${tokens.total.toLocaleString("en-US")}${tokens.unknown ? "+" : ""}`;
}
