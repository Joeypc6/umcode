/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import {
  AuthOrchestrationOperateScope,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";
import { use, useEffect, useState } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import { Textarea } from "~/components/ui/textarea";
import { SideThreadsOpenContext, useSideThreadTrigger } from "~/hooks/useSideThreadTrigger";
import { openSideThread } from "~/lib/sideChatPane";
import { useEnvironmentScope } from "~/state/session";
import { buildThreadRouteParams } from "~/threadRoutes";
import type { Mutated } from "../orchestration/client";
import { buildTimelineLayout, formatDuration, formatTokens, type TimelineBar } from "./timeline";
import type { ScriptSteerResponse, ScriptTimeline } from "./wire";

const LANE_PX = 28;
const STEER_MIN_REM = 6.5;

const OUTCOME_VARIANT = {
  completed: "success",
  reused: "info",
  held: "warning",
  failed: "error",
  refused: "error",
} as const;

export type SteerOutcome = Mutated<ScriptSteerResponse>;

const steerNotice = (outcome: SteerOutcome): { text: string; failed: boolean } => {
  if (outcome._tag === "Failed") return { text: outcome.message, failed: true };
  if (outcome._tag === "Stale") return { text: "The run changed; try again.", failed: true };
  const { state, error, message } = outcome.value;
  switch (state) {
    case "steered":
      return { text: "Steered: the worker took your text into its current turn.", failed: false };
    case "queued":
      return {
        text: "Queued to steer or follow up when the worker accepts input.",
        failed: false,
      };
    case "started_followup":
      return {
        text: "The worker's turn had just ended; your text started a follow-up turn.",
        failed: false,
      };
    case "pending":
      return { text: "Sent; the worker has not taken it yet.", failed: false };
    case "rejected":
      return { text: `Rejected: ${error ?? message}`, failed: true };
  }
};

/** A clock for running bars that ticks once a second, and only while something is running. */
function useNow(live: boolean): number {
  const [now, setNow] = useState(() => Date.now());
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- a timer is an external system; running bars grow with the clock
  useEffect(() => {
    if (!live) return;
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, [live]);
  return now;
}

function SteerPopover({
  label,
  onSteer,
}: {
  readonly label: string;
  readonly onSteer: (label: string, text: string) => Promise<SteerOutcome>;
}) {
  const [text, setText] = useState("");
  const [sending, setSending] = useState(false);
  const [notice, setNotice] = useState<{ text: string; failed: boolean } | null>(null);
  const send = async () => {
    const trimmed = text.trim();
    if (trimmed === "" || sending) return;
    setSending(true);
    const outcome = await onSteer(label, trimmed);
    setSending(false);
    const result = steerNotice(outcome);
    setNotice(result);
    if (!result.failed) setText("");
  };
  return (
    <Popover>
      <PopoverTrigger render={<Button size="xs" variant="outline" aria-label={`Steer ${label}`} />}>
        Steer
      </PopoverTrigger>
      <PopoverPopup width="md" align="end">
        <form
          className="flex flex-col gap-2"
          onSubmit={(event) => {
            event.preventDefault();
            void send();
          }}
        >
          <Textarea
            aria-label={`Steer ${label} with`}
            value={text}
            onChange={(event) => setText(event.target.value)}
            placeholder="Tell this worker what to do differently"
          />
          <div className="flex items-center gap-2">
            <Button type="submit" size="xs" disabled={sending || text.trim() === ""}>
              Send
            </Button>
            {notice === null ? null : (
              <p
                role="status"
                className={notice.failed ? "text-xs text-destructive-foreground" : "text-xs"}
              >
                {notice.text}
              </p>
            )}
          </div>
        </form>
      </PopoverPopup>
    </Popover>
  );
}

function Bar({
  bar,
  layout,
  threadRef,
  steerable,
  onSteer,
}: {
  readonly bar: TimelineBar;
  readonly layout: { readonly originMs: number; readonly spanMs: number };
  readonly threadRef: ScopedThreadRef;
  readonly steerable: boolean;
  readonly onSteer: (label: string, text: string) => Promise<SteerOutcome>;
}) {
  const trigger = useSideThreadTrigger();
  const canOpen = use(SideThreadsOpenContext);
  const navigate = useNavigate();
  const model = bar.model ?? "unknown model";
  const summary = `${bar.label} · ${model} · ${formatDuration(bar.durationMs)}`;
  const outcome = bar.outcome === null ? "running" : bar.outcome;
  const threadId = bar.threadId as ThreadId | null;
  const open = (intent: SideThreadOpenIntent) => {
    if (threadId === null) return;
    openSideThread({
      threadRef: scopeThreadRef(threadRef.environmentId, threadId),
      panelRef: threadRef,
      intent,
      navigate: (target) =>
        void navigate({ to: "/$environmentId/$threadId", params: buildThreadRouteParams(target) }),
    });
  };
  const left = ((bar.startMs - layout.originMs) / layout.spanMs) * 100;
  const width = (bar.durationMs / layout.spanMs) * 100;
  const body = (
    <>
      <span className="min-w-0 flex-1 truncate">{summary}</span>
      <Badge
        size="sm"
        variant={bar.outcome === null ? "info" : OUTCOME_VARIANT[bar.outcome]}
        className="shrink-0"
      >
        {outcome}
      </Badge>
    </>
  );
  return (
    <div
      className={`absolute flex h-6 min-w-1 items-center gap-1 overflow-hidden rounded-sm border px-1 text-xs ${bar.swatch}`}
      style={{
        top: bar.lane * LANE_PX,
        left: steerable ? `min(${left}%, calc(100% - ${STEER_MIN_REM}rem))` : `${left}%`,
        width: `${width}%`,
        minWidth: steerable ? `${STEER_MIN_REM}rem` : undefined,
      }}
    >
      {threadId === null || !canOpen ? (
        <span
          className="flex min-w-0 flex-1 items-center gap-1"
          role="img"
          aria-label={`${summary}, ${outcome}`}
        >
          {body}
        </span>
      ) : (
        <button
          type="button"
          className="flex min-w-0 flex-1 items-center gap-1 text-left"
          aria-label={`${summary}, ${outcome}`}
          {...trigger(open)}
        >
          {body}
        </button>
      )}
      {steerable ? <SteerPopover label={bar.label} onSteer={onSteer} /> : null}
    </div>
  );
}

const tokenChips = (
  title: string,
  rows: ReadonlyArray<{ readonly name: string; readonly total: number; readonly unknown: boolean }>,
) => (
  <div className="flex flex-wrap items-center gap-1" role="group" aria-label={title}>
    <span className="text-muted-foreground">{title}</span>
    {rows.map((row) => (
      <Badge
        key={row.name}
        size="sm"
        variant="outline"
        title={row.unknown ? "Usage unknown for some workers" : undefined}
      >
        {row.name} {formatTokens(row)}
      </Badge>
    ))}
  </div>
);

export function TimelineView({
  timeline,
  threadRef,
  onSteer,
}: {
  readonly timeline: ScriptTimeline;
  readonly threadRef: ScopedThreadRef;
  readonly onSteer: (label: string, text: string) => Promise<SteerOutcome>;
}) {
  const canOperate = useEnvironmentScope(threadRef.environmentId, AuthOrchestrationOperateScope);
  const live = timeline.endedAt === null;
  const now = useNow(live);
  const layout = buildTimelineLayout(timeline, now);
  return (
    <div className="flex flex-col gap-3 text-sm" aria-label="Script timeline" role="group">
      <div className="flex flex-col gap-1 text-xs">
        <p>
          <span className="text-muted-foreground">Wall time</span> {formatDuration(layout.wallMs)}
          {layout.longest === null ? null : (
            <>
              {" · "}
              <span className="text-muted-foreground">Longest</span> {layout.longest.label} (
              {formatDuration(layout.longest.durationMs)})
            </>
          )}
        </p>
        {tokenChips(
          "Tokens by phase",
          layout.tokensByPhase.map((row) => ({ ...row, name: row.phase })),
        )}
        {tokenChips(
          "Tokens by model",
          layout.tokensByModel.map((row) => ({ ...row, name: row.model })),
        )}
      </div>
      {layout.bars.length === 0 ? (
        <p className="text-muted-foreground">No workers have started yet.</p>
      ) : (
        <>
          <div className="overflow-x-auto">
            <div className="relative min-w-[28rem]" style={{ height: layout.laneCount * LANE_PX }}>
              {layout.bars.map((bar) => (
                <Bar
                  key={bar.key}
                  bar={bar}
                  layout={layout}
                  threadRef={threadRef}
                  steerable={canOperate && bar.outcome === null}
                  onSteer={onSteer}
                />
              ))}
            </div>
            <div className="flex justify-between text-2xs text-muted-foreground">
              <span>0s</span>
              <span>{formatDuration(layout.spanMs)}</span>
            </div>
          </div>
          <ul className="flex flex-wrap gap-2 text-xs" aria-label="Phases">
            {layout.legend.map((entry) => (
              <li key={entry.phase} className="flex items-center gap-1">
                <span className={`size-2.5 rounded-sm border ${entry.swatch}`} aria-hidden />
                {entry.phase}
              </li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}
