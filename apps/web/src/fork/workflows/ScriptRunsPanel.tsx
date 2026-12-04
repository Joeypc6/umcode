/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import {
  AuthOrchestrationOperateScope,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import { Link, useNavigate } from "@tanstack/react-router";
import * as Exit from "effect/Exit";
import { use, useEffect, useState, useSyncExternalStore } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { requestConfirmDialog } from "~/confirmDialog";
import { SideThreadsOpenContext, useSideThreadTrigger } from "~/hooks/useSideThreadTrigger";
import { openSideThread } from "~/lib/sideChatPane";
import { serverEnvironment } from "~/state/server";
import { useEnvironmentScope } from "~/state/session";
import { useAtomCommand } from "~/state/use-atom-command";
import { buildThreadRouteParams } from "~/threadRoutes";
import type { CardState, ScriptSheet, SheetState, SheetTarget } from "./client";
import {
  createThreadSheet,
  scriptPauseAtom,
  scriptResumeAtom,
  scriptSteerAtom,
} from "./clientAtoms";
import { FlowView } from "./FlowView";
import { TimelineView, type SteerOutcome, type SteerRequest } from "./TimelineView";
import {
  buildScriptRun,
  groupScriptRuns,
  isLiveScript,
  type ChildState,
  type ScriptChildView,
  type ScriptGroup,
} from "./tree";
import { useScriptRunsAbout } from "./useScriptRunsAbout";

const STATE_VARIANT: Record<ChildState, "info" | "warning" | "success" | "error"> = {
  running: "info",
  paused: "warning",
  completed: "success",
  failed: "error",
};

const COUNT_ORDER: ReadonlyArray<ChildState> = ["running", "paused", "completed", "failed"];

type ScriptsView = "list" | "flow" | "timeline";

const VIEW_KEY = "umcode:orch:scripts-view";
const VIEWS: ReadonlyArray<{ readonly id: ScriptsView; readonly label: string }> = [
  { id: "list", label: "List" },
  { id: "flow", label: "Flow" },
  { id: "timeline", label: "Timeline" },
];

const readView = (): ScriptsView => {
  try {
    const stored = localStorage.getItem(VIEW_KEY);
    return stored === "flow" || stored === "timeline" ? stored : "list";
  } catch {
    return "list";
  }
};

const writeView = (view: ScriptsView) => {
  try {
    localStorage.setItem(VIEW_KEY, view);
  } catch {
    // a blocked store only loses the remembered choice
  }
};

const tokens = (value: number) => value.toLocaleString("en-US");

export interface ScriptRunsSummary {
  readonly groups: ReadonlyArray<ScriptGroup>;
  readonly running: number;
  readonly refreshParents: () => void;
}

/** The thread's scripts and how many are running, for the tab's badge and its list. */
export function useScriptRunsSummary(threadRef: ScopedThreadRef): ScriptRunsSummary {
  const source = useScriptRunsAbout(threadRef.environmentId, threadRef.threadId);
  const groups = groupScriptRuns(
    source.about?.runs ?? [],
    source.about?.questions ?? [],
    source.parents ?? [],
  );
  return {
    groups,
    running: groups.filter((group) => isLiveScript(group)).length,
    refreshParents: source.refreshParents,
  };
}

/** The Scripts tab's body. Its one stream lives while it is mounted, so leaving the tab ends it. */
export function ScriptRunsList({
  threadRef,
  scripts,
  onNavigate,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly scripts: ScriptRunsSummary;
  readonly onNavigate?: () => void;
}) {
  if (scripts.groups.length === 0) {
    return <p className="text-sm text-muted-foreground">No scripts have run in this thread.</p>;
  }
  return (
    <ScriptSheetBody
      threadRef={threadRef}
      groups={scripts.groups}
      refreshParents={scripts.refreshParents}
      onClose={onNavigate ?? noop}
    />
  );
}

const noop = () => undefined;

const NO_SUBSCRIBE = () => () => undefined;
const NO_STATE: SheetState = { cards: new Map(), notice: null };
const noState = () => NO_STATE;

// The sheet exists only while its body is mounted, so leaving the tab ends the thread's one stream.
function useScriptSheet(
  threadId: string,
  targets: ReadonlyArray<SheetTarget>,
  refreshParents: () => void,
  timelineWanted: boolean,
): SheetState {
  const [sheet] = useState<ScriptSheet | null>(() => createThreadSheet(threadId, refreshParents));
  const state = useSyncExternalStore(
    sheet?.subscribe ?? NO_SUBSCRIBE,
    sheet?.getSnapshot ?? noState,
  );
  const targetsKey = JSON.stringify(targets);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- the sheet reads and streams outside React, so it is told which runs the list holds now
  useEffect(() => {
    sheet?.setTargets(JSON.parse(targetsKey) as ReadonlyArray<SheetTarget>);
  }, [sheet, targetsKey]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- the sheet reads timelines outside React, so it is told whether a view needs them
  useEffect(() => {
    sheet?.setTimelineWanted(timelineWanted);
  }, [sheet, timelineWanted]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- closing releases the sheet's thread stream and read fibers, which live outside React until unmount
  useEffect(() => () => sheet?.close(), [sheet]);
  return state;
}

function ScriptSheetBody({
  threadRef,
  groups,
  refreshParents,
  onClose,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly groups: ReadonlyArray<ScriptGroup>;
  readonly refreshParents: () => void;
  readonly onClose: () => void;
}) {
  const [mode, setMode] = useState<ScriptsView>(readView);
  const [picked, setPicked] = useState<string | null>(null);
  const state = useScriptSheet(
    threadRef.threadId,
    groups.map((group) => ({ runId: group.script.runId, active: isLiveScript(group) })),
    refreshParents,
    mode !== "list",
  );
  const selected =
    groups.find((group) => group.script.runId === picked) ??
    groups.find((group) => isLiveScript(group, state.cards.get(group.script.runId)?.events)) ??
    groups[0]!;
  const shown = mode === "list" ? groups : [selected];
  return (
    <div className="flex min-h-0 flex-col gap-4">
      <div className="flex flex-wrap items-center gap-2">
        <div role="group" aria-label="Scripts view" className="flex gap-1">
          {VIEWS.map((entry) => (
            <Button
              key={entry.id}
              size="xs"
              variant={mode === entry.id ? "default" : "outline"}
              aria-pressed={mode === entry.id}
              onClick={() => {
                setMode(entry.id);
                writeView(entry.id);
              }}
            >
              {entry.label}
            </Button>
          ))}
        </div>
        {mode === "list" || groups.length < 2 ? null : (
          <select
            aria-label="Script run"
            className="min-w-0 rounded-md border bg-background px-2 py-1 text-xs"
            value={selected.script.runId}
            onChange={(event) => setPicked(event.target.value)}
          >
            {groups.map((group) => (
              <option key={group.script.runId} value={group.script.runId}>
                {group.script.title}
              </option>
            ))}
          </select>
        )}
      </div>
      {state.notice === null ? null : (
        <p role="status" className="text-sm text-muted-foreground">
          {state.notice}
        </p>
      )}
      {shown.map((group) => (
        <ScriptRunCard
          key={group.script.runId}
          threadRef={threadRef}
          group={group}
          card={state.cards.get(group.script.runId)}
          mode={mode}
          onClose={onClose}
        />
      ))}
    </div>
  );
}

function ScriptRunCard({
  threadRef,
  group,
  card,
  mode,
  onClose,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly group: ScriptGroup;
  readonly card: CardState | undefined;
  readonly mode: ScriptsView;
  readonly onClose: () => void;
}) {
  const view = buildScriptRun(group, card?.events);
  const { script } = view;
  const canOperate = useEnvironmentScope(threadRef.environmentId, AuthOrchestrationOperateScope);
  const pause = useAtomSet(scriptPauseAtom, { mode: "promiseExit" });
  const resume = useAtomSet(scriptResumeAtom, { mode: "promiseExit" });
  const steer = useAtomSet(scriptSteerAtom, { mode: "promiseExit" });
  const canCancel = useAtomValue(
    serverEnvironment.cancelWorkflowRun.permissionAtom(threadRef.environmentId),
  );
  const cancel = useAtomCommand(serverEnvironment.cancelWorkflowRun, { label: "workflow cancel" });
  const [override, setOverride] = useState<{ events: unknown; paused: boolean } | null>(null);
  const [busy, setBusy] = useState(false);
  const [actionNotice, setActionNotice] = useState<string | null>(null);
  const job = card?.events?.job;
  const paused = override?.events === card?.events ? override?.paused : job?.paused;
  const held = job?.held;
  const heldTotal = (held?.paused ?? 0) + (held?.capacity ?? 0);
  const togglePause = async () => {
    setBusy(true);
    setActionNotice(null);
    const exit = await (paused === true ? resume : pause)({
      threadId: threadRef.threadId,
      runId: script.runId,
    });
    setBusy(false);
    if (Exit.isFailure(exit)) return setActionNotice("Could not reach the server.");
    const result = exit.value;
    if (result._tag === "Done") setOverride({ events: card?.events, paused: result.value.paused });
    else setActionNotice(result._tag === "Failed" ? result.message : "The run changed; try again.");
  };
  const stopRun = async () => {
    if (busy) return;
    setBusy(true);
    setActionNotice(null);
    const confirmed = await (requestConfirmDialog(
      `Stop ${script.title}? Its agents stop and the run cannot be resumed.`,
      { variant: "destructive" },
    ) ?? Promise.resolve(false));
    if (!confirmed) return setBusy(false);
    const result = await cancel({
      environmentId: threadRef.environmentId,
      input: { runId: script.runId },
    });
    setBusy(false);
    if (result._tag === "Failure") setActionNotice("Could not stop the run.");
  };
  const onSteer = async (request: SteerRequest): Promise<SteerOutcome> => {
    const exit = await steer({ threadId: threadRef.threadId, runId: script.runId, ...request });
    return Exit.isFailure(exit)
      ? { _tag: "Failed", message: "Could not reach the server." }
      : exit.value;
  };

  const budget = view.budget;
  return (
    <section
      className="flex flex-col gap-2 rounded-md border p-3 text-sm"
      aria-label={`Script ${script.title}`}
    >
      <div className="flex items-center gap-2">
        <span className="min-w-0 flex-1 truncate font-medium">{script.title}</span>
        {paused === true && view.active ? (
          <Badge size="sm" variant="warning">
            Paused
          </Badge>
        ) : null}
        <Badge variant={script.status === "completed" ? "success" : view.active ? "info" : "error"}>
          {script.status}
        </Badge>
        {view.active && canOperate && card?.events !== undefined ? (
          <Button size="xs" variant="outline" disabled={busy} onClick={() => void togglePause()}>
            {paused === true ? "Resume" : "Pause"}
          </Button>
        ) : null}
        {view.active && canCancel ? (
          <Button
            size="xs"
            variant="ghost-destructive"
            disabled={busy}
            onClick={() => void stopRun()}
          >
            Stop
          </Button>
        ) : null}
      </div>
      {heldTotal === 0 || !view.active ? null : (
        <p>
          <Badge size="sm" variant="warning">
            {`Held (paused: ${held?.paused ?? 0}, capacity: ${held?.capacity ?? 0})`}
          </Badge>
        </p>
      )}
      {actionNotice === null ? null : (
        <p role="status" className="text-sm">
          {actionNotice}
        </p>
      )}
      <p className="text-muted-foreground">
        {COUNT_ORDER.filter((state) => view.counts[state] > 0)
          .map((state) => `${view.counts[state]} ${state}`)
          .join(" · ") || "No agents yet"}
      </p>
      {budget === null ? null : (
        <p className="text-muted-foreground">
          {tokens(budget.spent)}
          {budget.total === null ? "" : ` / ${tokens(budget.total)}`} tokens
          {budget.usageUnknown ? " (usage unknown for some agents)" : ""}
        </p>
      )}
      {mode === "list" ? (
        <>
          {view.phases.map((phase) => (
            <div
              key={phase.phase}
              className="flex flex-col gap-1"
              role="group"
              aria-label={phase.phase}
            >
              <h4 className="text-xs font-medium text-muted-foreground">{phase.phase}</h4>
              {phase.children.map((child) => (
                <ChildRow key={child.key} threadRef={threadRef} child={child} onClose={onClose} />
              ))}
            </div>
          ))}
          {view.logs.length === 0 ? null : (
            <ol
              className="flex max-h-40 flex-col gap-0.5 overflow-y-auto font-mono text-xs"
              aria-label="Log"
            >
              {view.logs.map((line) => (
                <li key={line.key} className="break-words">
                  {line.phase === null ? "" : `[${line.phase}] `}
                  {line.text}
                </li>
              ))}
            </ol>
          )}
        </>
      ) : card?.timeline === undefined ? (
        <p className="text-muted-foreground">Loading the timeline.</p>
      ) : mode === "flow" ? (
        <FlowView timeline={card.timeline} />
      ) : (
        <TimelineView timeline={card.timeline} threadRef={threadRef} onSteer={onSteer} />
      )}
      {card?.notice == null ? null : (
        <p role="status" className="text-sm">
          {card.notice}
        </p>
      )}
      <div className="flex items-center gap-2">
        <Link
          className="text-sm underline"
          to="/workflows"
          search={{ env: threadRef.environmentId, run: script.runId }}
        >
          Open in Workflows
        </Link>
      </div>
    </section>
  );
}

function ChildRow({
  threadRef,
  child,
  onClose,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly child: ScriptChildView;
  readonly onClose: () => void;
}) {
  const trigger = useSideThreadTrigger();
  const canOpen = use(SideThreadsOpenContext);
  const navigate = useNavigate();
  const label = (
    <>
      <span className="min-w-0 flex-1 truncate">{child.label}</span>
      {child.model === null ? null : (
        <span className="shrink-0 text-xs text-muted-foreground">{child.model}</span>
      )}
      {child.holdReason === null ? null : (
        <Badge size="sm" variant="warning">
          {`Held (${child.holdReason})`}
        </Badge>
      )}
      <Badge size="sm" variant={STATE_VARIANT[child.state]}>
        {child.state}
      </Badge>
    </>
  );
  const childThreadId = child.threadId as ThreadId | null;
  const open = (intent: SideThreadOpenIntent) => {
    if (childThreadId === null) return;
    onClose();
    openSideThread({
      threadRef: scopeThreadRef(threadRef.environmentId, childThreadId),
      panelRef: threadRef,
      intent,
      navigate: (target) =>
        void navigate({ to: "/$environmentId/$threadId", params: buildThreadRouteParams(target) }),
    });
  };
  return (
    <div className="flex flex-col gap-0.5">
      <div className="flex items-center gap-2">
        {childThreadId === null || !canOpen ? (
          label
        ) : (
          <button
            type="button"
            className="flex min-w-0 flex-1 items-center gap-2 text-left underline"
            {...trigger(open)}
          >
            {label}
          </button>
        )}
      </div>
      {child.detail === null ? null : (
        <span className="text-xs text-muted-foreground">{child.detail}</span>
      )}
    </div>
  );
}
