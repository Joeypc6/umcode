/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import type { ScopedThreadRef, ThreadId } from "@t3tools/contracts";
import { Link, useNavigate } from "@tanstack/react-router";
import { use, useEffect, useState, useSyncExternalStore } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Sheet, SheetHeader, SheetPopup, SheetTitle } from "~/components/ui/sheet";
import { SideThreadsOpenContext, useSideThreadTrigger } from "~/hooks/useSideThreadTrigger";
import { openSideThread } from "~/lib/sideChatPane";
import { usePrimaryEnvironmentId } from "~/state/environments";
import { buildThreadRouteParams, type ThreadRouteTarget } from "~/threadRoutes";
import type { CardState, ScriptSheet, SheetState, SheetTarget } from "./client";
import { createThreadSheet } from "./clientAtoms";
import {
  buildScriptRun,
  groupScriptRuns,
  isLiveScript,
  type ChildState,
  type ScriptChildView,
  type ScriptGroup,
} from "./tree";
import { type ScriptRunsSource, useScriptRunsAbout } from "./useScriptRunsAbout";

const STATE_VARIANT: Record<ChildState, "info" | "warning" | "success" | "error"> = {
  running: "info",
  paused: "warning",
  completed: "success",
  failed: "error",
};

const COUNT_ORDER: ReadonlyArray<ChildState> = ["running", "paused", "completed", "failed"];

const tokens = (value: number) => value.toLocaleString("en-US");

export function ScriptRunsPanel({
  target,
  hidden,
}: {
  readonly target: ThreadRouteTarget | null;
  readonly hidden: boolean;
}) {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  if (hidden || target?.kind !== "server") return null;
  if (target.threadRef.environmentId !== primaryEnvironmentId) return null;
  return <ScriptRunsWithAbout key={threadKey(target.threadRef)} threadRef={target.threadRef} />;
}

function ScriptRunsWithAbout({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const source = useScriptRunsAbout(threadRef.environmentId, threadRef.threadId);
  return <ScriptRunsForThread threadRef={threadRef} source={source} />;
}

/** Nothing renders until the thread has a script run, so a normal thread shows no trace of it. */
function ScriptRunsForThread({
  threadRef,
  source,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly source: ScriptRunsSource;
}) {
  const [open, setOpen] = useState(false);
  const { about, parents } = source;
  const groups = groupScriptRuns(about?.runs ?? [], about?.questions ?? [], parents ?? []);
  if (groups.length === 0) return null;
  const running = groups.filter((group) => isLiveScript(group)).length;
  return (
    <>
      <div className="fixed right-0 top-[calc(50%+2.5rem)] z-30">
        <Button variant="outline" size="sm" onClick={() => setOpen(true)}>
          Scripts {running > 0 ? `${running} running` : groups.length}
        </Button>
      </div>
      <Sheet open={open} onOpenChange={setOpen}>
        <SheetPopup>
          <SheetHeader>
            <SheetTitle>Scripts</SheetTitle>
          </SheetHeader>
          {open ? (
            <ScriptSheetBody
              threadRef={threadRef}
              groups={groups}
              refreshParents={source.refreshParents}
              onClose={() => setOpen(false)}
            />
          ) : null}
        </SheetPopup>
      </Sheet>
    </>
  );
}

const NO_SUBSCRIBE = () => () => undefined;
const NO_STATE: SheetState = { cards: new Map(), notice: null };
const noState = () => NO_STATE;

// The sheet exists only while its body is mounted, so closing it ends the thread's one stream.
function useScriptSheet(
  threadId: string,
  targets: ReadonlyArray<SheetTarget>,
  refreshParents: () => void,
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
  const state = useScriptSheet(
    threadRef.threadId,
    groups.map((group) => ({ runId: group.script.runId, active: isLiveScript(group) })),
    refreshParents,
  );
  return (
    <div className="flex min-h-0 flex-col gap-4 overflow-y-auto px-6 pb-6">
      {state.notice === null ? null : (
        <p role="status" className="text-sm text-muted-foreground">
          {state.notice}
        </p>
      )}
      {groups.map((group) => (
        <ScriptRunCard
          key={group.script.runId}
          threadRef={threadRef}
          group={group}
          card={state.cards.get(group.script.runId)}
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
  onClose,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly group: ScriptGroup;
  readonly card: CardState | undefined;
  readonly onClose: () => void;
}) {
  const view = buildScriptRun(group, card?.events);
  const { script } = view;

  const budget = view.budget;
  return (
    <section
      className="flex flex-col gap-2 rounded-md border p-3 text-sm"
      aria-label={`Script ${script.title}`}
    >
      <div className="flex items-center gap-2">
        <span className="min-w-0 flex-1 truncate font-medium">{script.title}</span>
        <Badge variant={script.status === "completed" ? "success" : view.active ? "info" : "error"}>
          {script.status}
        </Badge>
      </div>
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
