/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef, WorkflowRunsAbout } from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import { AsyncResult } from "effect/reactivity";
import { useState } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Sheet, SheetHeader, SheetPopup, SheetTitle } from "~/components/ui/sheet";
import { usePrimaryEnvironmentId } from "~/state/environments";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { runKey, scriptRunEventsAtomFamily, stopScriptRunAtom } from "./clientAtoms";
import {
  buildScriptRun,
  groupScriptRuns,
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
  const about = useScriptRunsAbout(threadRef.environmentId, threadRef.threadId);
  return <ScriptRunsForThread threadRef={threadRef} about={about} />;
}

/** Nothing renders until the thread has a script run, so a normal thread shows no trace of it. */
function ScriptRunsForThread({
  threadRef,
  about,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly about: WorkflowRunsAbout | null;
}) {
  const [open, setOpen] = useState(false);
  const groups = about === null ? [] : groupScriptRuns(about.runs, about.questions);
  if (groups.length === 0) return null;
  const running = groups.filter((group) => group.script.endedAt === null).length;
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
          <div className="flex min-h-0 flex-col gap-4 overflow-y-auto px-6 pb-6">
            {groups.map((group) => (
              <ScriptRunCard key={group.script.runId} threadRef={threadRef} group={group} />
            ))}
          </div>
        </SheetPopup>
      </Sheet>
    </>
  );
}

function ScriptRunCard({
  threadRef,
  group,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly group: ScriptGroup;
}) {
  const { script } = group;
  const events = Option.getOrUndefined(
    AsyncResult.value(
      useAtomValue(scriptRunEventsAtomFamily(runKey(threadRef.threadId, script.runId))),
    ),
  );
  const stop = useAtomSet(stopScriptRunAtom, { mode: "promiseExit" });
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const view = buildScriptRun(group, events);

  const stopScript = async () => {
    setBusy(true);
    setMessage(null);
    const exit = await stop({ threadId: threadRef.threadId, runId: script.runId });
    setBusy(false);
    if (Exit.isFailure(exit)) return setMessage("Could not reach the server.");
    if (exit.value._tag === "Failed") setMessage(exit.value.message);
  };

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
            <ChildRow key={child.key} threadRef={threadRef} child={child} />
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
      {message === null ? null : (
        <p role="status" className="text-sm">
          {message}
        </p>
      )}
      <div className="flex items-center gap-2">
        {view.active ? (
          <Button size="xs" variant="outline" disabled={busy} onClick={() => void stopScript()}>
            Stop
          </Button>
        ) : null}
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
}: {
  readonly threadRef: ScopedThreadRef;
  readonly child: ScriptChildView;
}) {
  const label = (
    <>
      <span className="min-w-0 flex-1 truncate">{child.label}</span>
      <Badge size="sm" variant={STATE_VARIANT[child.state]}>
        {child.state}
      </Badge>
    </>
  );
  return (
    <div className="flex flex-col gap-0.5">
      <div className="flex items-center gap-2">
        {child.threadId === null ? (
          label
        ) : (
          <Link
            className="flex min-w-0 flex-1 items-center gap-2 underline"
            to="/$environmentId/$threadId"
            params={{ environmentId: threadRef.environmentId, threadId: child.threadId }}
          >
            {label}
          </Link>
        )}
      </div>
      {child.detail === null ? null : (
        <span className="text-xs text-muted-foreground">{child.detail}</span>
      )}
    </div>
  );
}
