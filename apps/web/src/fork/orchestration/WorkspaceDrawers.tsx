/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import { useNavigate } from "@tanstack/react-router";
import { scopeProjectRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import { AuthTerminalOperateScope, type ScopedThreadRef } from "@t3tools/contracts";
import { lazy, Suspense, useEffect, useRef, useState } from "react";

import { PersistentThreadTerminalPanel } from "~/components/PersistentThreadTerminals";
import { useThreadTerminalActions } from "~/components/terminal/useThreadTerminalActions";
import { Button } from "~/components/ui/button";
import { useComposerDraftStore } from "~/composerDraftStore";
import type { TerminalContextSelection } from "~/lib/terminalContext";
import { focusTerminal } from "~/lib/terminalFocus";
import { cn, randomUUID } from "~/lib/utils";
import { selectThreadRightPanelState, useRightPanelStore } from "~/rightPanelStore";
import { useProject, useQuietThreadShell } from "~/state/entities";
import { primaryServerKeybindingsAtom } from "~/state/server";
import { useEnvironmentScope } from "~/state/session";
import { buildThreadRouteParams } from "~/threadRoutes";
import { MAX_TERMINALS_PER_GROUP } from "~/types";
import { requestDiffHandoff } from "./deckState";

const DiffPanel = lazy(() => import("~/components/DiffPanel"));

/** DiffPanel reads the route thread, so another agent's diff opens that agent first. */
export function WorkspaceDiffDrawer({
  shown,
  threadRef,
}: {
  readonly shown: ScopedThreadRef;
  readonly threadRef: ScopedThreadRef;
}) {
  const navigate = useNavigate();
  const shell = useQuietThreadShell(threadRef);
  if (threadRef.threadId !== shown.threadId || threadRef.environmentId !== shown.environmentId) {
    return (
      <div className="flex min-h-0 flex-1 flex-col items-start gap-3 p-4 text-xs text-muted-foreground">
        <p>Diffs open for the agent you are viewing.</p>
        <Button
          size="xs"
          variant="outline"
          onClick={() => {
            requestDiffHandoff(threadKey(threadRef));
            void navigate({
              to: "/$environmentId/$threadId",
              params: buildThreadRouteParams(threadRef),
            });
          }}
        >
          Open {shell?.title ?? "this agent"} to view its diff
        </Button>
      </div>
    );
  }
  return (
    <div data-umcode-workspace-diff className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <Suspense fallback={null}>
        <DiffPanel
          key={`${threadRef.environmentId}:${threadRef.threadId}`}
          mode="embedded"
          composerDraftTarget={threadRef}
          workspaceMutationId={null}
          visible
        />
      </Suspense>
    </div>
  );
}

/** Shows the thread's terminals; a command runs in a new terminal as the drawer opens. */
export function WorkspaceTerminalDrawer({
  threadRef,
  command,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly command: string | null;
}) {
  const actions = useThreadTerminalActions(threadRef);
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const canOperate = useEnvironmentScope(threadRef.environmentId, AuthTerminalOperateScope);
  const shell = useQuietThreadShell(threadRef);
  const project = useProject(shell ? scopeProjectRef(shell.environmentId, shell.projectId) : null);
  const panel = useRightPanelStore((state) =>
    selectThreadRightPanelState(state.byThreadKey, threadRef),
  );
  const terminalSurfaces = panel.surfaces.filter((entry) => entry.kind === "terminal");
  const terminalSurface =
    terminalSurfaces.find((entry) => entry.id === panel.activeSurfaceId) ?? terminalSurfaces.at(-1);
  const hasTerminal = terminalSurface !== undefined;
  const canLaunch = canOperate && project !== null;
  const [autoStarted, setAutoStarted] = useState(false);
  // StrictMode replays the effect before setAutoStarted lands, so the latch must be synchronous.
  const autoStartedRef = useRef(false);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- opens the PTY session and types the command on the server once launching is possible
  useEffect(() => {
    if (autoStartedRef.current || !canLaunch) return;
    if (command === null && hasTerminal) {
      autoStartedRef.current = true;
      // oxlint-disable-next-line react/set-state-in-effect -- latches that this drawer already had its terminal
      setAutoStarted(true);
      return;
    }
    const launched = actions.launchTerminal({
      place: (terminalId) => useRightPanelStore.getState().openTerminal(threadRef, terminalId),
    });
    if (!launched) return;
    autoStartedRef.current = true;
    setAutoStarted(true);
    focusTerminal(threadRef, launched.terminalId);
    if (command === null) return;
    void launched.result.then((opened) => {
      if (opened._tag === "Failure") return;
      void actions.writeToTerminal(launched.terminalId, `${command}\r`);
    });
  }, [actions, canLaunch, command, hasTerminal, threadRef]);

  const openTerminal = () => {
    const launched = actions.launchTerminal({
      place: (terminalId) => useRightPanelStore.getState().openTerminal(threadRef, terminalId),
    });
    if (!launched) return;
    focusTerminal(threadRef, launched.terminalId);
    void launched.result;
  };

  const split = (direction: "horizontal" | "vertical") => {
    if (
      terminalSurface === undefined ||
      terminalSurface.terminalIds.length >= MAX_TERMINALS_PER_GROUP
    ) {
      return;
    }
    const launched = actions.launchTerminal({
      place: (terminalId) =>
        useRightPanelStore
          .getState()
          .splitTerminal(threadRef, terminalSurface.id, terminalId, direction),
    });
    if (launched) focusTerminal(threadRef, launched.terminalId);
  };

  const closeTerminal = (terminalId: string) => {
    if (terminalSurface === undefined || !actions.canWrite()) return;
    actions.closeTerminalSession(terminalId, threadRef);
    useRightPanelStore.getState().closeTerminal(threadRef, terminalSurface.id, terminalId);
  };

  const addTerminalContext = (selection: TerminalContextSelection) =>
    useComposerDraftStore.getState().addTerminalContexts(threadRef, [
      {
        id: randomUUID(),
        threadId: threadRef.threadId,
        createdAt: new Date().toISOString(),
        ...selection,
      },
    ]);

  if (terminalSurface === undefined) {
    return (
      <div className="flex min-h-0 flex-1 flex-col items-center justify-center gap-3 p-4 text-xs text-muted-foreground">
        {!canOperate ? (
          <p>Terminal access is not available.</p>
        ) : project === null ? (
          <p>This agent has no project folder to open a terminal in.</p>
        ) : autoStarted ? (
          <Button size="xs" variant="outline" onClick={openTerminal}>
            Open Terminal
          </Button>
        ) : (
          <p>Starting terminal…</p>
        )}
      </div>
    );
  }

  return (
    <div data-umcode-workspace-terminal className="flex min-h-0 flex-1 flex-col overflow-hidden">
      {terminalSurfaces.length > 1 ? (
        <div
          role="group"
          aria-label="Terminal groups"
          className="flex shrink-0 items-center gap-1 overflow-x-auto border-b border-border/60 px-2 py-1"
        >
          {terminalSurfaces.map((entry, index) => (
            <button
              key={entry.id}
              type="button"
              aria-pressed={entry.id === terminalSurface.id}
              className={cn(
                "shrink-0 rounded px-2 py-0.5 text-2xs font-medium",
                entry.id === terminalSurface.id
                  ? "bg-secondary text-foreground"
                  : "text-muted-foreground hover:bg-secondary/60",
              )}
              onClick={() => {
                useRightPanelStore.getState().activateSurface(threadRef, entry.id);
                focusTerminal(threadRef, entry.activeTerminalId);
              }}
            >
              Terminal {index + 1}
            </button>
          ))}
        </div>
      ) : null}
      <PersistentThreadTerminalPanel
        key={terminalSurface.id}
        visible
        threadRef={threadRef}
        surface={terminalSurface}
        launchContext={null}
        keybindings={keybindings}
        onAddTerminalContext={addTerminalContext}
        onSplitTerminal={() => split("horizontal")}
        onSplitTerminalVertical={() => split("vertical")}
        onNewTerminal={openTerminal}
        onActiveTerminalChange={(terminalId) => {
          useRightPanelStore.getState().activateTerminal(threadRef, terminalSurface.id, terminalId);
          focusTerminal(threadRef, terminalId);
        }}
        onCloseTerminal={closeTerminal}
      />
    </div>
  );
}
