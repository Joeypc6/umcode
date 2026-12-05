/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import { useNavigate } from "@tanstack/react-router";
import type { ScopedThreadRef } from "@t3tools/contracts";
import { lazy, Suspense, useEffect, useRef } from "react";

import { PersistentThreadTerminalPanel } from "~/components/PersistentThreadTerminals";
import { useThreadTerminalActions } from "~/components/terminal/useThreadTerminalActions";
import { Button } from "~/components/ui/button";
import { focusTerminal } from "~/lib/terminalFocus";
import { selectThreadRightPanelState, useRightPanelStore } from "~/rightPanelStore";
import { primaryServerKeybindingsAtom } from "~/state/server";
import { useQuietThreadShell } from "~/state/entities";
import { buildThreadRouteParams } from "~/threadRoutes";
import { MAX_TERMINALS_PER_GROUP } from "~/types";

const DiffPanel = lazy(() => import("~/components/DiffPanel"));

const noop = () => undefined;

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
          onClick={() =>
            void navigate({
              to: "/$environmentId/$threadId",
              params: buildThreadRouteParams(threadRef),
            })
          }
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

/** Shows the thread's terminal; a command runs in a new terminal as the drawer opens. */
export function WorkspaceTerminalDrawer({
  threadRef,
  command,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly command: string | null;
}) {
  const actions = useThreadTerminalActions(threadRef);
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const panel = useRightPanelStore((state) =>
    selectThreadRightPanelState(state.byThreadKey, threadRef),
  );
  const surface =
    panel.surfaces.find(
      (entry) => entry.id === panel.activeSurfaceId && entry.kind === "terminal",
    ) ?? panel.surfaces.findLast((entry) => entry.kind === "terminal");
  const terminalSurface = surface?.kind === "terminal" ? surface : undefined;
  const started = useRef(false);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- opens the PTY session and types the command on the server when the drawer mounts
  useEffect(() => {
    if (started.current) return;
    started.current = true;
    if (command === null && terminalSurface !== undefined) return;
    const launched = actions.launchTerminal({
      place: (terminalId) => useRightPanelStore.getState().openTerminal(threadRef, terminalId),
    });
    if (!launched) return;
    focusTerminal(threadRef, launched.terminalId);
    if (command === null) return;
    void launched.result.then((opened) => {
      if (opened._tag === "Failure") return;
      void actions.writeToTerminal(launched.terminalId, `${command}\r`);
    });
  }, [actions, command, terminalSurface, threadRef]);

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

  if (terminalSurface === undefined) {
    return (
      <div className="flex min-h-0 flex-1 items-center justify-center p-4 text-xs text-muted-foreground">
        {actions.canWrite() ? "Starting terminal…" : "Terminal access is not available."}
      </div>
    );
  }

  return (
    <div data-umcode-workspace-terminal className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <PersistentThreadTerminalPanel
        visible
        threadRef={threadRef}
        surface={terminalSurface}
        launchContext={null}
        keybindings={keybindings}
        onAddTerminalContext={noop}
        onSplitTerminal={() => split("horizontal")}
        onSplitTerminalVertical={() => split("vertical")}
        onNewTerminal={() => split("horizontal")}
        onActiveTerminalChange={(terminalId) => {
          useRightPanelStore.getState().activateTerminal(threadRef, terminalSurface.id, terminalId);
          focusTerminal(threadRef, terminalId);
        }}
        onCloseTerminal={closeTerminal}
      />
    </div>
  );
}
