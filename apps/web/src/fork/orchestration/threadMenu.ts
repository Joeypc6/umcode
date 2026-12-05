/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import {
  AuthOrchestrationOperateScope,
  type ContextMenuItem,
  type EnvironmentId,
  isListedThreadLineage,
  type LocalApi,
  type OrchestrationV2AppThreadLineage,
  type ThreadId,
} from "@t3tools/contracts";

import { appAtomRegistry } from "~/rpc/atomRegistry";
import { readPrimaryEnvironmentId } from "~/state/environments";
import { readEnvironmentScope } from "~/state/session";
import { toastManager } from "~/components/ui/toast";
import { modesAtom, setModeNow } from "./clientAtoms";
import type { ModeMutation } from "./client";

export type OrchestrationMenuAction = "umcode:orchestration:on";

export const isOrchestrationMenuAction = (value: unknown): value is OrchestrationMenuAction =>
  value === "umcode:orchestration:on";

export interface MenuThread {
  readonly environmentId: EnvironmentId;
  readonly id: ThreadId;
  readonly lineage: OrchestrationV2AppThreadLineage;
}

export interface OrchestrationMenuState {
  readonly action: OrchestrationMenuAction;
  readonly disabled: boolean;
}

export function orchestrationMenuState(thread: MenuThread): OrchestrationMenuState | null {
  const modes = appAtomRegistry.get(modesAtom);
  if (modes?._tag !== "Ready") return null;
  if (thread.environmentId !== readPrimaryEnvironmentId()) return null;
  if (!isListedThreadLineage(thread.lineage)) return null;
  if (modes.roots.has(thread.id)) return null;
  return {
    action: "umcode:orchestration:on",
    disabled: !readEnvironmentScope(thread.environmentId, AuthOrchestrationOperateScope),
  };
}

export function withOrchestrationMenu<T extends string>(
  items: readonly ContextMenuItem<T>[],
  state: OrchestrationMenuState,
): readonly ContextMenuItem<T | OrchestrationMenuAction>[] {
  const item: ContextMenuItem<OrchestrationMenuAction> = {
    id: state.action,
    label: "Promote to Orchestrator",
    icon: "network",
    disabled: state.disabled,
    separatorBefore: true,
  };
  const at = items.findIndex((candidate) => candidate.id === "archive" || candidate.destructive);
  return at === -1 ? [...items, item] : [...items.slice(0, at), item, ...items.slice(at)];
}

export const PROMOTE_CONFIRM_MESSAGE =
  "One-way switch: this thread becomes an Orchestrator Workspace with a live multi-pane agent grid, Plan DAG, and orchestration tools. It cannot return to standard chat. Continue?";

const reportFailure = (result: ModeMutation) => {
  if (result._tag === "Done") return;
  toastManager.add({
    type: "error",
    title: "Could not switch the thread",
    description: result._tag === "Stale" ? "The thread changed. Try again." : result.message,
  });
};

async function runOrchestrationMenuAction(
  api: Pick<LocalApi, "dialogs">,
  thread: MenuThread,
): Promise<void> {
  if (!(await api.dialogs.confirm(PROMOTE_CONFIRM_MESSAGE))) return;
  const result = await setModeNow({
    threadId: thread.id,
    request: { enabled: true, expectedRevision: 0 },
  });
  reportFailure(result);
  if (result._tag === "Done") {
    toastManager.add({ type: "success", title: "Promoted to Orchestrator Workspace" });
  }
}

export function orchestrationMenuApi(
  api: Pick<LocalApi, "contextMenu" | "dialogs">,
  thread: MenuThread,
): Pick<LocalApi, "contextMenu"> {
  return {
    contextMenu: {
      show: async <T extends string>(
        items: readonly ContextMenuItem<T>[],
        position?: { x: number; y: number },
        source?: Parameters<LocalApi["contextMenu"]["show"]>[2],
      ): Promise<T | null> => {
        const state = orchestrationMenuState(thread);
        if (state === null) return api.contextMenu.show(items, position, source);
        const clicked = await api.contextMenu.show(
          withOrchestrationMenu(items, state),
          position,
          source,
        );
        if (clicked === null || !isOrchestrationMenuAction(clicked)) return clicked;
        await runOrchestrationMenuAction(api, thread);
        return null;
      },
      close: api.contextMenu.close,
    },
  };
}
