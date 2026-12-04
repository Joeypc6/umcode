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
import type { Summary } from "./wire";

export type OrchestrationMenuAction = "umcode:orchestration:on" | "umcode:orchestration:off";

export const isOrchestrationMenuAction = (value: unknown): value is OrchestrationMenuAction =>
  value === "umcode:orchestration:on" || value === "umcode:orchestration:off";

export interface MenuThread {
  readonly environmentId: EnvironmentId;
  readonly id: ThreadId;
  readonly lineage: OrchestrationV2AppThreadLineage;
}

export interface OrchestrationMenuState {
  readonly action: OrchestrationMenuAction;
  readonly disabled: boolean;
}

/** The menu item that applies to the thread, or null for a thread Orchestration Mode does not cover. */
export function orchestrationMenuState(thread: MenuThread): OrchestrationMenuState | null {
  const modes = appAtomRegistry.get(modesAtom);
  if (modes?._tag !== "Ready") return null;
  if (thread.environmentId !== readPrimaryEnvironmentId()) return null;
  if (!isListedThreadLineage(thread.lineage)) return null;
  return {
    action: modes.roots.has(thread.id) ? "umcode:orchestration:off" : "umcode:orchestration:on",
    disabled: !readEnvironmentScope(thread.environmentId, AuthOrchestrationOperateScope),
  };
}

/** Adds the switch item before the archive and delete group. */
export function withOrchestrationMenu<T extends string>(
  items: readonly ContextMenuItem<T>[],
  state: OrchestrationMenuState,
): readonly ContextMenuItem<T | OrchestrationMenuAction>[] {
  const on = state.action === "umcode:orchestration:on";
  const item: ContextMenuItem<OrchestrationMenuAction> = {
    id: state.action,
    label: on ? "Switch to orchestration" : "Switch to standard chat",
    icon: on ? "network" : "message-square",
    disabled: state.disabled,
    separatorBefore: true,
  };
  const at = items.findIndex((candidate) => candidate.id === "archive" || candidate.destructive);
  return at === -1 ? [...items, item] : [...items.slice(0, at), item, ...items.slice(at)];
}

const plural = (count: number, one: string, many: string) => `${count} ${count === 1 ? one : many}`;

/** What keeps running or stays open after a switch-off, or null when nothing does. Names only what this build reports. */
export function switchOffMessage(summary: Summary): string | null {
  const holds = summary.holds ?? 0;
  const parts = [
    ...(summary.active > 0 ? [plural(summary.active, "agent", "agents")] : []),
    ...(summary.activeScripts > 0 ? [plural(summary.activeScripts, "script", "scripts")] : []),
  ];
  if (parts.length === 0 && holds === 0) return null;
  const verb = parts.length === 1 && parts[0]?.startsWith("1 ") ? "keeps" : "keep";
  const running =
    parts.length === 0
      ? ""
      : `${parts.join(" and ")} ${verb} running without orchestration tools. `;
  if (holds === 0) {
    return `${running}Their fronts stay stored and return when you switch back. Switch to standard chat?`;
  }
  return `${running}${plural(holds, "hold", "holds")} ${holds === 1 ? "stays" : "stay"} open. Open todos, fronts, flags and role overrides stay stored and return when you switch back. Switch to standard chat?`;
}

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
  action: OrchestrationMenuAction,
): Promise<void> {
  const modes = appAtomRegistry.get(modesAtom);
  const root = modes?._tag === "Ready" ? modes.roots.get(thread.id) : undefined;
  if (action === "umcode:orchestration:off") {
    const message = root === undefined ? null : switchOffMessage(root.summary);
    if (message !== null && !(await api.dialogs.confirm(message))) return;
  }
  const enabled = action === "umcode:orchestration:on";
  const result = await setModeNow({
    threadId: thread.id,
    request: { enabled, expectedRevision: root?.revision ?? 0 },
  });
  reportFailure(result);
  if (result._tag === "Done" && enabled) {
    toastManager.add({ type: "success", title: "Orchestration mode on" });
  }
}

/** `api` with a `contextMenu.show` that offers the switch and runs it, so upstream's code sees only its own ids. */
export function orchestrationMenuApi(
  api: Pick<LocalApi, "contextMenu" | "dialogs">,
  thread: MenuThread,
): Pick<LocalApi, "contextMenu"> {
  const show: LocalApi["contextMenu"]["show"] = async <T extends string>(
    items: readonly ContextMenuItem<T>[],
    position?: { x: number; y: number },
    source?: Parameters<LocalApi["contextMenu"]["show"]>[2],
  ) => {
    const state = orchestrationMenuState(thread);
    if (state === null) return api.contextMenu.show(items, position, source);
    const clicked = await api.contextMenu.show<T | OrchestrationMenuAction>(
      withOrchestrationMenu(items, state),
      position,
      source,
    );
    if (!isOrchestrationMenuAction(clicked)) return clicked;
    await runOrchestrationMenuAction(api, thread, clicked);
    return null;
  };
  return { contextMenu: { show, close: api.contextMenu.close } };
}
