import type { ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import { getLocalStorageItem, setLocalStorageItem } from "~/hooks/useLocalStorage";
import type { TreeNode } from "./wire";

export type OpsPaneTab = "agents" | "plan" | "todos" | "scripts" | "usage";

export const OPS_PANE_TABS: ReadonlyArray<OpsPaneTab> = [
  "agents",
  "plan",
  "todos",
  "scripts",
  "usage",
];

export type DeckOrientationMode = "auto" | "horizontal" | "vertical";

const DECK_ORIENTATION_MODES: ReadonlyArray<DeckOrientationMode> = [
  "auto",
  "horizontal",
  "vertical",
];

export const DECK_MAX_PANES = 4;
export const DECK_PORTRAIT_MIN_WIDTH = 980;
export const DECK_WIDE_PORTRAIT_WIDTH = 1060;
export const DECK_MOBILE_MAX_WIDTH = 640;
export const OPS_MIN_WIDTH = 380;
export const COORD_MIN_WIDTH = 380;
export const COORD_MIN_HEIGHT = 220;

const OrientationSchema = Schema.Literals(DECK_ORIENTATION_MODES);
const OpsTabSchema = Schema.Literals(OPS_PANE_TABS);

const DeckPrefsSchema = Schema.Struct({
  pinnedIds: Schema.Array(Schema.String),
  dismissedIds: Schema.Array(Schema.String),
  orientation: OrientationSchema,
  opsTab: OpsTabSchema,
  opsRatio: Schema.Finite,
  coordHeightRatio: Schema.Finite,
  crewRailOpen: Schema.Boolean,
});

export type DeckPrefs = typeof DeckPrefsSchema.Type;

export const DEFAULT_DECK_PREFS: DeckPrefs = {
  pinnedIds: [],
  dismissedIds: [],
  orientation: "auto",
  opsTab: "agents",
  opsRatio: 0.45,
  coordHeightRatio: 0.44,
  crewRailOpen: true,
};

const prefsStorageKey = (rootThreadId: string) => `umcode:orch:deck-v3:${rootThreadId}`;

export function readDeckPrefs(rootThreadId: string): DeckPrefs {
  try {
    return (
      getLocalStorageItem(prefsStorageKey(rootThreadId), DeckPrefsSchema) ?? DEFAULT_DECK_PREFS
    );
  } catch {
    return DEFAULT_DECK_PREFS;
  }
}

export function writeDeckPrefs(rootThreadId: string, prefs: DeckPrefs): void {
  try {
    setLocalStorageItem(prefsStorageKey(rootThreadId), prefs, DeckPrefsSchema);
  } catch {
    // Storage may be blocked; keep preferences for the current session only.
  }
}

export function isActiveTreeNode(node: TreeNode): boolean {
  return (
    node.status === "starting" ||
    node.status === "working" ||
    node.status === "waiting" ||
    node.status === "input"
  );
}

export function needsAttentionTreeNode(node: TreeNode): boolean {
  return node.status === "input" || node.pendingQuestion || node.flags.length > 0;
}

export function resolveDeckOrientation(
  mode: DeckOrientationMode,
  width: number,
  height: number,
): "horizontal" | "vertical" {
  if (mode === "horizontal") return "horizontal";
  if (mode === "vertical") return "vertical";
  if (width <= 0 || height <= 0) return "horizontal";
  return height > width || width < DECK_PORTRAIT_MIN_WIDTH ? "vertical" : "horizontal";
}

function parseIso(iso: string | null): number {
  if (iso === null) return 0;
  const parsed = Date.parse(iso);
  return Number.isFinite(parsed) ? parsed : 0;
}

// Sort by startedAt first because retroactive tree scans bulk-stamp endedAt to the scan time.
export function compareNodesNewest(a: TreeNode, b: TreeNode): number {
  const startDiff = parseIso(b.startedAt) - parseIso(a.startedAt);
  if (startDiff !== 0) return startDiff;
  const endDiff = parseIso(b.endedAt) - parseIso(a.endedAt);
  if (endDiff !== 0) return endDiff;
  if (b.tokens.total !== a.tokens.total) return b.tokens.total - a.tokens.total;
  return b.threadId.localeCompare(a.threadId);
}

export function formatRelativeTime(iso: string | null, nowMs = Date.now()): string | null {
  if (iso === null) return null;
  const parsed = Date.parse(iso);
  if (!Number.isFinite(parsed)) return null;
  const deltaSec = Math.max(0, Math.round((nowMs - parsed) / 1000));
  if (deltaSec < 60) return "now";
  const mins = Math.round(deltaSec / 60);
  if (mins < 60) return `${mins}m`;
  const hours = Math.round(mins / 60);
  if (hours < 24) return `${hours}h`;
  return `${Math.round(hours / 24)}d`;
}

/** A member the server tree omits (it caps at 200 nodes) still opens as a live pane. */
export function untrackedMemberNode(
  threadId: string,
  rootThreadId: string,
  title: string,
): TreeNode {
  return {
    threadId: threadId as ThreadId,
    taskId: null,
    parentThreadId: rootThreadId as ThreadId,
    depth: 1,
    kind: "subagent",
    title,
    link: "",
    status: "idle",
    providerInstanceId: "",
    model: null,
    effort: null,
    tokens: { total: 0, unknown: true },
    role: null,
    failedOver: false,
    todo: null,
    flags: [],
    activeBackground: 0,
    pendingQuestion: false,
    startedAt: null,
    endedAt: null,
  };
}

export function pinLatest(pinnedIds: ReadonlyArray<string>, threadId: string): Array<string> {
  return [...pinnedIds.filter((id) => id !== threadId), threadId].slice(-DECK_MAX_PANES);
}

export interface DeckSelection {
  readonly panes: ReadonlyArray<TreeNode>;
  readonly overflowActive: ReadonlyArray<TreeNode>;
  readonly activeCount: number;
  readonly settledCount: number;
  readonly sortedMembers: ReadonlyArray<TreeNode>;
  readonly autoSelectedIdle: boolean;
}

export function selectDeckPanes(
  tree: ReadonlyArray<TreeNode>,
  rootThreadId: string,
  prefs: Pick<DeckPrefs, "pinnedIds" | "dismissedIds">,
  focusedThreadId: string | null,
): DeckSelection {
  const members = tree
    .filter((node) => node.threadId !== rootThreadId && node.kind !== "root")
    .toSorted(compareNodesNewest);
  const pinnedSet = new Set(prefs.pinnedIds);
  const dismissedSet = new Set(prefs.dismissedIds);

  const active = members.filter(isActiveTreeNode);
  const settled = members.filter((node) => !isActiveTreeNode(node));

  const attentionFirst = (a: TreeNode, b: TreeNode) => {
    const aAttn = needsAttentionTreeNode(a) ? 0 : 1;
    const bAttn = needsAttentionTreeNode(b) ? 0 : 1;
    if (aAttn !== bAttn) return aAttn - bAttn;
    const aPin = pinnedSet.has(a.threadId) ? 0 : 1;
    const bPin = pinnedSet.has(b.threadId) ? 0 : 1;
    if (aPin !== bPin) return aPin - bPin;
    return compareNodesNewest(a, b);
  };

  const chosen: Array<TreeNode> = [];
  const chosenIds = new Set<string>();
  const add = (node: TreeNode) => {
    if (chosenIds.has(node.threadId) || chosen.length >= DECK_MAX_PANES) return;
    chosenIds.add(node.threadId);
    chosen.push(node);
  };

  if (focusedThreadId !== null) {
    const focused = members.find((node) => node.threadId === focusedThreadId);
    if (focused !== undefined) add(focused);
  }

  for (const id of prefs.pinnedIds) {
    const pinnedNode = members.find((node) => node.threadId === id);
    if (pinnedNode !== undefined) add(pinnedNode);
  }

  for (const node of [...active].sort(attentionFirst)) {
    if (!dismissedSet.has(node.threadId)) add(node);
  }

  // When idle with nothing pinned, auto-load the latest substantive agent so the Ops stage stays alive.
  let autoSelectedIdle = false;
  if (chosen.length === 0 && settled.length > 0) {
    const substantive = settled.find((node) => node.tokens.total > 0) ?? settled[0];
    if (substantive !== undefined) {
      add(substantive);
      autoSelectedIdle = true;
    }
  }

  const overflowActive = [...active]
    .sort(attentionFirst)
    .filter((node) => !chosenIds.has(node.threadId));

  return {
    panes: chosen,
    overflowActive,
    activeCount: active.length,
    settledCount: settled.length,
    sortedMembers: members,
    autoSelectedIdle,
  };
}
