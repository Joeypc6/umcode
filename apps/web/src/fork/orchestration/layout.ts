import { THREAD_MAIN_CONTENT_MIN_WIDTH } from "~/components/threadSidebarWidth";

export const DOCK_DEFAULT_WIDTH = 360;
export const DOCK_MIN_WIDTH = 300;
export const DOCK_MAX_WIDTH = 560;
export const DOCK_RAIL_WIDTH = 40;

// These two mirror usePreviewPanelInlineSize, which does not export them.
const PREVIEW_PANEL_MIN_WIDTH = 360;
const SIBLING_COLUMN_MIN_WIDTH = 360;
export const PREVIEW_PANEL_WIDTH_STORAGE_KEY = "t3code:preview-panel-width";
export const PREVIEW_PANEL_DEFAULT_WIDTH = 540;

export interface DockLayoutInput {
  /** The row's width minus the sidebar's in-flow gap: what the chat, its right panel and the dock share. */
  readonly available: number;
  readonly preferredWidth: number;
  readonly rightPanelOpen: boolean;
  readonly rightPanelWidth: number;
  readonly rightPanelMaximized: boolean;
  readonly mobile: boolean;
}

export type DockLayout =
  | { readonly layout: "inline"; readonly width: number }
  | { readonly layout: "rail"; readonly width: number };

export const chatNeeds = (input: Pick<DockLayoutInput, "rightPanelOpen" | "rightPanelWidth">) =>
  input.rightPanelOpen
    ? SIBLING_COLUMN_MIN_WIDTH + Math.max(PREVIEW_PANEL_MIN_WIDTH, input.rightPanelWidth)
    : THREAD_MAIN_CONTENT_MIN_WIDTH;

/** Inline while the chat and its right panel keep their minimum beside it; otherwise the rail, which opens a sheet. */
export function chooseDockLayout(input: DockLayoutInput): DockLayout {
  const room = input.available - chatNeeds(input);
  if (input.mobile || input.rightPanelMaximized || room < DOCK_MIN_WIDTH) {
    return { layout: "rail", width: DOCK_RAIL_WIDTH };
  }
  const width = Math.min(
    Math.max(input.preferredWidth, DOCK_MIN_WIDTH),
    Math.min(DOCK_MAX_WIDTH, room),
  );
  return { layout: "inline", width };
}

/** The widest the dock may be while the chat keeps its minimum; the resize hook clamps its stored width to it. */
export const dockMaxWidth = (input: Omit<DockLayoutInput, "preferredWidth">) =>
  Math.max(DOCK_MIN_WIDTH, Math.min(DOCK_MAX_WIDTH, input.available - chatNeeds(input)));
