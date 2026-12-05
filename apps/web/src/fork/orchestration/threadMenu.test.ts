import type { ContextMenuItem, EnvironmentId, LocalApi, ThreadId } from "@t3tools/contracts";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import { appAtomRegistry } from "~/rpc/atomRegistry";
import { readyModes, UNSUPPORTED_STATE } from "./client";
import { modesAtom } from "./clientAtoms";
import {
  isOrchestrationMenuAction,
  type MenuThread,
  orchestrationMenuApi,
  orchestrationMenuState,
  PROMOTE_CONFIRM_MESSAGE,
  withOrchestrationMenu,
} from "./threadMenu";
import type { ModesResponse } from "./wire";

const mocks = vi.hoisted(() => ({
  primary: "env-primary" as string | null,
  operate: true,
  setMode: vi.fn(),
  toast: vi.fn(),
}));

vi.mock("~/state/environments", () => ({ readPrimaryEnvironmentId: () => mocks.primary }));
vi.mock("~/state/session", () => ({ readEnvironmentScope: () => mocks.operate }));
vi.mock("~/components/ui/toast", () => ({ toastManager: { add: mocks.toast } }));
vi.mock("./clientAtoms", async () => {
  const { Atom } = await import("effect/reactivity");
  return { modesAtom: Atom.make(null), setModeNow: mocks.setMode };
});

const PRIMARY = "env-primary" as EnvironmentId;

const thread = (over: Partial<MenuThread> = {}): MenuThread => ({
  environmentId: PRIMARY,
  id: "thread-9" as ThreadId,
  lineage: {
    parentThreadId: null,
    relationshipToParent: null,
    rootThreadId: (over.id ?? "thread-9") as ThreadId,
  },
  ...over,
});

const response = (): ModesResponse => ({
  version: 1,
  roots: [
    {
      threadId: "thread-1" as ThreadId,
      maxDepth: 3,
      maxActive: 24,
      revision: 6,
      summary: { active: 0, activeScripts: 0 },
    },
  ],
  members: [],
  roles: [],
  truncated: false,
});

const setModes = (value: unknown) => appAtomRegistry.set(modesAtom as never, value as never);

const UPSTREAM: ReadonlyArray<ContextMenuItem<"copy" | "archive" | "delete">> = [
  { id: "copy", label: "Copy" },
  { id: "archive", label: "Archive thread", separatorBefore: true },
  { id: "delete", label: "Delete", destructive: true },
];

const fakeApi = (clicked: string | null, confirmed = true) => {
  const show = vi.fn(async () => clicked);
  const confirm = vi.fn(async () => confirmed);
  const api = {
    contextMenu: { show, close: vi.fn() },
    dialogs: { confirm },
  } as unknown as Pick<LocalApi, "contextMenu" | "dialogs">;
  return { api, show, confirm };
};

const shownIds = (show: ReturnType<typeof fakeApi>["show"]) =>
  (show.mock.calls[0] as unknown as [ReadonlyArray<ContextMenuItem>])[0].map((item) => item.id);

beforeEach(() => {
  mocks.primary = "env-primary";
  mocks.operate = true;
  mocks.setMode.mockReset().mockResolvedValue({ _tag: "Done" });
  mocks.toast.mockReset();
  setModes(readyModes(response(), null));
});

afterEach(() => setModes(null));

describe("isOrchestrationMenuAction", () => {
  it("accepts only umcode:orchestration:on", () => {
    expect(isOrchestrationMenuAction("umcode:orchestration:on")).toBe(true);
    expect(isOrchestrationMenuAction("umcode:orchestration:off")).toBe(false);
    expect(isOrchestrationMenuAction("archive")).toBe(false);
    expect(isOrchestrationMenuAction(null)).toBe(false);
  });
});

describe("withOrchestrationMenu", () => {
  it("inserts Promote to Orchestrator before archive/delete, leaving upstream items intact", () => {
    const items = withOrchestrationMenu(UPSTREAM, {
      action: "umcode:orchestration:on",
      disabled: false,
    });
    expect(items.map((item) => item.id)).toEqual([
      "copy",
      "umcode:orchestration:on",
      "archive",
      "delete",
    ]);
    expect(items.filter((item) => item.id !== "umcode:orchestration:on")).toEqual(UPSTREAM);
    expect(items[1]).toMatchObject({
      label: "Promote to Orchestrator",
      icon: "network",
      disabled: false,
      separatorBefore: true,
    });
  });

  it("appends at the end when there is no archive or destructive item and honors disabled", () => {
    const [item] = withOrchestrationMenu([], {
      action: "umcode:orchestration:on",
      disabled: true,
    });
    expect(item).toMatchObject({
      id: "umcode:orchestration:on",
      label: "Promote to Orchestrator",
      icon: "network",
      disabled: true,
    });
  });
});

describe("orchestrationMenuState", () => {
  it("offers promotion for a top-level non-root thread and returns null for already-promoted roots", () => {
    expect(orchestrationMenuState(thread({ id: "thread-9" as ThreadId }))).toEqual({
      action: "umcode:orchestration:on",
      disabled: false,
    });
    expect(orchestrationMenuState(thread({ id: "thread-1" as ThreadId }))).toBeNull();
  });

  it("returns null for threads off the primary environment", () => {
    expect(orchestrationMenuState(thread({ environmentId: "other" as EnvironmentId }))).toBeNull();
  });

  it("returns null for subagents, side chats, and workflow steps", () => {
    const lineage = (over: object) => ({
      parentThreadId: "p" as ThreadId,
      relationshipToParent: null,
      rootThreadId: "p" as ThreadId,
      ...over,
    });
    for (const over of [
      { relationshipToParent: "subagent" },
      { sideChat: true },
      { workflowStep: true },
    ]) {
      expect(orchestrationMenuState(thread({ lineage: lineage(over) as never }))).toBeNull();
    }
  });

  it("returns null when modes is null or UNSUPPORTED_STATE", () => {
    setModes(null);
    expect(orchestrationMenuState(thread())).toBeNull();
    setModes(UNSUPPORTED_STATE);
    expect(orchestrationMenuState(thread())).toBeNull();
  });

  it("disables the menu item without operate scope", () => {
    mocks.operate = false;
    expect(orchestrationMenuState(thread())).toEqual({
      action: "umcode:orchestration:on",
      disabled: true,
    });
  });
});

describe("orchestrationMenuApi", () => {
  it("passes straight through when menu state does not apply", async () => {
    setModes(UNSUPPORTED_STATE);
    const { api, show } = fakeApi("archive");
    const clicked = await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(clicked).toBe("archive");
    expect(show).toHaveBeenCalledWith(UPSTREAM, undefined, undefined);
  });

  it("passes straight through for an already-promoted root", async () => {
    const { api, show } = fakeApi("copy");
    const clicked = await orchestrationMenuApi(
      api,
      thread({ id: "thread-1" as ThreadId }),
    ).contextMenu.show(UPSTREAM);
    expect(clicked).toBe("copy");
    expect(show).toHaveBeenCalledWith(UPSTREAM, undefined, undefined);
  });

  it("hands upstream ids back untouched while injecting the promote item", async () => {
    const { api, show } = fakeApi("archive");
    const clicked = await orchestrationMenuApi(api, thread()).contextMenu.show(
      UPSTREAM,
      { x: 1, y: 2 },
      "keyboard" as never,
    );
    expect(clicked).toBe("archive");
    expect(shownIds(show)).toContain("umcode:orchestration:on");
    expect(show.mock.calls[0]?.slice(1)).toEqual([{ x: 1, y: 2 }, "keyboard"]);
    expect(mocks.setMode).not.toHaveBeenCalled();
  });

  it("returns null for a dismissed menu", async () => {
    const { api, confirm } = fakeApi(null);
    expect(await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM)).toBeNull();
    expect(confirm).not.toHaveBeenCalled();
  });

  it("confirms with PROMOTE_CONFIRM_MESSAGE and aborts on Cancel", async () => {
    const { api, confirm } = fakeApi("umcode:orchestration:on", false);
    const clicked = await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(clicked).toBeNull();
    expect(confirm).toHaveBeenCalledWith(PROMOTE_CONFIRM_MESSAGE);
    expect(mocks.setMode).not.toHaveBeenCalled();
    expect(mocks.toast).not.toHaveBeenCalled();
  });

  it("promotes on confirm and toasts success", async () => {
    const { api, confirm } = fakeApi("umcode:orchestration:on", true);
    const clicked = await orchestrationMenuApi(
      api,
      thread({ id: "thread-9" as ThreadId }),
    ).contextMenu.show(UPSTREAM);
    expect(clicked).toBeNull();
    expect(confirm).toHaveBeenCalledWith(PROMOTE_CONFIRM_MESSAGE);
    expect(mocks.setMode).toHaveBeenCalledWith({
      threadId: "thread-9",
      request: { enabled: true, expectedRevision: 0 },
    });
    expect(mocks.toast).toHaveBeenCalledWith({
      type: "success",
      title: "Promoted to Orchestrator Workspace",
    });
  });

  it("toasts error on failure and stale responses", async () => {
    mocks.setMode.mockResolvedValueOnce({ _tag: "Failed", message: "Only top-level threads." });
    const { api } = fakeApi("umcode:orchestration:on", true);
    await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(mocks.toast).toHaveBeenCalledWith({
      type: "error",
      title: "Could not switch the thread",
      description: "Only top-level threads.",
    });

    mocks.toast.mockReset();
    mocks.setMode.mockResolvedValueOnce({ _tag: "Stale", currentRevision: 2 });
    await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(mocks.toast).toHaveBeenCalledWith({
      type: "error",
      title: "Could not switch the thread",
      description: "The thread changed. Try again.",
    });
  });
});
