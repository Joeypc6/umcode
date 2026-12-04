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
  switchOffMessage,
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
  id: "thread-1" as ThreadId,
  lineage: {
    parentThreadId: null,
    relationshipToParent: null,
    rootThreadId: "thread-1" as ThreadId,
  },
  ...over,
});

const response = (active: number, activeScripts: number, holds?: number): ModesResponse => ({
  version: 1,
  roots: [
    {
      threadId: "thread-1" as ThreadId,
      maxDepth: 3,
      maxActive: 24,
      revision: 6,
      summary: { active, activeScripts, ...(holds === undefined ? {} : { holds }) },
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

const fakeApi = (clicked: string | null) => {
  const show = vi.fn(async () => clicked);
  const confirm = vi.fn(async () => true);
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
  setModes(readyModes(response(0, 0), null));
});

afterEach(() => setModes(null));

describe("isOrchestrationMenuAction", () => {
  it("accepts exactly the two fork ids", () => {
    expect(isOrchestrationMenuAction("umcode:orchestration:on")).toBe(true);
    expect(isOrchestrationMenuAction("umcode:orchestration:off")).toBe(true);
    expect(isOrchestrationMenuAction("archive")).toBe(false);
    expect(isOrchestrationMenuAction(null)).toBe(false);
  });
});

describe("withOrchestrationMenu", () => {
  it("adds the item before the archive and delete group, leaving upstream's items alone", () => {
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
    expect(items[1]).toMatchObject({ label: "Switch to orchestration", icon: "network" });
  });

  it("offers the way back on a root, and disables the item without the operate scope", () => {
    const [item] = withOrchestrationMenu([], {
      action: "umcode:orchestration:off",
      disabled: true,
    });
    expect(item).toMatchObject({
      id: "umcode:orchestration:off",
      label: "Switch to standard chat",
      icon: "message-square",
      disabled: true,
    });
  });
});

describe("switchOffMessage", () => {
  it("is null when nothing runs", () => {
    expect(switchOffMessage({ active: 0, activeScripts: 0 })).toBeNull();
  });

  it("names the running agents and scripts and nothing this build does not report", () => {
    const message = switchOffMessage({ active: 3, activeScripts: 2 });
    expect(message).toContain("3 agents and 2 scripts keep running");
    expect(message).not.toMatch(/hold|listener/i);
    expect(switchOffMessage({ active: 1, activeScripts: 0 })).toContain("1 agent keeps running");
    expect(switchOffMessage({ active: 0, activeScripts: 1 })).toContain("1 script keeps running");
  });

  it("names the holds and says that todos, fronts, flags and role overrides stay stored", () => {
    const message = switchOffMessage({ active: 2, activeScripts: 0, holds: 3 });
    expect(message).toContain("2 agents keep running");
    expect(message).toContain("3 holds stay open");
    expect(message).toContain("Open todos, fronts, flags and role overrides stay stored");
    expect(switchOffMessage({ active: 0, activeScripts: 0, holds: 1 })).toMatch(
      /^1 hold stays open/,
    );
  });

  it("treats zero holds as no holds", () => {
    expect(switchOffMessage({ active: 0, activeScripts: 0, holds: 0 })).toBeNull();
    expect(switchOffMessage({ active: 1, activeScripts: 0, holds: 0 })).not.toMatch(/hold/i);
  });
});

describe("orchestrationMenuState", () => {
  it("offers Switch on for a top-level thread and Switch off for a root", () => {
    expect(orchestrationMenuState(thread({ id: "thread-9" as ThreadId }))?.action).toBe(
      "umcode:orchestration:on",
    );
    expect(orchestrationMenuState(thread())?.action).toBe("umcode:orchestration:off");
  });

  it("offers nothing off the primary environment", () => {
    expect(orchestrationMenuState(thread({ environmentId: "other" as EnvironmentId }))).toBeNull();
  });

  it("offers nothing for a subagent, a side chat or a workflow step", () => {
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

  it("offers nothing until the server has answered, or on a server without the routes", () => {
    setModes(null);
    expect(orchestrationMenuState(thread())).toBeNull();
    setModes(UNSUPPORTED_STATE);
    expect(orchestrationMenuState(thread())).toBeNull();
  });

  it("is disabled without the operate scope", () => {
    mocks.operate = false;
    expect(orchestrationMenuState(thread())?.disabled).toBe(true);
  });
});

describe("orchestrationMenuApi", () => {
  it("passes straight through when the item does not apply", async () => {
    setModes(UNSUPPORTED_STATE);
    const { api, show } = fakeApi("archive");
    const clicked = await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(clicked).toBe("archive");
    expect(show).toHaveBeenCalledWith(UPSTREAM, undefined, undefined);
  });

  it("hands upstream's own id back untouched", async () => {
    const { api, show } = fakeApi("archive");
    const clicked = await orchestrationMenuApi(api, thread()).contextMenu.show(
      UPSTREAM,
      { x: 1, y: 2 },
      "keyboard" as never,
    );
    expect(clicked).toBe("archive");
    expect(shownIds(show)).toContain("umcode:orchestration:off");
    expect(show.mock.calls[0]?.slice(1)).toEqual([{ x: 1, y: 2 }, "keyboard"]);
    expect(mocks.setMode).not.toHaveBeenCalled();
  });

  it("returns null for a dismissed menu", async () => {
    const { api } = fakeApi(null);
    expect(await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM)).toBeNull();
  });

  it("runs the switch itself and resolves null, so upstream's code never sees the fork id", async () => {
    const { api, confirm } = fakeApi("umcode:orchestration:on");
    const clicked = await orchestrationMenuApi(
      api,
      thread({ id: "thread-9" as ThreadId }),
    ).contextMenu.show(UPSTREAM);
    expect(clicked).toBeNull();
    expect(mocks.setMode).toHaveBeenCalledWith({
      threadId: "thread-9",
      request: { enabled: true, expectedRevision: 0 },
    });
    expect(confirm).not.toHaveBeenCalled();
    expect(mocks.toast).toHaveBeenCalledWith(expect.objectContaining({ type: "success" }));
  });

  it("switches off without asking when nothing runs, with the root's revision", async () => {
    const { api, confirm } = fakeApi("umcode:orchestration:off");
    await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(confirm).not.toHaveBeenCalled();
    expect(mocks.setMode).toHaveBeenCalledWith({
      threadId: "thread-1",
      request: { enabled: false, expectedRevision: 6 },
    });
  });

  it("asks first, naming the live active agents and scripts, and stops on Cancel", async () => {
    setModes(readyModes(response(4, 1), null));
    const { api, confirm } = fakeApi("umcode:orchestration:off");
    confirm.mockResolvedValueOnce(false);
    await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(confirm).toHaveBeenCalledWith(
      expect.stringContaining("4 agents and 1 script keep running"),
    );
    expect(mocks.setMode).not.toHaveBeenCalled();
    confirm.mockResolvedValueOnce(true);
    await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(mocks.setMode).toHaveBeenCalledTimes(1);
  });

  it("asks even when only holds remain, naming them and what stays stored", async () => {
    setModes(readyModes(response(0, 0, 3), null));
    const { api, confirm } = fakeApi("umcode:orchestration:off");
    await orchestrationMenuApi(api, thread()).contextMenu.show(UPSTREAM);
    expect(confirm).toHaveBeenCalledWith(expect.stringContaining("3 holds stay open"));
    expect(confirm).toHaveBeenCalledWith(
      expect.stringContaining("Open todos, fronts, flags and role overrides stay stored"),
    );
    expect(mocks.setMode).toHaveBeenCalledTimes(1);
  });

  it("explains a refusal", async () => {
    mocks.setMode.mockResolvedValue({ _tag: "Failed", message: "Only top-level threads." });
    const { api } = fakeApi("umcode:orchestration:on");
    await orchestrationMenuApi(api, thread({ id: "thread-9" as ThreadId })).contextMenu.show(
      UPSTREAM,
    );
    expect(mocks.toast).toHaveBeenCalledWith(
      expect.objectContaining({ type: "error", description: "Only top-level threads." }),
    );
  });
});
