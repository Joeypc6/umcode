import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { StrictMode } from "react";
// oxlint-disable-next-line t3code/require-disposable-render -- render() mounts inside act(), which flushes the state update before the effect replay
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { render } from "../../../test/render";
import { useComposerDraftStore } from "~/composerDraftStore";
import { selectThreadRightPanelState, useRightPanelStore } from "~/rightPanelStore";
import { WorkspaceTerminalDrawer } from "./WorkspaceDrawers";

const ENVIRONMENT = "environment-drawers" as EnvironmentId;
const THREAD = scopeThreadRef(ENVIRONMENT, "thread-drawer" as ThreadId);

const mocks = vi.hoisted(() => ({
  operate: true,
  hasProject: true,
  launch: vi.fn(),
  write: vi.fn(),
  nextId: 0,
}));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: () => mocks.operate,
}));

vi.mock("~/state/entities", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/entities")>()),
  useQuietThreadShell: () => ({ environmentId: "environment-drawers", projectId: "project-1" }),
  useProject: () => (mocks.hasProject ? { workspaceRoot: "/work" } : null),
}));

vi.mock("~/components/terminal/useThreadTerminalActions", () => ({
  useThreadTerminalActions: () => ({
    canWrite: () => mocks.operate,
    launchTerminal: mocks.launch,
    closeTerminalSession: vi.fn(),
    writeToTerminal: mocks.write,
    allocateTerminalId: vi.fn(),
  }),
}));

vi.mock("~/components/PersistentThreadTerminals", () => ({
  PersistentThreadTerminalPanel: (props: {
    surface: { id: string; terminalIds: string[] };
    onNewTerminal: () => void;
    onCloseTerminal: (terminalId: string) => void;
    onAddTerminalContext: (selection: object) => void;
  }) => (
    <div data-testid="panel" data-surface={props.surface.id}>
      <button type="button" onClick={props.onNewTerminal}>
        New Terminal
      </button>
      <button type="button" onClick={() => props.onCloseTerminal(props.surface.terminalIds[0]!)}>
        Close first
      </button>
      <button
        type="button"
        onClick={() =>
          props.onAddTerminalContext({
            terminalId: "t",
            terminalLabel: "T",
            lineStart: 1,
            lineEnd: 1,
            text: "hi",
          })
        }
      >
        Add to Chat
      </button>
    </div>
  ),
}));

const surfaces = () =>
  selectThreadRightPanelState(useRightPanelStore.getState().byThreadKey, THREAD).surfaces.filter(
    (surface) => surface.kind === "terminal",
  );

function freshDrawerState(): Disposable {
  mocks.operate = true;
  mocks.hasProject = true;
  mocks.nextId = 0;
  mocks.launch.mockReset();
  mocks.write.mockReset();
  mocks.launch.mockImplementation((input: { place: (id: string) => void }) => {
    const terminalId = `term-${++mocks.nextId}`;
    input.place(terminalId);
    return { terminalId, result: Promise.resolve({ _tag: "Success" }) };
  });
  const clear = () =>
    useRightPanelStore.getState().closeSurfaces(
      THREAD,
      surfaces().map((surface) => surface.id),
    );
  clear();
  const { addTerminalContexts } = useComposerDraftStore.getState();
  return {
    [Symbol.dispose]: () => {
      clear();
      useComposerDraftStore.setState({ addTerminalContexts });
    },
  };
}

describe("WorkspaceTerminalDrawer", () => {
  it("switches between terminal groups and New Terminal adds a group", async () => {
    using _state = freshDrawerState();
    useRightPanelStore.getState().openTerminal(THREAD, "first");
    useRightPanelStore.getState().openTerminal(THREAD, "second");
    await using _screen = await render(
      <WorkspaceTerminalDrawer threadRef={THREAD} command={null} />,
    );

    await expect
      .element(page.getByTestId("panel"))
      .toHaveAttribute("data-surface", "terminal:second");
    await userEvent.click(page.getByRole("button", { name: "Terminal 1", exact: true }));
    await expect
      .element(page.getByTestId("panel"))
      .toHaveAttribute("data-surface", "terminal:first");
    expect(mocks.launch).not.toHaveBeenCalled();

    await userEvent.click(page.getByRole("button", { name: "New Terminal" }));
    expect(surfaces()).toHaveLength(3);
    await expect
      .element(page.getByRole("button", { name: "Terminal 3", exact: true }))
      .toBeVisible();
  });

  it("offers Open Terminal after the last terminal closes", async () => {
    using _state = freshDrawerState();
    await using _screen = await render(
      <WorkspaceTerminalDrawer threadRef={THREAD} command={null} />,
    );

    await expect.element(page.getByTestId("panel")).toBeVisible();
    expect(mocks.launch).toHaveBeenCalledTimes(1);
    await userEvent.click(page.getByRole("button", { name: "Close first" }));
    await expect.element(page.getByRole("button", { name: "Open Terminal" })).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Open Terminal" }));
    expect(mocks.launch).toHaveBeenCalledTimes(2);
    await expect.element(page.getByTestId("panel")).toBeVisible();
  });

  it("launches and types the command once under StrictMode", async () => {
    using _state = freshDrawerState();
    // Outside act(), React replays the mount effect before the first state update lands.
    const container = document.createElement("div");
    document.body.append(container);
    const root = createRoot(container);
    try {
      root.render(
        <StrictMode>
          <WorkspaceTerminalDrawer threadRef={THREAD} command="ls" />
        </StrictMode>,
      );
      await expect.poll(() => container.querySelector("[data-testid=panel]")).not.toBeNull();
      await expect.poll(() => mocks.write.mock.calls.length).toBeGreaterThan(0);
      expect(mocks.launch).toHaveBeenCalledTimes(1);
      expect(mocks.write.mock.calls).toEqual([["term-1", "ls\r"]]);
    } finally {
      root.unmount();
      container.remove();
    }
  });

  it("shows a muted reason instead of spinning when no terminal can launch", async () => {
    using _state = freshDrawerState();
    mocks.hasProject = false;
    await using screen = await render(<WorkspaceTerminalDrawer threadRef={THREAD} command="ls" />);
    await expect.element(page.getByText(/no project folder/)).toBeVisible();
    expect(screen.container.textContent).not.toContain("Starting terminal");
    expect(mocks.launch).not.toHaveBeenCalled();
  });

  it("explains missing terminal permission", async () => {
    using _state = freshDrawerState();
    mocks.operate = false;
    await using _screen = await render(
      <WorkspaceTerminalDrawer threadRef={THREAD} command={null} />,
    );
    await expect.element(page.getByText("Terminal access is not available.")).toBeVisible();
    expect(mocks.launch).not.toHaveBeenCalled();
  });

  it("sends Add to Chat to the thread's composer draft", async () => {
    using _state = freshDrawerState();
    const add = vi.fn();
    useComposerDraftStore.setState({ addTerminalContexts: add });
    await using _screen = await render(
      <WorkspaceTerminalDrawer threadRef={THREAD} command={null} />,
    );
    await userEvent.click(page.getByRole("button", { name: "Add to Chat" }));
    expect(add).toHaveBeenCalledTimes(1);
    expect(add.mock.calls[0]![0]).toEqual(THREAD);
    expect(add.mock.calls[0]![1][0]).toMatchObject({ threadId: THREAD.threadId, text: "hi" });
  });
});
