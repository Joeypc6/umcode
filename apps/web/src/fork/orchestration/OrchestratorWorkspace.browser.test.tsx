import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import { SidebarProvider } from "~/components/ui/sidebar";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { OrchestratorWorkspace } from "./OrchestratorWorkspace";
import { ForkThreadChrome } from "./ThreadChrome";

const ENVIRONMENT = "environment-workspace" as EnvironmentId;
const API = "/api/fork/orchestration";

const state = vi.hoisted(() => ({
  primary: "environment-workspace" as string | null,
  operate: true,
  configure: false,
}));

vi.mock("~/state/environments", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/environments")>()),
  usePrimaryEnvironmentId: () => state.primary,
}));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: (_environmentId: string | null, scope: string) =>
    scope === "relay:configure" ? state.configure : state.operate,
}));

vi.mock("~/components/workflows/useWorkflowEnvironmentIds", () => ({
  useWorkflowEnvironmentIds: () => [],
}));

const ref = (threadId: string) => scopeThreadRef(ENVIRONMENT, threadId as ThreadId);
const target = (threadId: string): ThreadRouteTarget => ({
  kind: "server",
  threadRef: ref(threadId),
});

const IMPLEMENTER = {
  slug: "implementer",
  label: "Implementer",
  kind: "core",
  glyph: "hammer",
  tint: "blue",
};

const REVIEWER = {
  slug: "reviewer",
  label: "Reviewer",
  kind: "core",
  glyph: "scan-eye",
  tint: "amber",
};

const treeNode = (threadId: string, parent: string | null, depth: number, over: object = {}) => ({
  threadId,
  taskId: null,
  parentThreadId: parent,
  depth,
  kind: depth === 0 ? "root" : "subagent",
  title: threadId,
  link: `/e/${threadId}`,
  status: "working",
  providerInstanceId: "codex",
  model: "gpt-5",
  effort: null,
  tokens: { total: 1200, unknown: false },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  startedAt: `2026-01-01T00:00:0${depth}.000Z`,
  endedAt: null,
  ...over,
});

const modeFor = (threadId: string) => ({
  threadId,
  enabled: true,
  revision: 3,
  source: "owner",
  maxDepth: 3,
  maxActive: 24,
  quietAfterMs: 540_000,
  scriptsForLeads: true,
});

interface Stub {
  modes: {
    roots: Array<{
      threadId: string;
      maxDepth: number;
      maxActive: number;
      revision: number;
      summary: { active: number; activeScripts: number };
    }>;
    members: Array<{ threadId: string; rootThreadId: string; roleSlug: string | null }>;
    roles: Array<typeof IMPLEMENTER | typeof REVIEWER>;
    truncated: boolean;
  };
  tree: ReadonlyArray<object>;
  pushModes: (event: object) => void;
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

// The primary HTTP runtime keeps the fetch it first saw, so one delegating stub serves every test.
let current: Stub | undefined;
const originalFetch = globalThis.fetch;
let installed = false;
let wrapper: typeof fetch = originalFetch;
const encoder = new TextEncoder();
let modesController: ReadableStreamDefaultController<Uint8Array> | undefined;
let sequence = 0;

function installStub(rootId: string): Stub & Disposable {
  const stub: Stub = {
    modes: {
      roots: [
        {
          threadId: rootId,
          maxDepth: 3,
          maxActive: 24,
          revision: 3,
          summary: { active: 1, activeScripts: 0 },
        },
      ],
      members: [],
      roles: [IMPLEMENTER, REVIEWER],
      truncated: false,
    },
    tree: [
      treeNode(rootId, null, 0, { title: "Workspace Root", status: "working" }),
      treeNode(`${rootId}-lead-1`, rootId, 1, {
        title: "Lead One",
        status: "working",
        role: { slug: "implementer", label: "Implementer", glyph: "hammer", tint: "blue" },
        startedAt: "2026-01-01T00:05:00.000Z",
      }),
      treeNode(`${rootId}-worker-1`, `${rootId}-lead-1`, 2, {
        title: "Worker One",
        status: "completed",
        startedAt: "2026-01-01T00:04:00.000Z",
        endedAt: "2026-01-01T00:04:30.000Z",
      }),
      treeNode(`${rootId}-lead-2`, rootId, 1, {
        title: "Lead Two",
        status: "completed",
        role: { slug: "reviewer", label: "Reviewer", glyph: "scan-eye", tint: "amber" },
        startedAt: "2026-01-01T00:03:00.000Z",
        endedAt: "2026-01-01T00:03:30.000Z",
      }),
    ],
    pushModes: (event) =>
      modesController?.enqueue(encoder.encode(`data: ${JSON.stringify(event)}\n\n`)),
  };
  current = stub;
  state.primary = ENVIRONMENT;
  state.operate = true;
  state.configure = false;
  const disposable = Object.assign(stub, {
    [Symbol.dispose]: () => {
      globalThis.fetch = originalFetch;
      current = undefined;
    },
  });
  if (installed) {
    globalThis.fetch = wrapper;
    return disposable;
  }
  installed = true;
  wrapper = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const active = current;
    if (active === undefined) return originalFetch(input, init);
    const request = new Request(input, init);
    const url = new URL(request.url);
    if (url.pathname === `${API}/modes` && request.method === "GET") {
      return json(200, { version: 1, ...active.modes });
    }
    if (url.pathname === `${API}/modes/events`) {
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          modesController = controller;
          controller.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    }
    const opsMatch = new RegExp(`^${API}/threads/([^/]+)/ops$`).exec(url.pathname);
    if (opsMatch !== null && request.method === "GET") {
      const threadId = decodeURIComponent(opsMatch[1]!);
      return json(200, {
        version: 1,
        mode: modeFor(threadId),
        summary: { active: 1, activeScripts: 0 },
        tree: active.tree,
        roles: { roles: [], routes: {}, cooldowns: [] },
        todos: [],
        undelivered: [],
        holds: { total: 0, running: [], waiting: [] },
        flags: [],
        achat: null,
      });
    }
    if (new RegExp(`^${API}/threads/[^/]+/ops/events$`).test(url.pathname)) {
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    }
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

const nextRootId = () => `thread-ws-${++sequence}`;

const clickElement = async (el: Element | null) => {
  expect(el).not.toBeNull();
  await act(() => (el as HTMLElement).click());
};

const workspace = (rootId: string, initialFocusThreadId: string | null = null) => (
  <SidebarProvider>
    <OrchestratorWorkspace
      key={rootId}
      shown={ref(rootId)}
      root={ref(rootId)}
      initialFocusThreadId={initialFocusThreadId}
      background={false}
    />
  </SidebarProvider>
);

describe("OrchestratorWorkspace", () => {
  it("renders 3-zone landscape layout with CrewRail, Coordinator, and OpsStage at 1440x900", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await expect
      .poll(() =>
        document
          .querySelector('[data-umcode-orch-workspace="root"]')
          ?.getAttribute("data-umcode-deck-orientation"),
      )
      .toBe("horizontal");
    await expect
      .element(page.getByRole("complementary", { name: "Crew hierarchy and roles" }))
      .toBeVisible();
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
  });

  it("auto-flips to vertical orientation on portrait 900x1400 viewport", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(900, 1400);
    await using _screen = await render(workspace(rootId));

    await expect
      .poll(() =>
        document
          .querySelector('[data-umcode-orch-workspace="root"]')
          ?.getAttribute("data-umcode-deck-orientation"),
      )
      .toBe("vertical");
    expect(document.querySelector('aside[aria-label="Crew hierarchy and roles"]')).toBeNull();
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
  });

  it("renders Coord / Ops switcher on mobile 390x844 viewport", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(390, 844);
    await using _screen = await render(workspace(rootId));

    const coordBtn = page.getByRole("button", { name: "Coord", exact: true });
    const opsBtn = page.getByRole("button", { name: "Ops", exact: true });
    await expect.element(coordBtn).toBeVisible();
    await expect.element(opsBtn).toBeVisible();

    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    expect(document.querySelector('section[aria-label="Operations and live agents"]')).toBeNull();

    await clickElement(opsBtn.element());
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
    expect(document.querySelector('[data-umcode-pane="coordinator"]')).toBeNull();

    await clickElement(coordBtn.element());
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    expect(document.querySelector('section[aria-label="Operations and live agents"]')).toBeNull();
  });

  it("supports CrewRail nested Tree expand/collapse, Tree/List toggle, search filter, and + multi-pane split", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const tree = page.getByRole("tree", { name: "Agent delegation tree" });
    await expect.element(tree).toBeVisible();
    await expect.element(tree.getByText("Lead One")).toBeVisible();
    await expect.element(tree.getByText("Worker One")).toBeVisible();
    await expect.element(tree.getByText("Lead Two")).toBeVisible();

    await clickElement(page.getByRole("button", { name: "Collapse Lead One" }).element());
    await expect.element(tree.getByText("Worker One")).not.toBeInTheDocument();

    await clickElement(page.getByRole("button", { name: "Expand Lead One" }).element());
    await expect.element(tree.getByText("Worker One")).toBeVisible();

    await clickElement(page.getByRole("button", { name: "Flat list view" }).element());
    expect(document.querySelector('ul[role="tree"]')).toBeNull();
    await expect
      .element(
        page
          .getByRole("complementary", { name: "Crew hierarchy and roles" })
          .getByText("Worker One"),
      )
      .toBeVisible();

    await clickElement(page.getByRole("button", { name: "Hierarchy tree view" }).element());
    await expect.element(tree).toBeVisible();

    const search = page.getByPlaceholder("Search 3 agents…");
    await search.fill("Reviewer");
    await expect.element(tree.getByText("Lead Two")).toBeVisible();
    await expect.element(tree.getByText("Lead One")).not.toBeInTheDocument();

    await search.fill("");
    await expect.element(tree.getByText("Lead One")).toBeVisible();

    expect(document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-1"]`)).not.toBeNull();
    expect(document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-2"]`)).toBeNull();

    await clickElement(
      page.getByRole("button", { name: "Add Lead Two to multi-pane split" }).element(),
    );
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-2"]`))
      .not.toBeNull();
    expect(document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-1"]`)).not.toBeNull();
  });

  it("switches OpsStage tabs across Agents, Plan, Todos, Scripts, and Roles & Limits and toggles expand", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const selectTab = async (pattern: RegExp) => {
      const tab = page.getByRole("tab", { name: pattern });
      await expect.element(tab).toBeVisible();
      await clickElement(tab.element());
      await expect.poll(() => tab.element().getAttribute("aria-selected")).toBe("true");
    };

    await selectTab(/^Plan/);
    await selectTab(/^Todos/);
    await selectTab(/^Scripts/);
    await expect.element(page.getByText("No scripts have run in this thread.")).toBeVisible();

    await selectTab(/^Roles & Limits/);
    await expect.element(page.getByRole("group", { name: "Usage view" })).toBeVisible();

    await selectTab(/^Agents/);
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-1"]`))
      .not.toBeNull();

    await clickElement(page.getByRole("button", { name: "Expand operations stage" }).element());
    expect(document.querySelector('[data-umcode-pane="coordinator"]')).toBeNull();
    expect(document.querySelector('aside[aria-label="Crew hierarchy and roles"]')).toBeNull();

    await clickElement(page.getByRole("button", { name: "Restore split workspace" }).element());
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    await expect
      .element(page.getByRole("complementary", { name: "Crew hierarchy and roles" }))
      .toBeVisible();
  });

  it("keeps Settings, Crew, and Diff drawers mutually exclusive and closes on Escape", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1100, 800);
    await using _screen = await render(workspace(rootId));

    await clickElement(page.getByRole("button", { name: "Orchestrator settings" }).element());
    await expect.element(page.getByText("Orchestrator Settings")).toBeVisible();

    await clickElement(document.querySelector('button[aria-label="Toggle crew and roles rail"]'));
    await expect.element(page.getByText("Crew & Roles")).toBeVisible();
    await expect.element(page.getByText("Orchestrator Settings")).not.toBeInTheDocument();

    await clickElement(
      document.querySelector('button[aria-label="Open diffs and terminal drawer"]'),
    );
    await expect.element(page.getByText("Workspace Diff")).toBeVisible();
    await expect.element(page.getByText("Crew & Roles")).not.toBeInTheDocument();

    await act(() => {
      window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    });
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();
  });

  it("passes standard threads through ForkThreadChrome untouched and focuses member threads inside parent workspace", async () => {
    const rootId = nextRootId();
    const memberId = `${rootId}-lead-2`;
    const standardId = `${rootId}-plain`;
    using stub = installStub(rootId);
    stub.modes.members = [{ threadId: memberId, rootThreadId: rootId, roleSlug: "reviewer" }];
    localStorage.clear();
    await page.viewport(1440, 900);

    await using standard = await render(
      <SidebarProvider>
        <ForkThreadChrome target={target(standardId)} hidden={false}>
          <div data-testid="standard-chat">Standard chat body</div>
        </ForkThreadChrome>
      </SidebarProvider>,
    );
    await act(async () => stub.pushModes({ type: "changed", threadId: rootId, enabled: true }));
    await expect.element(page.getByText("Standard chat body")).toBeVisible();
    expect(standard.container.querySelector('[data-umcode-orch-workspace="root"]')).toBeNull();
    await standard.unmount();

    await using member = await render(
      <SidebarProvider>
        <ForkThreadChrome target={target(memberId)} hidden={false}>
          <div data-testid="member-fallback">Fallback</div>
        </ForkThreadChrome>
      </SidebarProvider>,
    );
    await act(async () => stub.pushModes({ type: "changed", threadId: rootId, enabled: true }));
    await expect
      .poll(() => member.container.querySelector('[data-umcode-orch-workspace="root"]'))
      .not.toBeNull();
    await expect
      .poll(() => member.container.querySelector(`[data-umcode-agent-pane="${memberId}"]`))
      .not.toBeNull();
    await expect.element(page.getByRole("button", { name: /Back to grid/ })).toBeVisible();
    expect(member.container.querySelector('[data-testid="member-fallback"]')).toBeNull();
  });
});
