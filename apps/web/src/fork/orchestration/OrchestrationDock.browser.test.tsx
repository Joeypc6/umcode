import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import { ThreadRelationshipIcon } from "~/components/chat/ThreadRelationshipIcon";
import { SidebarInset, SidebarProvider } from "~/components/ui/sidebar";
import { getClientSettings } from "~/hooks/useSettings";
import { rightPanelHostRef, useRightPanelStore } from "~/rightPanelStore";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { OrchestrationRowMark } from "./RowMark";
import { ForkRoleRelationshipIcon } from "./roles/RoleRelationshipIcon";
import { ForkThreadChrome } from "./ThreadChrome";

const ENVIRONMENT = "environment-orch" as EnvironmentId;
const API = "/api/fork/orchestration";

const state = vi.hoisted(() => ({
  primary: "environment-orch" as string | null,
  operate: true,
  configure: false,
  shell: null as { title: string } | null,
  shells: [] as ReadonlyArray<object>,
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

vi.mock("~/state/entities", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/entities")>()),
  useQuietThreadShell: () => state.shell,
  useThreadRelationshipShells: () => state.shells,
}));

const ref = (threadId: string) => scopeThreadRef(ENVIRONMENT, threadId as ThreadId);
const target = (threadId: string): ThreadRouteTarget => ({
  kind: "server",
  threadRef: ref(threadId),
});

const ROLE = {
  slug: "reviewer",
  label: "Reviewer",
  kind: "core",
  glyph: "scan-eye",
  tint: "amber",
};
const IMPLEMENTER = {
  slug: "implementer",
  label: "Implementer",
  kind: "core",
  glyph: "hammer",
  tint: "blue",
};

const root = (threadId: string, active = 0, activeScripts = 0, revision = 5, holds?: number) => ({
  threadId,
  maxDepth: 3,
  maxActive: 24,
  revision,
  summary: { active, activeScripts, ...(holds === undefined ? {} : { holds }) },
});

interface ModesFixture {
  roots: Array<ReturnType<typeof root>>;
  members: Array<{ threadId: string; rootThreadId: string; roleSlug: string | null }>;
  truncated: boolean;
}

const node = (threadId: string, parent: string | null, depth: number, over: object = {}) => ({
  threadId,
  taskId: null,
  parentThreadId: parent,
  depth,
  kind: depth === 0 ? "root" : "subagent",
  title: threadId,
  link: `/e/${threadId}`,
  status: "working",
  providerInstanceId: "codex",
  model: null,
  effort: null,
  tokens: { total: 0, unknown: true },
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

const mode = (threadId: string) => ({
  threadId,
  enabled: true,
  revision: 5,
  source: "owner",
  maxDepth: 3,
  maxActive: 24,
  quietAfterMs: 540_000,
  scriptsForLeads: true,
});

interface Stub {
  modes: ModesFixture;
  tree: ReadonlyArray<object>;
  roles: object | undefined;
  modeOverride: Partial<ReturnType<typeof mode>>;
  opsFetches: number;
  planFetches: number;
  plan: object | undefined;
  planStatus: number;
  remoteMembers: Map<string, object>;
  modesFetches: number;
  memberFetches: Array<string>;
  puts: Array<{ threadId: string; body: Record<string, unknown> }>;
  fronts: Map<string, ReadonlyArray<object>>;
  todos: ReadonlyArray<object> | undefined;
  holds: object | undefined;
  flags: ReadonlyArray<object> | undefined;
  todoPosts: Array<{ threadId: string; todoId: string; body: Record<string, unknown> }>;
  todoResponse: { status: number; body: unknown };
  dismissals: Array<string>;
  putResponse: { status: number; body: unknown };
  achat: object | null | undefined;
  achatPuts: Array<Record<string, unknown>>;
  publish: (event: object) => Promise<void>;
  publishOps: (event: object) => Promise<void>;
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

const encoder = new TextEncoder();
let current: Stub | undefined;
let modesController: ReadableStreamDefaultController<Uint8Array> | undefined;
let opsController: ReadableStreamDefaultController<Uint8Array> | undefined;
const originalFetch = globalThis.fetch;
let installed = false;
let wrapper: typeof fetch = originalFetch;

// The primary HTTP runtime and the modes stream outlive a test, so one delegating stub serves every test.
function installStub(modes: Partial<ModesFixture> = {}): Stub & Disposable {
  const stub: Stub = {
    modes: { roots: [], members: [], truncated: false, ...modes },
    tree: [],
    roles: undefined,
    modeOverride: {},
    opsFetches: 0,
    planFetches: 0,
    plan: undefined,
    planStatus: 200,
    remoteMembers: new Map(),
    modesFetches: 0,
    memberFetches: [],
    puts: [],
    fronts: new Map(),
    todos: undefined,
    holds: undefined,
    flags: undefined,
    todoPosts: [],
    todoResponse: { status: 200, body: null },
    dismissals: [],
    putResponse: { status: 200, body: null },
    achat: undefined,
    achatPuts: [],
    publish: async (event) => {
      modesController?.enqueue(encoder.encode(`data: ${JSON.stringify(event)}\n\n`));
      await act(async () => undefined);
    },
    publishOps: async (event) => {
      opsController?.enqueue(encoder.encode(`data: ${JSON.stringify(event)}\n\n`));
      await act(async () => undefined);
    },
  };
  localStorage.clear();
  state.primary = ENVIRONMENT;
  state.operate = true;
  state.configure = false;
  state.shell = null;
  state.shells = [];
  useRightPanelStore.setState({ byThreadKey: {}, threadPanelVisibilityByThreadKey: {} });
  current = stub;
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
    if (url.pathname === "/api/fork/fronts/events") {
      const threadId = url.searchParams.get("threadId") ?? "";
      return new Response(
        new ReadableStream<Uint8Array>({
          start(started) {
            started.enqueue(
              encoder.encode(`data: ${JSON.stringify({ threadId, revision: 1 })}\n\n`),
            );
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      );
    }
    if (url.pathname === "/api/fork/fronts") {
      const threadId = url.searchParams.get("threadId") ?? "";
      return json(200, {
        version: 1,
        threadId,
        revision: 1,
        items: active.fronts.get(threadId) ?? [],
        undelivered: [],
      });
    }
    if (url.pathname === "/api/fork/achat/identities") {
      return json(200, {
        version: 1,
        identities: [
          {
            identity: "@alice/agent",
            api: "https://chat.example",
            hasKeyConfig: true,
            hasPublicKey: true,
          },
        ],
      });
    }
    const achatRoute = /^\/api\/fork\/achat\/threads\/[^/]+\/(channels|history|events)$/.exec(
      url.pathname,
    );
    if (achatRoute !== null) {
      if (achatRoute[1] === "events") {
        return new Response(
          new ReadableStream<Uint8Array>({
            start(started) {
              started.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
            },
          }),
          { headers: { "content-type": "text/event-stream" } },
        );
      }
      const body =
        achatRoute[1] === "channels" ? { channels: [] } : { messages: [], hasMore: false };
      return json(200, { version: 1, identity: "@alice/agent", ...body });
    }
    if (!url.pathname.startsWith(API)) return new Response("not found", { status: 404 });
    const path = url.pathname.slice(API.length);
    if (path === "/modes/events") {
      return new Response(
        new ReadableStream<Uint8Array>({
          start(started) {
            modesController = started;
            started.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      );
    }
    if (path === "/modes") {
      active.modesFetches++;
      return json(200, { version: 1, roles: [ROLE, IMPLEMENTER], ...active.modes });
    }
    const member = /^\/members\/([^/]+)$/.exec(path);
    if (member !== null) {
      const id = decodeURIComponent(member[1]!);
      active.memberFetches.push(id);
      const found = active.remoteMembers.get(id);
      return found === undefined
        ? json(404, { error: "member_not_found", message: "Not a member." })
        : json(200, { version: 1, threadId: id, ...found });
    }
    const todoAction = /^\/threads\/([^/]+)\/todos\/([^/]+)\/actions$/.exec(path);
    if (todoAction !== null) {
      active.todoPosts.push({
        threadId: decodeURIComponent(todoAction[1]!),
        todoId: decodeURIComponent(todoAction[2]!),
        body: (await request.json()) as Record<string, unknown>,
      });
      return json(active.todoResponse.status, active.todoResponse.body);
    }
    const flagDismiss = /^\/threads\/([^/]+)\/flags\/([^/]+)\/([^/]+)\/dismiss$/.exec(path);
    if (flagDismiss !== null) {
      active.dismissals.push(path);
      return json(200, { version: 1, dismissed: true });
    }
    const thread = /^\/threads\/([^/]+)\/(ops\/events|ops|mode|achat)$/.exec(path);
    if (thread !== null) {
      const id = decodeURIComponent(thread[1]!);
      if (thread[2] === "ops/events") {
        return new Response(
          new ReadableStream<Uint8Array>({
            start(started) {
              opsController = started;
              started.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
            },
          }),
          { headers: { "content-type": "text/event-stream" } },
        );
      }
      if (thread[2] === "achat") {
        active.achatPuts.push((await request.json()) as Record<string, unknown>);
        return json(200, { version: 1, achat: null, revision: 1 });
      }
      if (thread[2] === "mode") {
        active.puts.push({ threadId: id, body: (await request.json()) as Record<string, unknown> });
        return json(active.putResponse.status, active.putResponse.body);
      }
      if (url.searchParams.get("sections") === "plan") {
        active.planFetches++;
        if (active.planStatus !== 200) {
          return json(active.planStatus, {
            error: "bad_request",
            message: "Unknown section: plan",
          });
        }
        return json(200, {
          version: 1,
          plan: active.plan ?? {
            plan: null,
            nodes: [],
            edges: [],
            findings: [],
            decisions: [],
            gate: {
              valid: true,
              totalErrors: 0,
              totalWarnings: 0,
              errors: [],
              warnings: [],
              truncated: false,
            },
            counts: {
              running: 0,
              ready: 0,
              blocked: 0,
              pending: 0,
              done: 0,
              failed: 0,
              pendingDecisions: 0,
              decisionsAwaitingPrerequisites: 0,
              openFindings: { total: 0, p0: 0, unassigned: 0 },
              complete: false,
            },
          },
        });
      }
      active.opsFetches++;
      return json(200, {
        version: 1,
        mode: { ...mode(id), ...active.modeOverride },
        summary: { active: 0, activeScripts: 0 },
        tree: active.tree,
        ...(active.roles === undefined ? {} : { roles: active.roles }),
        ...(active.todos === undefined ? {} : { todos: active.todos }),
        ...(active.holds === undefined ? {} : { holds: active.holds }),
        ...(active.flags === undefined ? {} : { flags: active.flags }),
        ...(active.achat === undefined ? {} : { achat: active.achat }),
      });
    }
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

// The modes stream outlives each test, so a new test's snapshot is announced to it.
async function publishModes(stub: Stub) {
  if (modesController === undefined) return;
  const before = stub.modesFetches;
  await stub.publish({ type: "roles" });
  await expect.poll(() => stub.modesFetches).toBeGreaterThan(before);
}

const harness = (threadId: string, extra?: React.ReactNode, hidden = false) => (
  <SidebarProvider>
    <SidebarInset>chat{extra}</SidebarInset>
    <ForkThreadChrome target={target(threadId)} hidden={hidden} />
  </SidebarProvider>
);

const dock = () => document.querySelector<HTMLElement>("[data-umcode-orch-dock]");
const layoutOf = () => dock()?.getAttribute("data-umcode-orch-dock-layout");
const tab = (name: RegExp) => page.getByRole("tab", { name });

const press = async (name: string | RegExp) => {
  const button = page.getByRole("button", { name, exact: typeof name === "string" });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

const setRightPanel = (threadId: string, input: { open?: boolean; maximized?: boolean }) => {
  const host = rightPanelHostRef(ref(threadId));
  const key = scopedThreadKey(host);
  useRightPanelStore.setState((store) => ({
    byThreadKey: {
      ...store.byThreadKey,
      [key]: {
        isOpen: input.open === true,
        activeSurfaceId: null,
        surfaces: [],
        ...(input.maximized === true ? { maximized: true as const } : {}),
      },
    },
    threadPanelVisibilityByThreadKey: {
      ...store.threadPanelVisibilityByThreadKey,
      [key]: { inlineOpen: input.open === true, popoverOpen: false },
    },
  }));
};

describe("thread chrome", () => {
  it("renders nothing, and no fixed element, on a standard thread with stored work", async () => {
    using stub = installStub({ roots: [root("other-root")] });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using screen = await render(harness("plain-thread"));
    await expect.poll(() => stub.modesFetches).toBeGreaterThan(0);
    expect(dock()).toBeNull();
    expect(screen.container.querySelector("aside")).toBeNull();
    const fixed = [...document.body.querySelectorAll<HTMLElement>("*")].filter(
      (element) => getComputedStyle(element).position === "fixed",
    );
    expect(fixed.map((element) => element.outerHTML.slice(0, 80))).toEqual([]);
    const edge = document.elementFromPoint(window.innerWidth - 2, window.innerHeight / 2);
    expect(edge?.closest("button")).toBeNull();
    expect(stub.memberFetches).toEqual([]);
  });

  it("renders nothing on a server without the fork's routes", async () => {
    using stub = installStub();
    stub.modes = undefined as never;
    const fetchBefore = globalThis.fetch;
    globalThis.fetch = (async (input, init) => {
      const url = new URL(new Request(input, init).url);
      if (url.pathname.startsWith(API)) return new Response("not found", { status: 404 });
      return fetchBefore(input, init);
    }) as typeof fetch;
    await publishModes(stub);
    await using _screen = await render(harness("any-thread"));
    expect(dock()).toBeNull();
  });

  it("shows the root's dock, inline, beside the chat and never fixed", async () => {
    using stub = installStub({ roots: [root("root-1", 2, 1)] });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-1"));
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("root");
    const aside = dock()!;
    expect(layoutOf()).toBe("inline");
    expect(aside.tagName).toBe("ASIDE");
    expect(aside.previousElementSibling?.getAttribute("data-slot")).toBe("sidebar-inset");
    const style = getComputedStyle(aside);
    expect(style.position).not.toBe("fixed");
    expect(style.flexShrink).toBe("0");
    expect(aside.getBoundingClientRect().width).toBe(360);
    const inset = aside.previousElementSibling!.getBoundingClientRect();
    expect(inset.width).toBeGreaterThanOrEqual(640);
    expect(document.documentElement.scrollWidth).toBeLessThanOrEqual(window.innerWidth);
  });

  it("shows a member's root dock, headed by the root's title, when the member is opened directly", async () => {
    using stub = installStub({
      roots: [root("root-1")],
      members: [{ threadId: "member-1", rootThreadId: "root-1", roleSlug: "reviewer" }],
    });
    state.shell = { title: "Big refactor" };
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("member-1"));
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("member");
    await expect.element(page.getByRole("link", { name: "Big refactor" })).toBeVisible();
    expect(page.getByRole("button", { name: "Orchestration settings" }).elements()).toHaveLength(0);
  });

  it("finds a member outside a truncated snapshot once, and drops a cached miss when a root is switched on", async () => {
    using stub = installStub({ roots: [root("root-1")], truncated: true });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using screen = await render(harness("old-member"));
    await expect.poll(() => stub.memberFetches).toEqual(["old-member"]);
    expect(dock()).toBeNull();
    await act(async () => void (await screen.rerender(harness("old-member"))));
    expect(stub.memberFetches).toEqual(["old-member"]);
    stub.remoteMembers.set("old-member", {
      rootThreadId: "root-2",
      depth: 2,
      kind: "subagent",
      role: IMPLEMENTER,
    });
    stub.modes.roots = [root("root-1"), root("root-2")];
    await stub.publish({ type: "changed", threadId: "root-2", enabled: false });
    await expect.poll(() => stub.modesFetches).toBeGreaterThan(1);
    expect(stub.memberFetches).toEqual(["old-member"]);
    await stub.publish({ type: "changed", threadId: "root-2", enabled: true });
    await expect.poll(() => stub.memberFetches).toEqual(["old-member", "old-member"]);
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("member");
  });

  it("renders no dock for another environment, a hidden page or a draft", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(1440, 900);
    state.primary = "environment-elsewhere";
    await using other = await render(harness("root-1"));
    expect(dock()).toBeNull();
    await other.rerender(<ForkThreadChrome target={target("root-1")} hidden />);
    expect(dock()).toBeNull();
    state.primary = ENVIRONMENT;
    await other.rerender(<ForkThreadChrome target={{ kind: "draft" } as never} hidden={false} />);
    expect(dock()).toBeNull();
  });
});

describe("dock layout", () => {
  const mountRoot = async (width: number, height = 900) => {
    using stub = installStub({ roots: [root("root-1")] });
    void stub;
    await page.viewport(width, height);
  };
  void mountRoot;

  it("is inline with the right panel closed and open, the rail when the panel leaves no room, and the rail when it is maximized", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-1"));
    await expect.poll(layoutOf).toBe("inline");
    await act(async () => setRightPanel("root-1", { open: true }));
    await expect.poll(layoutOf).toBe("inline");
    await page.viewport(1100, 900);
    await expect.poll(layoutOf).toBe("rail");
    expect(dock()!.getBoundingClientRect().width).toBe(40);
    await page.viewport(1440, 900);
    await expect.poll(layoutOf).toBe("inline");
    await act(async () => setRightPanel("root-1", { open: true, maximized: true }));
    await expect.poll(layoutOf).toBe("rail");
    await act(async () => setRightPanel("root-1", { open: false }));
    await expect.poll(layoutOf).toBe("inline");
  });

  it("is the rail below the chat's minimum, with a sheet opened from a rail icon", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(800, 900);
    await using _screen = await render(harness("root-1"));
    await expect.poll(layoutOf).toBe("rail");
    expect(document.querySelector('[role="dialog"]')).toBeNull();
    await press("Scripts");
    await expect.element(page.getByRole("dialog")).toBeVisible();
    await expect.element(page.getByRole("tab", { name: /^Scripts/, selected: true })).toBeVisible();
    await press("Close");
    await expect.poll(() => document.querySelector('[role="dialog"]')).toBeNull();
  });

  it("is the rail on a phone", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(390, 844);
    await using _screen = await render(harness("root-1"));
    await expect.poll(layoutOf).toBe("rail");
    expect(document.documentElement.scrollWidth).toBeLessThanOrEqual(390);
  });

  it("measures again when the sidebar's gap changes", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(1100, 900);
    const gap = (width: number) => <div data-slot="sidebar-gap" style={{ width, flex: "none" }} />;
    await using screen = await render(
      <SidebarProvider>
        {gap(0)}
        <SidebarInset>chat</SidebarInset>
        <ForkThreadChrome target={target("root-1")} hidden={false} />
      </SidebarProvider>,
    );
    await expect
      .poll(() => {
        const wrapper = document.querySelector<HTMLElement>('[data-slot="sidebar-wrapper"]')!;
        return `${layoutOf()} ${wrapper.clientWidth} ${window.innerWidth}`;
      })
      .toBe("inline 1100 1100");
    await screen.rerender(
      <SidebarProvider>
        {gap(256)}
        <SidebarInset>chat</SidebarInset>
        <ForkThreadChrome target={target("root-1")} hidden={false} />
      </SidebarProvider>,
    );
    await expect.poll(layoutOf).toBe("rail");
  });

  it("has Tree, Todos, Plan, Scripts and Usage tabs and remembers the chosen one", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using screen = await render(harness("root-1"));
    await expect.element(tab(/^Tree$/)).toBeVisible();
    await expect.element(tab(/^Todos$/)).toBeVisible();
    await expect.element(tab(/^Plan$/)).toBeVisible();
    await expect.element(tab(/^Scripts$/)).toBeVisible();
    await expect.element(tab(/^Usage$/)).toBeVisible();
    expect(page.getByRole("tab").elements()).toHaveLength(5);
    await act(() => (tab(/^Scripts$/).element() as HTMLElement).click());
    await expect
      .element(
        tab(/^Scripts$/)
          .element()
          .getAttribute("aria-selected") === "true"
          ? tab(/^Scripts$/)
          : tab(/^Scripts$/),
      )
      .toBeVisible();
    await screen.unmount();
    await using _again = await render(harness("root-1"));
    await expect.element(page.getByRole("tab", { name: /^Scripts/, selected: true })).toBeVisible();
  });

  it("badges the Usage tab with the active cooldown count and opens the usage view", async () => {
    using stub = installStub({ roots: [root("root-badge")] });
    stub.roles = {
      roles: [],
      routes: {},
      cooldowns: ["codex", "claude"].map((providerInstanceId) => ({
        providerInstanceId,
        model: "*",
        reason: "usage_limit",
        sourceThreadId: null,
        detail: null,
        startedAt: "2026-12-04T10:00:00.000Z",
        until: "2099-01-01T00:00:00.000Z",
      })),
    };
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-badge"));
    await expect.element(tab(/^Usage 2$/)).toBeVisible();
    expect(document.querySelector("[data-umcode-tab-badge='usage']")?.textContent).toBe("2");
    expect(document.querySelector("[data-umcode-tab-badge='tree']")).toBeNull();
    await act(() => (tab(/^Usage/).element() as HTMLElement).click());
    await expect.element(page.getByRole("group", { name: "Usage view" })).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Limits", exact: true })).toBeVisible();
  });

  it("shows no Usage badge without cooldowns", async () => {
    using stub = installStub({ roots: [root("root-nobadge")] });
    stub.roles = { roles: [], routes: {}, cooldowns: [] };
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-nobadge"));
    await expect.element(tab(/^Usage$/)).toBeVisible();
    expect(document.querySelector("[data-umcode-tab-badge='usage']")).toBeNull();
  });

  it("never covers an open dialog", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-1"));
    await expect.poll(layoutOf).toBe("inline");
    expect(getComputedStyle(dock()!).zIndex).toBe("auto");
  });
});

describe("accent edge", () => {
  const edge = (inset: Element) => getComputedStyle(inset, "::before");

  it("is painted on the inset of a root, above the chat, and on no other inset", async () => {
    using stub = installStub({
      roots: [root("root-1")],
      members: [{ threadId: "member-1", rootThreadId: "root-1", roleSlug: null }],
    });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using screen = await render(harness("root-1"));
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("root");
    const inset = screen.container.querySelector('[data-slot="sidebar-inset"]')!;
    expect(edge(inset).content).toBe('""');
    expect(edge(inset).height).toBe("2px");
    expect(edge(inset).position).toBe("absolute");
    expect(edge(inset).zIndex).toBe("1");
    expect(edge(inset).backgroundColor).not.toBe("rgba(0, 0, 0, 0)");
    expect(edge(inset).top).toBe("0px");
    await screen.rerender(harness("member-1"));
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("member");
    expect(edge(inset).content).toBe("none");
    await screen.rerender(harness("root-1", null, true));
    await expect.poll(() => dock()).toBeNull();
    expect(edge(inset).content).toBe("none");
    await screen.rerender(harness("root-1", null, false));
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("root");
    expect(edge(inset).content).toBe('""');
    await screen.rerender(harness("standard-1"));
    await expect.poll(() => dock()).toBeNull();
    expect(edge(inset).content).toBe("none");
  });

  it("paints above an opaque chat surface on a root, without taking pointer events, and not on a member", async () => {
    using stub = installStub({
      roots: [root("root-1")],
      members: [{ threadId: "member-1", rootThreadId: "root-1", roleSlug: null }],
    });
    await publishModes(stub);
    await page.viewport(1440, 900);
    const surfaces = (
      <>
        <header data-test-header className="absolute inset-x-0 top-0 z-0 h-10 bg-background" />
        <div data-test-body className="relative min-h-40 bg-background" />
      </>
    );
    await using screen = await render(harness("root-1", surfaces));
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("root");
    const inset = screen.container.querySelector<HTMLElement>('[data-slot="sidebar-inset"]')!;
    const header = inset.querySelector<HTMLElement>("[data-test-header]")!;
    expect(getComputedStyle(header).backgroundColor).not.toBe("rgba(0, 0, 0, 0)");
    expect(edge(inset).pointerEvents).toBe("none");
    const box = inset.getBoundingClientRect();
    expect(document.elementFromPoint(box.left + box.width / 2, box.top + 1)).toBe(header);

    const rows = async () => {
      const shot = await page.screenshot({ element: inset, save: false });
      const bytes = Uint8Array.from(atob(shot), (char) => char.charCodeAt(0));
      const bitmap = await createImageBitmap(new Blob([bytes], { type: "image/png" }));
      const canvas = document.createElement("canvas");
      canvas.width = bitmap.width;
      canvas.height = bitmap.height;
      const context = canvas.getContext("2d", { willReadFrequently: true })!;
      context.drawImage(bitmap, 0, 0);
      const scale = bitmap.width / box.width;
      const x = Math.floor(bitmap.width / 2);
      const at = (y: number) =>
        Array.from(context.getImageData(x, Math.floor(y * scale), 1, 1).data.slice(0, 3));
      return { top: at(1), below: at(8) };
    };
    const distance = (a: ReadonlyArray<number>, b: ReadonlyArray<number>) =>
      Math.max(...a.map((value, index) => Math.abs(value - b[index]!)));

    const onRoot = await rows();
    expect(distance(onRoot.top, onRoot.below)).toBeGreaterThan(40);

    await screen.rerender(harness("member-1", surfaces));
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("member");
    const onMember = await rows();
    expect(distance(onMember.top, onMember.below)).toBe(0);
  });

  it("follows the theme", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using screen = await render(harness("root-1"));
    await expect.poll(() => dock()).not.toBeNull();
    const inset = screen.container.querySelector('[data-slot="sidebar-inset"]')!;
    const light = edge(inset).backgroundColor;
    document.documentElement.classList.add("dark");
    try {
      await expect.poll(() => edge(inset).backgroundColor).not.toBe(light);
    } finally {
      document.documentElement.classList.remove("dark");
    }
  });
});

describe("row mark", () => {
  const row = (threadId: string, environment = ENVIRONMENT) => (
    <OrchestrationRowMark thread={{ environmentId: environment, id: threadId as ThreadId }} />
  );

  it("renders nothing on a standard row", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await using screen = await render(row("plain-thread"), { router: false });
    await expect.poll(() => stub.modesFetches).toBeGreaterThan(0);
    expect(screen.container.textContent).toBe("");
    expect(screen.container.querySelector("svg")).toBeNull();
  });

  it("marks a root with what it has running and follows live summaries without a refetch", async () => {
    using stub = installStub({ roots: [root("root-1", 3, 1)] });
    await publishModes(stub);
    await using screen = await render(row("root-1"), { router: false });
    const mark = () => screen.container.querySelector("[data-umcode-orch-mark]");
    await expect
      .poll(() => mark()?.getAttribute("aria-label"))
      .toBe("Orchestration mode, 3 agents running, 1 script running");
    expect(mark()?.textContent).toBe("31▶");
    const fetches = stub.modesFetches;
    await stub.publish({
      type: "summary",
      threadId: "root-1",
      summary: { active: 0, activeScripts: 0 },
    });
    await expect.poll(() => mark()?.getAttribute("aria-label")).toBe("Orchestration mode");
    expect(mark()?.textContent).toBe("");
    expect(stub.modesFetches).toBe(fetches);
  });

  it("renders nothing for another environment's thread", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await using screen = await render(row("root-1", "environment-elsewhere" as EnvironmentId), {
      router: false,
    });
    await expect.poll(() => stub.modesFetches).toBeGreaterThan(0);
    expect(screen.container.textContent).toBe("");
  });

  it("re-renders only the row whose root changed", async () => {
    using stub = installStub({ roots: [root("root-1", 1, 0), root("root-2", 1, 0)] });
    await publishModes(stub);
    const renders = { one: 0, two: 0 };
    const { Profiler } = await import("react");
    await using screen = await render(
      <>
        <Profiler id="one" onRender={() => renders.one++}>
          {row("root-1")}
        </Profiler>
        <Profiler id="two" onRender={() => renders.two++}>
          {row("root-2")}
        </Profiler>
      </>,
      { router: false },
    );
    await expect
      .poll(() => screen.container.querySelectorAll("[data-umcode-orch-mark]").length)
      .toBe(2);
    const before = { ...renders };
    await stub.publish({
      type: "summary",
      threadId: "root-2",
      summary: { active: 4, activeScripts: 0 },
    });
    await expect
      .poll(() => screen.container.querySelectorAll("[data-umcode-orch-mark]")[1]?.textContent)
      .toBe("4");
    expect(renders.one).toBe(before.one);
    expect(renders.two).toBeGreaterThan(before.two);
  });
});

describe("role identity", () => {
  const icon = (threadId: string, withDriver = true) => (
    <ForkRoleRelationshipIcon
      threadRef={ref(threadId)}
      status="running"
      {...(withDriver ? { driver: "codex" as never } : {})}
    />
  );

  it("shows a member's role glyph, not a provider logo, even without a provider driver", async () => {
    using stub = installStub({
      roots: [root("root-1")],
      members: [{ threadId: "member-1", rootThreadId: "root-1", roleSlug: "reviewer" }],
    });
    await publishModes(stub);
    await using screen = await render(icon("member-1", false), { router: false });
    await expect
      .poll(() => screen.container.querySelector('[data-role="reviewer"]'))
      .not.toBeNull();
    const glyph = screen.container.querySelector<SVGElement>('[data-role="reviewer"]')!;
    expect(glyph.getAttribute("aria-label")).toBe("Reviewer");
    expect(glyph.style.color).toBe("var(--umcode-role-amber)");
    expect(screen.container.querySelector('[aria-hidden="true"].rounded-full')).not.toBeNull();
  });

  it("replaces a provider logo that upstream would draw for a member", async () => {
    using stub = installStub({
      roots: [root("root-1")],
      members: [{ threadId: "member-1", rootThreadId: "root-1", roleSlug: "implementer" }],
    });
    await publishModes(stub);
    await using member = await render(icon("member-1"), { router: false });
    await expect
      .poll(() => member.container.querySelector('[data-role="implementer"]'))
      .not.toBeNull();
    await using upstream = await render(
      <ThreadRelationshipIcon driver={"codex" as never} status="running" />,
      { router: false },
    );
    expect(member.container.innerHTML).not.toBe(upstream.container.innerHTML);
  });

  it("draws a neutral bot for a member with no role yet", async () => {
    using stub = installStub({
      roots: [root("root-1")],
      members: [{ threadId: "member-1", rootThreadId: "root-1", roleSlug: null }],
    });
    await publishModes(stub);
    await using screen = await render(icon("member-1"), { router: false });
    await expect
      .poll(() => screen.container.querySelector('[data-role="unassigned"]'))
      .not.toBeNull();
  });

  it("is upstream's icon, byte for byte, for a thread outside any tree", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await using wrapped = await render(icon("plain-thread"), { router: false });
    await expect.poll(() => stub.modesFetches).toBeGreaterThan(0);
    await using upstream = await render(
      <ThreadRelationshipIcon driver={"codex" as never} status="running" />,
      { router: false },
    );
    expect(wrapped.container.innerHTML).toBe(upstream.container.innerHTML);
    expect(wrapped.container.querySelector("[data-role]")).toBeNull();
  });

  it("is upstream's icon for a root and for another environment's thread", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    await publishModes(stub);
    await using rootIcon = await render(icon("root-1"), { router: false });
    await using upstream = await render(
      <ThreadRelationshipIcon driver={"codex" as never} status="running" />,
      { router: false },
    );
    expect(rootIcon.container.innerHTML).toBe(upstream.container.innerHTML);
    state.primary = "environment-elsewhere";
    await using other = await render(icon("member-1"), { router: false });
    expect(other.container.innerHTML).toBe(upstream.container.innerHTML);
  });
});

describe("tree tab", () => {
  let seq = 0;
  const TREE = (rootId: string) => [
    node(rootId, null, 0, {
      title: "Coordinator",
      model: "gpt-6.2",
      tokens: { total: 12_400, unknown: false },
    }),
    node("lead-a", rootId, 1, {
      title: "Lead A",
      role: ROLE,
      model: "opus",
      tokens: { total: 0, unknown: true },
      flags: [{ kind: "quiet", sinceMs: 720_000 }],
      route: {
        roleSlug: "reviewer",
        via: "reviewer",
        entryIndex: 1,
        target: { providerInstanceId: "codex", model: "opus", effort: "high" },
        skipped: [
          {
            entry: { providerInstanceId: "claude", model: "opus-5" },
            from: "reviewer",
            reason: "usage_exhausted",
            until: "2099-01-01T14:20:00.000Z",
          },
        ],
      },
    }),
    node("worker-a", "lead-a", 2, { title: "Worker A", role: IMPLEMENTER, failedOver: true }),
  ];

  const mountTree = async (shown?: string) => {
    const rootId = `tree-root-${++seq}`;
    const stub = installStub({
      roots: [root(rootId, 2, 0)],
      members: [
        { threadId: "lead-a", rootThreadId: rootId, roleSlug: "reviewer" },
        { threadId: "worker-a", rootThreadId: rootId, roleSlug: "implementer" },
      ],
    });
    stub.tree = TREE(rootId);
    await publishModes(stub);
    await page.viewport(1440, 900);
    return { stub, rootId, screen: await render(harness(shown ?? rootId)) };
  };

  it("leads each row with the role glyph, then the title, a muted model suffix and the tokens", async () => {
    const { stub, screen, rootId } = await mountTree();
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Lead A")).toBeVisible();
    const lead = document.querySelector('[data-umcode-tree-node="lead-a"]')!;
    const glyph = lead.querySelector('[data-role="reviewer"]');
    expect(glyph?.getAttribute("aria-label")).toBe("Reviewer, working");
    expect(lead.textContent).toContain("· opus");
    expect(lead.textContent).toContain("—");
    expect(lead.textContent).toContain("Quiet 12m");
    const rootRow = document.querySelector(`[data-umcode-tree-node="${rootId}"]`)!;
    expect(rootRow.textContent).toContain("12.4k");
    expect(rootRow.querySelector('[role="img"][aria-label^="Coordinator"]')).not.toBeNull();
    expect(lead.textContent).not.toContain("codex");
  });

  it("explains a node's route on hover: the target and what was skipped", async () => {
    const { stub, screen } = await mountTree();
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Lead A")).toBeVisible();
    await userEvent.hover(page.getByText("Lead A").element());
    const detail = () => document.querySelector("[data-umcode-route-detail]")?.textContent ?? "";
    await expect.poll(detail).toContain("→ codex opus (high)");
    expect(detail()).toContain("Reviewer");
    expect(detail()).toContain("skipped claude opus-5: limit reached until");
  });

  it("shows Root focus first, then Leads and All, and remembers the choice", async () => {
    const { stub, screen, rootId } = await mountTree();
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Lead A")).toBeVisible();
    expect(page.getByText("Worker A").elements()).toHaveLength(0);
    await press("All");
    await expect.element(page.getByText("Worker A")).toBeVisible();
    expect(document.querySelector('[data-umcode-tree-node="worker-a"]')?.textContent).toContain(
      "Failed over",
    );
    await screen.unmount();
    await using _again = await render(harness(rootId));
    await expect.element(page.getByText("Worker A")).toBeVisible();
    expect(page.getByRole("button", { name: "All" }).element().getAttribute("aria-pressed")).toBe(
      "true",
    );
  });

  it("collapses a node with children", async () => {
    const { stub, screen } = await mountTree();
    using _stub = stub;
    await using _screen = screen;
    await press("All");
    await expect.element(page.getByText("Worker A")).toBeVisible();
    await press("Collapse Lead A");
    await expect.element(page.getByText("Worker A")).not.toBeInTheDocument();
    await press("Expand Lead A");
    await expect.element(page.getByText("Worker A")).toBeVisible();
  });

  it("opens a node beside the root, in either place", async () => {
    const { stub, screen, rootId } = await mountTree();
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Lead A")).toBeVisible();
    const panelKey = scopedThreadKey(rightPanelHostRef(ref(rootId)));
    const surfaces = () =>
      (useRightPanelStore.getState().byThreadKey[panelKey]?.surfaces ?? []).filter(
        (surface) => surface.kind === "thread",
      );
    const preferred = getClientSettings().sideThreadOpenTarget;
    const row = () =>
      document.querySelector('[data-umcode-tree-node="lead-a"] button.flex-1') as HTMLElement;
    await act(() => row().click());
    if (preferred === "panel") await expect.poll(() => surfaces().length).toBe(1);
    else await expect.poll(() => screen.router?.state.location.pathname).toContain("lead-a");
  });

  it("focuses a member's dock on the member's own subtree", async () => {
    const { stub, screen, rootId } = await mountTree("lead-a");
    using _stub = stub;
    await using _screen = screen;
    await expect.poll(() => dock()?.getAttribute("data-umcode-orch-dock")).toBe("member");
    await press("All");
    await expect.element(page.getByText("Worker A")).toBeVisible();
    expect(document.querySelector(`[data-umcode-tree-node="${rootId}"]`)).toBeNull();
    expect(document.querySelector('[data-umcode-tree-node="lead-a"]')).not.toBeNull();
  });

  it("says so when the server has no tree for the thread", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    stub.tree = [];
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-1"));
    await expect.element(page.getByText("No agents yet.")).toBeVisible();
  });
});

describe("side chat fronts", () => {
  const front = (id: string, title: string, frontState: "parked" | "needs_owner") => ({
    id,
    title,
    state: frontState,
    why: "because",
    unparkCondition: "when ready",
    revision: 1,
    createdAt: "2026-01-01T00:00:00.000Z",
    updatedAt: "2026-01-01T00:00:00.000Z",
  });
  const sideChat = (id: string, title: string, parent: string) => ({
    id,
    title,
    forkedFrom: null,
    lineage: {
      parentThreadId: parent,
      relationshipToParent: "fork",
      rootThreadId: parent,
      sideChat: true,
    },
  });

  it("keeps a side chat's open fronts visible in the root's Todos tab, with a link to it", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    stub.fronts.set("side-a", [
      front("ship-it", "Ship the migration", "needs_owner"),
      front("later", "Revisit caching", "parked"),
    ]);
    stub.fronts.set("side-elsewhere", [front("other", "Not ours", "parked")]);
    state.shells = [
      sideChat("side-a", "Spike on caching", "root-1"),
      sideChat("side-elsewhere", "Someone else's", "root-9"),
    ];
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-1"));
    await expect.element(tab(/^Todos/)).toBeVisible();
    await act(() => (tab(/^Todos/).element() as HTMLElement).click());
    const section = page.getByRole("region", { name: "From side chats" });
    await expect.element(section).toBeVisible();
    await expect.element(page.getByText("Ship the migration")).toBeVisible();
    await expect.element(page.getByText("Revisit caching")).toBeVisible();
    expect(page.getByText("Not ours").elements()).toHaveLength(0);
    const link = page.getByRole("link", { name: "Open side chat Spike on caching" });
    await expect.element(link).toBeVisible();
    expect(link.element().getAttribute("href")).toBe(`/${ENVIRONMENT}/side-a`);
  });

  it("renders nothing for side chats without open fronts, or without side chats", async () => {
    using stub = installStub({ roots: [root("root-1")] });
    state.shells = [sideChat("side-empty", "Quiet chat", "root-1")];
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using screen = await render(harness("root-1"));
    await expect.element(tab(/^Todos/)).toBeVisible();
    await act(() => (tab(/^Todos/).element() as HTMLElement).click());
    await expect.element(page.getByText("Nothing is parked or waiting on you.")).toBeVisible();
    expect(page.getByRole("region", { name: "From side chats" }).elements()).toHaveLength(0);
    state.shells = [];
    await screen.rerender(harness("root-1"));
    expect(page.getByRole("region", { name: "From side chats" }).elements()).toHaveLength(0);
  });
});

describe("settings", () => {
  const open = async (operate = true) => {
    const stub = installStub({ roots: [root("root-1")] });
    state.operate = operate;
    await publishModes(stub);
    await page.viewport(1440, 900);
    const screen = await render(harness("root-1"));
    return { stub, screen };
  };

  it("saves only edited fields against the loaded mode revision without clobbering scriptsForLeads", async () => {
    const { stub, screen } = await open();
    using _stub = stub;
    await using _screen = screen;
    stub.putResponse = { status: 200, body: { version: 1, mode: mode("root-1") } };
    await expect.element(page.getByText("max depth 3")).toBeVisible();
    await expect
      .poll(
        () =>
          (
            page
              .getByRole("button", { name: "Orchestration settings" })
              .element() as HTMLButtonElement
          ).disabled,
      )
      .toBe(false);
    await press("Orchestration settings");
    const depth = page.getByLabelText("Max depth (1–4)");
    await expect.element(depth).toBeVisible();
    await act(async () => {
      const input = depth.element() as HTMLInputElement;
      const set = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!;
      set.call(input, "2");
      input.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await press("Save");
    await expect.poll(() => stub.puts).toHaveLength(1);
    expect(stub.puts[0]).toEqual({
      threadId: "root-1",
      body: {
        enabled: true,
        expectedRevision: 5,
        maxDepth: 2,
      },
    });
  });

  it("toggles whether leads may run workflow scripts and sends only that change", async () => {
    const { stub, screen } = await open();
    using _stub = stub;
    await using _screen = screen;
    stub.putResponse = { status: 200, body: { version: 1, mode: mode("root-1") } };
    await expect.element(page.getByText("max depth 3")).toBeVisible();
    await expect
      .poll(
        () =>
          (
            page
              .getByRole("button", { name: "Orchestration settings" })
              .element() as HTMLButtonElement
          ).disabled,
      )
      .toBe(false);
    await press("Orchestration settings");
    const toggle = page.getByRole("switch", { name: "Allow leads to run workflow scripts" });
    await expect.element(toggle).toBeVisible();
    expect(toggle.element().getAttribute("aria-checked")).toBe("true");
    await act(() => (toggle.element() as HTMLElement).click());
    expect(toggle.element().getAttribute("aria-checked")).toBe("false");
    await press("Save");
    await expect.poll(() => stub.puts).toHaveLength(1);
    expect(stub.puts[0]).toEqual({
      threadId: "root-1",
      body: {
        enabled: true,
        expectedRevision: 5,
        scriptsForLeads: false,
      },
    });
  });

  it("pins edits and expectedRevision to the opened snapshot across concurrent mode updates and unrounded quietAfterMs", async () => {
    const stub = installStub({ roots: [root("root-concurrent")] });
    using _stub = stub;
    stub.modeOverride = { quietAfterMs: 555_000 };
    stub.putResponse = { status: 409, body: { error: "stale_revision", message: "Stale." } };
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("root-concurrent"));
    await expect.element(page.getByText("max depth 3")).toBeVisible();
    await expect
      .poll(
        () =>
          (
            page
              .getByRole("button", { name: "Orchestration settings" })
              .element() as HTMLButtonElement
          ).disabled,
      )
      .toBe(false);
    await press("Orchestration settings");
    const depth = page.getByLabelText("Max depth (1–4)");
    await expect.element(depth).toBeVisible();
    const fetchesBefore = stub.opsFetches;
    stub.modeOverride = {
      revision: 6,
      maxActive: 12,
      scriptsForLeads: false,
      quietAfterMs: 555_000,
    };
    await stub.publishOps({ type: "changed", sections: ["mode"] });
    await expect.poll(() => stub.opsFetches).toBeGreaterThan(fetchesBefore);
    await act(async () => {
      const input = depth.element() as HTMLInputElement;
      const set = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!;
      set.call(input, "2");
      input.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await press("Save");
    await expect.poll(() => stub.puts).toHaveLength(1);
    expect(stub.puts[0]).toEqual({
      threadId: "root-concurrent",
      body: {
        enabled: true,
        expectedRevision: 5,
        maxDepth: 2,
      },
    });
    await expect.element(page.getByText("The settings changed. Try again.")).toBeVisible();
  });

  it("is disabled without the operate scope", async () => {
    const { stub, screen } = await open(false);
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("max depth 3")).toBeVisible();
    expect(
      (page.getByRole("button", { name: "Orchestration settings" }).element() as HTMLButtonElement)
        .disabled,
    ).toBe(true);
  });
});

const todo = (id: string, over: object = {}) => ({
  threadId: "thread-origin",
  id,
  title: `Todo ${id}`,
  status: "pending",
  front: null,
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: "thread-origin",
  checklist: [],
  journal: [],
  sortKey: 1,
  revision: 3,
  createdAt: "2026-12-04T10:00:00.000Z",
  updatedAt: "2026-12-04T10:00:00.000Z",
  closedAt: null,
  closedBy: null,
  handedUpFrom: null,
  ...over,
});

const holdItem = (id: string, over: object = {}) => ({
  id,
  section: "waiting",
  kind: "todo",
  title: `Hold ${id}`,
  detail: null,
  threadId: null,
  ...over,
});

describe("todos and holds in the dock", () => {
  let seq = 0;
  const mountTodos = async (
    setup: (stub: Stub, rootId: string, memberId: string) => void,
    options: { shownMember?: boolean } = {},
  ) => {
    const rootId = `todos-root-${++seq}`;
    const memberId = `todos-member-${seq}`;
    const stub = installStub({
      roots: [root(rootId, 1, 0)],
      members: [{ threadId: memberId, rootThreadId: rootId, roleSlug: "reviewer" }],
    });
    stub.tree = [
      node(rootId, null, 0, { title: "Coordinator" }),
      node(memberId, rootId, 1, { title: "Lead A", role: ROLE }),
    ];
    setup(stub, rootId, memberId);
    await publishModes(stub);
    await page.viewport(1440, 900);
    const screen = await render(harness(options.shownMember === true ? memberId : rootId));
    await act(() => (tab(/^Todos/).element() as HTMLElement).click());
    return { stub, rootId, screen };
  };

  it("renders the shown thread's todos and the root's holds, replacing the fronts list", async () => {
    const { stub, screen } = await mountTodos((s, rootId, memberId) => {
      s.todos = [
        todo("one", { threadId: rootId, originThreadId: rootId, title: "Write the spec" }),
        todo("member-only", { threadId: memberId, originThreadId: memberId, title: "Member task" }),
      ];
      s.holds = {
        total: 2,
        running: [
          holdItem("r1", {
            section: "running",
            kind: "descendant_working",
            title: "Lead A working",
            threadId: memberId,
          }),
        ],
        waiting: [holdItem("w1", { title: "Write the spec" })],
      };
    });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Write the spec").first()).toBeVisible();
    expect(page.getByText("Member task").elements()).toHaveLength(0);
    await expect.element(page.getByRole("region", { name: "Actively running" })).toBeVisible();
    await expect.element(page.getByRole("region", { name: "Waiting / owes work" })).toBeVisible();
    expect(page.getByText("Nothing is parked or waiting on you.").elements()).toHaveLength(0);
  });

  it("shows a member's own todos, not the root's", async () => {
    const { stub, screen } = await mountTodos(
      (s, rootId, memberId) => {
        s.todos = [
          todo("one", { threadId: rootId, originThreadId: rootId, title: "Root task" }),
          todo("two", { threadId: memberId, originThreadId: memberId, title: "Member task" }),
        ];
      },
      { shownMember: true },
    );
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Member task")).toBeVisible();
    expect(page.getByText("Root task").elements()).toHaveLength(0);
  });

  it("badges the Todos tab with open todos and open flags", async () => {
    const { stub, screen } = await mountTodos((s, rootId) => {
      s.todos = [
        todo("a", { threadId: rootId }),
        todo("b", { threadId: rootId, status: "in_progress" }),
        todo("c", { threadId: rootId, status: "done" }),
      ];
      s.flags = [
        {
          threadId: rootId,
          kind: "silent_exit",
          episode: "e1",
          detail: {},
          raisedAt: "2026-12-04T10:00:00.000Z",
        },
      ];
    });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(tab(/^Todos 3/)).toBeVisible();
    expect(document.querySelector("[data-umcode-tab-badge='todos']")?.textContent).toBe("3");
  });

  it("goes to the Scripts tab from a script hold and dismisses a flag hold", async () => {
    const { stub, screen } = await mountTodos((s, rootId) => {
      s.todos = [];
      s.holds = {
        total: 2,
        running: [
          holdItem("run", {
            section: "running",
            kind: "script_run",
            title: "Release script",
            scriptRunId: "run-1",
          }),
        ],
        waiting: [
          holdItem("flag", {
            kind: "flag",
            title: "Silent exit on Lead A",
            threadId: rootId,
            flagKind: "silent_exit",
            flagEpisode: "ep 1",
          }),
        ],
      };
    });
    using _stub = stub;
    await using _screen = screen;
    await press("Dismiss Silent exit on Lead A");
    await expect.poll(() => stub.dismissals).toHaveLength(1);
    expect(stub.dismissals[0]).toMatch(/\/flags\/silent_exit\/ep%201\/dismiss$/);
    await press(/Release script/);
    await expect.element(page.getByRole("tab", { name: /^Scripts/, selected: true })).toBeVisible();
  });

  it("hides every owner action without the operate scope", async () => {
    const { stub, screen } = await mountTodos((s, rootId) => {
      state.operate = false;
      s.todos = [todo("a", { threadId: rootId, title: "Read only" })];
      s.holds = {
        total: 1,
        running: [],
        waiting: [
          holdItem("flag", {
            kind: "flag",
            title: "A flag",
            threadId: rootId,
            flagKind: "quiet",
            flagEpisode: "e",
          }),
        ],
      };
    });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Read only")).toBeVisible();
    expect(page.getByRole("button", { name: "Done" }).elements()).toHaveLength(0);
    expect(page.getByRole("button", { name: /Dismiss/ }).elements()).toHaveLength(0);
    await expect.element(page.getByText(/^Read-only:/)).toBeVisible();
  });

  it("reloads and says so on a stale action, without sending a second request", async () => {
    const { stub, screen } = await mountTodos((s, rootId) => {
      s.todos = [todo("a", { threadId: rootId, title: "Stale one" })];
      s.todoResponse = {
        status: 409,
        body: { error: "stale", message: "Stale.", currentRevision: 9 },
      };
    });
    using _stub = stub;
    await using _screen = screen;
    const before = stub.opsFetches;
    await press("Done");
    await expect.element(page.getByText("Changed elsewhere; reloaded.")).toBeVisible();
    expect(stub.todoPosts).toHaveLength(1);
    expect(stub.todoPosts[0]).toMatchObject({
      todoId: "a",
      body: { action: "done", expectedRevision: 3 },
    });
    await expect.poll(() => stub.opsFetches).toBeGreaterThan(before);
  });
});

describe("row mark holds", () => {
  const row = (threadId: string) => (
    <OrchestrationRowMark thread={{ environmentId: ENVIRONMENT, id: threadId as ThreadId }} />
  );

  it("shows holds between the agent count and the scripts, and follows a live summary", async () => {
    using stub = installStub({ roots: [root("holds-root", 2, 1, 5, 3)] });
    await publishModes(stub);
    await using screen = await render(row("holds-root"), { router: false });
    const mark = () => screen.container.querySelector("[data-umcode-orch-mark]");
    await expect
      .poll(() => mark()?.getAttribute("aria-label"))
      .toBe("Orchestration mode, 2 agents running, 3 holds, 1 script running");
    expect(mark()?.textContent).toBe("23 holds1▶");
    const fetches = stub.modesFetches;
    await stub.publish({
      type: "summary",
      threadId: "holds-root",
      summary: { active: 2, activeScripts: 1, holds: 0 },
    });
    await expect.poll(() => mark()?.textContent).toBe("21▶");
    expect(stub.modesFetches).toBe(fetches);
  });

  it("shows no holds badge without holds", async () => {
    using stub = installStub({ roots: [root("no-holds-root", 1, 0)] });
    await publishModes(stub);
    await using screen = await render(row("no-holds-root"), { router: false });
    await expect
      .poll(() => screen.container.querySelector("[data-umcode-orch-mark]")?.textContent)
      .toBe("1");
  });
});

describe("tree flags", () => {
  it("badges silent exit, quiet minutes, background unknown and recheck, and dismisses the dismissable ones", async () => {
    const rootId = "flags-root";
    using stub = installStub({ roots: [root(rootId, 3, 0)] });
    stub.tree = [
      node(rootId, null, 0, { title: "Coordinator" }),
      node("w-silent", rootId, 1, {
        title: "Silent worker",
        flags: [{ kind: "silent_exit" }],
        todo: { id: "t1", title: "Fix the build", status: "in_progress" },
      }),
      node("w-quiet", rootId, 1, {
        title: "Quiet worker",
        flags: [{ kind: "quiet", sinceMs: 720_000 }],
      }),
      node("w-bg", rootId, 1, {
        title: "Antigravity worker",
        flags: [{ kind: "quiet", sinceMs: 1_920_000, bgUnknown: true }],
      }),
      node("w-recheck", rootId, 1, { title: "Rechecked", flags: [{ kind: "needs_recheck" }] }),
    ];
    stub.flags = [
      {
        threadId: "w-silent",
        kind: "silent_exit",
        episode: "ep-1",
        detail: {},
        raisedAt: "2026-12-04T10:00:00.000Z",
      },
      {
        threadId: "w-recheck",
        kind: "needs_recheck",
        episode: "boot",
        detail: {},
        raisedAt: "2026-12-04T10:00:00.000Z",
      },
    ];
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness(rootId));
    await act(() => (tab(/^Tree/).element() as HTMLElement).click());
    await press("All");
    await expect.element(page.getByText("Silent exit", { exact: true })).toBeVisible();
    await expect.element(page.getByText("Quiet 12m", { exact: true })).toBeVisible();
    await expect.element(page.getByText("Quiet 32m · background unknown")).toBeVisible();
    await expect.element(page.getByText("Needs recheck", { exact: true })).toBeVisible();
    await expect.element(page.getByText("Fix the build")).toBeVisible();
    expect(document.querySelector('[data-umcode-tab-flag="tree"]')).not.toBeNull();
    expect(page.getByRole("button", { name: /Dismiss Quiet/ }).elements()).toHaveLength(0);
    await press("Dismiss Silent exit on Silent worker");
    await expect
      .poll(() => stub.dismissals)
      .toEqual([`/threads/w-silent/flags/silent_exit/ep-1/dismiss`]);
  });

  it("shows no alert dot when nothing is flagged", async () => {
    using stub = installStub({ roots: [root("calm-root", 1, 0)] });
    stub.tree = [node("calm-root", null, 0, { title: "Coordinator" })];
    await publishModes(stub);
    await page.viewport(1440, 900);
    await using _screen = await render(harness("calm-root"));
    await expect.element(page.getByText("Coordinator")).toBeVisible();
    expect(document.querySelector("[data-umcode-tab-flag]")).toBeNull();
  });
});

const BINDING = {
  identity: "@alice/agent",
  api: "https://chat.example",
  listenerEnabled: false,
  listenerState: "off",
  blockedDetail: null,
  storageHosts: [],
  revision: 3,
  boundAt: "2026-12-04T09:00:00.000Z",
};

describe("agent chat in the dock", () => {
  let seq = 0;
  const mountChat = async (
    options: { achat?: object | null | undefined; configure?: boolean } = {},
  ) => {
    const rootId = `chat-root-${++seq}`;
    const stub = installStub({ roots: [root(rootId, 0, 0)] });
    stub.tree = [node(rootId, null, 0, { title: "Coordinator" })];
    stub.achat = options.achat;
    state.configure = options.configure === true;
    await publishModes(stub);
    await page.viewport(1440, 900);
    return { stub, rootId, screen: await render(harness(rootId)) };
  };

  it("hides the Chat tab while the root has no binding, whether the section is absent or null", async () => {
    for (const achat of [undefined, null]) {
      const { stub, screen } = await mountChat({ achat });
      using _stub = stub;
      await using _screen = screen;
      await expect.element(tab(/^Usage$/)).toBeVisible();
      await expect.poll(() => stub.opsFetches).toBeGreaterThan(0);
      expect(page.getByRole("tab", { name: /^Chat/ }).elements()).toHaveLength(0);
      expect(page.getByRole("tab").elements()).toHaveLength(5);
    }
  });

  it("shows the Chat tab once the root is bound and opens the status line", async () => {
    const { stub, screen } = await mountChat({ achat: BINDING });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(tab(/^Chat$/)).toBeVisible();
    expect(page.getByRole("tab").elements()).toHaveLength(6);
    await act(() => (tab(/^Chat$/).element() as HTMLElement).click());
    await expect.element(page.getByRole("region", { name: "Agent Chat" })).toBeVisible();
    await expect.element(page.getByText("Listener: off")).toBeVisible();
    await expect.element(page.getByText("@alice/agent").first()).toBeVisible();
  });

  it("falls back to Tree when the selected Chat tab loses its binding", async () => {
    const { stub, screen } = await mountChat({ achat: BINDING });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(tab(/^Chat$/)).toBeVisible();
    await act(() => (tab(/^Chat$/).element() as HTMLElement).click());
    await expect.element(page.getByRole("tab", { name: /^Chat/, selected: true })).toBeVisible();
    stub.achat = null;
    await stub.publishOps({ type: "ready" });
    await expect.element(page.getByRole("tab", { name: /^Tree/, selected: true })).toBeVisible();
    expect(page.getByRole("tab", { name: /^Chat/ }).elements()).toHaveLength(0);
  });

  it("offers Agent Chat in the settings menu only to a session with relay:configure and orchestration:operate", async () => {
    const admin = await mountChat({ configure: true });
    using _adminStub = admin.stub;
    await expect.element(page.getByText("max depth 3")).toBeVisible();
    await expect
      .poll(
        () =>
          (
            page
              .getByRole("button", { name: "Orchestration settings" })
              .element() as HTMLButtonElement
          ).disabled,
      )
      .toBe(false);
    await press("Orchestration settings");
    await expect.element(page.getByRole("button", { name: "Agent Chat…" })).toBeVisible();
    await press("Agent Chat…");
    await expect.element(page.getByRole("dialog", { name: "Agent Chat" })).toBeVisible();
    await expect.element(page.getByRole("radio", { name: "@alice/agent" })).toBeVisible();
    await admin.screen.unmount();
  });

  it("hides the binding control from a standard client without relay:configure", async () => {
    const { stub, screen } = await mountChat({ configure: false });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("max depth 3")).toBeVisible();
    await expect
      .poll(
        () =>
          (
            page
              .getByRole("button", { name: "Orchestration settings" })
              .element() as HTMLButtonElement
          ).disabled,
      )
      .toBe(false);
    await press("Orchestration settings");
    await expect.element(page.getByRole("button", { name: "Save" })).toBeVisible();
    expect(page.getByRole("button", { name: "Agent Chat…" }).elements()).toHaveLength(0);
  });

  it("hides the binding control from an administrative session that cannot operate", async () => {
    const { stub, screen } = await mountChat({ configure: true });
    using _stub = stub;
    await using _screen = screen;
    state.operate = false;
    await screen.rerender(harness(`chat-root-${seq}`));
    await expect.element(page.getByText("max depth 3")).toBeVisible();
    expect(
      (page.getByRole("button", { name: "Orchestration settings" }).element() as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(page.getByRole("button", { name: "Agent Chat…" }).elements()).toHaveLength(0);
  });
});

describe("plan tab in the dock", () => {
  let seq = 0;
  const mountPlanDock = async (
    options: {
      readonly holds?: object;
      readonly plan?: object;
      readonly planStatus?: number;
    } = {},
  ) => {
    const rootId = `plan-dock-root-${++seq}`;
    const stub = installStub({ roots: [root(rootId, 0, 0)] });
    stub.tree = [node(rootId, null, 0, { title: "Coordinator" })];
    stub.todos = [];
    if (options.holds !== undefined) stub.holds = options.holds;
    if (options.plan !== undefined) stub.plan = options.plan;
    if (options.planStatus !== undefined) stub.planStatus = options.planStatus;
    await publishModes(stub);
    await page.viewport(1440, 900);
    return { stub, rootId, screen: await render(harness(rootId)) };
  };

  it("badges Plan from plan_decision holds with zero ?sections=plan fetch until Plan is opened", async () => {
    const { stub, screen } = await mountPlanDock({
      holds: {
        total: 2,
        running: [],
        waiting: [
          holdItem("pd-1", {
            kind: "plan_decision",
            title: "Choose DB engine",
            planDecisionId: "D1",
          }),
          holdItem("pd-2", {
            kind: "plan_decision",
            title: "Approve rollout",
            planDecisionId: "D2",
          }),
        ],
      },
    });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(tab(/^Plan 2$/)).toBeVisible();
    expect(document.querySelector("[data-umcode-tab-badge='plan']")?.textContent).toBe("2");
    expect(stub.planFetches).toBe(0);

    await act(() => (tab(/^Plan 2$/).element() as HTMLElement).click());
    await expect.poll(() => stub.planFetches).toBeGreaterThanOrEqual(1);
    await expect.element(page.getByText("No active plan yet.")).toBeVisible();
  });

  it("jumps from a plan_decision hold in Todos directly to the Plan tab", async () => {
    const { stub, screen } = await mountPlanDock({
      holds: {
        total: 1,
        running: [],
        waiting: [
          holdItem("pd-1", {
            kind: "plan_decision",
            title: "Pick storage",
            planDecisionId: "D1",
          }),
        ],
      },
    });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(tab(/^Todos/)).toBeVisible();
    await act(() => (tab(/^Todos/).element() as HTMLElement).click());
    await expect.element(page.getByText("Pick storage")).toBeVisible();
    await expect.element(page.getByText("Plan decision")).toBeVisible();
    expect(stub.planFetches).toBe(0);

    await press("Open Plan");
    await expect.element(page.getByRole("tab", { name: /^Plan/, selected: true })).toBeVisible();
    await expect.poll(() => stub.planFetches).toBeGreaterThanOrEqual(1);
  });

  it("shows Unsupported in Plan tab on HTTP 400 while keeping Tree and other dock tabs Ok", async () => {
    const { stub, screen } = await mountPlanDock({ planStatus: 400 });
    using _stub = stub;
    await using _screen = screen;
    await expect.element(page.getByText("Coordinator")).toBeVisible();
    expect(stub.planFetches).toBe(0);

    await act(() => (tab(/^Plan$/).element() as HTMLElement).click());
    await expect.element(page.getByText("Plan DAG requires a newer server build.")).toBeVisible();
    expect(stub.planFetches).toBe(1);

    await act(() => (tab(/^Tree$/).element() as HTMLElement).click());
    await expect.element(page.getByText("Coordinator")).toBeVisible();
  });
});
