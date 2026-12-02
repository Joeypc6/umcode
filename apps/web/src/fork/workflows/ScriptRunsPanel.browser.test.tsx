import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId, WorkflowRun, WorkflowRunsAbout } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { act, render } from "../../../test/render";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { ScriptRunsPanel } from "./ScriptRunsPanel";

const ENVIRONMENT = "environment-scripts" as EnvironmentId;

const state = vi.hoisted(() => ({
  environments: [] as Array<string>,
  about: { runs: [], questions: [] } as unknown as WorkflowRunsAbout,
  primary: "environment-scripts",
  atoms: new Map<string, unknown>(),
}));

vi.mock("~/components/workflows/useWorkflowEnvironmentIds", () => ({
  useWorkflowEnvironmentIds: () => state.environments,
}));

vi.mock("~/state/environments", () => ({ usePrimaryEnvironmentId: () => state.primary }));

vi.mock("~/state/server", async () => {
  const { Atom, AsyncResult } = await import("effect/reactivity");
  const memo = (key: string, make: () => unknown) => {
    if (!state.atoms.has(key)) state.atoms.set(key, make());
    return state.atoms.get(key);
  };
  return {
    serverEnvironment: {
      workflowRunsAbout: (target: { environmentId: string; input: { subject: string } }) =>
        memo(`about:${target.input.subject}`, () =>
          Atom.make((get) => {
            void get;
            return AsyncResult.success(state.about);
          }),
        ),
      workflowsLive: () => memo("live", () => Atom.make(AsyncResult.initial(false))),
    },
  };
});

let sequence = 0;
let THREAD = "thread-scripts-0";

const target = (threadId: string): ThreadRouteTarget => ({
  kind: "server",
  threadRef: scopeThreadRef(ENVIRONMENT, threadId as ThreadId),
});

const run = (over: Partial<WorkflowRun> & { runId: string }): WorkflowRun => ({
  workflow: "umcode-agent",
  version: 1,
  title: over.runId,
  status: "running",
  detail: null,
  result: null,
  pauses: 0,
  retired: false,
  resumesAt: null,
  parentRunId: null,
  parentStep: null,
  startedAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  ...over,
});

const scriptRun = (id: string) =>
  run({ runId: id, workflow: "umcode-script", title: "review the diff" });
const agentRun = (id: string, script: string, over: Partial<WorkflowRun> = {}) =>
  run({
    runId: id,
    parentRunId: script,
    tags: [`script:${script}`, `call:${id}`, "phase:Plan"],
    ...over,
  });

interface Stub {
  events: unknown;
  opened: number;
  cancelled: number;
  reads: number;
  posts: Array<{ path: string; body: Record<string, unknown> }>;
  push: (revision: number) => void;
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

const eventsFor = (runId: string, over: Record<string, unknown> = {}) => ({
  version: 1,
  runId,
  job: { name: "review", status: "running", state: "running", outcome: null },
  logs: [{ phase: "Plan", text: "reading the diff", at: "2026-01-01T00:00:01.000Z" }],
  budget: { total: 500, spent: 120, usageUnknown: false },
  phases: [
    {
      phase: "Plan",
      children: [
        {
          callName: "a·1",
          label: "Read files",
          childRunId: "a1",
          threadId: "thread-child-1",
          status: "running",
        },
        {
          callName: "a·2",
          label: "Write summary",
          childRunId: "a2",
          threadId: null,
          status: "starting",
        },
      ],
    },
  ],
  ...over,
});

// The primary HTTP runtime keeps the fetch it first saw, so one delegating stub serves every test.
let current: Stub | undefined;
const originalFetch = globalThis.fetch;
let installed = false;
let wrapper: typeof fetch = originalFetch;
const encoder = new TextEncoder();
let controller: ReadableStreamDefaultController<Uint8Array> | undefined;

function installStub(): Stub & Disposable {
  const stub: Stub = {
    events: eventsFor("s1"),
    opened: 0,
    cancelled: 0,
    reads: 0,
    posts: [],
    push: (revision) =>
      controller?.enqueue(encoder.encode(`data: ${JSON.stringify({ runId: "s1", revision })}\n\n`)),
  };
  current = stub;
  sequence += 1;
  THREAD = `thread-scripts-${sequence}`;
  state.atoms.clear();
  state.environments = [ENVIRONMENT];
  state.primary = ENVIRONMENT;
  state.about = {
    runs: [scriptRun("s1"), agentRun("a1", "s1"), agentRun("a2", "s1")],
    questions: [],
  };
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
    if (url.pathname === "/api/fork/workflows/runs/s1/events/stream") {
      active.opened++;
      const body = new ReadableStream<Uint8Array>({
        start(started) {
          controller = started;
          started.enqueue(
            encoder.encode(`data: ${JSON.stringify({ runId: "s1", revision: 1 })}\n\n`),
          );
        },
        cancel() {
          active.cancelled++;
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    }
    if (url.pathname === "/api/fork/workflows/runs/s1/events" && request.method === "GET") {
      active.reads++;
      return json(200, active.events);
    }
    if (url.pathname === "/api/fork/workflows/runs/s1/stop" && request.method === "POST") {
      active.posts.push({
        path: url.pathname,
        body: (await request.json()) as Record<string, unknown>,
      });
      return json(200, { version: 1, runId: "s1", status: "cancelling" });
    }
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

// The modal sheet puts an inert layer over the page, which a pointer click cannot cross in CSS-less tests.
const press = async (name: string) => {
  const button = page.getByRole("button", { name, exact: true });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

describe("ScriptRunsPanel", () => {
  const mount = () => render(<ScriptRunsPanel target={target(THREAD)} hidden={false} />);

  it("renders nothing when Labs Workflows is off in the environment", async () => {
    using _stub = installStub();
    state.environments = [];
    await using screen = await mount();
    expect(screen.container.querySelector("button")).toBeNull();
    expect(screen.container.textContent).toBe("");
  });

  it("renders nothing for a thread with no script run", async () => {
    using stub = installStub();
    state.about = { runs: [run({ runId: "x", workflow: "triage" })], questions: [] };
    await using screen = await mount();
    expect(screen.container.querySelector("button")).toBeNull();
    expect(stub.opened).toBe(0);
  });

  it("renders nothing while hidden or for another environment", async () => {
    using _stub = installStub();
    await using hidden = await render(<ScriptRunsPanel target={target(THREAD)} hidden />);
    expect(hidden.container.querySelector("button")).toBeNull();
    state.primary = "environment-elsewhere";
    await using other = await mount();
    expect(other.container.querySelector("button")).toBeNull();
  });

  it("shows the script's phases, agents, thread links, budget and live log lines", async () => {
    using stub = installStub();
    await using _screen = await mount();
    await press("Scripts 1 running");
    await expect.element(page.getByText("review the diff")).toBeVisible();
    await expect.element(page.getByText("Read files")).toBeVisible();
    await expect.element(page.getByText("Write summary")).toBeVisible();
    await expect.element(page.getByRole("group", { name: "Plan" })).toBeVisible();
    await expect.element(page.getByText("2 running")).toBeVisible();
    await expect.element(page.getByText("120 / 500 tokens")).toBeVisible();
    await expect.element(page.getByText("[Plan] reading the diff")).toBeVisible();
    const link = page.getByRole("link", { name: /Read files/ }).element() as HTMLAnchorElement;
    expect(link.getAttribute("href")).toContain(`${ENVIRONMENT}/thread-child-1`);
    expect(page.getByRole("link", { name: "Write summary" }).elements().length).toBe(0);
    const open = page
      .getByRole("link", { name: "Open in Workflows" })
      .element() as HTMLAnchorElement;
    expect(open.getAttribute("href")).toContain("run=s1");
    expect(stub.opened).toBe(1);
    stub.events = eventsFor("s1", {
      logs: [
        { phase: "Plan", text: "reading the diff", at: "2026-01-01T00:00:01.000Z" },
        { phase: null, text: "second line", at: "2026-01-01T00:00:02.000Z" },
      ],
      budget: { total: 500, spent: 300, usageUnknown: true },
    });
    await act(async () => stub.push(2));
    await expect.element(page.getByText("second line")).toBeVisible();
    await expect
      .element(page.getByText("300 / 500 tokens (usage unknown for some agents)"))
      .toBeVisible();
  });

  it("stops the running script with its thread id", async () => {
    using stub = installStub();
    await using _screen = await mount();
    await press("Scripts 1 running");
    await press("Stop");
    await expect
      .poll(() => stub.posts)
      .toEqual([{ path: "/api/fork/workflows/runs/s1/stop", body: { threadId: THREAD } }]);
  });

  it("offers no Stop for a script that has ended", async () => {
    using _stub = installStub();
    state.about = {
      runs: [
        { ...scriptRun("s1"), status: "completed", endedAt: "2026-01-01T00:01:00.000Z" },
        agentRun("a1", "s1", { status: "completed", endedAt: "2026-01-01T00:01:00.000Z" }),
      ],
      questions: [],
    };
    await using _screen = await mount();
    await press("Scripts 1");
    await expect.element(page.getByText("review the diff")).toBeVisible();
    expect(page.getByRole("button", { name: "Stop", exact: true }).elements().length).toBe(0);
  });

  it("closes the stream when the sheet closes, on unmount and on a thread switch", async () => {
    using stub = installStub();
    const screen = await mount();
    await press("Scripts 1 running");
    await expect.poll(() => stub.opened).toBe(1);
    await press("Close");
    await expect.poll(() => stub.cancelled).toBe(1);
    await press("Scripts 1 running");
    await expect.poll(() => stub.opened).toBe(2);
    const first = THREAD;
    sequence += 1;
    THREAD = `thread-scripts-${sequence}`;
    expect(THREAD).not.toBe(first);
    await screen.rerender(<ScriptRunsPanel target={target(THREAD)} hidden={false} />);
    await expect.poll(() => stub.cancelled).toBe(2);
    await press("Scripts 1 running");
    await expect.poll(() => stub.opened).toBe(3);
    await screen.unmount();
    await expect.poll(() => stub.cancelled).toBe(3);
    await screen[Symbol.asyncDispose]();
  });
});
