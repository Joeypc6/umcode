import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId, WorkflowRun, WorkflowRunsAbout } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { act, render } from "../../../test/render";
import { getClientSettings } from "~/hooks/useSettings";
import { rightPanelHostRef, useRightPanelStore } from "~/rightPanelStore";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { SidebarProvider } from "~/components/ui/sidebar";
import { OrchestratorWorkspace } from "../orchestration/OrchestratorWorkspace";
import { ForkThreadChrome } from "../orchestration/ThreadChrome";

const ENVIRONMENT = "environment-scripts" as EnvironmentId;

const state = vi.hoisted(() => ({
  environments: [] as Array<string>,
  about: { runs: [], questions: [] } as unknown as WorkflowRunsAbout,
  primary: "environment-scripts",
  atoms: new Map<string, unknown>(),
  operate: true,
  cancelable: true,
  confirm: true,
  confirms: [] as Array<string>,
  cancels: [] as Array<unknown>,
}));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: () => state.operate,
}));

vi.mock("~/confirmDialog", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/confirmDialog")>()),
  requestConfirmDialog: (message: string) => {
    state.confirms.push(message);
    return Promise.resolve(state.confirm);
  },
}));

vi.mock("~/state/use-atom-command", async (importOriginal) => {
  const original = await importOriginal<typeof import("~/state/use-atom-command")>();
  return {
    ...original,
    useAtomCommand: ((command: never, options?: { readonly label?: string }) =>
      options?.label === "workflow cancel"
        ? (value: unknown) => {
            state.cancels.push(value);
            return Promise.resolve({ _tag: "Success", value: undefined });
          }
        : original.useAtomCommand(command, options)) as typeof original.useAtomCommand,
  };
});

vi.mock("~/components/workflows/useWorkflowEnvironmentIds", () => ({
  useWorkflowEnvironmentIds: () => state.environments,
}));

vi.mock("~/state/environments", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/environments")>()),
  usePrimaryEnvironmentId: () => state.primary,
}));

vi.mock("~/state/server", async (importOriginal) => {
  const original = await importOriginal<typeof import("~/state/server")>();
  const { Atom, AsyncResult } = await import("effect/reactivity");
  const canCancel = Atom.make(true);
  const cannotCancel = Atom.make(false);
  const memo = (key: string, make: () => unknown) => {
    if (!state.atoms.has(key)) state.atoms.set(key, make());
    return state.atoms.get(key);
  };
  return {
    ...original,
    serverEnvironment: {
      ...original.serverEnvironment,
      cancelWorkflowRun: {
        ...original.serverEnvironment.cancelWorkflowRun,
        permissionAtom: () => (state.cancelable ? canCancel : cannotCancel),
      },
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
  events: (runId: string) => unknown;
  threadRuns: unknown;
  threadRunsStatus: number;
  readStatus: number;
  streamStatus: number;
  streamsOpened: number;
  streamsCancelled: number;
  reads: Array<string>;
  timeline: (runId: string) => unknown;
  timelineReads: number;
  posts: Array<{ action: string; body: unknown }>;
  actionStatus: number;
  peakReads: number;
  gate: Promise<void>;
  live: number;
  inflight: () => number;
  push: (signal: unknown) => void;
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

const timelineFor = (runId: string) => ({
  version: 1,
  runId,
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  concurrency: 2,
  phases: [{ phase: "Plan", seq: 0, firstAt: "2026-01-01T00:00:00.000Z" }],
  calls: [
    {
      callName: "a·1",
      label: "Read files",
      phase: "Plan",
      phaseSeq: 0,
      attempts: [
        {
          attempt: 1,
          childRunId: "a1",
          threadId: "thread-child-1",
          model: "model-a",
          startedAt: "2026-01-01T00:00:01.000Z",
          endedAt: null,
          outcome: null,
          tokens: { total: 5, unknown: false },
        },
      ],
    },
  ],
});

const threadRunOf = (id: string, over: Record<string, unknown> = {}) => ({
  runId: id,
  name: "review the diff",
  status: "running",
  state: "running",
  outcome: null,
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  updatedAt: "2026-01-01T00:00:00.000Z",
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
    events: (runId) => eventsFor(runId),
    threadRuns: null,
    threadRunsStatus: 200,
    readStatus: 200,
    streamStatus: 200,
    streamsOpened: 0,
    streamsCancelled: 0,
    reads: [],
    timeline: (runId) => timelineFor(runId),
    timelineReads: 0,
    posts: [],
    actionStatus: 200,
    peakReads: 0,
    gate: Promise.resolve(),
    live: 0,
    inflight: () => stub.live,
    push: (signal) => controller?.enqueue(encoder.encode(`data: ${JSON.stringify(signal)}\n\n`)),
  };
  current = stub;
  sequence += 1;
  THREAD = `thread-scripts-${sequence}`;
  state.atoms.clear();
  state.environments = [ENVIRONMENT];
  state.primary = ENVIRONMENT;
  state.operate = true;
  state.cancelable = true;
  state.confirm = true;
  state.confirms = [];
  state.cancels = [];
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
    if (url.pathname.endsWith("/events/stream")) {
      active.streamsOpened++;
      if (active.streamStatus !== 200)
        return json(active.streamStatus, { error: "x", message: "m" });
      const body = new ReadableStream<Uint8Array>({
        start(started) {
          controller = started;
          started.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
        },
        cancel() {
          active.streamsCancelled++;
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    }
    if (/\/threads\/[^/]+\/runs$/.test(url.pathname)) {
      if (active.threadRunsStatus !== 200) {
        return new Response("down", { status: active.threadRunsStatus });
      }
      return active.threadRuns === null
        ? new Response("not found", { status: 404, headers: { "content-type": "text/plain" } })
        : json(200, { version: 1, runs: active.threadRuns });
    }
    const read = /\/runs\/([^/]+)\/events$/.exec(url.pathname);
    if (read !== null && request.method === "GET") {
      const runId = decodeURIComponent(read[1]!);
      active.reads.push(runId);
      active.live++;
      active.peakReads = Math.max(active.peakReads, active.live);
      // An aborted read frees its connection at once, as in a browser.
      const aborted = new Promise<never>((_, reject) =>
        request.signal.addEventListener("abort", () =>
          reject(new DOMException("aborted", "AbortError")),
        ),
      );
      try {
        await Promise.race([active.gate, aborted]);
      } finally {
        active.live--;
      }
      return active.readStatus === 200
        ? json(200, active.events(runId))
        : json(active.readStatus, { error: "unauthorized", message: "m" });
    }
    const timeline = /\/runs\/([^/]+)\/timeline$/.exec(url.pathname);
    if (timeline !== null && request.method === "GET") {
      active.timelineReads++;
      return json(200, active.timeline(decodeURIComponent(timeline[1]!)));
    }
    const action = /\/runs\/([^/]+)\/(pause|resume|steer)$/.exec(url.pathname);
    if (action !== null && request.method === "POST") {
      active.posts.push({ action: action[2]!, body: await request.json() });
      if (active.actionStatus !== 200) {
        return json(active.actionStatus, {
          error: "forbidden",
          message: "Operate scope required.",
        });
      }
      if (action[2] === "steer") {
        return json(200, {
          version: 1,
          runId: decodeURIComponent(action[1]!),
          seq: 1,
          callName: "a·1",
          attemptIndex: 1,
          childThreadId: "thread-child-1",
          targetRunId: "a1",
          state: "queued",
          landedRunId: null,
          message: "queued",
          error: null,
        });
      }
      return json(200, {
        version: 1,
        runId: decodeURIComponent(action[1]!),
        paused: action[2] === "pause",
        pausedBy: "owner",
        pauseSeq: active.posts.length,
      });
    }
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

const tab = (name: RegExp) => page.getByRole("tab", { name });

const selectTab = async (name: RegExp) => {
  await expect.element(tab(name)).toBeVisible();
  await act(() => (tab(name).element() as HTMLElement).click());
};

const press = async (name: RegExp) => {
  const button = page.getByRole("button", { name });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

const modified = async (name: RegExp) => {
  const button = page.getByRole("button", { name });
  await expect.element(button).toBeVisible();
  await act(() =>
    (button.element() as HTMLElement).dispatchEvent(
      new MouseEvent("click", { bubbles: true, ctrlKey: true, metaKey: true }),
    ),
  );
};

describe("Scripts tab", () => {
  const dock = (threadId = THREAD) => {
    const shown = scopeThreadRef(ENVIRONMENT, threadId as ThreadId);
    return (
      <SidebarProvider>
        <OrchestratorWorkspace
          key={threadId}
          shown={shown}
          root={shown}
          initialFocusThreadId={null}
          background={false}
        />
      </SidebarProvider>
    );
  };
  const mount = async () => {
    localStorage.clear();
    await page.viewport(1440, 900);
    return render(dock());
  };
  const EMPTY = "No scripts have run in this thread.";

  it("shows the empty state, and opens nothing, when Labs Workflows is off in the environment", async () => {
    using stub = installStub();
    state.environments = [];
    await using _screen = await mount();
    await selectTab(/^Scripts/);
    await expect.element(page.getByText(EMPTY)).toBeVisible();
    expect(stub.streamsOpened).toBe(0);
  });

  it("shows the empty state for a thread with no script run", async () => {
    using stub = installStub();
    state.about = { runs: [run({ runId: "x", workflow: "triage" })], questions: [] };
    stub.threadRuns = [];
    await using _screen = await mount();
    await selectTab(/^Scripts/);
    await expect.element(page.getByText(EMPTY)).toBeVisible();
    expect(stub.streamsOpened).toBe(0);
  });

  it("renders no workspace while for another environment and marks hidden as inert", async () => {
    using _stub = installStub();
    await using hidden = await render(
      <SidebarProvider>
        <ForkThreadChrome target={target(THREAD)} hidden />
      </SidebarProvider>,
    );
    expect(
      hidden.container.querySelector("[data-umcode-orch-workspace]")?.closest("[inert]"),
    ).not.toBeNull();
    state.primary = "environment-elsewhere";
    await using other = await render(
      <SidebarProvider>
        <ForkThreadChrome target={target(THREAD)} hidden={false} />
      </SidebarProvider>,
    );
    expect(other.container.querySelector("[data-umcode-orch-workspace]")).toBeNull();
  });

  it("shows the script's phases, agents, budget and live log lines, and offers Stop", async () => {
    using stub = installStub();
    stub.threadRuns = [threadRunOf("s1")];
    await using _screen = await mount();
    await selectTab(/^Scripts 1$/);
    await expect.element(page.getByText("review the diff")).toBeVisible();
    await expect.element(page.getByText("Read files")).toBeVisible();
    await expect.element(page.getByText("Write summary")).toBeVisible();
    await expect.element(page.getByRole("group", { name: "Plan" })).toBeVisible();
    await expect.element(page.getByText("2 running")).toBeVisible();
    await expect.element(page.getByText("120 / 500 tokens")).toBeVisible();
    await expect.element(page.getByText("[Plan] reading the diff")).toBeVisible();
    expect(page.getByRole("button", { name: /Read files/ }).elements().length).toBe(1);
    expect(page.getByRole("button", { name: /Write summary/ }).elements().length).toBe(0);
    await expect.element(page.getByRole("button", { name: "Stop", exact: true })).toBeVisible();
    const open = page
      .getByRole("link", { name: "Open in Workflows" })
      .element() as HTMLAnchorElement;
    expect(open.getAttribute("href")).toContain("run=s1");
    await expect.poll(() => stub.streamsOpened).toBe(1);
    stub.events = (runId) =>
      eventsFor(runId, {
        logs: [
          { phase: "Plan", text: "reading the diff", at: "2026-01-01T00:00:01.000Z" },
          { phase: null, text: "second line", at: "2026-01-01T00:00:02.000Z" },
        ],
        budget: { total: 500, spent: 300, usageUnknown: true },
      });
    await act(async () => stub.push({ type: "changed", runId: "s1" }));
    await expect.element(page.getByText("second line")).toBeVisible();
    await expect
      .element(page.getByText("300 / 500 tokens (usage unknown for some agents)"))
      .toBeVisible();
  });

  it("opens a child agent's thread through the side-thread trigger, in either place", async () => {
    using stub = installStub();
    stub.threadRuns = [threadRunOf("s1")];
    await using screen = await mount();
    await selectTab(/^Scripts 1$/);
    const panelKey = scopedThreadKey(
      rightPanelHostRef(scopeThreadRef(ENVIRONMENT, THREAD as ThreadId)),
    );
    const surfaces = () =>
      (useRightPanelStore.getState().byThreadKey[panelKey]?.surfaces ?? []).filter(
        (surface) => surface.kind === "thread",
      );
    const pathname = () => screen.router?.state.location.pathname;
    const preferred = getClientSettings().sideThreadOpenTarget;
    await press(/Read files/);
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();
    if (preferred === "panel") {
      await expect.poll(() => surfaces().length).toBe(1);
      expect(pathname()).not.toContain("thread-child-1");
    } else {
      await expect.poll(pathname).toContain(`${ENVIRONMENT}/thread-child-1`);
    }
    await modified(/Read files/);
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();
    if (preferred === "panel") {
      await expect.poll(pathname).toContain(`${ENVIRONMENT}/thread-child-1`);
    } else {
      await expect.poll(() => surfaces().length).toBe(1);
    }
  });

  it("reads a script behind 500 newer agent runs from the fork's own list", async () => {
    using stub = installStub();
    state.about = {
      runs: Array.from({ length: 500 }, (_, n) =>
        agentRun(`c${n}`, "s1", { startedAt: "2026-01-01T01:00:00.000Z" }),
      ),
      questions: [],
    };
    stub.threadRuns = [threadRunOf("s1")];
    stub.events = (runId) => eventsFor(runId, { phases: [], logs: [] });
    await using _screen = await mount();
    await selectTab(/^Scripts 1$/);
    await expect.element(page.getByText("review the diff")).toBeVisible();
    await expect.element(page.getByText("500 running")).toBeVisible();
    await expect.poll(() => stub.streamsOpened).toBe(1);
  });

  it("falls back to upstream's list alone on a server without the fork's routes", async () => {
    using stub = installStub();
    stub.threadRuns = null;
    await using _screen = await mount();
    await selectTab(/^Scripts 1$/);
    await expect.element(page.getByText("review the diff")).toBeVisible();
    expect(stub.streamsOpened).toBeGreaterThanOrEqual(0);
  });

  it("opens one stream for 3 active scripts among 11 and reads the rest once, without stalling", async () => {
    using stub = installStub();
    const done = Array.from({ length: 8 }, (_, n) => ({
      ...scriptRun(`d${n}`),
      title: `done ${n}`,
      status: "completed" as const,
      endedAt: "2026-01-01T00:01:00.000Z",
    }));
    const live = Array.from({ length: 3 }, (_, n) => ({
      ...scriptRun(`l${n}`),
      title: `live ${n}`,
    }));
    state.about = { runs: [...done, ...live], questions: [] };
    stub.threadRuns = [...done, ...live].map((entry) =>
      threadRunOf(entry.runId, {
        name: entry.title,
        status: entry.status,
        state: entry.endedAt === null ? "running" : "ended",
        endedAt: entry.endedAt,
      }),
    );
    stub.events = (runId) =>
      eventsFor(runId, {
        job: {
          name: runId,
          status: runId.startsWith("d") ? "completed" : "running",
          state: runId.startsWith("d") ? "ended" : "running",
          outcome: runId.startsWith("d") ? "completed" : null,
        },
        phases: [],
        logs: [],
      });
    let release = () => {};
    stub.gate = new Promise<void>((resolve) => (release = resolve));
    await using _screen = await mount();
    await selectTab(/^Scripts 3$/);
    await expect.poll(() => stub.inflight() === 3 && stub.streamsOpened === 1).toBe(true);
    expect(stub.reads).toHaveLength(3);
    release();
    await expect.poll(() => new Set(stub.reads).size).toBe(11);
    await expect.element(page.getByText("120 / 500 tokens").first()).toBeVisible();
    await expect.poll(() => page.getByText("120 / 500 tokens").elements().length).toBe(11);
    expect(stub.peakReads).toBe(3);
    expect(stub.streamsOpened).toBe(1);
    expect(stub.reads.filter((id) => id.startsWith("d"))).toHaveLength(8);
  });

  it("opens no stream while every script has ended", async () => {
    using stub = installStub();
    state.about = {
      runs: [
        { ...scriptRun("s1"), status: "completed", endedAt: "2026-01-01T00:01:00.000Z" },
        agentRun("a1", "s1", { status: "completed", endedAt: "2026-01-01T00:01:00.000Z" }),
      ],
      questions: [],
    };
    stub.events = (runId) =>
      eventsFor(runId, {
        job: { name: "review", status: "completed", state: "ended", outcome: "completed" },
      });
    await using _screen = await mount();
    await selectTab(/^Scripts$/);
    await expect.element(page.getByText("review the diff")).toBeVisible();
    await expect.poll(() => stub.reads.length).toBe(1);
    expect(stub.streamsOpened).toBe(0);
  });

  it("tells the person to sign in when the server refuses the read", async () => {
    using stub = installStub();
    stub.readStatus = 401;
    stub.streamStatus = 401;
    await using _screen = await mount();
    await selectTab(/^Scripts 1$/);
    await expect
      .element(page.getByText("Sign in again to view script logs and details.").first())
      .toBeVisible();
  });

  it("closes the stream on leaving the Scripts tab, on unmount and on a thread switch", async () => {
    using stub = installStub();
    await using screen = await mount();
    await selectTab(/^Scripts 1$/);
    await expect.poll(() => stub.streamsOpened).toBe(1);
    await selectTab(/^Agents/);
    await expect.poll(() => stub.streamsCancelled).toBe(1);
    await selectTab(/^Scripts 1$/);
    await expect.poll(() => stub.streamsOpened).toBe(2);
    const first = THREAD;
    sequence += 1;
    THREAD = `thread-scripts-${sequence}`;
    expect(THREAD).not.toBe(first);
    await screen.rerender(dock());
    await expect.poll(() => stub.streamsCancelled).toBe(2);
    await selectTab(/^Scripts 1$/);
    await expect.poll(() => stub.streamsOpened).toBe(3);
    await screen.unmount();
    await expect.poll(() => stub.streamsCancelled).toBe(3);
  });

  it("keeps the script and open tab alive when a fork run-list refresh hits 503", async () => {
    using stub = installStub();
    state.about = { runs: [], questions: [] };
    stub.threadRuns = [threadRunOf("s1")];
    await using _screen = await mount();
    await selectTab(/^Scripts 1$/);
    await expect.element(page.getByText("review the diff")).toBeVisible();
    stub.threadRunsStatus = 503;
    await act(async () => stub.push({ type: "ready" }));
    await expect.element(page.getByText("review the diff")).toBeVisible();
    expect(stub.streamsCancelled).toBe(0);
    stub.threadRunsStatus = 200;
  });

  describe("views and run controls", () => {
    const VIEW_KEY = "umcode:orch:scripts-view";
    const mountLive = async (preset?: string) => {
      const screen = await mount();
      if (preset !== undefined) localStorage.setItem(VIEW_KEY, preset);
      return screen;
    };
    const pressed = (name: string) =>
      page.getByRole("button", { name, exact: true }).element().getAttribute("aria-pressed");

    it("switches between List, Flow and Timeline and remembers the choice", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await expect.element(page.getByText("Read files")).toBeVisible();
      expect(pressed("List")).toBe("true");
      expect(stub.timelineReads).toBe(0);
      await press(/^Timeline$/);
      await expect.element(page.getByRole("group", { name: "Script timeline" })).toBeVisible();
      expect(localStorage.getItem(VIEW_KEY)).toBe("timeline");
      expect(pressed("Timeline")).toBe("true");
      await press(/^Flow$/);
      await expect.poll(() => localStorage.getItem(VIEW_KEY)).toBe("flow");
      await expect
        .element(page.getByRole("group", { name: "Script timeline" }))
        .not.toBeInTheDocument();
      await press(/^List$/);
      await expect.element(page.getByText("Read files")).toBeVisible();
      expect(localStorage.getItem(VIEW_KEY)).toBe("list");
    });

    it("opens on the remembered view", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      await using screen = await mountLive("timeline");
      await screen.rerender(dock());
      await selectTab(/^Scripts 1$/);
      await expect.element(page.getByRole("group", { name: "Script timeline" })).toBeVisible();
      expect(pressed("Timeline")).toBe("true");
    });

    it("falls back to List when the stored view is unknown", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      await using screen = await mountLive("sideways");
      await screen.rerender(dock());
      await selectTab(/^Scripts 1$/);
      await expect.element(page.getByText("Read files")).toBeVisible();
      expect(pressed("List")).toBe("true");
    });

    it("reads the timeline again when the run changes while Timeline is showing", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await press(/^Timeline$/);
      await expect.element(page.getByRole("group", { name: "Script timeline" })).toBeVisible();
      const before = stub.timelineReads;
      await act(async () => stub.push({ type: "changed", runId: "s1" }));
      await expect.poll(() => stub.timelineReads).toBeGreaterThan(before);
    });

    it("pauses and resumes a live run and shows it paused", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await press(/^Pause$/);
      await expect.element(page.getByRole("button", { name: "Resume", exact: true })).toBeVisible();
      await expect.element(page.getByText("Paused", { exact: true })).toBeVisible();
      expect(stub.posts).toEqual([{ action: "pause", body: { threadId: THREAD } }]);
      await press(/^Resume$/);
      await expect.element(page.getByRole("button", { name: "Pause", exact: true })).toBeVisible();
      expect(stub.posts.map((post) => post.action)).toEqual(["pause", "resume"]);
      expect(page.getByText("Paused", { exact: true }).elements()).toHaveLength(0);
    });

    it("shows the server's refusal and keeps the state when Pause fails", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      stub.actionStatus = 403;
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await press(/^Pause$/);
      await expect.element(page.getByText("Operate scope required.")).toBeVisible();
      await expect.element(page.getByRole("button", { name: "Pause", exact: true })).toBeVisible();
    });

    it("offers no Pause or Resume without the operate scope", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      state.operate = false;
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await expect.element(page.getByText("Read files")).toBeVisible();
      expect(page.getByRole("button", { name: /^(Pause|Resume)$/ }).elements()).toHaveLength(0);
    });

    it("posts the bar's call name and attempt when steering from the timeline", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      await using _screen = await mountLive("timeline");
      await selectTab(/^Scripts 1$/);
      await press(/^Steer Read files$/);
      await page.getByRole("textbox", { name: "Steer Read files with" }).fill("go left");
      await press(/^Send$/);
      await expect
        .element(page.getByText("Queued to steer or follow up when the worker accepts input."))
        .toBeVisible();
      expect(stub.posts).toEqual([
        {
          action: "steer",
          body: {
            threadId: THREAD,
            label: "Read files",
            text: "go left",
            callName: "a·1",
            attemptIndex: 1,
          },
        },
      ]);
    });

    it("stops a live script through workflow cancellation after confirming", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await press(/^Stop$/);
      await expect
        .poll(() => state.cancels)
        .toEqual([{ environmentId: ENVIRONMENT, input: { runId: "s1" } }]);
      expect(state.confirms).toHaveLength(1);
    });

    it("does not stop a script when the confirmation is declined", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      state.confirm = false;
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await press(/^Stop$/);
      await expect.poll(() => state.confirms.length).toBe(1);
      await expect.element(page.getByRole("button", { name: "Stop", exact: true })).toBeEnabled();
      expect(state.cancels).toEqual([]);
    });

    it("offers no Stop without cancel permission", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1")];
      state.cancelable = false;
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await expect.element(page.getByText("Read files")).toBeVisible();
      expect(page.getByRole("button", { name: "Stop", exact: true }).elements()).toHaveLength(0);
    });

    it("offers no Stop on an ended script", async () => {
      using stub = installStub();
      state.about = {
        runs: [{ ...scriptRun("s1"), status: "completed", endedAt: "2026-01-01T00:01:00.000Z" }],
        questions: [],
      };
      stub.events = (runId) =>
        eventsFor(runId, {
          job: { name: "review", status: "completed", state: "ended", outcome: "completed" },
        });
      await using _screen = await mount();
      await selectTab(/^Scripts$/);
      await expect.element(page.getByText("review the diff")).toBeVisible();
      await expect.poll(() => stub.reads.length).toBe(1);
      expect(page.getByRole("button", { name: "Stop", exact: true }).elements()).toHaveLength(0);
    });

    it("shows a paused run, its held counts and each held worker's reason", async () => {
      using stub = installStub();
      stub.threadRuns = [threadRunOf("s1", { paused: true })];
      stub.events = (runId) => {
        const base = eventsFor(runId) as { phases: Array<{ children: Array<object> }> };
        const [first, second] = base.phases[0]!.children;
        return eventsFor(runId, {
          job: {
            name: "review",
            status: "running",
            state: "running",
            outcome: null,
            paused: true,
            pausedBy: "owner",
            held: { paused: 2, capacity: 1 },
          },
          phases: [
            {
              phase: "Plan",
              children: [
                { ...first, holdReason: "paused", model: "model-a" },
                { ...second, holdReason: "capacity" },
              ],
            },
          ],
        });
      };
      await using _screen = await mount();
      await selectTab(/^Scripts 1$/);
      await expect.element(page.getByText("Paused", { exact: true })).toBeVisible();
      await expect.element(page.getByText("Held (paused: 2, capacity: 1)")).toBeVisible();
      await expect.element(page.getByText("Held (paused)")).toBeVisible();
      await expect.element(page.getByText("Held (capacity)")).toBeVisible();
      await expect.element(page.getByText("model-a")).toBeVisible();
      await expect.element(page.getByRole("button", { name: "Resume", exact: true })).toBeVisible();
    });
  });
});
