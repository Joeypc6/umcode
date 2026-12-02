import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { Profiler } from "react";
import { describe, expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { act, render } from "../../../test/render";
import { FrontsForThread } from "./FrontsDrawer";
import type { LiveFronts } from "./liveItems";

let sequence = 0;
// Atoms are keyed by thread and outlive a test, so each test reads its own thread.
let THREAD = "thread-fronts-0";
let ref = scopeThreadRef("environment-fronts" as EnvironmentId, THREAD as ThreadId);
const EMPTY_LIVE: LiveFronts = { runningDelegates: [], watchedPullRequests: [], linkedIssues: [] };

const item = (id: string, state: "parked" | "needs_owner", revision = 1) => ({
  id,
  title: `Title ${id}`,
  state,
  why: `Why ${id}`,
  unparkCondition: `Condition ${id}`,
  revision,
  createdAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
});

interface Stub {
  items: Array<ReturnType<typeof item>>;
  undelivered: Array<{
    id: string;
    title: string;
    fromRevision: number;
    attempts: number;
    error: string | null;
  }>;
  revision: number;
  listCalls: number;
  posts: Array<{ path: string; body: Record<string, unknown> }>;
  postResponse: { status: number; body: unknown };
  push: (revision: number) => void;
}

// The modal sheet puts an inert layer over the page, which a pointer click cannot cross in CSS-less tests.
const press = async (name: string) => {
  const button = page.getByRole("button", { name, exact: true });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

// The primary HTTP runtime keeps the fetch it first saw, so one delegating stub serves every test.
let current: Stub | undefined;
const originalFetch = globalThis.fetch;
let installed = false;
let wrapper: typeof fetch = originalFetch;

const encoder = new TextEncoder();
let controller: ReadableStreamDefaultController<Uint8Array> | undefined;

function installStub(): Stub & Disposable {
  const stub: Stub = {
    items: [],
    undelivered: [],
    revision: 1,
    listCalls: 0,
    posts: [],
    postResponse: { status: 200, body: null },
    push: (revision) =>
      controller?.enqueue(
        encoder.encode(`data: ${JSON.stringify({ threadId: THREAD, revision })}\n\n`),
      ),
  };
  current = stub;
  THREAD = `thread-fronts-${++sequence}`;
  ref = scopeThreadRef("environment-fronts" as EnvironmentId, THREAD as ThreadId);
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
      const body = new ReadableStream<Uint8Array>({
        start(started) {
          // Only the newest connection receives pushes.
          controller = started;
          started.enqueue(
            encoder.encode(
              `data: ${JSON.stringify({ threadId: THREAD, revision: active.revision })}\n\n`,
            ),
          );
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    }
    if (url.pathname === "/api/fork/fronts" && request.method === "GET") {
      active.listCalls++;
      return json(200, {
        version: 1,
        threadId: url.searchParams.get("threadId"),
        revision: active.revision,
        items: active.items,
        undelivered: active.undelivered,
      });
    }
    if (url.pathname.startsWith("/api/fork/fronts/") && request.method === "POST") {
      active.posts.push({
        path: url.pathname.split("/").at(-1)!,
        body: (await request.json()) as Record<string, unknown>,
      });
      return json(active.postResponse.status, active.postResponse.body);
    }
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

const mutation = (id: string, revision: number, notify?: unknown) => ({
  version: 1,
  threadId: THREAD,
  id,
  revision: revision + 1,
  threadRevision: revision + 5,
  replayed: false,
  ...(notify === undefined ? {} : { notify }),
});

describe("FrontsDrawer", () => {
  const mount = () =>
    render(<FrontsForThread threadRef={ref} live={EMPTY_LIVE} />, { router: false });

  it("hides the tab at zero and shows the count when items exist", async () => {
    using stub = installStub();
    await using screen = await mount();
    await expect.poll(() => stub.listCalls).toBe(1);
    expect(screen.container.querySelector("button")).toBeNull();
    stub.items = [item("a", "parked")];
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.element(page.getByRole("button", { name: "Fronts 1" })).toBeVisible();
  });

  it("refetches once per higher revision and not for a repeat", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked")];
    await using _screen = await mount();
    await expect.element(page.getByRole("button", { name: "Fronts 1" })).toBeVisible();
    expect(stub.listCalls).toBe(1);
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.poll(() => stub.listCalls).toBe(2);
    await act(async () => stub.push(2));
    await act(async () => stub.push(2));
    expect(stub.listCalls).toBe(2);
  });

  it("retires with the item's revision and drops it when the change arrives", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked", 4)];
    stub.postResponse = { status: 200, body: mutation("a", 4) };
    await using _screen = await mount();
    await press("Fronts 1");
    await press("Retire");
    await expect
      .poll(() => stub.posts)
      .toEqual([{ path: "retire", body: { threadId: THREAD, id: "a", revision: 4 } }]);
    stub.items = [];
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.element(page.getByText("Title a")).not.toBeInTheDocument();
  });

  it("unparks with notifyAgent, lists a pending note, and retries with the same revision", async () => {
    using stub = installStub();
    stub.items = [item("a", "needs_owner", 3)];
    stub.postResponse = {
      status: 200,
      body: mutation("a", 3, { state: "pending", error: "send failed" }),
    };
    await using _screen = await mount();
    await press("Fronts 1");
    await press("Unpark & tell agent");
    await expect
      .poll(() => stub.posts[0]?.body)
      .toEqual({
        threadId: THREAD,
        id: "a",
        revision: 3,
        notifyAgent: true,
      });
    stub.items = [];
    stub.undelivered = [
      { id: "a", title: "Title a", fromRevision: 3, attempts: 1, error: "send failed" },
    ];
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.element(page.getByText("Not yet told the agent")).toBeVisible();
    stub.postResponse = { status: 200, body: mutation("a", 3, { state: "sent" }) };
    await press("Retry");
    await expect.poll(() => stub.posts.at(-1)?.body.revision).toBe(3);
    expect(stub.posts).toHaveLength(2);
  });

  it("explains a stale click", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked")];
    stub.postResponse = {
      status: 409,
      body: { error: "stale", message: "x", currentRevision: 9 },
    };
    await using _screen = await mount();
    await press("Fronts 1");
    await press("Retire");
    await expect.element(page.getByText("This front changed since you opened it.")).toBeVisible();
  });

  it("renders nothing again for a repeated revision", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked")];
    let commits = 0;
    await using _screen = await render(
      <Profiler id="fronts" onRender={() => commits++}>
        <FrontsForThread threadRef={ref} live={EMPTY_LIVE} />
      </Profiler>,
      { router: false },
    );
    await expect.element(page.getByRole("button", { name: "Fronts 1" })).toBeVisible();
    const before = commits;
    await act(async () => stub.push(1));
    await act(async () => stub.push(1));
    expect(commits).toBe(before);
  });
});
