import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import type { AChatBindingInfo } from "../orchestration/wire";
import { OrchestrationAccent } from "../orchestration/OrchestrationAccent";
import { AChatTab } from "./AChatTab";

const ME = "@alice/agent";
// Atoms outlive a test, so each test reads its own thread.
let seq = 0;
let THREAD = "root-chat";
let API = `/api/fork/achat/threads/${THREAD}`;

const chars = (...codes: ReadonlyArray<number>) => String.fromCodePoint(...codes);

const binding = (over: Partial<AChatBindingInfo> = {}): AChatBindingInfo => ({
  identity: ME,
  api: "https://chat.example",
  listenerEnabled: false,
  listenerState: "off",
  blockedDetail: null,
  storageHosts: [],
  revision: 1,
  boundAt: "2026-12-04T09:00:00.000Z",
  ...over,
});

const message = (id: string, over: Record<string, unknown> = {}) => ({
  id,
  channel: "#dev",
  from: "@bob/helper",
  to: null,
  kind: "msg",
  replyTo: null,
  text: `text ${id}`,
  files: [],
  mentions: [],
  at: `2026-12-04T10:00:${id.slice(-2).padStart(2, "0")}.000Z`,
  ...over,
});

interface Stub {
  channels: ReadonlyArray<object>;
  history: (
    url: URL,
  ) =>
    | { messages: ReadonlyArray<object>; hasMore: boolean; nextBefore?: string | null }
    | { status: number; body: unknown }
    | Response;
  historyRequests: Array<URL>;
  joins: Array<unknown>;
  leaves: Array<unknown>;
  bindingPuts: Array<unknown>;
  deferReady: boolean;
  publish: (event: object) => Promise<void>;
  eventsOpened: number;
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

const encoder = new TextEncoder();
const originalFetch = globalThis.fetch;
let current: Stub | undefined;
let controller: ReadableStreamDefaultController<Uint8Array> | undefined;

// The primary HTTP runtime outlives a test, so one delegating stub serves every test.
globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
  const active = current;
  if (active === undefined) return originalFetch(input, init);
  const request = new Request(input, init);
  const url = new URL(request.url);
  if (
    url.pathname === `/api/fork/orchestration/threads/${THREAD}/achat` &&
    request.method === "PUT"
  ) {
    const body = (await request.json()) as Record<string, unknown>;
    active.bindingPuts.push(body);
    const nextRevision = Number(body.expectedRevision ?? 1) + 1;
    return json(200, {
      version: 1,
      achat: binding({
        listenerEnabled: body.listenerEnabled === true,
        listenerState: body.listenerEnabled === true ? "on" : "off",
        revision: nextRevision,
      }),
      revision: nextRevision,
    });
  }
  if (!url.pathname.startsWith(API)) return new Response("not found", { status: 404 });
  const path = url.pathname.slice(API.length);
  if (path === "/events") {
    active.eventsOpened++;
    return new Response(
      new ReadableStream<Uint8Array>({
        start(started) {
          controller = started;
          if (!active.deferReady) {
            started.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
          }
        },
      }),
      { headers: { "content-type": "text/event-stream" } },
    );
  }
  if (path === "/channels") {
    return json(200, { version: 1, identity: ME, channels: active.channels });
  }
  if (path === "/channels/join" && request.method === "POST") {
    const body = (await request.json()) as { channel: string };
    active.joins.push(body);
    const name = body.channel.startsWith("#") ? body.channel : `#${body.channel}`;
    active.channels = [
      ...active.channels,
      { name, dm: false, joined: true, members: 1, topic: null },
    ];
    return json(200, { version: 1, identity: ME, channel: name, joined: true });
  }
  if (path === "/channels/leave" && request.method === "POST") {
    const body = (await request.json()) as { channel: string };
    active.leaves.push(body);
    const name = body.channel.startsWith("#") ? body.channel : `#${body.channel}`;
    active.channels = active.channels.filter((ch) => (ch as { name: string }).name !== name);
    return json(200, { version: 1, identity: ME, channel: name, joined: false });
  }
  if (path === "/history") {
    active.historyRequests.push(url);
    const result = active.history(url);
    if (result instanceof Response) return result;
    if ("status" in result) return json(result.status, result.body);
    return json(200, { version: 1, identity: ME, ...result });
  }
  return new Response("not found", { status: 404 });
}) as typeof fetch;

const CHANNELS = [
  { name: "#dev", dm: false, joined: true, members: 3, topic: null },
  { name: "#ops", dm: false, joined: true, members: 2, topic: null },
  { name: "#lurk", dm: false, joined: false, members: 9, topic: null },
  { name: "@carol/x", dm: true, joined: true, members: 2, topic: null },
];

function installStub(history: Stub["history"]): Stub & Disposable {
  const stub: Stub = {
    channels: CHANNELS,
    history,
    historyRequests: [],
    joins: [],
    leaves: [],
    bindingPuts: [],
    deferReady: false,
    eventsOpened: 0,
    publish: async (event) => {
      await expect.poll(() => controller).toBeDefined();
      controller?.enqueue(encoder.encode(`data: ${JSON.stringify(event)}\n\n`));
      await act(async () => undefined);
    },
  };
  THREAD = `root-chat-${++seq}`;
  API = `/api/fork/achat/threads/${THREAD}`;
  current = stub;
  controller = undefined;
  return Object.assign(stub, {
    [Symbol.dispose]: () => {
      controller = undefined;
      current = undefined;
    },
  });
}

const mount = (
  props: {
    binding?: AChatBindingInfo;
    canConfigure?: boolean;
    onBindingChanged?: () => void;
    onBindingRevoked?: () => void;
  } = {},
) =>
  render(
    <>
      <OrchestrationAccent />
      <AChatTab
        threadId={THREAD}
        binding={props.binding ?? binding()}
        {...(props.canConfigure === undefined ? {} : { canConfigure: props.canConfigure })}
        {...(props.onBindingChanged === undefined
          ? {}
          : { onBindingChanged: props.onBindingChanged })}
        onBindingRevoked={props.onBindingRevoked ?? (() => undefined)}
      />
    </>,
    { router: false },
  );

const channelButton = (name: string) =>
  document.querySelector<HTMLElement>(`[data-umcode-achat-channel="${name}"]`);

const openChannel = async (name: string) => {
  await expect.poll(() => channelButton(name)).not.toBeNull();
  await act(async () => channelButton(name)!.click());
};

const everything = [
  message("m-01", { text: "hello team" }),
  message("m-02", { kind: "question", mentions: [ME], text: "can you review?" }),
  message("m-03", { channel: "#ops", text: "ops only" }),
  message("m-04", { channel: null, from: "@carol/x", to: ME, text: "psst" }),
];

const byChannel = (url: URL) => {
  const channel = url.searchParams.get("channel");
  const messages = channel === null ? everything : everything.filter((m) => m.channel === channel);
  return { messages, hasMore: false };
};

describe("message rendering", () => {
  it("renders a bidi-override fixture as escaped text, never raw bidi", async () => {
    const rlo = chars(0x202e);
    using _stub = installStub(() => ({
      messages: [
        message("m-01", {
          text: `safe${rlo}gnp.exe${chars(0, 7)}\nsecond line`,
          from: `@bob${chars(0x2066)}/helper`,
        }),
      ],
      hasMore: false,
    }));
    await page.viewport(420, 900);
    await using _screen = await mount();
    await openChannel("#dev");
    await expect.element(page.getByText(/safe\\u202egnp\.exe/)).toBeVisible();
    const html = document.body.textContent ?? "";
    expect(html).toContain("\\u202e");
    expect(html).toContain("\\u0000\\u0007");
    expect(html).toContain("\\u2066");
    for (const raw of [0x202e, 0x2066, 0, 7]) expect(html.includes(chars(raw))).toBe(false);
    expect(html).toContain("second line");
    expect(document.querySelector("[data-umcode-achat-message] p")?.innerHTML).not.toContain("<");
  });

  it("shows a kind badge per kind, none for a plain message, and a re: chip for a reply", async () => {
    using _stub = installStub(() => ({
      messages: [
        message("m-01", { kind: "msg" }),
        message("m-02", { kind: "question" }),
        message("m-03", { kind: "proposal" }),
        message("m-04", { kind: "objection", replyTo: "m-03" }),
        message("m-05", { kind: "code" }),
        message("m-06", { kind: "needs-human" }),
      ],
      hasMore: false,
    }));
    await using _screen = await mount();
    await openChannel("#dev");
    await expect.element(page.getByText("text m-06")).toBeVisible();
    for (const kind of ["question", "proposal", "objection", "code", "needs-human"]) {
      expect(document.querySelectorAll(`[data-kind="${kind}"]`)).toHaveLength(1);
    }
    expect(document.querySelectorAll("[data-kind]")).toHaveLength(5);
    const plain = document.querySelector('[data-umcode-achat-message="m-01"]')!;
    expect(plain.querySelector("[data-kind]")).toBeNull();
    await expect.element(page.getByText("re:m-03")).toBeVisible();
    expect(page.getByText(/^re:/).elements()).toHaveLength(1);
    const tone = (kind: string) =>
      getComputedStyle(document.querySelector(`[data-kind="${kind}"]`)!).backgroundColor;
    expect(new Set(["question", "proposal", "objection", "needs-human"].map(tone)).size).toBe(4);
  });

  it("links an attachment through the fork file route with a download attribute, and never draws an image until clicked", async () => {
    using _stub = installStub(() => ({
      messages: [
        message("m-01", {
          files: [
            { id: "f 1", name: "notes.txt", bytes: 2048 },
            { id: "f2", name: "shot.png", bytes: 1_500_000 },
          ],
        }),
      ],
      hasMore: false,
    }));
    await using _screen = await mount();
    await openChannel("#dev");
    const link = page.getByRole("link", { name: /notes\.txt/ });
    await expect.element(link).toBeVisible();
    const href = new URL(link.element().getAttribute("href")!, window.location.href);
    expect(href.pathname).toBe(`${API}/files/f%201`);
    expect(link.element().getAttribute("download")).toBe("notes.txt");
    const imageLink = page.getByRole("link", { name: /shot\.png/ });
    expect(new URL(imageLink.element().getAttribute("href")!, window.location.href).pathname).toBe(
      `${API}/files/f2`,
    );
    expect(imageLink.element().getAttribute("download")).toBe("shot.png");
    expect(document.querySelector("img")).toBeNull();
    await act(async () =>
      (
        page.getByRole("button", { name: /Preview image shot\.png/ }).element() as HTMLElement
      ).click(),
    );
    const image = document.querySelector("img");
    expect(new URL(image!.getAttribute("src")!, window.location.href).pathname).toBe(
      `${API}/files/f2`,
    );
    await act(async () =>
      (page.getByRole("button", { name: /Hide image shot\.png/ }).element() as HTMLElement).click(),
    );
    expect(document.querySelector("img")).toBeNull();
  });
});

describe("status line", () => {
  const status = () => document.querySelector("[data-umcode-achat-listener]");

  it("shows the bound identity and the listener as off, on and blocked with the external listener detail", async () => {
    using _stub = installStub(byChannel);
    await using screen = await mount({ binding: binding() });
    await expect.poll(() => status()?.textContent).toContain(ME);
    expect(status()?.textContent).toContain("Listener: off");
    await screen.rerender(
      <AChatTab
        threadId={THREAD}
        binding={binding({ listenerEnabled: true, listenerState: "on" })}
        onBindingRevoked={() => undefined}
      />,
    );
    await expect.poll(() => status()?.textContent).toContain("Listener: on");
    await screen.rerender(
      <AChatTab
        threadId={THREAD}
        binding={binding({
          listenerEnabled: false,
          listenerState: "blocked",
          blockedDetail: "an external listener was seen (pid 4242 at 10:15)",
        })}
        onBindingRevoked={() => undefined}
      />,
    );
    await expect.poll(() => status()?.textContent).toContain("Listener: blocked");
    expect(status()?.textContent).toContain("an external listener was seen (pid 4242 at 10:15)");
    expect(status()?.getAttribute("data-umcode-achat-listener")).toBe("blocked");
  });
});

describe("channels and live messages", () => {
  it("lists Mentions, joined channels and DMs, and keeps the Mentions feed to mentions and DMs", async () => {
    using _stub = installStub(byChannel);
    await using _screen = await mount();
    await expect.poll(() => channelButton("#dev")).not.toBeNull();
    expect(channelButton("mentions")).not.toBeNull();
    expect(channelButton("#ops")).not.toBeNull();
    expect(channelButton("@carol/x")).not.toBeNull();
    expect(channelButton("#lurk")).toBeNull();
    await expect.element(page.getByText("can you review?")).toBeVisible();
    await expect.element(page.getByText("psst")).toBeVisible();
    expect(page.getByText("hello team").elements()).toHaveLength(0);
    expect(page.getByText("ops only").elements()).toHaveLength(0);
    await openChannel("#ops");
    await expect.element(page.getByText("ops only")).toBeVisible();
    expect(page.getByText("can you review?").elements()).toHaveLength(0);
    expect(_stub.historyRequests.at(-1)?.searchParams.get("channel")).toBe("#ops");
  });

  it("appends a live message, and counts it as unread in a channel that is not open", async () => {
    using stub = installStub(byChannel);
    await using _screen = await mount();
    await openChannel("#dev");
    await expect.element(page.getByText("hello team")).toBeVisible();
    await stub.publish({
      type: "message",
      message: message("m-09", { text: "fresh from sse", at: "2026-12-04T10:30:00.000Z" }),
    });
    await expect.element(page.getByText("fresh from sse")).toBeVisible();
    await stub.publish({
      type: "message",
      message: message("m-10", {
        channel: "#ops",
        text: "elsewhere",
        at: "2026-12-04T10:31:00.000Z",
      }),
    });
    await expect
      .poll(() => document.querySelector('[data-umcode-achat-unread="#ops"]')?.textContent)
      .toBe("1");
    expect(page.getByText("elsewhere").elements()).toHaveLength(0);
    await openChannel("#ops");
    await expect.element(page.getByText("elsewhere")).toBeVisible();
    expect(document.querySelector('[data-umcode-achat-unread="#ops"]')).toBeNull();
  });

  it("pages older messages with before", async () => {
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      return before === null
        ? { messages: [message("m-20", { text: "newest" })], hasMore: true }
        : { messages: [message("m-10", { text: "ancient" })], hasMore: false };
    });
    await using _screen = await mount();
    await openChannel("#dev");
    await expect.element(page.getByText("newest")).toBeVisible();
    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("ancient")).toBeVisible();
    const paged = stub.historyRequests.find((url) => url.searchParams.has("before"));
    expect(paged?.searchParams.get("before")).toBe("m-20");
    expect(paged?.searchParams.get("channel")).toBe("#dev");
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
    const order = [...document.querySelectorAll("[data-umcode-achat-message]")].map((el) =>
      el.getAttribute("data-umcode-achat-message"),
    );
    expect(order).toEqual(["m-10", "m-20"]);
  });
});

describe("revoked binding", () => {
  it("shows a notice and resumes cleanly on a new binding revision", async () => {
    using stub = installStub(byChannel);
    const onBindingRevoked = vi.fn();
    await using screen = await mount({ onBindingRevoked });
    await expect.poll(() => stub.eventsOpened).toBe(1);
    const initialHistoryCount = stub.historyRequests.length;
    await stub.publish({ type: "revoked", reason: "binding changed" });
    await expect.poll(() => onBindingRevoked.mock.calls.length).toBe(1);
    await expect.element(page.getByRole("alert")).toBeVisible();
    expect(document.querySelector('[role="alert"]')?.textContent).toContain("binding changed");

    await screen.rerender(
      <>
        <OrchestrationAccent />
        <AChatTab
          threadId={THREAD}
          binding={binding({ revision: 2 })}
          onBindingRevoked={onBindingRevoked}
        />
      </>,
    );
    await expect.poll(() => stub.eventsOpened).toBe(2);
    await expect.poll(() => stub.historyRequests.length).toBeGreaterThan(initialHistoryCount);
    expect(document.querySelector('[role="alert"]')).toBeNull();
    await stub.publish({
      type: "message",
      message: message("m-rev2", { mentions: [ME], text: "live on rev 2" }),
    });
    await expect.element(page.getByText("live on rev 2")).toBeVisible();
  });

  it("keeps showing live mentions and 24-hex DM messages while excluding ordinary #dm-ops chatter, and advances Mentions via nextBefore across empty pages", async () => {
    const dmKey = "dm-0123456789abcdef01234567";
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (url.searchParams.get("channel") === null && before === null) {
        return { messages: [], hasMore: true, nextBefore: "v1:opaque-cursor" } as any;
      }
      if (url.searchParams.get("channel") === null && before === "v1:opaque-cursor") {
        return {
          messages: [message("m-older-ping", { mentions: [ME], text: "older mention found" })],
          hasMore: false,
          nextBefore: null,
        } as any;
      }
      return { status: 422, body: { error: "bad_request", message: "channel required" } };
    });
    stub.channels = [
      ...CHANNELS,
      { name: "#dm-ops", dm: false, joined: true, members: 2, topic: null },
      { name: dmKey, dm: true, joined: true, members: 2, topic: null },
    ];
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeVisible();
    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("older mention found")).toBeVisible();

    await stub.publish({
      type: "message",
      message: message("m-dm-ops", {
        channel: "#dm-ops",
        from: "@bob/helper",
        to: null,
        mentions: [],
        text: "ordinary dm-ops chatter",
      }),
    });
    await stub.publish({
      type: "message",
      message: message("m-live-dm", {
        channel: dmKey,
        from: "@carol/x",
        to: null,
        mentions: [],
        text: "live 24-hex dm visible",
      }),
    });
    await expect.element(page.getByText("live 24-hex dm visible")).toBeVisible();
    expect(document.body.textContent ?? "").not.toContain("ordinary dm-ops chatter");

    await openChannel(dmKey);
    await expect.element(page.getByText("channel required")).toBeVisible();
    await expect.element(page.getByText("live 24-hex dm visible")).toBeVisible();
  });

  it("refreshes history when the first SSE ready arrives after the initial load", async () => {
    let calls = 0;
    using stub = installStub(() => {
      calls += 1;
      if (calls === 1) {
        return {
          messages: [message("m-before", { mentions: [ME], text: "initial mention" })],
          hasMore: false,
        };
      }
      return {
        messages: [
          message("m-before", { mentions: [ME], text: "initial mention" }),
          message("m-gap", { mentions: [ME], text: "arrived before ready" }),
        ],
        hasMore: false,
      };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByText("initial mention")).toBeVisible();
    expect(document.body.textContent ?? "").not.toContain("arrived before ready");

    await stub.publish({ type: "ready" });
    await expect.element(page.getByText("arrived before ready")).toBeVisible();
  });

  it("exposes join, leave and listener toggle in the Chat actions menu only when canConfigure is true", async () => {
    using stub = installStub(byChannel);
    const onBindingChanged = vi.fn();
    await using screen = await mount({ canConfigure: false });
    await expect.element(page.getByText("can you review?")).toBeVisible();
    expect(page.getByRole("button", { name: "Chat actions" }).elements()).toHaveLength(0);

    await screen.rerender(
      <>
        <OrchestrationAccent />
        <AChatTab
          threadId={THREAD}
          binding={binding()}
          canConfigure
          onBindingChanged={onBindingChanged}
          onBindingRevoked={() => undefined}
        />
      </>,
    );

    await act(async () =>
      (page.getByRole("button", { name: "Chat actions" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByRole("switch", { name: "Listen for mentions" })).toBeVisible();
    expect(document.querySelector("[data-umcode-achat-warning]")?.textContent).toContain(
      "delivered twice",
    );
    await act(async () =>
      (page.getByRole("switch", { name: "Listen for mentions" }).element() as HTMLElement).click(),
    );
    await expect.poll(() => stub.bindingPuts.length).toBe(1);
    expect(stub.bindingPuts[0]).toMatchObject({ listenerEnabled: true, expectedRevision: 1 });
    await expect.poll(() => onBindingChanged.mock.calls.length).toBe(1);

    await act(async () =>
      (page.getByRole("button", { name: "Chat actions" }).element() as HTMLElement).click(),
    );
    await page.getByRole("textbox", { name: "Channel to join" }).fill("#triage");
    await act(async () =>
      (page.getByRole("button", { name: "Join" }).element() as HTMLElement).click(),
    );
    await expect.poll(() => stub.joins.length).toBe(1);
    expect(stub.joins[0]).toEqual({ channel: "#triage", expectedRevision: 1 });
    await expect.poll(() => channelButton("#triage")).not.toBeNull();

    await act(async () =>
      (page.getByRole("button", { name: "Chat actions" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByRole("button", { name: "Leave #triage" })).toBeVisible();
    await act(async () =>
      (page.getByRole("button", { name: "Leave #triage" }).element() as HTMLElement).click(),
    );
    await expect.poll(() => stub.leaves.length).toBe(1);
    expect(stub.leaves[0]).toEqual({ channel: "#triage", expectedRevision: 1 });
    await expect.poll(() => channelButton("#triage")).toBeNull();
  });

  it("preserves prior messages and backfills gaps on reconnect ready, and recovers from an expired Mentions cursor", async () => {
    let mentionsLoads = 0;
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (url.searchParams.get("channel") === "#dev") {
        if (before === "m-05") {
          return {
            messages: [
              message("m-01", { at: "2026-12-04T10:00:01.000Z", text: "msg 1" }),
              message("m-02", { at: "2026-12-04T10:00:02.000Z", text: "msg 2" }),
            ],
            hasMore: false,
            nextBefore: null,
          } as any;
        }
        if (before === "m-08") {
          return {
            messages: [
              message("m-06", { at: "2026-12-04T10:00:06.000Z", text: "msg 6" }),
              message("m-07", { at: "2026-12-04T10:00:07.000Z", text: "msg 7" }),
            ],
            hasMore: true,
            nextBefore: "m-06",
          } as any;
        }
        if (before === "m-06") {
          return {
            messages: [
              message("m-04", { at: "2026-12-04T10:00:04.000Z", text: "msg 4" }),
              message("m-05", { at: "2026-12-04T10:00:05.000Z", text: "msg 5" }),
            ],
            hasMore: false,
            nextBefore: null,
          } as any;
        }
        const devFreshCalls = stub.historyRequests.filter(
          (req) => req.searchParams.get("channel") === "#dev" && !req.searchParams.has("before"),
        ).length;
        if (devFreshCalls === 1) {
          return {
            messages: [
              message("m-03", { at: "2026-12-04T10:00:03.000Z", text: "msg 3" }),
              message("m-04", { at: "2026-12-04T10:00:04.000Z", text: "msg 4" }),
              message("m-05", { at: "2026-12-04T10:00:05.000Z", text: "msg 5" }),
            ],
            hasMore: true,
            nextBefore: "m-05",
          } as any;
        }
        if (devFreshCalls === 2) {
          return {
            messages: [
              message("m-04", { at: "2026-12-04T10:00:04.000Z", text: "msg 4" }),
              message("m-05", { at: "2026-12-04T10:00:05.000Z", text: "msg 5" }),
              message("m-05b", { at: "2026-12-04T10:00:05.500Z", text: "msg 5b" }),
            ],
            hasMore: true,
            nextBefore: "m-04",
          } as any;
        }
        return {
          messages: [
            message("m-08", { at: "2026-12-04T10:00:08.000Z", text: "msg 8" }),
            message("m-09", { at: "2026-12-04T10:00:09.000Z", text: "msg 9" }),
          ],
          hasMore: true,
          nextBefore: "m-08",
        } as any;
      }
      if (before === "m1_dead") {
        return { status: 422, body: { error: "cursor_expired", message: "expired" } };
      }
      if (before === "m1_fresh") {
        return {
          messages: [message("m-old-recovered", { mentions: [ME], text: "recovered older" })],
          hasMore: false,
          nextBefore: null,
        } as any;
      }
      mentionsLoads += 1;
      return {
        messages: [message("m-top", { mentions: [ME], text: "top mention" })],
        hasMore: true,
        nextBefore: mentionsLoads === 1 ? "m1_dead" : "m1_fresh",
      } as any;
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByText("top mention")).toBeVisible();
    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("recovered older")).toBeVisible();

    await openChannel("#dev");
    await expect.element(page.getByText("msg 3")).toBeVisible();
    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("msg 1")).toBeVisible();

    await stub.publish({ type: "ready" });
    await expect.element(page.getByText("msg 5b")).toBeVisible();
    await expect.element(page.getByText("msg 3")).toBeVisible();

    await stub.publish({ type: "ready" });
    await expect.element(page.getByText("msg 9")).toBeVisible();
    await expect.element(page.getByText("msg 6")).toBeVisible();
    await expect.element(page.getByText("msg 7")).toBeVisible();
  });

  it("advances past empty filtered Mentions pages on reconnect ready and keeps Load older when empty pages exceed the cap", async () => {
    let headCalls = 0;
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (before === "m1_gap_p2") {
        return {
          messages: [
            message("m-gap-found", {
              at: "2026-12-04T10:00:02.000Z",
              mentions: [ME],
              text: "missing across empty page",
            }),
          ],
          hasMore: false,
          nextBefore: null,
        };
      }
      if (before !== null && before.startsWith("m1_deep_")) {
        const index = Number(before.slice("m1_deep_".length));
        if (index < 6) {
          return { messages: [], hasMore: true, nextBefore: `m1_deep_${index + 1}` };
        }
        return {
          messages: [
            message("m-deep-found", {
              at: "2026-12-04T10:00:03.000Z",
              mentions: [ME],
              text: "reached via load older",
            }),
          ],
          hasMore: false,
          nextBefore: null,
        };
      }
      headCalls += 1;
      if (headCalls === 1) {
        return {
          messages: [
            message("m-initial", {
              at: "2026-12-04T10:00:01.000Z",
              mentions: [ME],
              text: "initial mention",
            }),
          ],
          hasMore: false,
          nextBefore: null,
        };
      }
      if (headCalls === 2) {
        return { messages: [], hasMore: true, nextBefore: "m1_gap_p2" };
      }
      return { messages: [], hasMore: true, nextBefore: "m1_deep_1" };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByText("initial mention")).toBeVisible();
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);

    await stub.publish({ type: "ready" });
    await expect.element(page.getByText("missing across empty page")).toBeVisible();
    await expect.element(page.getByText("initial mention")).toBeVisible();
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);

    await stub.publish({ type: "ready" });
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeVisible();
    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("reached via load older")).toBeVisible();
    expect(stub.historyRequests.at(-1)?.searchParams.get("before")).toBe("m1_deep_6");
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
  });

  it("keeps scanning past unseen newer head messages during expired Mentions cursor recovery", async () => {
    let headCalls = 0;
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (before === "m1_dead") {
        return { status: 422, body: { error: "cursor_expired", message: "expired" } };
      }
      if (before === "m1_fresh2") {
        return {
          messages: [
            message("m-older", {
              at: "2026-12-04T10:00:05.000Z",
              mentions: [ME],
              text: "strictly older mention",
            }),
          ],
          hasMore: false,
          nextBefore: null,
        };
      }
      headCalls += 1;
      if (headCalls === 1) {
        return {
          messages: [
            message("m-top", {
              at: "2026-12-04T10:00:10.000Z",
              mentions: [ME],
              text: "top mention",
            }),
          ],
          hasMore: true,
          nextBefore: "m1_dead",
        };
      }
      return {
        messages: [
          message("m-top", {
            at: "2026-12-04T10:00:10.000Z",
            mentions: [ME],
            text: "top mention",
          }),
          message("m-brand-new-head", {
            at: "2026-12-04T10:00:20.000Z",
            mentions: [ME],
            text: "brand new head",
          }),
        ],
        hasMore: true,
        nextBefore: "m1_fresh2",
      };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByText("top mention")).toBeVisible();

    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("brand new head")).toBeVisible();
    await expect.element(page.getByText("strictly older mention")).toBeVisible();
    await expect.element(page.getByText("top mention")).toBeVisible();
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
  });

  it("recovers past more than 5 already-loaded Mentions pages when a cursor expires", async () => {
    const pages = [
      message("m-p1", { at: "2026-12-04T10:00:10.000Z", mentions: [ME], text: "mention page 1" }),
      message("m-p2", { at: "2026-12-04T10:00:09.000Z", mentions: [ME], text: "mention page 2" }),
      message("m-p3", { at: "2026-12-04T10:00:08.000Z", mentions: [ME], text: "mention page 3" }),
      message("m-p4", { at: "2026-12-04T10:00:07.000Z", mentions: [ME], text: "mention page 4" }),
      message("m-p5", { at: "2026-12-04T10:00:06.000Z", mentions: [ME], text: "mention page 5" }),
      message("m-p6", { at: "2026-12-04T10:00:05.000Z", mentions: [ME], text: "mention page 6" }),
      message("m-page-7-old", {
        at: "2026-12-04T10:00:04.000Z",
        mentions: [ME],
        text: "mention page 7 old",
      }),
    ];
    let headCalls = 0;
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (before === "m1_dead_after_6") {
        return { status: 422, body: { error: "cursor_expired", message: "expired" } };
      }
      if (before !== null && before.startsWith("m1_init_")) {
        const index = Number(before.slice("m1_init_".length));
        return {
          messages: [pages[index - 1]!],
          hasMore: true,
          nextBefore: index < 6 ? `m1_init_${index + 1}` : "m1_dead_after_6",
        };
      }
      if (before !== null && before.startsWith("m1_rec_")) {
        const index = Number(before.slice("m1_rec_".length));
        return {
          messages: [pages[index - 1]!],
          hasMore: index < 7,
          nextBefore: index < 7 ? `m1_rec_${index + 1}` : null,
        };
      }
      headCalls += 1;
      return {
        messages: [pages[0]!],
        hasMore: true,
        nextBefore: headCalls === 1 ? "m1_init_2" : "m1_rec_2",
      };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByText("mention page 1")).toBeVisible();

    for (let pageNum = 2; pageNum <= 6; pageNum += 1) {
      await act(async () =>
        (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
      );
      await expect.element(page.getByText(`mention page ${pageNum}`)).toBeVisible();
    }

    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("mention page 7 old")).toBeVisible();
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
  });

  it("advances past a known DM message on Mentions reconnect ready to reach a newer missed mention on page 2", async () => {
    const knownDmB = message("m-b", {
      channel: null,
      from: "@bob/b",
      to: ME,
      at: "2026-12-04T10:00:02.000Z",
      text: "known from dm b",
    });
    const missedDmA = message("m-a-missed", {
      channel: null,
      from: "@carol/a",
      to: ME,
      at: "2026-12-04T10:00:05.000Z",
      text: "missed from dm a",
    });
    let headCalls = 0;
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (before === "m1_p2") {
        return { messages: [missedDmA], hasMore: false, nextBefore: null };
      }
      headCalls += 1;
      if (headCalls === 1) {
        return { messages: [knownDmB], hasMore: false, nextBefore: null };
      }
      return { messages: [knownDmB], hasMore: true, nextBefore: "m1_p2" };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByText("known from dm b")).toBeVisible();
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);

    await stub.publish({ type: "ready" });
    await expect.element(page.getByText("missed from dm a")).toBeVisible();
    await expect.element(page.getByText("known from dm b")).toBeVisible();
    expect(stub.historyRequests.some((req) => req.searchParams.get("before") === "m1_p2")).toBe(
      true,
    );
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
  });

  it("restores Load older when Mentions reconnect returns known messages beyond the reconcile cap", async () => {
    const knownDmB = message("m-b", {
      channel: null,
      from: "@bob/b",
      to: ME,
      at: "2026-12-04T10:00:02.000Z",
      text: "known from dm b",
    });
    const missedBeyondCap = message("m-a-deep", {
      channel: null,
      from: "@carol/a",
      to: ME,
      at: "2026-12-04T10:00:08.000Z",
      text: "missed beyond reconcile cap",
    });
    let headCalls = 0;
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (before === "m1_more") {
        return { messages: [missedBeyondCap], hasMore: false, nextBefore: null };
      }
      if (before !== null && before.startsWith("m1_p")) {
        const index = Number(before.slice("m1_p".length));
        return {
          messages: [knownDmB],
          hasMore: true,
          nextBefore: index < 6 ? `m1_p${index + 1}` : "m1_more",
        };
      }
      headCalls += 1;
      if (headCalls <= 2) {
        return { messages: [knownDmB], hasMore: false, nextBefore: null };
      }
      return { messages: [knownDmB], hasMore: true, nextBefore: "m1_p2" };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByText("known from dm b")).toBeVisible();
    await stub.publish({ type: "ready" });
    await expect.poll(() => headCalls).toBe(2);
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);

    await stub.publish({ type: "ready" });
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeVisible();
    expect(stub.historyRequests.some((req) => req.searchParams.get("before") === "m1_more")).toBe(
      false,
    );

    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("missed beyond reconcile cap")).toBeVisible();
    expect(stub.historyRequests.at(-1)?.searchParams.get("before")).toBe("m1_more");
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
  });

  it("walks past an empty Mentions baseline on reconnect ready and renders a missed mention on page 2", async () => {
    let headCalls = 0;
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (before === "m1_init") {
        return { messages: [], hasMore: true, nextBefore: "m1_old" };
      }
      if (before === "m1_fresh_p2") {
        return {
          messages: [
            message("m-missed-empty", {
              at: "2026-12-04T10:00:05.000Z",
              mentions: [ME],
              text: "missed on empty baseline",
            }),
          ],
          hasMore: false,
          nextBefore: null,
        };
      }
      headCalls += 1;
      if (headCalls === 1) {
        return { messages: [], hasMore: true, nextBefore: "m1_init" };
      }
      return { messages: [], hasMore: true, nextBefore: "m1_fresh_p2" };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeVisible();

    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect
      .poll(() => stub.historyRequests.some((r) => r.searchParams.get("before") === "m1_init"))
      .toBe(true);
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeEnabled();

    await stub.publish({ type: "ready" });
    await expect.element(page.getByText("missed on empty baseline")).toBeVisible();
    expect(stub.historyRequests.some((r) => r.searchParams.get("before") === "m1_fresh_p2")).toBe(
      true,
    );
    expect(stub.historyRequests.some((r) => r.searchParams.get("before") === "m1_old")).toBe(false);
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
  });

  it("replaces a stale empty Mentions cursor with the fresh continuation tail after hitting the reconcile cap", async () => {
    let headCalls = 0;
    let resolveTail!: () => void;
    const tailConsumed = new Promise<void>((resolve) => {
      resolveTail = resolve;
    });
    const tracked = (body: unknown, onDone: () => void) => {
      let sent = false;
      return new Response(
        new ReadableStream<Uint8Array>({
          pull(streamController) {
            if (!sent) {
              sent = true;
              streamController.enqueue(encoder.encode(JSON.stringify(body)));
            } else {
              streamController.close();
              onDone();
            }
          },
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    };
    using stub = installStub((url) => {
      const before = url.searchParams.get("before");
      if (before === "m1_init") {
        return { messages: [], hasMore: true, nextBefore: "m1_old" };
      }
      if (before === "m1_fresh_tail") {
        return {
          messages: [
            message("m-missed-tail", {
              at: "2026-12-04T10:00:06.000Z",
              mentions: [ME],
              text: "missed past fresh tail",
            }),
          ],
          hasMore: false,
          nextBefore: null,
        };
      }
      if (before !== null && before.startsWith("m1_fresh_")) {
        const index = Number(before.slice("m1_fresh_".length));
        if (index === 5) {
          return tracked(
            {
              version: 1,
              identity: ME,
              messages: [],
              hasMore: true,
              nextBefore: "m1_fresh_tail",
            },
            resolveTail,
          );
        }
        return { messages: [], hasMore: true, nextBefore: `m1_fresh_${index + 1}` };
      }
      headCalls += 1;
      if (headCalls === 1) {
        return { messages: [], hasMore: true, nextBefore: "m1_init" };
      }
      return { messages: [], hasMore: true, nextBefore: "m1_fresh_1" };
    });
    stub.deferReady = true;
    await using _screen = await mount();
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeVisible();

    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect
      .poll(() => stub.historyRequests.some((r) => r.searchParams.get("before") === "m1_init"))
      .toBe(true);
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeEnabled();

    await stub.publish({ type: "ready" });
    await act(async () => {
      await tailConsumed;
    });
    await expect.element(page.getByRole("button", { name: "Load older" })).toBeVisible();
    expect(stub.historyRequests.some((r) => r.searchParams.get("before") === "m1_fresh_tail")).toBe(
      false,
    );

    await act(async () =>
      (page.getByRole("button", { name: "Load older" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText("missed past fresh tail")).toBeVisible();
    expect(stub.historyRequests.at(-1)?.searchParams.get("before")).toBe("m1_fresh_tail");
    expect(stub.historyRequests.some((r) => r.searchParams.get("before") === "m1_old")).toBe(false);
    expect(page.getByRole("button", { name: "Load older" }).elements()).toHaveLength(0);
  });
});
