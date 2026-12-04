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
  ) => { messages: ReadonlyArray<object>; hasMore: boolean } | { status: number; body: unknown };
  historyRequests: Array<URL>;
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
  const url = new URL(new Request(input, init).url);
  if (!url.pathname.startsWith(API)) return new Response("not found", { status: 404 });
  const path = url.pathname.slice(API.length);
  if (path === "/events") {
    active.eventsOpened++;
    return new Response(
      new ReadableStream<Uint8Array>({
        start(started) {
          controller = started;
          started.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
        },
      }),
      { headers: { "content-type": "text/event-stream" } },
    );
  }
  if (path === "/channels") {
    return json(200, { version: 1, identity: ME, channels: active.channels });
  }
  if (path === "/history") {
    active.historyRequests.push(url);
    const result = active.history(url);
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

const mount = (props: { binding?: AChatBindingInfo; onBindingRevoked?: () => void } = {}) =>
  render(
    <>
      <OrchestrationAccent />
      <AChatTab
        threadId={THREAD}
        binding={props.binding ?? binding()}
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
});
