import type { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import type { AChatBindingInfo } from "../orchestration/wire";
import { BindingDialog } from "./BindingDialog";

const ENVIRONMENT = "environment-binding" as EnvironmentId;
const THREAD = "root-bind";

const state = vi.hoisted(() => ({
  scopes: new Set<string>(["orchestration:operate", "relay:configure"]),
}));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: (_environmentId: string | null, scope: string) => state.scopes.has(scope),
}));

const IDENTITIES = [
  { identity: "@alice/agent", api: "https://chat.example", hasKeyConfig: true, hasPublicKey: true },
  {
    identity: "@alice/spare",
    api: "https://chat.example",
    hasKeyConfig: true,
    hasPublicKey: false,
  },
];

const bound = (over: Partial<AChatBindingInfo> = {}): AChatBindingInfo => ({
  identity: "@alice/agent",
  api: "https://chat.example",
  listenerEnabled: true,
  listenerState: "on",
  blockedDetail: null,
  storageHosts: ["files.example.com", "cdn.example.org"],
  revision: 4,
  boundAt: "2026-12-04T09:00:00.000Z",
  ...over,
});

interface Stub {
  puts: Array<Record<string, unknown>>;
  putResponse: { status: number; body: unknown };
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

const originalFetch = globalThis.fetch;
let current: Stub | undefined;

// The primary HTTP runtime outlives a test, so one delegating stub serves every test.
globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
  const active = current;
  if (active === undefined) return originalFetch(input, init);
  const request = new Request(input, init);
  const url = new URL(request.url);
  if (url.pathname === "/api/fork/achat/identities") {
    return json(200, { version: 1, identities: IDENTITIES });
  }
  if (
    url.pathname === `/api/fork/orchestration/threads/${THREAD}/achat` &&
    request.method === "PUT"
  ) {
    active.puts.push((await request.json()) as Record<string, unknown>);
    return json(active.putResponse.status, active.putResponse.body);
  }
  return new Response("not found", { status: 404 });
}) as typeof fetch;

function installStub(): Stub & Disposable {
  const stub: Stub = {
    puts: [],
    putResponse: { status: 200, body: { version: 1, achat: null, revision: 5 } },
  };
  state.scopes = new Set(["orchestration:operate", "relay:configure"]);
  current = stub;
  return Object.assign(stub, {
    [Symbol.dispose]: () => {
      current = undefined;
    },
  });
}

const mount = (binding: AChatBindingInfo | null) => {
  const onSaved = vi.fn();
  const onOpenChange = vi.fn();
  const screen = render(
    <BindingDialog
      open
      onOpenChange={onOpenChange}
      environmentId={ENVIRONMENT}
      threadId={THREAD}
      binding={binding}
      onSaved={onSaved}
    />,
    { router: false },
  );
  return { screen, onSaved, onOpenChange };
};

const click = (locator: { element: () => Element }) =>
  act(async () => (locator.element() as HTMLElement).click());

const radio = (name: string) => page.getByRole("radio", { name });
const button = (name: string | RegExp) => page.getByRole("button", { name });
const listener = () => page.getByRole("switch", { name: "Built-in listener" });

const addHost = async (host: string) => {
  await page.getByLabelText("Storage host").fill(host);
  await click(button("Add host"));
};

describe("binding dialog", () => {
  it("shows the identity picker, an empty host list with the off-by-default note, and the honest listener warning", async () => {
    using _stub = installStub();
    const { screen } = mount(null);
    await using _screen = await screen;
    await expect.element(radio("@alice/agent")).toBeVisible();
    await expect.element(radio("@alice/spare")).toBeVisible();
    await expect
      .element(page.getByText(/File uploads and downloads are off until you approve a host/))
      .toBeVisible();
    expect(page.getByRole("list", { name: "Approved storage hosts" }).elements()).toHaveLength(0);
    expect(listener().element().getAttribute("aria-checked")).toBe("false");
    const warning = document.querySelector("[data-umcode-achat-warning]")?.textContent ?? "";
    expect(warning).toContain("best-effort");
    expect(warning).toContain("delivered twice");
    expect(warning).toContain("External CLI or relay listeners");
    expect(page.getByRole("button", { name: "Unbind" }).elements()).toHaveLength(0);
    expect((button("Save").element() as HTMLButtonElement).disabled).toBe(true);
  });

  it("binds a chosen identity with approved hosts and the listener, against revision 0", async () => {
    using stub = installStub();
    stub.putResponse = {
      status: 200,
      body: { version: 1, achat: bound({ revision: 1 }), revision: 1 },
    };
    const { screen, onSaved, onOpenChange } = mount(null);
    await using _screen = await screen;
    await click(radio("@alice/agent"));
    await addHost("  Files.Example.COM ");
    await addHost("files.example.com");
    await addHost("cdn.example.org");
    await expect.element(page.getByText("files.example.com")).toBeVisible();
    expect(page.getByRole("listitem").elements()).toHaveLength(2);
    await click(listener());
    expect(listener().element().getAttribute("aria-checked")).toBe("true");
    await click(button("Save"));
    await expect.poll(() => stub.puts).toHaveLength(1);
    expect(stub.puts[0]).toEqual({
      identity: "@alice/agent",
      listenerEnabled: true,
      storageHosts: ["files.example.com", "cdn.example.org"],
      expectedRevision: 0,
    });
    await expect.poll(() => onSaved.mock.calls.length).toBe(1);
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });

  it("refuses a host that is not a bare hostname", async () => {
    using stub = installStub();
    const { screen } = mount(null);
    await using _screen = await screen;
    await addHost("https://files.example.com/path");
    await expect
      .element(page.getByText("Enter a bare hostname such as files.example.com."))
      .toBeVisible();
    await addHost("files.example.com:8443");
    expect(page.getByRole("list", { name: "Approved storage hosts" }).elements()).toHaveLength(0);
    expect(stub.puts).toHaveLength(0);
  });

  it("starts from the current binding, removes a host, and sends the loaded revision", async () => {
    using stub = installStub();
    const { screen } = mount(bound());
    await using _screen = await screen;
    expect(radio("@alice/agent").element().getAttribute("aria-checked")).toBe("true");
    expect(listener().element().getAttribute("aria-checked")).toBe("true");
    await click(button("Remove files.example.com"));
    expect(page.getByText("files.example.com").elements()).toHaveLength(0);
    await click(button("Save"));
    await expect.poll(() => stub.puts).toHaveLength(1);
    expect(stub.puts[0]).toEqual({
      identity: "@alice/agent",
      listenerEnabled: true,
      storageHosts: ["cdn.example.org"],
      expectedRevision: 4,
    });
  });

  it("unbinds with a null identity, the listener off and no hosts", async () => {
    using stub = installStub();
    const { screen, onSaved } = mount(bound());
    await using _screen = await screen;
    await click(button("Unbind"));
    await expect.poll(() => stub.puts).toHaveLength(1);
    expect(stub.puts[0]).toEqual({
      identity: null,
      listenerEnabled: false,
      storageHosts: [],
      expectedRevision: 4,
    });
    await expect.poll(() => onSaved.mock.calls.length).toBe(1);
  });

  it.each([
    [
      "a stale revision",
      409,
      { error: "stale", message: "Stale.", currentRevision: 9 },
      /changed elsewhere/,
    ],
    [
      "a conflict",
      409,
      { error: "conflict", message: "identity already listens elsewhere" },
      /Conflict: identity already listens elsewhere/,
    ],
    [
      "a missing scope",
      403,
      { error: "insufficient_scope", message: "needs relay:configure" },
      /administrative relay:configure scope/,
    ],
  ])("says so honestly on %s and keeps the dialog open", async (_name, status, body, text) => {
    using stub = installStub();
    stub.putResponse = { status, body };
    const { screen, onSaved, onOpenChange } = mount(bound());
    await using _screen = await screen;
    await click(button("Save"));
    await expect.element(page.getByRole("alert")).toBeVisible();
    expect(document.querySelector('[role="alert"]')?.textContent).toMatch(text);
    expect(onSaved).not.toHaveBeenCalled();
    expect(onOpenChange).not.toHaveBeenCalledWith(false);
    expect((button("Save").element() as HTMLButtonElement).disabled).toBe(false);
  });

  it("disables every control and says why without the administrative scope", async () => {
    using stub = installStub();
    const { screen } = mount(bound());
    await using _screen = await screen;
    state.scopes = new Set(["orchestration:operate"]);
    await act(async () => undefined);
    await _screen.rerender(
      <BindingDialog
        open
        onOpenChange={() => undefined}
        environmentId={ENVIRONMENT}
        threadId={THREAD}
        binding={bound()}
        onSaved={() => undefined}
      />,
    );
    await expect.element(page.getByText(/needs an administrative session/)).toBeVisible();
    expect((button("Save").element() as HTMLButtonElement).disabled).toBe(true);
    expect((button("Unbind").element() as HTMLButtonElement).disabled).toBe(true);
    expect(stub.puts).toHaveLength(0);
  });

  it("pins expectedRevision to the opened snapshot so concurrent edits return stale instead of overwriting", async () => {
    using stub = installStub();
    stub.putResponse = {
      status: 409,
      body: { error: "stale", message: "Changed.", currentRevision: 2 },
    };
    const { screen, onSaved, onOpenChange } = mount(
      bound({ revision: 1, storageHosts: ["a.example.com"] }),
    );
    await using rendered = await screen;
    await rendered.rerender(
      <BindingDialog
        open
        onOpenChange={onOpenChange}
        environmentId={ENVIRONMENT}
        threadId={THREAD}
        binding={bound({ revision: 2, storageHosts: [] })}
        onSaved={onSaved}
      />,
    );
    await click(button("Save"));
    expect(stub.puts).toHaveLength(1);
    expect(stub.puts[0]).toMatchObject({
      expectedRevision: 1,
      storageHosts: ["a.example.com"],
    });
    await expect.element(page.getByRole("alert")).toBeVisible();
    expect(document.querySelector('[role="alert"]')?.textContent).toMatch(/changed elsewhere/i);
    expect(onSaved).not.toHaveBeenCalled();
  });
});
