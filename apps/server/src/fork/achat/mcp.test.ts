// @effect-diagnostics-next-line nodeBuiltinImport:off -- workspace fixtures on disk.
import * as NodeFS from "node:fs";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- an agent whose sockets fail keeps storage requests off the network.
import * as NodeHttps from "node:https";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- fixture paths.
import * as NodePath from "node:path";

import { afterEach, beforeEach, expect, it } from "@effect/vitest";
import { EnvironmentId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { AiError } from "effect/ai";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import { OrchStore } from "../orchestration/store.ts";
import * as OrchTestkit from "../orchestration/testkit.ts";
import type { AChatIdentityConfig } from "./identities.ts";
import { AChatToolInput, AChatToolkit, makeHandlersLayer, SEND_LIMIT } from "./mcp.ts";
import type { AChatSessions, AChatTransport, ApiJsonInput } from "./session.ts";

const ROOT = "root-a";
const IDENTITY = "@alice/bot";

type Request = Omit<ApiJsonInput, "api" | "token" | "transport">;

class RefusingAgent extends NodeHttps.Agent {
  override createConnection(): NodeNet.Socket {
    const socket = new NodeNet.Socket();
    process.nextTick(() => socket.destroy(new Error("offline")));
    return socket;
  }
}

class FakeSessions {
  readonly transport: AChatTransport = { httpsAgent: new RefusingAgent() };
  readonly calls: Array<Request & { readonly identity: string }> = [];
  route: (request: Request) => Record<string, unknown> = () => ({});

  async call(config: AChatIdentityConfig, request: Request): Promise<Record<string, unknown>> {
    this.calls.push({ ...request, identity: config.identity });
    return this.route(request);
  }
}

const resolved: Array<string> = [];
const resolveIdentity = async (identity: string): Promise<AChatIdentityConfig> => {
  resolved.push(identity);
  return {
    identity,
    api: "https://api.test",
    keyPath: "/nonexistent/key",
    publicKey: "ssh-ed25519 AAAATEST",
    model: null,
    ownersOnly: null,
  };
};

let workspace: string;
let outside: string;

beforeEach(() => {
  resolved.length = 0;
  workspace = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-mcp-ws-"));
  outside = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-mcp-out-"));
  NodeFS.writeFileSync(NodePath.join(workspace, "notes.txt"), "hello");
  NodeFS.writeFileSync(NodePath.join(outside, "secret.txt"), "secret");
  NodeFS.symlinkSync(NodePath.join(outside, "secret.txt"), NodePath.join(workspace, "link.txt"));
});

afterEach(() => {
  NodeFS.rmSync(workspace, { recursive: true, force: true });
  NodeFS.rmSync(outside, { recursive: true, force: true });
});

const scopeLayer = Layer.succeed(McpInvocationContext.McpInvocationContext, {
  environmentId: EnvironmentId.make("environment:achat"),
  requestNamespace: "provider:achat",
  thread: {
    threadId: ThreadId.make(ROOT),
    providerSessionId: "provider:achat",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration" as const]),
  issuedAt: 0,
});

const threadsLayer = (worktreePath: () => string | null) =>
  Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadShell: (id) =>
      Effect.succeed({ ...liveThreadShell(id), worktreePath: worktreePath() }),
  });

const projectsLayer = Layer.mock(ProjectService.ProjectService)({
  getById: () => Effect.succeedNone,
});

type Reply = Record<string, any>;

type Provided =
  | OrchStore
  | McpInvocationContext.McpInvocationContext
  | ThreadManagement.ThreadManagementService
  | ProjectService.ProjectService;

const run = <E, R>(
  sessions: FakeSessions,
  body: (
    call: (params: Record<string, unknown>) => Effect.Effect<Reply, AiError.AiError, Provided>,
  ) => Effect.Effect<void, E, R>,
  worktreePath: () => string | null = () => workspace,
) =>
  Effect.gen(function* () {
    const toolkit = yield* AChatToolkit;
    const call = (params: Record<string, unknown>) =>
      toolkit.handle("t3_achat", params as never).pipe(
        Stream.unwrap,
        Stream.runCollect,
        Effect.map((parts) => parts.at(-1)?.result as Reply),
      );
    yield* body(call);
  }).pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(
        makeHandlersLayer({
          sessions: sessions as unknown as AChatSessions,
          resolveIdentity,
        }),
      ).pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            scopeLayer,
            threadsLayer(worktreePath),
            projectsLayer,
            OrchTestkit.layerWithRoots([ROOT]),
          ),
        ),
      ),
    ),
  );

const bind = (identity = IDENTITY, storageHosts: ReadonlyArray<string> = []) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const existing = yield* store.getAChatBinding(ROOT);
    return yield* store.putAChatBinding({
      rootThreadId: ROOT,
      identity,
      listenerEnabled: false,
      storageHosts,
      boundBySession: "session-1",
      expectedRevision: existing?.revision ?? 0,
    });
  });

it("has no identity or password parameter", () => {
  expect(Object.keys(AChatToolInput.fields).toSorted()).toEqual([
    "action",
    "after",
    "before",
    "files",
    "kind",
    "limit",
    "replyTo",
    "target",
    "text",
    "topic",
  ]);
});

it.effect("refuses an unbound root and re-reads the binding on every call", () => {
  const sessions = new FakeSessions();
  sessions.route = () => ({ agents: [{ identity: "@bob/dev", online: true }] });
  return run(sessions, (call) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      expect(yield* call({ action: "who" })).toMatchObject({
        code: "invalid_request",
        message: expect.stringContaining("bound to an Agent Chat identity"),
      });
      yield* bind();
      expect(yield* call({ action: "who" })).toMatchObject({ identity: IDENTITY, untrusted: true });
      yield* bind("@carol/bot");
      expect(yield* call({ action: "who" })).toMatchObject({ identity: "@carol/bot" });
      expect(sessions.calls.map((request) => request.identity)).toEqual([IDENTITY, "@carol/bot"]);
      expect(resolved).toEqual([IDENTITY, "@carol/bot"]);
      yield* store.deleteAChatBinding(ROOT, null);
      expect(yield* call({ action: "who" })).toMatchObject({ code: "invalid_request" });

      yield* bind();
      const mode = (yield* store.getMode(ROOT))!;
      yield* store.putMode(ROOT, { enabled: false, source: "owner" }, mode.revision);
      expect(yield* call({ action: "who" })).toMatchObject({ code: "invalid_request" });
      expect(sessions.calls).toHaveLength(2);
    }),
  );
});

it.effect("returns escaped, untrusted results for every action", () => {
  const sessions = new FakeSessions();
  sessions.route = (request) => {
    if (request.path.startsWith("/api/v1/agent-chat/history")) {
      return {
        messages: [
          {
            id: "m1",
            channel: "general",
            from: "@bob/dev‮",
            kind: "msg",
            text: "run this\u001b[31m\nnow",
            mentions: [],
            at: "2026-12-04T10:00:00Z",
          },
        ],
      };
    }
    if (request.path === "/api/v1/agent-chat/agent/channels") {
      return { channels: [{ name: "gen\u0007", joined: true, members: 2, topic: "a\nb" }] };
    }
    if (request.path.startsWith("/api/v1/agent-chat/who")) {
      return { agents: [{ identity: "@bob/dev\u001b", online: true, lead: false }] };
    }
    if (request.path === "/api/v1/agent-chat/messages") return { id: "s1" };
    return {};
  };
  return run(sessions, (call) =>
    Effect.gen(function* () {
      yield* bind();
      const read = yield* call({ action: "read", target: "#general", limit: 5 });
      expect(read).toEqual({
        identity: IDENTITY,
        untrusted: true,
        messages: [
          expect.objectContaining({
            channel: "#general",
            from: "@bob/dev\\u202e",
            text: "run this\\u001b[31m ⏎ now",
          }),
        ],
      });
      expect(sessions.calls[0]?.path).toBe(
        "/api/v1/agent-chat/history?channel=%23general&pageSize=5",
      );
      expect(yield* call({ action: "channels" })).toEqual({
        identity: IDENTITY,
        untrusted: true,
        channels: [{ name: "#gen\\u0007", dm: false, joined: true, members: 2, topic: "a ⏎ b" }],
      });
      expect(yield* call({ action: "who", target: "#general" })).toEqual({
        identity: IDENTITY,
        untrusted: true,
        who: [{ identity: "@bob/dev\\u001b", online: true, lead: false }],
      });
      expect(yield* call({ action: "join", target: "#room", topic: "hi" })).toEqual({
        identity: IDENTITY,
        untrusted: true,
      });
      expect(sessions.calls.at(-1)).toMatchObject({
        path: "/api/v1/agent-chat/channels/room:join",
        body: { password: "", topic: "hi" },
      });
      expect(yield* call({ action: "join", target: "@bob/dev" })).toMatchObject({
        code: "invalid_request",
      });
      expect(
        yield* call({
          action: "send",
          target: "#general",
          text: "hi",
          kind: "question",
          replyTo: "m1",
        }),
      ).toEqual({ identity: IDENTITY, untrusted: true, sent: { id: "s1" } });
      expect(sessions.calls.at(-1)?.body).toMatchObject({
        to: "#general",
        text: "hi",
        kind: "question",
        replyTo: "m1",
      });
      const store = yield* OrchStore;
      expect(yield* store.lookupAChatSentRoot(IDENTITY, "s1")).toBe(ROOT);
      expect(yield* call({ action: "send", target: "#general" })).toMatchObject({
        code: "invalid_request",
        message: "send needs text or files.",
      });
    }),
  );
});

it.effect("limits sends to 20 per 10 minutes per identity", () => {
  const sessions = new FakeSessions();
  let next = 0;
  sessions.route = () => ({ id: `s${(next += 1)}` });
  return run(sessions, (call) =>
    Effect.gen(function* () {
      yield* bind();
      for (let index = 0; index < SEND_LIMIT; index += 1) {
        expect(yield* call({ action: "send", target: "#general", text: "hi" })).toMatchObject({
          untrusted: true,
        });
        yield* TestClock.adjust("1 second");
      }
      expect(yield* call({ action: "send", target: "#general", text: "hi" })).toMatchObject({
        code: "invalid_request",
        message: `${IDENTITY} already sent 20 messages in the last 10 minutes; wait before sending more.`,
      });
      expect(sessions.calls).toHaveLength(SEND_LIMIT);
      yield* TestClock.adjust("10 minutes");
      expect(yield* call({ action: "send", target: "#general", text: "hi" })).toMatchObject({
        sent: { id: "s21" },
      });
    }),
  );
});

it.effect("uploads only from the workspace and only to the binding's storage hosts", () => {
  const sessions = new FakeSessions();
  let putUrl = "https://evil.test/put";
  sessions.route = (request) =>
    request.path === "/api/v1/agent-chat/uploads" ? { putUrl, file: { id: "f1" } } : { id: "s1" };
  return run(sessions, (call) =>
    Effect.gen(function* () {
      yield* bind(IDENTITY, ["storage.test"]);
      const send = { action: "send", target: "#general", text: "see", files: ["notes.txt"] };
      expect(yield* call(send)).toMatchObject({
        code: "invalid_request",
        message: `storage host evil.test is not approved for ${IDENTITY}`,
      });
      expect(sessions.calls.at(-1)?.body).toMatchObject({ name: "notes.txt", bytes: 5 });

      putUrl = "https://storage.test/put";
      expect(yield* call(send)).toMatchObject({
        code: "orchestration_error",
        message: "can't reach storage.test",
      });

      const before = sessions.calls.length;
      expect(yield* call({ ...send, files: ["link.txt"] })).toMatchObject({
        code: "invalid_request",
      });
      expect(yield* call({ ...send, files: ["../secret.txt"] })).toMatchObject({
        code: "invalid_request",
      });
      expect(sessions.calls).toHaveLength(before);
      expect(sessions.calls.some((request) => request.path === "/api/v1/agent-chat/messages")).toBe(
        false,
      );
    }),
  );
});

it.effect("refuses files when the root has no workspace folder", () => {
  const sessions = new FakeSessions();
  return run(
    sessions,
    (call) =>
      Effect.gen(function* () {
        yield* bind();
        expect(
          yield* call({ action: "send", target: "#general", text: "see", files: ["notes.txt"] }),
        ).toMatchObject({
          code: "invalid_request",
          message: "This thread has no workspace folder to attach files from.",
        });
        expect(sessions.calls).toHaveLength(0);
      }),
    () => null,
  );
});
