// @effect-diagnostics-next-line nodeBuiltinImport:off -- identity fixtures on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- fixture paths.
import * as NodePath from "node:path";

import { NodeHttpServer } from "@effect/platform-node";
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import {
  AuthAdministrativeClientScopes,
  AuthRelayConfigureScope,
  AuthStandardClientScopes,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientRequest, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as Bus from "../orchestration/bus.ts";
import { applyMode } from "../orchestration/membership.ts";
import { putMember } from "../orchestration/membershipCache.ts";
import { OrchStore } from "../orchestration/store.ts";
import { FakeWorld, layerWithRoots } from "../orchestration/testkit.ts";
import {
  makeLiveFeeds,
  makeRoutesLayer,
  sanitizeFilename,
  sniffContentType,
  type AChatHttpOptions,
  type AChatProtocol,
} from "./http.ts";
import type { AChatIdentityConfig } from "./identities.ts";
import type { DownloadStream, PollInput } from "./protocol.ts";
import { AChatError, AChatSessions } from "./session.ts";
import type { AChatMessage } from "./wire.ts";

const ROOT = "thread-root";
const OFF_ROOT = "thread-off";
const IDENTITY = "@alice/main";
const BIDI = "evil‮txt\u0007";
const PNG = Uint8Array.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0]);

let home: string;
let keyPath: string;

beforeAll(() => {
  home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-http-"));
  keyPath = NodePath.join(home, "keys", "id_ed25519");
  NodeFS.mkdirSync(NodePath.dirname(keyPath));
  NodeFS.writeFileSync(keyPath, "PRIVATE-KEY-MATERIAL");
  NodeFS.writeFileSync(`${keyPath}.pub`, "ssh-ed25519 AAAATEST alice@host\n");
  NodeFS.mkdirSync(NodePath.join(home, "alice__main"));
  NodeFS.writeFileSync(
    NodePath.join(home, "alice__main", "config.json"),
    JSON.stringify({ api: "https://api.test", key: keyPath, token: "SECRET-TOKEN" }),
  );
});

afterAll(() => {
  NodeFS.rmSync(home, { recursive: true, force: true });
});

const message = (id: string, text = BIDI): AChatMessage => ({
  id,
  channel: "general",
  from: "@bob/main",
  to: null,
  kind: "msg",
  replyTo: null,
  text,
  files: [],
  mentions: [],
  at: "2026-12-04T00:00:00.000Z",
});

type Chunks = ReadonlyArray<Uint8Array | Error>;

const streamOf = (chunks: Chunks, onDestroy: () => void): DownloadStream => {
  const first = chunks[0];
  return {
    head: first instanceof Uint8Array ? first.subarray(0, 16) : new Uint8Array(),
    body: (async function* () {
      for (const chunk of chunks) {
        if (chunk instanceof Error) throw chunk;
        yield chunk;
      }
    })(),
    destroy: onDestroy,
  };
};

interface PollCall {
  readonly input: PollInput;
  readonly signal: AbortSignal | undefined;
  readonly resolve: (page: { messages: Array<AChatMessage>; cursor: string | null }) => void;
}

class FakeProtocol {
  readonly polls: Array<PollCall> = [];
  readonly histories: Array<unknown> = [];
  readonly joins: Array<{ channel: string; topic?: string }> = [];
  readonly leaves: Array<{ channel: string }> = [];
  readonly downloads: Array<{ fileId: string; approvedHosts: ReadonlyArray<string> }> = [];
  download: () => Promise<Chunks> = async () => [PNG];
  destroyed = Promise.withResolvers<void>();
  readonly #backlog: Array<PollCall> = [];
  readonly #waiters: Array<(call: PollCall) => void> = [];

  nextPoll = (): Promise<PollCall> =>
    this.#backlog.length > 0
      ? Promise.resolve(this.#backlog.shift()!)
      : new Promise((resolve) => this.#waiters.push(resolve));

  readonly api: AChatProtocol = {
    channels: async () => [
      { name: `gen${BIDI}`, dm: false, joined: true, members: 2, topic: `t\n${BIDI}` },
    ],
    history: async (_config, input) => {
      this.histories.push(input);
      return { messages: [message("m1")], hasMore: true };
    },
    poll: (_config, input = {}) =>
      new Promise((resolve) => {
        const call = { input, signal: input.signal, resolve };
        this.polls.push(call);
        const waiter = this.#waiters.shift();
        if (waiter) waiter(call);
        else this.#backlog.push(call);
      }),
    downloadFileStream: async (_config, input) => {
      this.downloads.push({ fileId: input.fileId, approvedHosts: input.approvedHosts });
      return streamOf(await this.download(), this.destroyed.resolve);
    },
    joinChannel: async (_config, input) => {
      this.joins.push({
        channel: input.channel,
        ...(input.topic === undefined ? {} : { topic: input.topic }),
      });
    },
    leaveChannel: async (_config, input) => {
      this.leaves.push({ channel: input.channel });
    },
  };
}

const aborted = (call: PollCall) =>
  Effect.promise(
    () =>
      new Promise<void>((resolve) => {
        if (call.signal?.aborted) resolve();
        call.signal?.addEventListener("abort", () => resolve(), { once: true });
      }),
  );

const SCOPES: Record<string, ReadonlyArray<string>> = {
  admin: AuthAdministrativeClientScopes,
  standard: AuthStandardClientScopes,
  relayOnly: [AuthRelayConfigureScope],
};

const authLayer = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: (request) => {
    const who = request.headers["x-test-auth"];
    if (who === "guest") {
      return Effect.fail(new EnvironmentAuth.ServerAuthInvalidCredentialError({}));
    }
    const scopes = who === undefined ? undefined : SCOPES[who];
    if (scopes === undefined) {
      return Effect.fail(new EnvironmentAuth.ServerAuthMissingCredentialError());
    }
    return Effect.succeed({
      scopes,
      sessionId: `session-${who}`,
      method: "browser-session-cookie",
      proofKeyThumbprint: undefined,
    } as never);
  },
});

const world = () => {
  const fake = new FakeWorld();
  fake.add(ROOT);
  fake.add(OFF_ROOT);
  fake.add("thread-plain");
  fake.child(ROOT, "thread-kid", "task-kid");
  return fake;
};

const bind = (rootThreadId: string, expectedRevision = 0) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    return yield* store.putAChatBinding({
      rootThreadId,
      identity: IDENTITY,
      listenerEnabled: false,
      storageHosts: ["storage.test"],
      boundBySession: "session-admin",
      expectedRevision,
    });
  });

const run = <A, E>(
  body: (
    client: HttpClient.HttpClient,
    revoked: Deferred.Deferred<void>,
    fake: FakeProtocol,
  ) => Effect.Effect<A, E, OrchStore>,
  options: Partial<AChatHttpOptions> = {},
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const fake = new FakeProtocol();
      const revoked = yield* Deferred.make<void>();
      const store = yield* Layer.build(layerWithRoots([ROOT, OFF_ROOT]));
      const sessions = Layer.succeed(SessionStore.SessionStore, {
        awaitInvalidation: () => Deferred.await(revoked),
      } as never);
      const routes = makeRoutesLayer({
        sessions: new AChatSessions(),
        achatHome: home,
        pollWaitS: 1,
        pollRetryDelayMs: 1,
        protocol: fake.api,
        ...options,
      });
      yield* HttpRouter.serve(routes, { disableListenLog: true, disableLogger: true }).pipe(
        Layer.provide(Layer.mergeAll(world().layer, authLayer, sessions)),
        Layer.build,
        Effect.provide(Layer.succeedContext(store)),
      );
      return yield* body(yield* HttpClient.HttpClient, revoked, fake).pipe(
        Effect.provideContext(store),
      );
    }).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

const as = (who: string) => ({ headers: { "x-test-auth": who } });

const openStream = (client: HttpClient.HttpClient, path: string) =>
  Effect.gen(function* () {
    const connected = yield* Deferred.make<void>();
    const ready = yield* Deferred.make<void>();
    const response = yield* client.get(path, as("standard"));
    expect(response.status).toBe(200);
    expect(response.headers["content-type"]).toContain("text/event-stream");
    const collected = yield* response.stream.pipe(
      Stream.decodeText,
      Stream.splitLines,
      Stream.tap((line) =>
        line === ": connected" ? Deferred.succeed(connected, undefined) : Effect.void,
      ),
      Stream.filter((line) => line.startsWith("data: ")),
      Stream.map((line) => JSON.parse(line.slice("data: ".length)) as Record<string, any>),
      Stream.tap((event) =>
        event.type === "ready" ? Deferred.succeed(ready, undefined) : Effect.void,
      ),
      Stream.runCollect,
      Effect.forkChild({ startImmediately: true }),
    );
    yield* Deferred.await(connected);
    return { collected, ready };
  });

const ROUTES = [
  "/api/fork/achat/identities",
  `/api/fork/achat/threads/${ROOT}/channels`,
  `/api/fork/achat/threads/${ROOT}/history`,
  `/api/fork/achat/threads/${ROOT}/events`,
  `/api/fork/achat/threads/${ROOT}/files/f1`,
];

describe("scopes and sessions", () => {
  it.live("answers 401 to missing and guest credentials on every route", () =>
    run((client) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        for (const path of ROUTES) {
          for (const who of [undefined, "guest"]) {
            const response = yield* client.get(path, who === undefined ? {} : as(who));
            expect(response.status, `${who ?? "anonymous"} ${path}`).toBe(401);
            expect(yield* response.json).toMatchObject({ error: "unauthorized" });
          }
        }
      }),
    ),
  );

  it.live("lists identities only for relay:configure, without paths or tokens", () =>
    run((client) =>
      Effect.gen(function* () {
        const standard = yield* client.get("/api/fork/achat/identities", as("standard"));
        expect(standard.status).toBe(403);
        expect(yield* standard.json).toMatchObject({ error: "insufficient_scope" });

        const admin = yield* client.get("/api/fork/achat/identities", as("admin"));
        expect(admin.status).toBe(200);
        expect(admin.headers["cache-control"]).toBe("no-store");
        const text = yield* admin.text;
        expect(JSON.parse(text)).toEqual({
          version: 1,
          identities: [
            { identity: IDENTITY, api: "https://api.test", hasKeyConfig: true, hasPublicKey: true },
          ],
        });
        expect(text).not.toContain(keyPath);
        expect(text).not.toContain("SECRET-TOKEN");
        expect(text).not.toContain("PRIVATE");
      }),
    ),
  );

  it.live("serves the read routes to a standard paired session and refuses one without read", () =>
    run((client, revoked) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        for (const suffix of ["channels", "history", "events", "files/f1"]) {
          const path = `/api/fork/achat/threads/${ROOT}/${suffix}`;
          expect((yield* client.get(path, as("standard"))).status, path).toBe(200);
          const refused = yield* client.get(path, as("relayOnly"));
          expect(refused.status, path).toBe(403);
          expect(yield* refused.json).toMatchObject({ error: "insufficient_scope" });
        }
        yield* Deferred.succeed(revoked, undefined);
      }),
    ),
  );
});

describe("channels and history", () => {
  it.live("answers 404 for unbound threads, plain threads and switched-off roots", () =>
    run((client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* bind(OFF_ROOT);
        const off = yield* store.putMode(OFF_ROOT, { enabled: false, source: "owner" }, null);
        applyMode(off);
        for (const thread of [ROOT, "thread-plain", OFF_ROOT, "thread-missing"]) {
          for (const suffix of ["channels", "history", "events", "files/f1"]) {
            const response = yield* client.get(
              `/api/fork/achat/threads/${thread}/${suffix}`,
              as("standard"),
            );
            expect(response.status, `${thread} ${suffix}`).toBe(404);
            expect(yield* response.json).toMatchObject({ error: "not_found" });
          }
        }
      }),
    ),
  );

  it.live("resolves a member to its bound root and escapes names, topics and messages", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* bind(ROOT);
        yield* store.upsertMember({
          threadId: "thread-kid",
          rootThreadId: ROOT,
          parentThreadId: ROOT,
          depth: 1,
          kind: "subagent",
          source: "delegate",
        });
        putMember("thread-kid", {
          rootThreadId: ROOT,
          depth: 1,
          kind: "subagent",
          roleSlug: null,
          parentThreadId: ROOT,
        });
        const channels = yield* client.get(
          "/api/fork/achat/threads/thread-kid/channels",
          as("standard"),
        );
        expect(channels.headers["cache-control"]).toBe("no-store");
        expect(yield* channels.json).toEqual({
          version: 1,
          identity: IDENTITY,
          channels: [
            {
              name: "genevil\\u202etxt\\u0007",
              dm: false,
              joined: true,
              members: 2,
              topic: "t ⏎ evil\\u202etxt\\u0007",
            },
          ],
        });
        const history = yield* client.get(
          "/api/fork/achat/threads/thread-kid/history?channel=%23general&before=m9&limit=20",
          as("standard"),
        );
        const body = (yield* history.json) as any;
        expect(body).toMatchObject({ version: 1, identity: IDENTITY, hasMore: true });
        expect(body.messages[0].text).toBe("evil\\u202etxt\\u0007");
        expect(fake.histories).toEqual([
          expect.objectContaining({ limit: 20, channel: "#general", before: "m9" }),
        ]);
      }),
    ),
  );

  it.live("refuses a bad limit or channel with 422 and defaults the limit to 50", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        const base = `/api/fork/achat/threads/${ROOT}/history`;
        for (const query of [
          "limit=0",
          "limit=101",
          "limit=abc",
          "limit=1.5",
          "channel=Nope",
          "channel=%23%23general",
          "channel=gen%20eral",
        ]) {
          const response = yield* client.get(`${base}?${query}`, as("standard"));
          expect(response.status, query).toBe(422);
          expect(yield* response.json).toMatchObject({ error: "bad_request" });
        }
        expect((yield* client.get(base, as("standard"))).status).toBe(200);
        expect(fake.histories).toEqual([
          expect.objectContaining({ channel: `gen${BIDI}`, limit: 50 }),
        ]);
      }),
    ),
  );

  it.live(
    "accepts bare channels, #channels, @targets, exact 24-hex dm keys, and prefixes ordinary dm- rooms",
    () =>
      run((client, _revoked, fake) =>
        Effect.gen(function* () {
          yield* bind(ROOT);
          const dmKey = "dm-0123456789abcdef01234567";
          const base = `/api/fork/achat/threads/${ROOT}/history`;
          for (const query of [
            "channel=general",
            "channel=%23general",
            "channel=dm-ops",
            "channel=%40bob%2Fmain",
            `channel=${dmKey}`,
          ]) {
            expect((yield* client.get(`${base}?${query}`, as("standard"))).status, query).toBe(200);
          }
          expect(fake.histories).toEqual([
            expect.objectContaining({ limit: 50, channel: "#general" }),
            expect.objectContaining({ limit: 50, channel: "#general" }),
            expect.objectContaining({ limit: 50, channel: "#dm-ops" }),
            expect.objectContaining({ limit: 50, channel: "@bob/main" }),
            expect.objectContaining({ limit: 50, channel: dmKey }),
          ]);
        }),
      ),
  );

  it.live(
    "paginates Mentions per conversation across >16 conversations and through empty filtered pages",
    () => {
      const calls: Array<{ channel?: string; before?: string }> = [];
      const joined = Array.from({ length: 18 }, (_, i) => ({
        name: `#room-${i}`,
        dm: false,
        joined: true,
        members: 2,
        topic: null,
      }));
      const customProtocol: AChatProtocol = {
        channels: async () => joined,
        history: async (_config, input = {}) => {
          calls.push({
            ...(input.channel === undefined ? {} : { channel: input.channel }),
            ...(input.before === undefined ? {} : { before: input.before }),
          });
          if (input.channel === "#room-17") {
            if (input.before === undefined) {
              return {
                messages: [{ ...message("r17-new", "chatter"), channel: "#room-17" }],
                hasMore: true,
              };
            }
            expect(input.before).toBe("r17-new");
            return {
              messages: [
                {
                  ...message("r17-old", "older ping"),
                  channel: "#room-17",
                  mentions: [IDENTITY],
                },
              ],
              hasMore: false,
            };
          }
          if (input.channel === "#room-0" && input.before === undefined) {
            return {
              messages: [{ ...message("r0-new", "other"), channel: "#room-0" }],
              hasMore: true,
            };
          }
          if (input.channel === "#room-0") {
            expect(input.before).toBe("r0-new");
          }
          return { messages: [], hasMore: false };
        },
        poll: async () => ({ messages: [], cursor: "" }),
        downloadFileStream: async () => {
          throw new AChatError("unused", "not_found", 404);
        },
      };
      return run(
        (client) =>
          Effect.gen(function* () {
            yield* bind(ROOT);
            const base = `/api/fork/achat/threads/${ROOT}/history`;
            const page1 = (yield* (yield* client.get(`${base}?limit=50`, as("standard")))
              .json) as any;
            expect(page1.messages).toEqual([]);
            expect(page1.hasMore).toBe(true);
            expect(typeof page1.nextBefore).toBe("string");
            expect(calls.filter((c) => c.channel === "#room-17")).toHaveLength(1);

            const rawBad = yield* client.get(`${base}?before=r17-new`, as("standard"));
            expect(rawBad.status).toBe(422);
            expect((yield* client.get(`${base}?before=`, as("standard"))).status).toBe(422);
            expect((yield* client.get(`${base}?before=a&before=`, as("standard"))).status).toBe(
              422,
            );
            expect((yield* client.get(`${base}?after=m1`, as("standard"))).status).toBe(422);
            expect(
              (yield* client.get(`${base}?channel=general&after=`, as("standard"))).status,
            ).toBe(422);
            expect(
              (yield* client.get(`${base}?channel=general&channel=ops`, as("standard"))).status,
            ).toBe(422);
            expect(
              (yield* client.get(`${base}?channel=general&before=a&after=b`, as("standard")))
                .status,
            ).toBe(422);

            const page2 = (yield* (yield* client.get(
              `${base}?limit=50&before=${encodeURIComponent(page1.nextBefore)}`,
              as("standard"),
            )).json) as any;
            expect(page2.messages.map((m: any) => m.id)).toEqual(["r17-old"]);
            expect(page2.hasMore).toBe(false);
            expect(page2.nextBefore).toBeNull();
          }),
        { protocol: customProtocol },
      );
    },
  );

  it.live(
    "keeps Mentions cursors compact across 70 DMs and enforces the merged page limit without dropping buffered messages",
    () => {
      const dmCount = 70;
      const dms = Array.from({ length: dmCount }, (_, i) => ({
        name: `dm-${String(i).padStart(24, "0")}`,
        dm: true,
        joined: true,
        members: 2,
        topic: null,
      }));
      const customProtocol: AChatProtocol = {
        channels: async () => dms,
        history: async (_config, input = {}) => {
          const idx = Number((input.channel ?? "").slice(3));
          const newerId = `01JDM${String(idx).padStart(2, "0")}NEW00000000000000000`;
          const olderId = `01JDM${String(idx).padStart(2, "0")}OLD00000000000000000`;
          if (input.before === undefined) {
            return {
              messages: [
                {
                  ...message(newerId, `new-${idx}`),
                  channel: input.channel ?? null,
                  at: `2026-12-04T12:${String(Math.floor(idx / 60)).padStart(2, "0")}:${String(idx % 60).padStart(2, "0")}.000Z`,
                },
              ],
              hasMore: true,
            };
          }
          expect(input.before).toBe(newerId);
          return {
            messages: [
              {
                ...message(olderId, `old-${idx}`),
                channel: input.channel ?? null,
                at: `2026-12-04T10:${String(Math.floor(idx / 60)).padStart(2, "0")}:${String(idx % 60).padStart(2, "0")}.000Z`,
              },
            ],
            hasMore: false,
          };
        },
        poll: async () => ({ messages: [], cursor: "" }),
        downloadFileStream: async () => {
          throw new AChatError("unused", "not_found", 404);
        },
      };
      return run(
        (client) =>
          Effect.gen(function* () {
            const binding = yield* bind(ROOT);
            const base = `/api/fork/achat/threads/${ROOT}/history`;
            const seenIds = new Set<string>();
            let cursor: string | null = null;
            let pages = 0;
            while (true) {
              const url =
                cursor === null
                  ? `${base}?limit=50`
                  : `${base}?limit=50&before=${encodeURIComponent(cursor)}`;
              const res = yield* client.get(url, as("standard"));
              expect(res.status).toBe(200);
              const body = (yield* res.json) as any;
              expect(body.messages.length).toBeLessThanOrEqual(50);
              for (const msg of body.messages) {
                expect(seenIds.has(msg.id)).toBe(false);
                seenIds.add(msg.id);
              }
              if (body.nextBefore !== null) {
                expect(body.nextBefore.length).toBeLessThan(64);
              }
              pages += 1;
              cursor = body.nextBefore;
              if (cursor === null) break;
              if (pages === 1) {
                const staleProbe = cursor;
                expect(staleProbe.startsWith("m1_")).toBe(true);
              }
              expect(pages).toBeLessThan(10);
            }
            expect(seenIds.size).toBe(dmCount * 2);

            const pageForStale = (yield* (yield* client.get(`${base}?limit=50`, as("standard")))
              .json) as any;
            yield* bind(ROOT, binding.revision);
            const afterRevoke = yield* client.get(
              `${base}?limit=50&before=${encodeURIComponent(pageForStale.nextBefore)}`,
              as("standard"),
            );
            expect(afterRevoke.status).toBe(422);
            expect(yield* afterRevoke.json).toMatchObject({ error: "cursor_expired" });
          }),
        { protocol: customProtocol },
      );
    },
  );

  it.live(
    "joins and leaves rooms only for admin sessions with matching binding revision and refuses DM keys",
    () =>
      run((client, _revoked, fake) =>
        Effect.gen(function* () {
          const binding = yield* bind(ROOT);
          const rev = binding.revision;
          const joinPath = `/api/fork/achat/threads/${ROOT}/channels/join`;
          const leavePath = `/api/fork/achat/threads/${ROOT}/channels/leave`;
          const postJson = (path: string, who: string, body: unknown) =>
            client.execute(
              HttpClientRequest.post(path).pipe(
                HttpClientRequest.setHeader("x-test-auth", who),
                HttpClientRequest.bodyJsonUnsafe(body),
              ),
            );

          expect(
            (yield* postJson(joinPath, "guest", { channel: "#ops", expectedRevision: rev })).status,
          ).toBe(401);
          expect(
            (yield* postJson(joinPath, "standard", { channel: "#ops", expectedRevision: rev }))
              .status,
          ).toBe(403);
          expect(
            (yield* postJson(joinPath, "relayOnly", { channel: "#ops", expectedRevision: rev }))
              .status,
          ).toBe(403);
          expect(
            (yield* postJson(leavePath, "standard", { channel: "#ops", expectedRevision: rev }))
              .status,
          ).toBe(403);

          const staleJoin = yield* postJson(joinPath, "admin", {
            channel: "#ops",
            expectedRevision: rev + 9,
          });
          expect(staleJoin.status).toBe(409);
          expect(yield* staleJoin.json).toMatchObject({ error: "stale" });
          const staleLeave = yield* postJson(leavePath, "admin", {
            channel: "#ops",
            expectedRevision: rev + 9,
          });
          expect(staleLeave.status).toBe(409);
          expect(yield* staleLeave.json).toMatchObject({ error: "stale" });
          expect(fake.joins).toEqual([]);
          expect(fake.leaves).toEqual([]);

          const dmKey = "dm-0123456789abcdef01234567";
          expect(
            (yield* postJson(joinPath, "admin", { channel: dmKey, expectedRevision: rev })).status,
          ).toBe(422);
          expect(
            (yield* postJson(leavePath, "admin", { channel: dmKey, expectedRevision: rev })).status,
          ).toBe(422);

          const joined = yield* postJson(joinPath, "admin", {
            channel: "#ops",
            topic: "triage",
            expectedRevision: rev,
          });
          expect(joined.status).toBe(200);
          expect(yield* joined.json).toEqual({
            version: 1,
            identity: IDENTITY,
            channel: "#ops",
            joined: true,
          });
          const left = yield* postJson(leavePath, "admin", {
            channel: "ops",
            expectedRevision: rev,
          });
          expect(left.status).toBe(200);
          expect(yield* left.json).toEqual({
            version: 1,
            identity: IDENTITY,
            channel: "#ops",
            joined: false,
          });
          expect(fake.joins).toEqual([{ channel: "ops", topic: "triage" }]);
          expect(fake.leaves).toEqual([{ channel: "ops" }]);
        }),
      ),
  );

  it.live(
    "never drops unread Mentions behind filtered messages and keeps per-conversation ceilings",
    () => {
      const dmA = "dm-000000000000000000000001";
      const dmB = "dm-000000000000000000000002";
      const dmC = "dm-000000000000000000000003";
      const dmAMessages: Array<AChatMessage> = [
        {
          ...message("in-90", "unread behind self"),
          channel: dmA,
          at: "2026-12-04T00:01:30.000Z",
        },
        {
          ...message("self-100", "own reply"),
          channel: dmA,
          from: IDENTITY,
          at: "2026-12-04T00:01:40.000Z",
        },
      ];
      const dmBMessages: Array<AChatMessage> = [
        {
          ...message("in-80", "older dm b"),
          channel: dmB,
          at: "2026-12-04T00:01:20.000Z",
        },
      ];
      const dmCMessages: Array<AChatMessage> = [
        {
          ...message("in-50", "untouched dm c"),
          channel: dmC,
          at: "2026-12-04T00:00:50.000Z",
        },
      ];
      const storeByChannel = new Map<string, Array<AChatMessage>>([
        [dmA, dmAMessages],
        [dmB, dmBMessages],
        [dmC, dmCMessages],
      ]);
      const customProtocol: AChatProtocol = {
        channels: async () =>
          [dmA, dmB, dmC].map((name) => ({
            name,
            dm: true,
            joined: true,
            members: 2,
            topic: null,
          })),
        history: async (_config, input = {}) => {
          const list = storeByChannel.get(input.channel ?? "") ?? [];
          const limit = input.limit ?? 50;
          const end =
            input.before === undefined
              ? list.length
              : Math.max(
                  0,
                  list.findIndex((msg) => msg.id === input.before),
                );
          const start = Math.max(0, end - limit);
          return { messages: list.slice(start, end), hasMore: start > 0 };
        },
        poll: async () => ({ messages: [], cursor: "" }),
        downloadFileStream: async () => {
          throw new AChatError("unused", "not_found", 404);
        },
      };
      return run(
        (client) =>
          Effect.gen(function* () {
            yield* bind(ROOT);
            const base = `/api/fork/achat/threads/${ROOT}/history`;
            const page1 = (yield* (yield* client.get(`${base}?limit=1`, as("standard")))
              .json) as any;
            expect(page1.messages.map((m: any) => m.id)).toEqual(["in-80"]);
            expect(page1.hasMore).toBe(true);
            expect(typeof page1.nextBefore).toBe("string");

            dmCMessages.push({
              ...message("in-120", "arrived after page 1"),
              channel: dmC,
              at: "2026-12-04T00:02:00.000Z",
            });

            const page2 = (yield* (yield* client.get(
              `${base}?limit=1&before=${encodeURIComponent(page1.nextBefore)}`,
              as("standard"),
            )).json) as any;
            expect(page2.messages.map((m: any) => m.id)).toEqual(["in-90"]);
            expect(page2.hasMore).toBe(true);
            expect(typeof page2.nextBefore).toBe("string");

            const page3 = (yield* (yield* client.get(
              `${base}?limit=1&before=${encodeURIComponent(page2.nextBefore)}`,
              as("standard"),
            )).json) as any;
            expect(page3.messages.map((m: any) => m.id)).toEqual(["in-50"]);
            expect(page3.hasMore).toBe(false);
            expect(page3.nextBefore).toBeNull();
          }),
        { protocol: customProtocol },
      );
    },
  );

  it.live(
    "preserves upstream order and never drops same-millisecond Mentions with reversed ULIDs",
    () => {
      const dm = "dm-000000000000000000000001";
      const sameAt = "2026-12-04T12:00:00.000Z";
      const msg0: AChatMessage = {
        ...message("01JZZZZZZZZZZZZZZZZZZZZZZZ", "first in db"),
        channel: dm,
        at: sameAt,
      };
      const msg1: AChatMessage = {
        ...message("01JAAAAAAAAAAAAAAAAAAAAAAA", "second in db"),
        channel: dm,
        at: sameAt,
      };
      const beforeCalls: Array<string | undefined> = [];
      const customProtocol: AChatProtocol = {
        channels: async () => [{ name: dm, dm: true, joined: true, members: 2, topic: null }],
        history: async (_config, input = {}) => {
          beforeCalls.push(input.before);
          if (input.before === undefined) {
            return { messages: [msg0, msg1], hasMore: false };
          }
          if (input.before === msg1.id) {
            return { messages: [msg0], hasMore: false };
          }
          return { messages: [], hasMore: false };
        },
        poll: async () => ({ messages: [], cursor: "" }),
        downloadFileStream: async () => {
          throw new AChatError("unused", "not_found", 404);
        },
      };
      return run(
        (client) =>
          Effect.gen(function* () {
            yield* bind(ROOT);
            const base = `/api/fork/achat/threads/${ROOT}/history`;

            const full = (yield* (yield* client.get(`${base}?limit=50`, as("standard")))
              .json) as any;
            expect(full.messages.map((m: any) => m.id)).toEqual([msg0.id, msg1.id]);
            expect(full.hasMore).toBe(false);
            expect(full.nextBefore).toBeNull();

            const page1 = (yield* (yield* client.get(`${base}?limit=1`, as("standard")))
              .json) as any;
            expect(page1.messages.map((m: any) => m.id)).toEqual([msg1.id]);
            expect(page1.hasMore).toBe(true);
            expect(typeof page1.nextBefore).toBe("string");

            const page2 = (yield* (yield* client.get(
              `${base}?limit=1&before=${encodeURIComponent(page1.nextBefore)}`,
              as("standard"),
            )).json) as any;
            expect(page2.messages.map((m: any) => m.id)).toEqual([msg0.id]);
            expect(page2.hasMore).toBe(false);
            expect(page2.nextBefore).toBeNull();
            expect(beforeCalls).toContain(msg1.id);
          }),
        { protocol: customProtocol },
      );
    },
  );

  it.live(
    "keeps both same-millisecond reversed-ULID messages in an untouched DM while excluding newer arrivals",
    () => {
      const dmA = "dm-000000000000000000000001";
      const dmB = "dm-000000000000000000000002";
      const sameAt = "2026-12-04T12:00:00.000Z";
      const msg0: AChatMessage = {
        ...message("01JZZZZZZZZZZZZZZZZZZZZZZZ", "first in db"),
        channel: dmB,
        at: sameAt,
      };
      const msg1: AChatMessage = {
        ...message("01JAAAAAAAAAAAAAAAAAAAAAAA", "second in db"),
        channel: dmB,
        at: sameAt,
      };
      const dmAMessages: Array<AChatMessage> = [
        {
          ...message("01JA0000000000000000000001", "newer a0"),
          channel: dmA,
          at: "2026-12-04T12:01:00.000Z",
        },
        {
          ...message("01JA0000000000000000000002", "newer a1"),
          channel: dmA,
          at: "2026-12-04T12:02:00.000Z",
        },
      ];
      const dmBMessages: Array<AChatMessage> = [msg0, msg1];
      const storeByChannel = new Map<string, Array<AChatMessage>>([
        [dmA, dmAMessages],
        [dmB, dmBMessages],
      ]);
      const customProtocol: AChatProtocol = {
        channels: async () =>
          [dmA, dmB].map((name) => ({
            name,
            dm: true,
            joined: true,
            members: 2,
            topic: null,
          })),
        history: async (_config, input = {}) => {
          const list = storeByChannel.get(input.channel ?? "") ?? [];
          const limit = input.limit ?? 50;
          const end =
            input.before === undefined
              ? list.length
              : Math.max(
                  0,
                  list.findIndex((msg) => msg.id === input.before),
                );
          const start = Math.max(0, end - limit);
          return { messages: list.slice(start, end), hasMore: start > 0 };
        },
        poll: async () => ({ messages: [], cursor: "" }),
        downloadFileStream: async () => {
          throw new AChatError("unused", "not_found", 404);
        },
      };
      return run(
        (client) =>
          Effect.gen(function* () {
            yield* bind(ROOT);
            const base = `/api/fork/achat/threads/${ROOT}/history`;

            const page1 = (yield* (yield* client.get(`${base}?limit=2`, as("standard")))
              .json) as any;
            expect(page1.messages.map((m: any) => m.id)).toEqual([
              dmAMessages[0]!.id,
              dmAMessages[1]!.id,
            ]);
            expect(page1.hasMore).toBe(true);
            expect(typeof page1.nextBefore).toBe("string");

            dmBMessages.push({
              ...message("01JBBBBBBBBBBBBBBBBBBBBBBB", "arrived after page 1"),
              channel: dmB,
              at: "2026-12-04T12:03:00.000Z",
            });

            const singleShot = (yield* (yield* client.get(
              `${base}?limit=3&before=${encodeURIComponent(page1.nextBefore)}`,
              as("standard"),
            )).json) as any;
            expect(singleShot.messages.map((m: any) => m.id)).toEqual([msg0.id, msg1.id]);
            expect(singleShot.hasMore).toBe(false);
            expect(singleShot.nextBefore).toBeNull();

            dmBMessages.push(
              {
                ...message("01JCCCCCCCCCCCCCCCCCCCCCCC", "arrived later 2"),
                channel: dmB,
                at: "2026-12-04T12:04:00.000Z",
              },
              {
                ...message("01JDDDDDDDDDDDDDDDDDDDDDDD", "arrived later 3"),
                channel: dmB,
                at: "2026-12-04T12:05:00.000Z",
              },
            );

            const collected: Array<string> = [];
            let cursor: string | null = page1.nextBefore;
            let pages = 0;
            while (cursor !== null) {
              const res = (yield* (yield* client.get(
                `${base}?limit=2&before=${encodeURIComponent(cursor)}`,
                as("standard"),
              )).json) as any;
              collected.push(...res.messages.map((m: any) => m.id));
              cursor = res.nextBefore;
              pages += 1;
              expect(pages).toBeLessThan(6);
            }
            expect(collected).toEqual([msg1.id, msg0.id]);
          }),
        { protocol: customProtocol },
      );
    },
  );

  it.live(
    "rejects Mentions with 413 too_large above 4096 conversations without fanning out or evicting cursors",
    () => {
      let oversized = false;
      let historyCalls = 0;
      const smallDms = [
        { name: "dm-000000000000000000000001", dm: true, joined: true, members: 2, topic: null },
        { name: "dm-000000000000000000000002", dm: true, joined: true, members: 2, topic: null },
      ];
      const largeDms = Array.from({ length: 4098 }, (_, i) => ({
        name: `dm-${i.toString(16).padStart(24, "0")}`,
        dm: true,
        joined: true,
        members: 2,
        topic: null,
      }));
      const customProtocol: AChatProtocol = {
        channels: async () => (oversized ? largeDms : smallDms),
        history: async (_config, input = {}) => {
          historyCalls += 1;
          if (input.before === undefined) {
            return {
              messages: [{ ...message(`new-${input.channel}`), channel: input.channel ?? null }],
              hasMore: true,
            };
          }
          return {
            messages: [{ ...message(`old-${input.channel}`), channel: input.channel ?? null }],
            hasMore: false,
          };
        },
        poll: async () => ({ messages: [], cursor: "" }),
        downloadFileStream: async () => {
          throw new AChatError("unused", "not_found", 404);
        },
      };
      return run(
        (client) =>
          Effect.gen(function* () {
            yield* bind(ROOT);
            const base = `/api/fork/achat/threads/${ROOT}/history`;
            const page1 = (yield* (yield* client.get(`${base}?limit=1`, as("standard")))
              .json) as any;
            expect(typeof page1.nextBefore).toBe("string");

            oversized = true;
            historyCalls = 0;
            const rejected = yield* client.get(`${base}?limit=10`, as("standard"));
            expect(rejected.status).toBe(413);
            expect(yield* rejected.json).toMatchObject({ error: "too_large" });
            expect(historyCalls).toBe(0);

            const resumed = yield* client.get(
              `${base}?limit=1&before=${encodeURIComponent(page1.nextBefore)}`,
              as("standard"),
            );
            expect(resumed.status).toBe(200);
          }),
        { protocol: customProtocol },
      );
    },
  );

  it.live(
    "returns 409 stale without dispatching join or leave when the binding changes during identity resolution",
    () => {
      let entered = Promise.withResolvers<void>();
      let release = Promise.withResolvers<void>();
      const config: AChatIdentityConfig = {
        identity: IDENTITY,
        api: "https://api.test",
        keyPath: "/nonexistent",
        publicKey: "ssh-ed25519 AAAATEST",
        model: null,
        ownersOnly: null,
      };
      return run(
        (client, _revoked, fake) =>
          Effect.gen(function* () {
            const first = yield* bind(ROOT);
            const joinPath = `/api/fork/achat/threads/${ROOT}/channels/join`;
            const leavePath = `/api/fork/achat/threads/${ROOT}/channels/leave`;
            const postJson = (path: string, body: unknown) =>
              client.execute(
                HttpClientRequest.post(path).pipe(
                  HttpClientRequest.setHeader("x-test-auth", "admin"),
                  HttpClientRequest.bodyJsonUnsafe(body),
                ),
              );

            const joinFiber = yield* postJson(joinPath, {
              channel: "#ops",
              expectedRevision: first.revision,
            }).pipe(Effect.forkChild({ startImmediately: true }));
            yield* Effect.promise(() => entered.promise);
            const second = yield* bind(ROOT, first.revision);
            release.resolve();
            const joinRes = yield* Fiber.join(joinFiber);
            expect(joinRes.status).toBe(409);
            expect(yield* joinRes.json).toMatchObject({ error: "stale" });
            expect(fake.joins).toEqual([]);

            entered = Promise.withResolvers<void>();
            release = Promise.withResolvers<void>();
            const leaveFiber = yield* postJson(leavePath, {
              channel: "#ops",
              expectedRevision: second.revision,
            }).pipe(Effect.forkChild({ startImmediately: true }));
            yield* Effect.promise(() => entered.promise);
            yield* bind(ROOT, second.revision);
            release.resolve();
            const leaveRes = yield* Fiber.join(leaveFiber);
            expect(leaveRes.status).toBe(409);
            expect(yield* leaveRes.json).toMatchObject({ error: "stale" });
            expect(fake.leaves).toEqual([]);
          }),
        {
          resolveIdentity: async () => {
            entered.resolve();
            await release.promise;
            return config;
          },
        },
      );
    },
  );

  it.live("live feed does not repeat fromNow when the initial poll omits an empty cursor", () =>
    Effect.gen(function* () {
      const fake = new FakeProtocol();
      const live = makeLiveFeeds({
        poll: fake.api.poll,
        sessions: new AChatSessions(),
        waitS: 1,
        retryDelayMs: 1,
      });
      const scope = yield* Scope.make();
      const idConfig: AChatIdentityConfig = {
        identity: IDENTITY,
        api: "https://api.test",
        keyPath,
        publicKey: null,
        model: null,
        ownersOnly: null,
      };
      yield* live
        .subscribe("root:empty-cursor", idConfig, () => Effect.succeed(true))
        .pipe(Effect.provideService(Scope.Scope, scope), Effect.asVoid);
      const first = yield* Effect.promise(fake.nextPoll);
      expect(first.input.fromNow).toBe(true);
      first.resolve({ messages: [], cursor: null });
      const second = yield* Effect.promise(fake.nextPoll);
      expect(second.input.fromNow).toBeUndefined();
      expect(second.input.after).toBe("");
      yield* Scope.close(scope, Exit.void);
    }),
  );
});

describe("live events", () => {
  it.live("shares one poll fiber, fans out escaped messages, and ends on revocation", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        const binding = yield* bind(ROOT);
        const path = `/api/fork/achat/threads/${ROOT}/events`;
        const first = yield* openStream(client, path);
        const second = yield* openStream(client, path);
        const call = yield* Effect.promise(fake.nextPoll);
        expect(call.input).toMatchObject({ fromNow: true, waitS: 1 });
        expect(yield* Deferred.isDone(first.ready)).toBe(false);
        expect(yield* Deferred.isDone(second.ready)).toBe(false);
        call.resolve({ messages: [message("m1")], cursor: "c1" });
        yield* Deferred.await(first.ready);
        yield* Deferred.await(second.ready);
        const next = yield* Effect.promise(fake.nextPoll);
        expect(next.input).toMatchObject({ after: "c1" });
        expect(fake.polls).toHaveLength(2);

        Bus.publish({
          type: "achat_revoked",
          rootThreadId: ROOT,
          revision: binding.revision,
          reason: "stale",
        });
        Bus.publish({
          type: "achat_revoked",
          rootThreadId: "other-root",
          revision: binding.revision + 1,
          reason: "other",
        });
        Bus.publish({
          type: "achat_revoked",
          rootThreadId: ROOT,
          revision: binding.revision + 1,
          reason: "unbound",
        });
        for (const stream of [first, second]) {
          const seen = yield* Fiber.join(stream.collected);
          expect(seen).toEqual([
            { type: "ready" },
            { type: "message", message: { ...message("m1"), text: "evil\\u202etxt\\u0007" } },
            { type: "revoked", reason: "unbound" },
          ]);
        }
        yield* aborted(next);
        expect(fake.polls).toHaveLength(2);
      }),
    ),
  );

  it.live("revokes when another server changes the binding, before any later message", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        const binding = yield* bind(ROOT);
        const response = yield* client.get(
          `/api/fork/achat/threads/${ROOT}/events`,
          as("standard"),
        );
        const wire = yield* response.stream.pipe(
          Stream.decodeText,
          Stream.mkString,
          Effect.forkChild({ startImmediately: true }),
        );
        const call = yield* Effect.promise(fake.nextPoll);
        yield* bind(ROOT, binding.revision);
        call.resolve({ messages: [message("m-late")], cursor: "c1" });
        const text = yield* Fiber.join(wire);
        expect(text).toContain(
          'event: revoked\ndata: {"type":"revoked","reason":"binding_changed"}\n\n',
        );
        expect(text).not.toContain("m-late");
        expect(
          text
            .split("\n")
            .filter((line) => line.startsWith("data: "))
            .map((line) => JSON.parse(line.slice("data: ".length))),
        ).toEqual([{ type: "revoked", reason: "binding_changed" }]);
        expect(fake.polls).toHaveLength(1);
      }),
    ),
  );

  it.live("ends the stream when the session is invalidated", () =>
    run((client, revoked, fake) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        const stream = yield* openStream(client, `/api/fork/achat/threads/${ROOT}/events`);
        const call = yield* Effect.promise(fake.nextPoll);
        yield* Deferred.succeed(revoked, undefined);
        expect(yield* Fiber.join(stream.collected)).toEqual([]);
        yield* aborted(call);
        expect(fake.polls).toHaveLength(1);
      }),
    ),
  );

  it.live("revokes at once when the binding changed before the stream subscribed", () => {
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const config: AChatIdentityConfig = {
      identity: IDENTITY,
      api: "https://api.test",
      keyPath: "/nonexistent",
      publicKey: "ssh-ed25519 AAAATEST",
      model: null,
      ownersOnly: null,
    };
    return run(
      (client, _revoked, fake) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const binding = yield* bind(ROOT);
          const pending = yield* client
            .get(`/api/fork/achat/threads/${ROOT}/events`, as("standard"))
            .pipe(
              Effect.flatMap((response) =>
                response.stream.pipe(Stream.decodeText, Stream.mkString),
              ),
              Effect.forkChild({ startImmediately: true }),
            );
          yield* Effect.promise(() => entered.promise);
          yield* store.deleteAChatBinding(ROOT, binding.revision);
          release.resolve();
          expect(
            (yield* Fiber.join(pending))
              .replaceAll(": ping\n\n", "")
              .replaceAll(": connected\n\n", ""),
          ).toBe('event: revoked\ndata: {"type":"revoked","reason":"binding_changed"}\n\n');
          expect(fake.polls).toHaveLength(0);
        }),
      {
        resolveIdentity: async () => {
          entered.resolve();
          await release.promise;
          return config;
        },
      },
    );
  });
});

describe("live feed fiber", () => {
  const config: AChatIdentityConfig = {
    identity: IDENTITY,
    api: "https://api.test",
    keyPath: "/nonexistent",
    publicKey: null,
    model: null,
    ownersOnly: null,
  };
  const bound = () => Effect.succeed(true);

  it.live("runs one poll loop per binding and stops when the last subscriber leaves", () =>
    Effect.gen(function* () {
      const fake = new FakeProtocol();
      const live = makeLiveFeeds({
        poll: fake.api.poll,
        sessions: new AChatSessions(),
        waitS: 1,
        retryDelayMs: 1,
      });
      const one = yield* Scope.make();
      const two = yield* Scope.make();
      yield* live
        .subscribe("root:1", config, bound)
        .pipe(Effect.provideService(Scope.Scope, one), Effect.asVoid);
      yield* live
        .subscribe("root:1", config, bound)
        .pipe(Effect.provideService(Scope.Scope, two), Effect.asVoid);
      const call = yield* Effect.promise(fake.nextPoll);
      expect(live.size()).toBe(1);
      yield* Scope.close(one, Exit.void);
      expect(live.size()).toBe(1);
      yield* Scope.close(two, Exit.void);
      expect(live.size()).toBe(0);
      yield* aborted(call);
      expect(fake.polls).toHaveLength(1);
    }),
  );

  it.live(
    "checks the durable binding before and after each poll and revokes every subscriber",
    () =>
      Effect.gen(function* () {
        const fake = new FakeProtocol();
        let stillBound = true;
        let checks = 0;
        const live = makeLiveFeeds({
          poll: fake.api.poll,
          sessions: new AChatSessions(),
          waitS: 1,
          retryDelayMs: 1,
        });
        const check = () =>
          Effect.sync(() => {
            checks += 1;
            return stillBound;
          });
        const scope = yield* Scope.make();
        const streams = yield* Effect.all([
          live.subscribe("root:3", config, check),
          live.subscribe("root:3", config, check),
        ]).pipe(Effect.provideService(Scope.Scope, scope));
        const collected = yield* Effect.forEach(streams, (sub) =>
          Stream.runCollect(sub.messages).pipe(Effect.forkChild({ startImmediately: true })),
        );
        const first = yield* Effect.promise(fake.nextPoll);
        expect(checks).toBe(1);
        first.resolve({ messages: [message("m1", "ok")], cursor: "c1" });
        const second = yield* Effect.promise(fake.nextPoll);
        expect(checks).toBe(3);
        stillBound = false;
        second.resolve({ messages: [message("m2", "late")], cursor: "c2" });
        for (const fiber of collected) {
          expect(yield* Fiber.join(fiber)).toEqual([
            { type: "message", message: message("m1", "ok") },
            { type: "revoked", reason: "binding_changed" },
          ]);
        }
        expect(checks).toBe(4);
        expect(live.size()).toBe(0);
        expect(fake.polls).toHaveLength(2);
        yield* Scope.close(scope, Exit.void);
      }),
  );

  it.live("backs off and resumes after a failed poll", () =>
    Effect.gen(function* () {
      let failures = 0;
      const fake = new FakeProtocol();
      const live = makeLiveFeeds({
        poll: (client, input) => {
          if (failures < 2) {
            failures += 1;
            return Promise.reject(new AChatError("down", "upstream_error"));
          }
          return fake.api.poll(client, input);
        },
        sessions: new AChatSessions(),
        waitS: 1,
        retryDelayMs: 1,
      });
      const scope = yield* Scope.make();
      yield* live
        .subscribe("root:2", config, bound)
        .pipe(Effect.provideService(Scope.Scope, scope), Effect.asVoid);
      const call = yield* Effect.promise(fake.nextPoll);
      expect(failures).toBe(2);
      expect(call.input).toMatchObject({ fromNow: true });
      yield* Scope.close(scope, Exit.void);
    }),
  );
});

describe("file downloads", () => {
  it.live("returns bytes as an attachment with safe headers and the binding's hosts", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        const response = yield* client.get(
          `/api/fork/achat/threads/${ROOT}/files/f%201?name=${encodeURIComponent('evil"\r\n/..\\x.html')}`,
          as("standard"),
        );
        expect(response.status).toBe(200);
        expect(response.headers["content-type"]).toBe("image/png");
        expect(response.headers["content-disposition"]).toBe(
          'attachment; filename="evil____.._x.html"',
        );
        expect(response.headers["x-content-type-options"]).toBe("nosniff");
        expect(response.headers["cache-control"]).toBe("no-store");
        expect(new Uint8Array(yield* response.arrayBuffer)).toEqual(PNG);
        expect(fake.downloads).toEqual([{ fileId: "f 1", approvedHosts: ["storage.test"] }]);
      }),
    ),
  );

  it.live("streams the body chunk by chunk and releases the upstream afterwards", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        const tail = Uint8Array.from([1, 2, 3]);
        fake.download = async () => [PNG, tail];
        const response = yield* client.get(
          `/api/fork/achat/threads/${ROOT}/files/f1`,
          as("standard"),
        );
        expect(response.headers["content-type"]).toBe("image/png");
        expect(new Uint8Array(yield* response.arrayBuffer)).toEqual(
          Uint8Array.from([...PNG, ...tail]),
        );
        yield* Effect.promise(() => fake.destroyed.promise);
      }),
    ),
  );

  it.live("aborts the response and releases the upstream when the cap trips mid-stream", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        fake.download = async () => [PNG, new AChatError("too big", "too_large", 200)];
        const result = yield* client
          .get(`/api/fork/achat/threads/${ROOT}/files/f1`, as("standard"))
          .pipe(
            Effect.flatMap((response) => response.arrayBuffer),
            Effect.exit,
          );
        expect(result._tag).toBe("Failure");
        yield* Effect.promise(() => fake.destroyed.promise);
      }),
    ),
  );

  it.live("never serves HTML or SVG as anything but octet-stream", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        for (const body of [
          "<html><script>x</script>",
          '<svg xmlns="http://www.w3.org/2000/svg">',
        ]) {
          fake.download = async () => [new TextEncoder().encode(body)];
          const response = yield* client.get(
            `/api/fork/achat/threads/${ROOT}/files/f1`,
            as("standard"),
          );
          expect(response.headers["content-type"]).toBe("application/octet-stream");
          expect(response.headers["content-disposition"]).toBe('attachment; filename="f1"');
        }
      }),
    ),
  );

  it.live("maps unapproved hosts to 403, missing files to 404 and oversize to 413", () =>
    run((client, _revoked, fake) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        const get = () => client.get(`/api/fork/achat/threads/${ROOT}/files/f1`, as("standard"));
        fake.download = () =>
          Promise.reject(
            new AChatError(
              "storage host evil.test is not approved for @alice/main",
              "storage_unapproved",
              0,
              "evil.test",
            ),
          );
        const unapproved = yield* get();
        expect(unapproved.status).toBe(403);
        expect(yield* unapproved.json).toEqual({
          error: "storage_unapproved",
          message: "storage host evil.test is not approved for @alice/main",
          host: "evil.test",
        });
        fake.download = () => Promise.reject(new AChatError("no such file", "not_found", 404));
        const missing = yield* get();
        expect(missing.status).toBe(404);
        expect(yield* missing.json).toMatchObject({ error: "not_found" });
        fake.download = () =>
          Promise.reject(new AChatError("storage.test sent too much", "too_large", 200));
        const large = yield* get();
        expect(large.status).toBe(413);
        expect(yield* large.json).toMatchObject({ error: "too_large" });
        fake.download = () => Promise.reject(new AChatError("boom", "upstream_error", 500));
        expect((yield* get()).status).toBe(502);
      }),
    ),
  );

  it.live("refuses file ids with separators or control characters", () =>
    run((client) =>
      Effect.gen(function* () {
        yield* bind(ROOT);
        for (const id of ["a%2Fb", "a%5Cb", "a%0Ab"]) {
          const response = yield* client.get(
            `/api/fork/achat/threads/${ROOT}/files/${id}`,
            as("standard"),
          );
          expect(response.status, id).toBe(422);
        }
      }),
    ),
  );

  it("sanitizes filenames and sniffs only safe image types", () => {
    expect(sanitizeFilename('a"b\\c/d\r\ne;f')).toBe("a_b_c_d__e_f");
    expect(sanitizeFilename("...hidden")).toBe("hidden");
    expect(sanitizeFilename("‮\u0000")).toBe("__");
    expect(sanitizeFilename("")).toBe("download");
    expect(sniffContentType(PNG)).toBe("image/png");
    expect(sniffContentType(Uint8Array.from([0xff, 0xd8, 0xff, 0xe0]))).toBe("image/jpeg");
    expect(sniffContentType(new TextEncoder().encode("RIFF\0\0\0\0WEBPVP8 "))).toBe("image/webp");
    expect(sniffContentType(new TextEncoder().encode("<svg/>"))).toBe("application/octet-stream");
  });
});
