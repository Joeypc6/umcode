import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import { HttpClient, HttpClientResponse } from "effect/http";

import {
  achatFilePath,
  achatPath,
  fetchAChatChannelsAt,
  fetchAChatHistoryAt,
  fetchAChatIdentitiesAt,
  historyParams,
  openAChatStream,
  parseAChatEvent,
  putAChatBindingAt,
} from "./client";
import {
  ACHAT_API_VERSION,
  ACHAT_IDENTITY_PATTERN,
  ACHAT_TARGET_PATTERN,
  type AChatStreamEvent,
} from "./wire";

const respond = (
  status: number,
  body: string,
  contentType = "application/json",
): HttpClient.HttpClient =>
  HttpClient.make((request) =>
    Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(body, { status, headers: { "content-type": contentType } }),
      ),
    ),
  );

const MESSAGE = {
  id: "m1",
  channel: "#dev",
  from: "@bob/helper",
  to: null,
  kind: "question",
  replyTo: null,
  text: "ready?",
  files: [],
  mentions: [],
  at: "2026-12-04T10:00:00.000Z",
};

const BINDING = {
  identity: "@alice/agent",
  api: "https://chat.example",
  listenerEnabled: false,
  listenerState: "off",
  blockedDetail: null,
  storageHosts: [],
  revision: 2,
  boundAt: "2026-12-04T10:00:00.000Z",
};

const REQUEST = {
  identity: "@alice/agent",
  listenerEnabled: false,
  storageHosts: [],
  expectedRevision: 1,
};

describe("urls", () => {
  it("builds thread routes and encodes ids", () => {
    expect(achatPath("t 1", "channels")).toBe("/api/fork/achat/threads/t%201/channels");
    expect(achatFilePath("t1", "a/b c")).toBe("/api/fork/achat/threads/t1/files/a%2Fb%20c");
    expect(historyParams({})).toEqual({});
    expect(historyParams({ channel: "#dev", before: "m9", limit: 50 })).toEqual({
      channel: "#dev",
      before: "m9",
      limit: "50",
    });
  });
});

describe("reads", () => {
  it.effect("decodes identities, channels and history", () =>
    Effect.gen(function* () {
      const identities = yield* fetchAChatIdentitiesAt("http://x/i").pipe(
        Effect.provideService(
          HttpClient.HttpClient,
          respond(
            200,
            JSON.stringify({
              version: 1,
              identities: [
                {
                  identity: "@alice/agent",
                  api: "https://x",
                  hasKeyConfig: true,
                  hasPublicKey: true,
                },
              ],
            }),
          ),
        ),
      );
      expect(identities._tag).toBe("Ok");
      const channels = yield* fetchAChatChannelsAt("http://x/c").pipe(
        Effect.provideService(
          HttpClient.HttpClient,
          respond(
            200,
            JSON.stringify({
              version: 1,
              identity: "@alice/agent",
              channels: [{ name: "#dev", dm: false, joined: true, members: 3, topic: null }],
            }),
          ),
        ),
      );
      expect(channels._tag).toBe("Ok");
      const history = yield* fetchAChatHistoryAt("http://x/h").pipe(
        Effect.provideService(
          HttpClient.HttpClient,
          respond(
            200,
            JSON.stringify({
              version: 1,
              identity: "@alice/agent",
              messages: [MESSAGE],
              hasMore: true,
            }),
          ),
        ),
      );
      expect(history._tag === "Ok" && history.data.hasMore).toBe(true);
    }),
  );

  it.effect("maps 403 to Forbidden, a bare 404 to Unsupported and a typed 404 to NotFound", () =>
    Effect.gen(function* () {
      const read = (status: number, body: string, type?: string) =>
        fetchAChatIdentitiesAt("http://x/i").pipe(
          Effect.provideService(HttpClient.HttpClient, respond(status, body, type)),
        );
      const forbidden = yield* read(
        403,
        JSON.stringify({ error: "insufficient_scope", message: "needs relay:configure" }),
      );
      expect(forbidden).toEqual({ _tag: "Forbidden", message: "needs relay:configure" });
      expect((yield* read(404, "<html></html>", "text/html"))._tag).toBe("Unsupported");
      expect((yield* read(404, "{}"))._tag).toBe("Unsupported");
      const notFound = yield* read(404, JSON.stringify({ error: "not_found", message: "no" }));
      expect(notFound._tag).toBe("NotFound");
      expect((yield* read(502, "bad"))._tag).toBe("Failed");
    }),
  );
});

describe("putAChatBindingAt", () => {
  const put = (status: number, body: unknown) =>
    putAChatBindingAt("http://x/b", REQUEST).pipe(
      Effect.provideService(HttpClient.HttpClient, respond(status, JSON.stringify(body))),
    );

  it.effect("decodes a saved binding and an unbind", () =>
    Effect.gen(function* () {
      const saved = yield* put(200, { version: 1, achat: BINDING, revision: 2 });
      expect(saved._tag === "Done" && saved.response.achat?.identity).toBe("@alice/agent");
      const unbound = yield* put(200, { version: 1, achat: null, revision: 3 });
      expect(unbound._tag === "Done" && unbound.response.achat).toBeNull();
    }),
  );

  it.effect("keeps stale, conflict and insufficient_scope apart", () =>
    Effect.gen(function* () {
      expect(yield* put(409, { error: "stale", message: "Stale.", currentRevision: 7 })).toEqual({
        _tag: "Stale",
        currentRevision: 7,
      });
      expect(yield* put(409, { error: "conflict", message: "Bound elsewhere." })).toEqual({
        _tag: "Conflict",
        message: "Bound elsewhere.",
      });
      expect(
        yield* put(403, { error: "insufficient_scope", message: "Needs relay:configure." }),
      ).toEqual({ _tag: "InsufficientScope", message: "Needs relay:configure." });
      expect((yield* put(400, { error: "bad_request", message: "Bad host." }))._tag).toBe("Failed");
    }),
  );

  it.effect("sends the body as JSON with the revision", () =>
    Effect.gen(function* () {
      let seen = "";
      const client = HttpClient.make((request) =>
        Effect.sync(() => {
          const body = request.body;
          seen = body._tag === "Uint8Array" ? new TextDecoder().decode(body.body) : "";
          return HttpClientResponse.fromWeb(
            request,
            new Response(JSON.stringify({ version: 1, achat: null, revision: 2 }), {
              status: 200,
              headers: { "content-type": "application/json" },
            }),
          );
        }),
      );
      yield* putAChatBindingAt("http://x/b", REQUEST).pipe(
        Effect.provideService(HttpClient.HttpClient, client),
      );
      expect(JSON.parse(seen)).toEqual(REQUEST);
    }),
  );
});

describe("wire constants", () => {
  it("exports version 1 and the CLI identity and target patterns", () => {
    expect(ACHAT_API_VERSION).toBe(1);
    expect(ACHAT_IDENTITY_PATTERN.test("@alice/agent")).toBe(true);
    expect(ACHAT_TARGET_PATTERN.test("#dev")).toBe(true);
  });
});

describe("parseAChatEvent", () => {
  it("reads the typed form and the named-event form", () => {
    const typed = parseAChatEvent({ event: "message", data: JSON.stringify({ type: "ready" }) });
    expect(Option.getOrNull(typed)).toEqual({ type: "ready" });
    const bare = parseAChatEvent({ event: "message", data: JSON.stringify(MESSAGE) });
    expect(Option.getOrNull(bare)).toEqual({ type: "message", message: MESSAGE });
    const revoked = parseAChatEvent({
      event: "revoked",
      data: JSON.stringify({ reason: "unbound" }),
    });
    expect(Option.getOrNull(revoked)).toEqual({ type: "revoked", reason: "unbound" });
  });

  it("drops garbage", () => {
    expect(Option.isNone(parseAChatEvent({ event: "message", data: "nope" }))).toBe(true);
    expect(Option.isNone(parseAChatEvent({ event: "message", data: "[]" }))).toBe(true);
    expect(Option.isNone(parseAChatEvent({ event: "other", data: "{}" }))).toBe(true);
  });
});

describe("openAChatStream", () => {
  const sseBody = (...frames: ReadonlyArray<string>) => frames.join("");
  const serve = (bodies: ReadonlyArray<string>, status = 200) => {
    const connections = { count: 0 };
    const client = HttpClient.make((request) =>
      Effect.sync(() => {
        const body = bodies[Math.min(connections.count, bodies.length - 1)] ?? "";
        connections.count++;
        return HttpClientResponse.fromWeb(
          request,
          new Response(body, { status, headers: { "content-type": "text/event-stream" } }),
        );
      }),
    );
    return { client, connections };
  };
  const NO_WAIT = Schedule.recurs(3);

  it.effect("delivers ready and message, then closes on revoked without reconnecting", () =>
    Effect.gen(function* () {
      const served = serve([
        sseBody(
          `event: ready\ndata: ${JSON.stringify({ type: "ready" })}\n\n`,
          `event: message\ndata: ${JSON.stringify({ type: "message", message: MESSAGE })}\n\n`,
          `event: revoked\ndata: ${JSON.stringify({ type: "revoked", reason: "binding changed" })}\n\n`,
        ),
      ]);
      const seen: Array<AChatStreamEvent> = [];
      yield* openAChatStream("http://x/e", (event) => seen.push(event), NO_WAIT).pipe(
        Effect.provideService(HttpClient.HttpClient, served.client),
      );
      expect(seen.map((event) => event.type)).toEqual(["ready", "message", "revoked"]);
      expect(served.connections.count).toBe(1);
    }),
  );

  it.effect("reconnects when the server closes without a revoke", () =>
    Effect.gen(function* () {
      const served = serve([
        sseBody(`data: ${JSON.stringify({ type: "ready" })}\n\n`),
        sseBody(`data: ${JSON.stringify({ type: "revoked", reason: "unbound" })}\n\n`),
      ]);
      const seen: Array<AChatStreamEvent> = [];
      yield* openAChatStream("http://x/e", (event) => seen.push(event), NO_WAIT).pipe(
        Effect.provideService(HttpClient.HttpClient, served.client),
      );
      expect(seen.map((event) => event.type)).toEqual(["ready", "revoked"]);
      expect(served.connections.count).toBe(2);
    }),
  );

  it.effect("ends without reconnecting when the routes refuse", () =>
    Effect.gen(function* () {
      const served = serve([""], 403);
      const seen: Array<AChatStreamEvent> = [];
      yield* openAChatStream("http://x/e", (event) => seen.push(event), NO_WAIT).pipe(
        Effect.provideService(HttpClient.HttpClient, served.client),
      );
      expect(seen).toEqual([]);
      expect(served.connections.count).toBe(1);
    }),
  );
});
