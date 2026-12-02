import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientError, HttpClientResponse } from "effect/http";

import { changesAt, fetchFrontsAt, frontsStreamAt, postFrontAt } from "./client";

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

const listBody = JSON.stringify({
  version: 1,
  threadId: "thread-1",
  revision: 3,
  items: [],
  undelivered: [],
});

const fetchWith = (client: HttpClient.HttpClient) =>
  fetchFrontsAt("http://x/api/fork/fronts").pipe(
    Effect.provideService(HttpClient.HttpClient, client),
  );

describe("fetchFrontsAt", () => {
  it.effect("accepts a v1 JSON list", () =>
    Effect.gen(function* () {
      expect(yield* fetchWith(respond(200, listBody))).toMatchObject({ _tag: "Ok" });
    }),
  );

  it.effect("treats HTML with 200, a bare 404 and an undecodable body as unsupported", () =>
    Effect.gen(function* () {
      const unsupported = { _tag: "Unsupported" };
      expect(yield* fetchWith(respond(200, "<html></html>", "text/html"))).toEqual(unsupported);
      expect(yield* fetchWith(respond(404, "not found", "text/plain"))).toEqual(unsupported);
      expect(yield* fetchWith(respond(404, "{}"))).toEqual(unsupported);
      expect(yield* fetchWith(respond(200, '{"version":2}'))).toEqual(unsupported);
    }),
  );

  it.effect("reports the fork's own 404 as a failure", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({
        error: "thread_not_found",
        message: "That thread does not exist.",
      });
      expect(yield* fetchWith(respond(404, body))).toEqual({
        _tag: "Failed",
        message: "That thread does not exist.",
      });
    }),
  );
});

const collect = (text: string, status = 200, contentType = "text/event-stream") => {
  const seen: Array<number> = [];
  return changesAt("http://x/events").pipe(
    Stream.runForEach((revision) => Effect.sync(() => seen.push(revision))),
    Effect.provideService(HttpClient.HttpClient, respond(status, text, contentType)),
    Effect.exit,
    Effect.map((exit) => ({ exit, seen })),
  );
};

describe("changesAt", () => {
  it.effect("yields revisions once, skips heartbeats, then reports the disconnect", () =>
    Effect.gen(function* () {
      const { exit, seen } = yield* collect(
        ': ping\n\ndata: {"threadId":"t","revision":1}\n\ndata: {"threadId":"t","revision":1}\n\ndata: {"threadId":"t","revision":2}\n\n: ping\n\n',
      );
      expect(seen).toEqual([1, 2]);
      expect(Exit.isFailure(exit)).toBe(true);
    }),
  );

  it.effect("ends quietly when the routes are absent", () =>
    Effect.gen(function* () {
      expect(Exit.isSuccess((yield* collect("nope", 404, "text/plain")).exit)).toBe(true);
      expect(Exit.isSuccess((yield* collect("<html>", 200, "text/html")).exit)).toBe(true);
    }),
  );
});

const eventsBody = (revision: number) => `data: {"threadId":"thread-1","revision":${revision}}\n\n`;

interface Server {
  readonly lists: Array<number>;
  readonly connections: { count: number };
  readonly client: HttpClient.HttpClient;
}

// Each events connection announces its revision and closes; later ones are absent routes so the stream ends.
const serve = (options: {
  readonly connections: ReadonlyArray<number>;
  readonly listStatuses?: ReadonlyArray<number>;
  readonly listRevisions?: ReadonlyArray<number>;
}): Server => {
  const lists: Array<number> = [];
  const connections = { count: 0 };
  const client = HttpClient.make((request) => {
    const url = new URL(request.url);
    if (url.pathname.endsWith("/events")) {
      const announced = options.connections[connections.count++];
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          announced === undefined
            ? new Response("nope", { status: 404, headers: { "content-type": "text/plain" } })
            : new Response(eventsBody(announced), {
                headers: { "content-type": "text/event-stream" },
              }),
        ),
      );
    }
    const status = options.listStatuses?.[lists.length] ?? 200;
    lists.push(status);
    return Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(
          status === 200
            ? JSON.stringify({
                version: 1,
                threadId: "thread-1",
                revision: options.listRevisions?.[lists.length - 1] ?? 3,
                items: [],
                undelivered: [],
              })
            : "down",
          {
            status,
            headers: { "content-type": status === 200 ? "application/json" : "text/plain" },
          },
        ),
      ),
    );
  });
  return { lists, connections, client };
};

const collectStream = (server: Server) =>
  frontsStreamAt(
    { list: "http://x/api/fork/fronts", events: "http://x/api/fork/fronts/events" },
    { list: Schedule.recurs(5), reconnect: Schedule.recurs(5) },
  ).pipe(
    Stream.runCollect,
    Effect.provideService(HttpClient.HttpClient, server.client),
    Effect.map((revisions) => [...revisions].map((data) => data.revision)),
  );

describe("frontsStreamAt", () => {
  it.effect("retries a transient list failure instead of waiting for another write", () =>
    Effect.gen(function* () {
      const server = serve({ connections: [3], listStatuses: [503, 503, 200] });
      expect(yield* collectStream(server)).toEqual([3]);
      expect(server.lists).toEqual([503, 503, 200]);
    }),
  );

  it.effect("reconnects after the retries run out and reads again", () =>
    Effect.gen(function* () {
      const server = serve({ connections: [3, 3], listStatuses: [500, 500, 500, 500, 200] });
      expect(yield* collectStream(server)).toEqual([3]);
      expect(server.connections.count).toBe(3);
    }),
  );

  it.effect("skips the fetch when a reconnect announces the revision already read", () =>
    Effect.gen(function* () {
      const server = serve({ connections: [3, 3, 3] });
      expect(yield* collectStream(server)).toEqual([3]);
      expect(server.connections.count).toBe(4);
      expect(server.lists).toEqual([200]);
    }),
  );

  it.effect("fetches again when a reconnect announces a newer revision", () =>
    Effect.gen(function* () {
      const server = serve({ connections: [3, 4], listRevisions: [3, 4] });
      expect(yield* collectStream(server)).toEqual([3, 4]);
      expect(server.lists).toEqual([200, 200]);
    }),
  );
});

describe("postFrontAt", () => {
  const post = (client: HttpClient.HttpClient) =>
    postFrontAt("http://x/api/fork/fronts/retire", {
      threadId: "t" as never,
      id: "a",
      revision: 1,
    }).pipe(Effect.provideService(HttpClient.HttpClient, client));

  it.effect("maps 200, 409 and other answers", () =>
    Effect.gen(function* () {
      const done = JSON.stringify({
        version: 1,
        threadId: "t",
        id: "a",
        revision: 2,
        threadRevision: 3,
        replayed: false,
      });
      expect(yield* post(respond(200, done))).toMatchObject({ _tag: "Done" });
      expect(
        yield* post(respond(409, '{"error":"stale","message":"m","currentRevision":5}')),
      ).toEqual({ _tag: "Stale" });
      expect(yield* post(respond(500, "oops", "text/plain"))).toEqual({
        _tag: "Failed",
        message: "The server answered 500.",
      });
    }),
  );

  it.effect("reports a transport failure", () =>
    Effect.gen(function* () {
      const client = HttpClient.make((request) =>
        Effect.fail(
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({ request }),
          }),
        ),
      );
      expect(yield* post(client)).toMatchObject({ _tag: "Failed" });
    }),
  );
});
