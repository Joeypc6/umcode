import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientError, HttpClientResponse } from "effect/http";

import { changesAt, eventsStreamAt, fetchEventsAt, stopRunAt } from "./client";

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

const eventsBody = (state = "running") =>
  JSON.stringify({
    version: 1,
    runId: "run-1",
    job: {
      name: "review",
      status: state === "ended" ? "completed" : "running",
      state,
      outcome: null,
    },
    logs: [],
    budget: { total: null, spent: 0, usageUnknown: false },
    phases: [],
  });

const fetchWith = (client: HttpClient.HttpClient) =>
  fetchEventsAt("http://x/api/fork/workflows/runs/run-1/events").pipe(
    Effect.provideService(HttpClient.HttpClient, client),
  );

describe("fetchEventsAt", () => {
  it.effect("accepts a v1 JSON body", () =>
    Effect.gen(function* () {
      expect(yield* fetchWith(respond(200, eventsBody()))).toMatchObject({ _tag: "Ok" });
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

  it.effect("reports the fork's own run_not_found as gone and a 5xx as retryable", () =>
    Effect.gen(function* () {
      const gone = JSON.stringify({
        error: "run_not_found",
        message: "That script run does not exist.",
      });
      expect(yield* fetchWith(respond(404, gone))).toEqual({ _tag: "Gone" });
      expect(yield* fetchWith(respond(503, "down", "text/plain"))).toEqual({
        _tag: "Failed",
        message: "The server answered 503.",
        retryable: true,
      });
      const refused = JSON.stringify({ error: "forbidden", message: "This session lacks it." });
      expect(yield* fetchWith(respond(403, refused))).toEqual({
        _tag: "Failed",
        message: "This session lacks it.",
      });
    }),
  );
});

describe("changesAt", () => {
  const collect = (text: string, status = 200, contentType = "text/event-stream") => {
    const seen: Array<number> = [];
    return changesAt("http://x/events/stream").pipe(
      Stream.runForEach((revision) => Effect.sync(() => seen.push(revision))),
      Effect.provideService(HttpClient.HttpClient, respond(status, text, contentType)),
      Effect.exit,
      Effect.map((exit) => ({ exit, seen })),
    );
  };

  it.effect("yields revisions once, skips heartbeats, then reports the disconnect", () =>
    Effect.gen(function* () {
      const { exit, seen } = yield* collect(
        ': ping\n\ndata: {"runId":"r","revision":1}\n\ndata: {"runId":"r","revision":1}\n\ndata: {"runId":"r","revision":2}\n\n',
      );
      expect(seen).toEqual([1, 2]);
      expect(Exit.isFailure(exit)).toBe(true);
    }),
  );

  it.effect("ends quietly when the routes are absent", () =>
    Effect.gen(function* () {
      expect(Exit.isSuccess((yield* collect("nope", 404, "text/plain")).exit)).toBe(true);
    }),
  );
});

interface Server {
  readonly reads: Array<number>;
  readonly connections: { count: number };
  readonly client: HttpClient.HttpClient;
}

// Each stream connection announces its revision and closes; later ones are absent routes so the stream ends.
const serve = (options: {
  readonly connections: ReadonlyArray<number>;
  readonly readStatuses?: ReadonlyArray<number>;
  readonly states?: ReadonlyArray<string>;
}): Server => {
  const reads: Array<number> = [];
  const connections = { count: 0 };
  const client = HttpClient.make((request) => {
    const url = new URL(request.url);
    if (url.pathname.endsWith("/events/stream")) {
      const announced = options.connections[connections.count++];
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          announced === undefined
            ? new Response("nope", { status: 404, headers: { "content-type": "text/plain" } })
            : new Response(`data: {"runId":"run-1","revision":${announced}}\n\n`, {
                headers: { "content-type": "text/event-stream" },
              }),
        ),
      );
    }
    const status = options.readStatuses?.[reads.length] ?? 200;
    const state = options.states?.[reads.length] ?? "running";
    reads.push(status);
    return Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(status === 200 ? eventsBody(state) : "down", {
          status,
          headers: { "content-type": status === 200 ? "application/json" : "text/plain" },
        }),
      ),
    );
  });
  return { reads, connections, client };
};

const collectStream = (server: Server) =>
  eventsStreamAt(
    {
      read: "http://x/api/fork/workflows/runs/run-1/events",
      changes: "http://x/api/fork/workflows/runs/run-1/events/stream",
    },
    { read: Schedule.recurs(5), reconnect: Schedule.recurs(5) },
  ).pipe(
    Stream.runCollect,
    Effect.provideService(HttpClient.HttpClient, server.client),
    Effect.map((all) => [...all].map((data) => data.job.state)),
  );

describe("eventsStreamAt", () => {
  it.effect("retries a transient read failure instead of waiting for another write", () =>
    Effect.gen(function* () {
      const server = serve({ connections: [3], readStatuses: [503, 503, 200] });
      expect(yield* collectStream(server)).toEqual(["running"]);
      expect(server.reads).toEqual([503, 503, 200]);
    }),
  );

  it.effect("skips the read when a reconnect announces the revision already read", () =>
    Effect.gen(function* () {
      const server = serve({ connections: [3, 3, 3] });
      expect(yield* collectStream(server)).toEqual(["running"]);
      expect(server.reads).toEqual([200]);
    }),
  );

  it.effect("reads again for a newer revision and stops once the job has ended", () =>
    Effect.gen(function* () {
      const server = serve({ connections: [3, 4, 5], states: ["running", "ended", "ended"] });
      expect(yield* collectStream(server)).toEqual(["running", "ended"]);
      expect(server.reads).toEqual([200, 200]);
      expect(server.connections.count).toBe(2);
    }),
  );

  it.effect("ends when the run is gone", () =>
    Effect.gen(function* () {
      const gone = JSON.stringify({ error: "run_not_found", message: "m" });
      const client = HttpClient.make((request) =>
        Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            request.url.endsWith("/events/stream")
              ? new Response('data: {"runId":"run-1","revision":1}\n\n', {
                  headers: { "content-type": "text/event-stream" },
                })
              : new Response(gone, {
                  status: 404,
                  headers: { "content-type": "application/json" },
                }),
          ),
        ),
      );
      expect(yield* collectStream({ reads: [], connections: { count: 0 }, client })).toEqual([]);
    }),
  );
});

describe("stopRunAt", () => {
  const stop = (client: HttpClient.HttpClient) =>
    stopRunAt("http://x/api/fork/workflows/runs/run-1/stop", { threadId: "t" }).pipe(
      Effect.provideService(HttpClient.HttpClient, client),
    );

  it.effect("maps 200, a fork error and other answers", () =>
    Effect.gen(function* () {
      const done = JSON.stringify({ version: 1, runId: "run-1", status: "cancelling" });
      expect(yield* stop(respond(200, done))).toMatchObject({
        _tag: "Done",
        response: { status: "cancelling" },
      });
      expect(
        yield* stop(respond(404, '{"error":"run_not_found","message":"That script run is gone."}')),
      ).toEqual({ _tag: "Failed", message: "That script run is gone." });
      expect(yield* stop(respond(500, "oops", "text/plain"))).toEqual({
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
      expect(yield* stop(client)).toMatchObject({ _tag: "Failed" });
    }),
  );
});
