import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import { FetchHttpClient, HttpClient, HttpClientError, HttpClientResponse } from "effect/http";
import { vi } from "vite-plus/test";

import {
  createScriptSheet,
  fetchEventsAt,
  fetchThreadRunsAt,
  fetchThreadRunsWithRetry,
  fetchTimelineAt,
  FORBIDDEN_NOTICE,
  MISSING_NOTICE,
  OFFLINE_NOTICE,
  postPauseAt,
  postResumeAt,
  postSteerAt,
  SIGN_IN_NOTICE,
  signalsAt,
  type ScriptSheet,
  type SheetTiming,
} from "./client";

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

const eventsBody = (runId = "run-1", state = "running") =>
  JSON.stringify({
    version: 1,
    runId,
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

  it.effect("tells the fork's run_not_found, a refusal and a server fault apart", () =>
    Effect.gen(function* () {
      const gone = JSON.stringify({ error: "run_not_found", message: "That run is gone." });
      expect(yield* fetchWith(respond(404, gone))).toEqual({ _tag: "NotFound" });
      expect(yield* fetchWith(respond(401, '{"error":"unauthorized","message":"m"}'))).toEqual({
        _tag: "Unauthorized",
      });
      expect(yield* fetchWith(respond(403, '{"error":"forbidden","message":"m"}'))).toEqual({
        _tag: "Forbidden",
      });
      expect(yield* fetchWith(respond(503, "down", "text/plain"))).toEqual({
        _tag: "Failed",
        message: "The server answered 503.",
        retryable: true,
      });
      const bad = JSON.stringify({ error: "bad_request", message: "threadId is required." });
      expect(yield* fetchWith(respond(400, bad))).toEqual({
        _tag: "Failed",
        message: "threadId is required.",
        retryable: false,
      });
    }),
  );

  it.effect("reports a transport failure as retryable", () =>
    Effect.gen(function* () {
      const client = HttpClient.make((request) =>
        Effect.fail(
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({ request }),
          }),
        ),
      );
      expect(yield* fetchWith(client)).toMatchObject({ _tag: "Failed", retryable: true });
    }),
  );
});

describe("fetchThreadRunsAt", () => {
  it.effect("reads the thread's script runs", () =>
    Effect.gen(function* () {
      const run = {
        runId: "s1",
        name: "review",
        status: "running",
        state: "running",
        outcome: null,
        startedAt: "a",
        endedAt: null,
        updatedAt: "b",
      };
      const result = yield* fetchThreadRunsAt("http://x/api/fork/workflows/threads/t/runs").pipe(
        Effect.provideService(
          HttpClient.HttpClient,
          respond(200, JSON.stringify({ version: 1, runs: [run] })),
        ),
      );
      expect(result).toEqual({ _tag: "Ok", data: [run] });
    }),
  );

  it.effect("is unsupported on a stock server", () =>
    Effect.gen(function* () {
      const result = yield* fetchThreadRunsAt("http://x/api/fork/workflows/threads/t/runs").pipe(
        Effect.provideService(HttpClient.HttpClient, respond(404, "nope", "text/plain")),
      );
      expect(result).toEqual({ _tag: "Unsupported" });
    }),
  );
});

describe("signalsAt", () => {
  const collect = (text: string, status = 200, contentType = "text/event-stream") => {
    const seen: Array<unknown> = [];
    return signalsAt("http://x/events/stream").pipe(
      Stream.runForEach((signal) => Effect.sync(() => seen.push(signal))),
      Effect.provideService(HttpClient.HttpClient, respond(status, text, contentType)),
      Effect.result,
      Effect.map((result) => ({
        end: Result.isFailure(result) ? result.failure._tag : undefined,
        seen,
      })),
    );
  };

  it.effect("yields signals, skips heartbeats, then reports the disconnect", () =>
    Effect.gen(function* () {
      const { end, seen } = yield* collect(
        ': ping\n\ndata: {"type":"ready"}\n\ndata: {"type":"changed","runId":"r"}\n\n',
      );
      expect(seen).toEqual([{ type: "ready" }, { type: "changed", runId: "r" }]);
      expect(end).toBe("Disconnected");
    }),
  );

  it.effect("tells absent routes, a refusal and a server fault apart", () =>
    Effect.gen(function* () {
      expect((yield* collect("nope", 404, "text/plain")).end).toBe("Unsupported");
      expect((yield* collect("{}", 401, "application/json")).end).toBe("Denied");
      expect((yield* collect("down", 503, "text/plain")).end).toBe("Disconnected");
    }),
  );
});

interface Fake {
  readonly layer: Layer.Layer<HttpClient.HttpClient>;
  readonly reads: Array<string>;
  readonly streams: { opened: number; open: number };
  readonly peak: { reads: number };
  readonly gate: {
    readonly hold: () => void;
    readonly release: () => void;
    readonly inflight: () => number;
  };
  readonly responders: {
    read: (runId: string, attempt: number) => Response | Promise<Response>;
    stream: (opened: number) => Response;
  };
}

const held = (onCancel?: () => void, onOpen?: (push: (text: string) => void) => void) =>
  new Response(
    new ReadableStream<Uint8Array>({
      start(controller) {
        const encoder = new TextEncoder();
        const push = (text: string) => controller.enqueue(encoder.encode(text));
        push('data: {"type":"ready"}\n\n');
        onOpen?.(push);
      },
      cancel: () => onCancel?.(),
    }),
    { headers: { "content-type": "text/event-stream" } },
  );

const jsonResponse = (status: number, body: unknown) =>
  new Response(typeof body === "string" ? body : JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });

const fake = (): Fake => {
  const reads: Array<string> = [];
  const attempts = new Map<string, number>();
  const streams = { opened: 0, open: 0 };
  const peak = { reads: 0 };
  let inflight = 0;
  let gate: Promise<void> = Promise.resolve();
  let release = () => {};
  const responders: Fake["responders"] = {
    read: (runId) => jsonResponse(200, eventsBody(runId, "running")),
    stream: () => held(),
  };
  const client = HttpClient.make((request) => {
    const url = new URL(request.url);
    if (url.pathname.endsWith("/events/stream")) {
      streams.opened += 1;
      return Effect.succeed(HttpClientResponse.fromWeb(request, responders.stream(streams.opened)));
    }
    const runId = url.pathname.split("/").at(-2)!;
    reads.push(runId);
    const attempt = (attempts.get(runId) ?? 0) + 1;
    attempts.set(runId, attempt);
    inflight += 1;
    peak.reads = Math.max(peak.reads, inflight);
    return Effect.promise(async () => {
      try {
        await gate;
        return HttpClientResponse.fromWeb(request, await responders.read(runId, attempt));
      } finally {
        inflight -= 1;
      }
    });
  });
  return {
    layer: Layer.succeed(HttpClient.HttpClient, client),
    reads,
    streams,
    peak,
    gate: {
      hold: () => {
        gate = new Promise<void>((resolve) => (release = resolve));
      },
      release: () => release(),
      inflight: () => inflight,
    },
    responders,
  };
};

const TIMING: SheetTiming = {
  readPermits: 3,
  retryBaseMs: 2,
  retryMaxMs: 8,
  notFoundRetries: 3,
  reconnectBaseMs: 2,
  reconnectMaxMs: 8,
};

const open = (server: Fake, onRunsStale?: () => void): ScriptSheet =>
  createScriptSheet(
    server.layer,
    {
      readUrl: (runId) => `http://x/api/fork/workflows/runs/${runId}/events?threadId=t`,
      streamUrl: "http://x/api/fork/workflows/threads/t/events/stream",
      ...(onRunsStale === undefined ? {} : { onRunsStale }),
    },
    TIMING,
  );

const settled = (condition: () => boolean) =>
  vi.waitFor(() => expect(condition()).toBe(true), { timeout: 3000 });

const runs = (count: number, active: boolean, prefix: string) =>
  Array.from({ length: count }, (_, n) => ({ runId: `${prefix}${n}`, active }));

describe("createScriptSheet", () => {
  it("reads 8 completed and 3 active scripts 3 at a time while the one stream is already open", async () => {
    const server = fake();
    server.gate.hold();
    const sheet = open(server);
    sheet.setTargets([...runs(8, false, "done"), ...runs(3, true, "live")]);
    await settled(() => server.gate.inflight() === 3 && server.streams.opened === 1);
    expect(server.reads).toHaveLength(3);
    server.gate.release();
    await settled(
      () =>
        [...sheet.getSnapshot().cards.values()].filter((card) => card.events !== undefined)
          .length === 11,
    );
    expect(server.peak.reads).toBe(3);
    expect(server.streams.opened).toBe(1);
    expect(server.reads.filter((id) => id.startsWith("done"))).toHaveLength(8);
    sheet.close();
  });

  it("opens no stream at all while every run has ended", async () => {
    const server = fake();
    server.responders.read = (runId) => jsonResponse(200, eventsBody(runId, "ended"));
    const sheet = open(server);
    sheet.setTargets(runs(8, false, "done"));
    await settled(() => sheet.getSnapshot().cards.size === 8);
    expect(server.streams.opened).toBe(0);
    sheet.close();
  });

  it("reads only the run a change names, and reads again once a run ends", async () => {
    const server = fake();
    let push: ((text: string) => void) | undefined;
    let stale = 0;
    server.responders.stream = () => held(undefined, (send) => (push = send));
    server.gate.hold();
    const sheet = open(server, () => void (stale += 1));
    sheet.setTargets(runs(2, true, "live"));
    // Nothing has been read yet, so the one call so far is the stream's ready.
    await settled(() => stale === 1 && push !== undefined);
    server.gate.release();
    await settled(() => server.reads.length === 4);
    push!('data: {"type":"changed","runId":"live1"}\n\n');
    await settled(() => server.reads.length === 5);
    expect(server.reads.at(-1)).toBe("live1");
    sheet.setTargets([
      { runId: "live0", active: false },
      { runId: "live1", active: true },
    ]);
    await settled(() => server.reads.length === 6);
    expect(server.reads.at(-1)).toBe("live0");
    sheet.close();
  });

  it("closes the stream when the last active run ends and when the sheet closes", async () => {
    const server = fake();
    let cancelled = 0;
    server.responders.stream = () => held(() => void (cancelled += 1));
    const sheet = open(server);
    sheet.setTargets(runs(1, true, "live"));
    await settled(() => server.streams.opened === 1);
    sheet.setTargets(runs(1, false, "live"));
    await settled(() => cancelled === 1);
    sheet.setTargets(runs(1, true, "live"));
    await settled(() => server.streams.opened === 2);
    sheet.close();
    await settled(() => cancelled === 2);
  });

  it("retries a pending run's 404 until the fork has bound it, but not an ended run's", async () => {
    const server = fake();
    const missing = jsonResponse(404, { error: "run_not_found", message: "m" });
    server.responders.read = (runId, attempt) =>
      runId === "pending" && attempt >= 3 ? jsonResponse(200, eventsBody(runId)) : missing.clone();
    const sheet = open(server);
    sheet.setTargets([
      { runId: "pending", active: true },
      { runId: "old", active: false },
    ]);
    await settled(() => sheet.getSnapshot().cards.get("pending")?.events !== undefined);
    expect(sheet.getSnapshot().cards.get("pending")?.notice).toBeNull();
    expect(sheet.getSnapshot().cards.get("old")).toEqual({
      events: undefined,
      notice: MISSING_NOTICE,
    });
    expect(server.reads.filter((id) => id === "old")).toHaveLength(1);
    sheet.close();
  });

  it("gives up on a run that never appears after its retries", async () => {
    const server = fake();
    server.responders.read = () => jsonResponse(404, { error: "run_not_found", message: "m" });
    server.responders.stream = () =>
      new Response("nope", { status: 404, headers: { "content-type": "text/plain" } });
    const sheet = open(server);
    sheet.setTargets([{ runId: "ghost", active: true }]);
    await settled(() => sheet.getSnapshot().cards.get("ghost")?.notice === MISSING_NOTICE);
    expect(server.reads.filter((id) => id === "ghost")).toHaveLength(TIMING.notFoundRetries + 1);
    sheet.close();
  });

  it("shows a sign-in notice for a 401 and a permission notice for a 403", async () => {
    const server = fake();
    server.responders.read = (runId) =>
      runId === "a"
        ? jsonResponse(401, { error: "unauthorized", message: "m" })
        : jsonResponse(403, { error: "forbidden", message: "m" });
    server.responders.stream = () => jsonResponse(401, { error: "unauthorized", message: "m" });
    const sheet = open(server);
    sheet.setTargets([
      { runId: "a", active: true },
      { runId: "b", active: false },
    ]);
    await settled(() => sheet.getSnapshot().cards.get("a")?.notice === SIGN_IN_NOTICE);
    await settled(() => sheet.getSnapshot().cards.get("b")?.notice === FORBIDDEN_NOTICE);
    await settled(() => sheet.getSnapshot().notice === SIGN_IN_NOTICE);
    expect(server.streams.opened).toBe(1);
    sheet.close();
  });

  it("retries a server fault with backoff and clears its notice once it answers", async () => {
    const server = fake();
    let healthy = false;
    server.responders.read = (runId) =>
      healthy
        ? jsonResponse(200, eventsBody(runId))
        : new Response("down", { status: 503, headers: { "content-type": "text/plain" } });
    const sheet = open(server);
    sheet.setTargets([{ runId: "a", active: false }]);
    await settled(() => sheet.getSnapshot().cards.get("a")?.notice === OFFLINE_NOTICE);
    expect(server.reads.length).toBeGreaterThan(0);
    healthy = true;
    await settled(() => sheet.getSnapshot().cards.get("a")?.events !== undefined);
    expect(sheet.getSnapshot().cards.get("a")?.notice).toBeNull();
    sheet.close();
  });

  it("reconnects after the server restarts and reads the active runs again on its ready", async () => {
    const server = fake();
    server.responders.stream = (opened) =>
      opened === 1
        ? new Response('data: {"type":"ready"}\n\n', {
            headers: { "content-type": "text/event-stream" },
          })
        : opened === 2
          ? new Response("down", { status: 503, headers: { "content-type": "text/plain" } })
          : held();
    const sheet = open(server);
    sheet.setTargets(runs(2, true, "live"));
    await settled(() => server.streams.opened >= 3);
    await settled(() => server.reads.length >= 4);
    await settled(() => sheet.getSnapshot().notice === null);
    sheet.close();
  });

  it("stops quietly when the routes are absent", async () => {
    const server = fake();
    server.responders.read = () =>
      new Response("nope", { status: 404, headers: { "content-type": "text/plain" } });
    server.responders.stream = () =>
      new Response("nope", { status: 404, headers: { "content-type": "text/plain" } });
    const sheet = open(server);
    sheet.setTargets([{ runId: "a", active: true }]);
    await settled(() => server.streams.opened === 1 && server.reads.length === 1);
    expect(server.streams.opened).toBe(1);
    expect(sheet.getSnapshot().notice).toBeNull();
    expect(sheet.getSnapshot().cards.get("a")?.notice ?? null).toBeNull();
    sheet.close();
  });

  it("asks for the run list again when a run's job state moves", async () => {
    const server = fake();
    server.responders.read = (runId) => jsonResponse(200, eventsBody(runId, "ended"));
    let stale = 0;
    const sheet = open(server, () => void (stale += 1));
    sheet.setTargets([{ runId: "a", active: false }]);
    await settled(() => sheet.getSnapshot().cards.get("a")?.events !== undefined);
    expect(stale).toBe(1);
    sheet.close();
  });

  it("aborts unread error bodies before releasing permits or retrying", async () => {
    const signals: Array<AbortSignal> = [];
    let attempt = 0;
    const layer = Layer.provide(
      FetchHttpClient.layer,
      Layer.succeed(FetchHttpClient.Fetch, ((_url: RequestInfo | URL, init?: RequestInit) => {
        if (init?.signal) signals.push(init.signal);
        attempt += 1;
        if (attempt <= 3) {
          const endless = new ReadableStream<Uint8Array>({ start() {} });
          return Promise.resolve(new Response(endless, { status: 503 }));
        }
        return Promise.resolve(jsonResponse(200, eventsBody("a", "ended")));
      }) as typeof fetch),
    );
    const sheet = createScriptSheet(
      layer,
      {
        readUrl: (runId) => `http://test/api/fork/workflows/runs/${runId}/events?threadId=t1`,
        streamUrl: "http://test/api/fork/workflows/threads/t1/events/stream",
      },
      TIMING,
    );
    sheet.setTargets([{ runId: "a", active: false }]);
    await settled(() => sheet.getSnapshot().cards.get("a")?.events !== undefined);
    expect(signals.slice(0, 3).every((signal) => signal.aborted)).toBe(true);
    sheet.close();
  });

  it("keeps SSE open while a cancelled script is finalizing and closes once ended", async () => {
    const server = fake();
    let jobState: "stopping" | "ended" = "stopping";
    server.responders.read = (runId) =>
      jsonResponse(200, {
        ...JSON.parse(eventsBody(runId, jobState)),
        job: { name: "r", status: "cancelled", state: jobState, outcome: null },
      });
    let cancelled = 0;
    let push = (_text: string) => {};
    server.responders.stream = () =>
      held(
        () => {
          cancelled += 1;
        },
        (send) => {
          push = send;
        },
      );
    const sheet = open(server);
    sheet.setTargets([{ runId: "a", active: true }]);
    await settled(() => sheet.getSnapshot().cards.get("a")?.events?.job.state === "stopping");
    // Upstream marks the parent cancelled while the fork is still draining children.
    sheet.setTargets([{ runId: "a", active: false }]);
    await settled(() => server.reads.length >= 2);
    expect(cancelled).toBe(0);
    jobState = "ended";
    push('data: {"type":"changed","runId":"a"}\n\n');
    await settled(() => sheet.getSnapshot().cards.get("a")?.events?.job.state === "ended");
    await settled(() => cancelled === 1);
    sheet.close();
  });

  it("keeps retrying after a transient 404 when the stream was previously ready", async () => {
    const server = fake();
    server.responders.stream = (opened) =>
      opened === 1
        ? new Response('data: {"type":"ready"}\n\n', {
            headers: { "content-type": "text/event-stream" },
          })
        : opened === 2
          ? new Response("<html>404</html>", {
              status: 404,
              headers: { "content-type": "text/html" },
            })
          : held();
    const sheet = open(server);
    sheet.setTargets([{ runId: "a", active: true }]);
    await settled(() => server.streams.opened >= 3);
    await settled(() => sheet.getSnapshot().notice === null);
    sheet.close();
  });

  it("stops retrying removed runs and reads them fresh if they return", async () => {
    const server = fake();
    let healthy = false;
    server.responders.read = (runId) =>
      healthy
        ? jsonResponse(200, eventsBody(runId, "ended"))
        : new Response("down", { status: 503, headers: { "content-type": "text/plain" } });
    const sheet = open(server);
    sheet.setTargets([{ runId: "a", active: false }]);
    await settled(() => sheet.getSnapshot().cards.get("a")?.notice === OFFLINE_NOTICE);
    sheet.setTargets([]);
    await settled(() => !sheet.getSnapshot().cards.has("a"));
    const countAfterRemove = server.reads.length;
    healthy = true;
    sheet.setTargets([{ runId: "a", active: false }]);
    await settled(() => sheet.getSnapshot().cards.get("a")?.events !== undefined);
    expect(server.reads.length).toBeGreaterThan(countAfterRemove);
    sheet.close();
  });

  it.live("retries transient thread-run list 503s until the server answers", () =>
    Effect.gen(function* () {
      let calls = 0;
      const layer = Layer.provide(
        FetchHttpClient.layer,
        Layer.succeed(FetchHttpClient.Fetch, (() => {
          calls += 1;
          return Promise.resolve(
            calls < 3
              ? new Response("down", { status: 503 })
              : jsonResponse(200, {
                  version: 1,
                  runs: [
                    {
                      runId: "s1",
                      name: "review",
                      status: "running",
                      state: "running",
                      outcome: null,
                      startedAt: "t",
                      endedAt: null,
                      updatedAt: "t",
                    },
                  ],
                }),
          );
        }) as typeof fetch),
      );
      const result = yield* fetchThreadRunsWithRetry(
        "http://test/api/fork/workflows/threads/t1/runs",
        TIMING,
      ).pipe(Effect.provide(layer));
      expect(calls).toBe(3);
      expect(result._tag).toBe("Ok");
    }),
  );
});

const timelineBody = JSON.stringify({
  version: 1,
  runId: "s1",
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  concurrency: 2,
  phases: [],
  calls: [],
});

describe("fetchTimelineAt", () => {
  it.effect("reads a timeline and tells absent routes and refusals apart", () =>
    Effect.gen(function* () {
      const read = (client: HttpClient.HttpClient) =>
        fetchTimelineAt("http://x/api/fork/workflows/runs/s1/timeline?threadId=t").pipe(
          Effect.provideService(HttpClient.HttpClient, client),
        );
      expect(yield* read(respond(200, timelineBody))).toMatchObject({
        _tag: "Ok",
        data: { runId: "s1", concurrency: 2 },
      });
      expect(yield* read(respond(404, "nope", "text/plain"))).toEqual({ _tag: "Unsupported" });
      expect(yield* read(respond(403, "{}"))).toEqual({ _tag: "Forbidden" });
      expect(yield* read(respond(200, '{"version":2}'))).toEqual({ _tag: "Unsupported" });
    }),
  );
});

describe("run actions", () => {
  const pauseBody = JSON.stringify({
    version: 1,
    runId: "s1",
    paused: true,
    pausedBy: "owner",
    pauseSeq: 3,
  });
  const steerBody = JSON.stringify({
    version: 1,
    runId: "s1",
    seq: 1,
    callName: "a·1",
    attemptIndex: 0,
    childThreadId: "c1",
    targetRunId: "a1",
    state: "queued",
    landedRunId: null,
    message: "queued",
    error: null,
  });
  const recording = (status: number, body: string) => {
    const seen: Array<{ method: string; url: string; body: string }> = [];
    const client = HttpClient.make((request) =>
      Effect.sync(() => {
        const sent =
          request.body._tag === "Uint8Array" ? new TextDecoder().decode(request.body.body) : "";
        seen.push({ method: request.method, url: request.url, body: sent });
        return HttpClientResponse.fromWeb(
          request,
          new Response(body, { status, headers: { "content-type": "application/json" } }),
        );
      }),
    );
    return { client, seen };
  };

  it.effect("posts pause, resume and steer with their JSON bodies", () =>
    Effect.gen(function* () {
      const pause = recording(200, pauseBody);
      const paused = yield* postPauseAt("http://x/runs/s1/pause", { threadId: "t" }).pipe(
        Effect.provideService(HttpClient.HttpClient, pause.client),
      );
      expect(paused).toMatchObject({ _tag: "Done", value: { paused: true, pausedBy: "owner" } });
      expect(pause.seen).toEqual([
        { method: "POST", url: "http://x/runs/s1/pause", body: '{"threadId":"t"}' },
      ]);
      const resume = recording(200, pauseBody);
      yield* postResumeAt("http://x/runs/s1/resume", { threadId: "t" }).pipe(
        Effect.provideService(HttpClient.HttpClient, resume.client),
      );
      expect(resume.seen[0]?.url).toBe("http://x/runs/s1/resume");
      const steer = recording(200, steerBody);
      const steered = yield* postSteerAt("http://x/runs/s1/steer", {
        threadId: "t",
        label: "Read files",
        text: "go left",
        callName: "a·1",
        attemptIndex: 2,
      }).pipe(Effect.provideService(HttpClient.HttpClient, steer.client));
      expect(steered).toMatchObject({ _tag: "Done", value: { state: "queued" } });
      expect(JSON.parse(steer.seen[0]!.body)).toEqual({
        threadId: "t",
        label: "Read files",
        text: "go left",
        callName: "a·1",
        attemptIndex: 2,
      });
    }),
  );

  it.effect("reports the server's message on a refusal and a plain one otherwise", () =>
    Effect.gen(function* () {
      const refused = JSON.stringify({ error: "forbidden", message: "Operate scope required." });
      expect(
        yield* postPauseAt("http://x/p", { threadId: "t" }).pipe(
          Effect.provideService(HttpClient.HttpClient, recording(403, refused).client),
        ),
      ).toEqual({ _tag: "Failed", message: "Operate scope required." });
      expect(
        yield* postSteerAt("http://x/s", { threadId: "t", label: "l", text: "x" }).pipe(
          Effect.provideService(HttpClient.HttpClient, recording(502, "bad").client),
        ),
      ).toEqual({ _tag: "Failed", message: "The server answered 502." });
    }),
  );

  it.effect("reports a transport failure and an undecodable success as failed", () =>
    Effect.gen(function* () {
      const down = HttpClient.make((request) =>
        Effect.fail(
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({ request }),
          }),
        ),
      );
      expect(
        yield* postResumeAt("http://x/r", { threadId: "t" }).pipe(
          Effect.provideService(HttpClient.HttpClient, down),
        ),
      ).toMatchObject({ _tag: "Failed" });
      expect(
        yield* postResumeAt("http://x/r", { threadId: "t" }).pipe(
          Effect.provideService(HttpClient.HttpClient, recording(200, "{}").client),
        ),
      ).toMatchObject({ _tag: "Failed" });
    }),
  );
});

describe("createScriptSheet timelines", () => {
  const setup = () => {
    const paths: Array<string> = [];
    let push: ((text: string) => void) | undefined;
    const client = HttpClient.make((request) => {
      const url = new URL(request.url);
      paths.push(url.pathname.split("/").slice(-2).join("/"));
      if (url.pathname.endsWith("/events/stream")) {
        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            held(undefined, (send) => (push = send)),
          ),
        );
      }
      const body = url.pathname.endsWith("/timeline") ? timelineBody : eventsBody("s1", "running");
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          new Response(body, { status: 200, headers: { "content-type": "application/json" } }),
        ),
      );
    });
    const sheet = createScriptSheet(
      Layer.succeed(HttpClient.HttpClient, client),
      {
        readUrl: (runId) => `http://x/api/fork/workflows/runs/${runId}/events?threadId=t`,
        timelineUrl: (runId) => `http://x/api/fork/workflows/runs/${runId}/timeline?threadId=t`,
        streamUrl: "http://x/api/fork/workflows/threads/t/events/stream",
      },
      TIMING,
    );
    return { sheet, paths, push: (text: string) => push?.(text) };
  };

  it("reads no timeline until wanted, then reads it again on each change", async () => {
    const { sheet, paths, push } = setup();
    sheet.setTargets([{ runId: "s1", active: true }]);
    await settled(() => sheet.getSnapshot().cards.get("s1")?.events !== undefined);
    expect(paths.some((path) => path.endsWith("timeline"))).toBe(false);
    sheet.setTimelineWanted(true);
    await settled(() => sheet.getSnapshot().cards.get("s1")?.timeline !== undefined);
    const before = paths.filter((path) => path.endsWith("timeline")).length;
    push('data: {"type":"changed","runId":"s1"}\n\n');
    await settled(() => paths.filter((path) => path.endsWith("timeline")).length > before);
    sheet.close();
  });
});
