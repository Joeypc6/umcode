import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../../config.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { routeLayer } from "./http.ts";
import * as Store from "./store.ts";

const THREAD = "thread:http";
const PUBLIC_SEND_FAILED = "Could not send the note to the thread.";
const POST_KEYS = ["id", "replayed", "revision", "threadId", "threadRevision", "version"];

const front = (id: string): Store.FrontUpsert => ({
  id,
  title: `Title ${id}`,
  state: "parked",
  why: "secret why",
  unparkCondition: "when ready",
  ref: undefined,
});

interface Options {
  readonly sendGate?: Deferred.Deferred<void>;
  readonly sendFailures?: number;
  readonly sendNotFound?: boolean;
  readonly seed?: (
    store: Store.FrontsStore["Service"],
  ) => Effect.Effect<
    void,
    Store.FrontsStoreError | Store.FrontsLimitError | Store.FrontNotFound | Store.FrontStale
  >;
}

const harness = (options: Options = {}) =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = path.join(config.stateDir, "fork");
    yield* fileSystem.makeDirectory(directory, { recursive: true });
    const seedContext = yield* Layer.build(Store.layerFile(path.join(directory, "fronts.sqlite")));
    const seedStore = Context.get(seedContext, Store.FrontsStore);
    yield* seedStore.upsert(THREAD, front("a"));
    if (options.seed !== undefined) yield* options.seed(seedStore);

    const sent: Array<ThreadManagement.ThreadManagementSendInput> = [];
    const firstSend = yield* Deferred.make<void>();
    const lookupAfterSend = yield* Deferred.make<void>();
    const failures = { remaining: options.sendFailures ?? 0 };
    const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
      getThreadShell: (id) =>
        Deferred.isDone(firstSend).pipe(
          Effect.flatMap((started) =>
            started ? Deferred.succeed(lookupAfterSend, undefined) : Effect.void,
          ),
          Effect.as(id === "thread:gone" ? null : liveThreadShell(id as never)),
        ),
      sendToThread: (input) =>
        Effect.gen(function* () {
          sent.push(input);
          yield* Deferred.succeed(firstSend, undefined);
          if (options.sendGate !== undefined && sent.length === 1) {
            yield* Deferred.await(options.sendGate);
          }
          for (let tick = 0; tick < 5; tick++) yield* Effect.yieldNow;
          if (options.sendNotFound === true) {
            return yield* new ThreadManagement.ThreadManagementThreadNotFoundError({
              projectId: input.projectId,
              threadId: input.threadId,
            });
          }
          if (failures.remaining > 0) {
            failures.remaining--;
            return yield* Effect.fail(
              new Error("send failed in /srv/worktrees/secret-branch") as never,
            );
          }
          return { delivery: "queued" } as never;
        }),
    });
    const scopesOf = (header: string | undefined) =>
      header === "read"
        ? [AuthOrchestrationReadScope]
        : header === "operate"
          ? [AuthOrchestrationOperateScope]
          : [AuthOrchestrationReadScope, AuthOrchestrationOperateScope];
    const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
      authenticateHttpRequest: (request) =>
        request.headers["x-test-session"] === "none"
          ? Effect.fail(new EnvironmentAuth.ServerAuthMissingCredentialError())
          : Effect.succeed({ scopes: scopesOf(request.headers["x-test-session"]) } as never),
    });
    const requestContext = yield* Layer.build(Layer.mergeAll(threads, auth));
    const { handler, dispose } = HttpRouter.toWebHandler(
      routeLayer.pipe(
        Layer.provide(Layer.mergeAll(threads, auth)),
        Layer.provide(Layer.succeed(ServerConfig.ServerConfig, config)),
        Layer.provide(NodeServices.layer),
      ),
      { disableLogger: true },
    );
    yield* Effect.addFinalizer(() => Effect.promise(dispose));
    const call = (
      method: "GET" | "POST",
      route: string,
      init: { readonly session?: string; readonly body?: unknown; readonly raw?: string } = {},
    ) =>
      Effect.promise(async () => {
        const response = await handler(
          new Request(`http://localhost/api/fork/fronts${route}`, {
            method,
            headers: {
              ...(init.session === undefined ? {} : { "x-test-session": init.session }),
              ...(method === "POST" ? { "content-type": "application/json" } : {}),
            },
            ...(method === "POST" ? { body: init.raw ?? JSON.stringify(init.body ?? {}) } : {}),
          }),
          requestContext,
        );
        const text = await response.text();
        return {
          status: response.status,
          json: text === "" ? null : (JSON.parse(text) as Record<string, any>),
        };
      });
    const list = call("GET", `?threadId=${THREAD}`).pipe(Effect.map((result) => result.json!));
    return { call, list, sent, seedStore, firstSend, lookupAfterSend };
  });

const unpark = (revision: number, notifyAgent = true, id = "a", threadId = THREAD) => ({
  threadId,
  id,
  revision,
  notifyAgent,
});

it.live("rejects missing credentials and missing scopes on every route", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call } = yield* harness();
      for (const [method, route] of [
        ["GET", `?threadId=${THREAD}`],
        ["GET", `/events?threadId=${THREAD}`],
        ["POST", "/retire"],
        ["POST", "/unpark"],
      ] as const) {
        expect((yield* call(method, route, { session: "none" })).status).toBe(401);
        const wrong = method === "GET" ? "operate" : "read";
        const denied = yield* call(method, route, { session: wrong, body: unpark(1) });
        expect(denied.status).toBe(403);
        expect(denied.json?.error).toBe("forbidden");
      }
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("answers 404, 400 and 409 with the documented bodies", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call } = yield* harness();
      expect((yield* call("GET", "")).status).toBe(400);
      expect((yield* call("GET", "?threadId=thread:gone")).json?.error).toBe("thread_not_found");
      expect((yield* call("POST", "/retire", { raw: "not json" })).status).toBe(400);
      expect((yield* call("POST", "/retire", { body: { nope: true } })).json?.error).toBe(
        "bad_request",
      );
      expect(
        (yield* call("POST", "/retire", { body: unpark(1, true, "a", "thread:gone") })).status,
      ).toBe(404);
      expect(
        (yield* call("POST", "/retire", { body: unpark(1, true, "missing") })).json?.error,
      ).toBe("front_not_found");
      const stale = yield* call("POST", "/retire", { body: unpark(99) });
      expect(stale.status).toBe(409);
      expect(stale.json).toEqual({
        error: "stale",
        message: "This front changed since you opened it.",
        currentRevision: 1,
      });
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("lists content only on GET and returns no content from POST", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, list } = yield* harness();
      const listed = yield* list;
      expect(listed.items[0]).toMatchObject({ id: "a", why: "secret why", revision: 1 });
      const retired = yield* call("POST", "/retire", { session: "operate", body: unpark(1) });
      expect(retired.status).toBe(200);
      expect(Object.keys(retired.json!).sort()).toEqual(POST_KEYS);
      expect(JSON.stringify(retired.json)).not.toContain("secret why");
      expect((yield* list).items).toEqual([]);
      const again = yield* call("POST", "/retire", { body: unpark(1) });
      expect(again.json).toMatchObject({ replayed: true, revision: 2 });
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("unpark without notifyAgent sends nothing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, sent, list } = yield* harness();
      const response = yield* call("POST", "/unpark", { body: unpark(1, false) });
      expect(response.json?.notify).toBeUndefined();
      expect(sent).toEqual([]);
      expect((yield* list).undelivered).toEqual([]);
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("unpark with notifyAgent queues one stored message", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, sent } = yield* harness();
      const response = yield* call("POST", "/unpark", { body: unpark(1) });
      expect(response.json?.notify).toEqual({ state: "sent", delivery: "queued" });
      expect(sent).toHaveLength(1);
      expect(sent[0]).toMatchObject({
        threadId: THREAD,
        commandId: `fork-fronts-unpark:${THREAD}:a:1`,
        messageId: `fork-fronts-unpark-message:${THREAD}:a:1`,
        mode: "queue",
        attachments: [],
        text: 'Unparked by the owner: "Title a". Its condition was: when ready. Pick it up again; it is off your fronts list.',
      });
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("a failed send keeps the front retired and retries with identical ids", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, sent, list } = yield* harness({ sendFailures: 1 });
      const first = yield* call("POST", "/unpark", { body: unpark(1) });
      expect(first.status).toBe(200);
      expect(first.json?.notify).toMatchObject({ state: "pending", error: PUBLIC_SEND_FAILED });
      expect(JSON.stringify(first.json)).not.toContain("secret-branch");
      const listed = yield* list;
      expect(listed.items).toEqual([]);
      expect(listed.undelivered).toEqual([
        { id: "a", title: "Title a", fromRevision: 1, attempts: 1, error: PUBLIC_SEND_FAILED },
      ]);
      const retry = yield* call("POST", "/unpark", { body: unpark(1) });
      expect(retry.json).toMatchObject({ replayed: true, notify: { state: "sent" } });
      expect(sent).toHaveLength(2);
      expect(sent[1]).toMatchObject({
        commandId: sent[0]!.commandId,
        messageId: sent[0]!.messageId,
        text: sent[0]!.text,
      });
      expect((yield* list).undelivered).toEqual([]);
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("a thread that is gone abandons the note", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, list } = yield* harness({ sendNotFound: true });
      const response = yield* call("POST", "/unpark", { body: unpark(1) });
      expect(response.json?.notify).toMatchObject({ state: "abandoned", error: "thread is gone" });
      expect((yield* list).undelivered).toEqual([]);
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("concurrent identical unpark clicks send once", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, sent } = yield* harness();
      const both = yield* Effect.all(
        [
          call("POST", "/unpark", { body: unpark(1) }),
          call("POST", "/unpark", { body: unpark(1) }),
        ],
        { concurrency: 2 },
      );
      expect(sent).toHaveLength(1);
      expect(both.map((response) => response.json?.notify?.state)).toEqual(["sent", "sent"]);
      expect(both.map((response) => response.json?.replayed).sort()).toEqual([false, true]);
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("the startup sweep delivers a pending note once and leaves sent notes alone", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, sent, firstSend } = yield* harness({
        seed: (store) =>
          Effect.gen(function* () {
            yield* store.upsert(THREAD, front("b"));
            const done = yield* store.ownerAction(THREAD, "b", 1, { _tag: "Unpark", notify: true });
            yield* store.markNotify(done.notify!.commandId, { _tag: "Sent", delivery: "queued" });
            const open = yield* store.ownerAction(THREAD, "a", 1, { _tag: "Unpark", notify: true });
            expect(open.notify?.state).toBe("pending");
          }),
      });
      yield* call("GET", `?threadId=${THREAD}`);
      yield* Deferred.await(firstSend);
      expect(sent.map((input) => input.commandId)).toEqual([`fork-fronts-unpark:${THREAD}:a:1`]);
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("a failed imported pending note, then a Retry POST, re-delivers with the same ids", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { call, sent, list, firstSend } = yield* harness({
        sendFailures: 1,
        seed: (store) =>
          store.ownerAction(THREAD, "a", 1, { _tag: "Unpark", notify: true }).pipe(Effect.asVoid),
      });
      yield* call("GET", `?threadId=${THREAD}`);
      yield* Deferred.await(firstSend);
      const retry = yield* call("POST", "/unpark", { body: unpark(1) });
      expect(retry.json).toMatchObject({ replayed: true, notify: { state: "sent" } });
      expect(sent.map((input) => [input.commandId, input.messageId])).toEqual([
        [`fork-fronts-unpark:${THREAD}:a:1`, `fork-fronts-unpark-message:${THREAD}:a:1`],
        [`fork-fronts-unpark:${THREAD}:a:1`, `fork-fronts-unpark-message:${THREAD}:a:1`],
      ]);
      expect((yield* list).undelivered).toEqual([]);
      const again = yield* call("POST", "/unpark", { body: unpark(1) });
      expect(again.json).toMatchObject({ replayed: true, notify: { state: "sent" } });
      expect(sent).toHaveLength(2);
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.live("a Retry POST while the daemon is paused mid-send waits for it and sends nothing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const gate = yield* Deferred.make<void>();
      const { call, sent, list, firstSend, lookupAfterSend } = yield* harness({
        sendGate: gate,
        seed: (store) =>
          store.ownerAction(THREAD, "a", 1, { _tag: "Unpark", notify: true }).pipe(Effect.asVoid),
      });
      yield* call("GET", `?threadId=${THREAD}`);
      yield* Deferred.await(firstSend);
      const retry = yield* call("POST", "/unpark", { body: unpark(1) }).pipe(
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(lookupAfterSend);
      expect(retry.pollUnsafe()).toBeUndefined();
      yield* Deferred.succeed(gate, undefined);
      const response = yield* Fiber.join(retry);
      expect(response.json).toMatchObject({ replayed: true, notify: { state: "sent" } });
      expect(sent.map((input) => input.commandId)).toEqual([`fork-fronts-unpark:${THREAD}:a:1`]);
      expect((yield* list).undelivered).toEqual([]);
    }).pipe(Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-http-" }))),
  ).pipe(Effect.provide(NodeServices.layer)),
);
