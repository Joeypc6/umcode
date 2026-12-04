import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import { HttpClient, HttpRouter, HttpServer } from "effect/http";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { threadSubscriberCount } from "./changes.ts";
import { routesLayer } from "./http.ts";
import type { ScriptThreadSignal } from "./httpWire.ts";
import * as Store from "./store.ts";

const THREAD = "thread-sse";
const RUN = "run-sse";
const RUN_TWO = "run-sse-two";
const CHILD = "child-sse";

interface Upstream {
  readonly status: string;
  readonly detail: string | null;
  readonly threadId: string | null;
}

const harness = (options: { readonly revoked?: Deferred.Deferred<void> } = {}) =>
  Effect.gen(function* () {
    const upstream = new Map<string, Upstream>([
      [RUN, { status: "running", detail: null, threadId: null }],
      [CHILD, { status: "running", detail: null, threadId: null }],
    ]);
    const gets = { count: 0 };
    const ticks = yield* PubSub.unbounded<void>();
    const tick = PubSub.publish(ticks, undefined).pipe(Effect.asVoid);
    const workflows = Layer.mock(Workflows.Workflows)({
      get: (runId) =>
        Effect.sync(() => void (gets.count += 1)).pipe(
          Effect.as({
            run: {
              runId,
              status: upstream.get(runId)?.status ?? "running",
              detail: upstream.get(runId)?.detail ?? null,
              result: null,
              startedAt: "2026-01-01T00:00:00.000Z",
              updatedAt: `${upstream.get(runId)?.status}`,
              endedAt: null,
            },
            steps: [{ kind: "agent", threadId: upstream.get(runId)?.threadId ?? null }],
            references: [],
          } as never),
        ),
      watch: Stream.concat(
        Stream.make({ workflows: [], runs: [], questions: [] } as never),
        Stream.fromPubSub(ticks) as never,
      ),
    });
    const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
      authenticateHttpRequest: () =>
        Effect.succeed({ scopes: [AuthOrchestrationReadScope], sessionId: "session-sse" } as never),
    });
    const sessions = Layer.mock(SessionStore.SessionStore, {
      cookieName: "test",
      legacyCookieName: undefined,
      awaitInvalidation: () =>
        options.revoked === undefined ? Effect.never : Deferred.await(options.revoked),
    });
    const stores = yield* Layer.build(Store.layerMemory);
    const store = Context.get(stores, Store.WorkflowsJobStore);
    yield* store.admit({
      startKey: `script:${RUN}`,
      hostVersion: 1,
      callerThreadId: THREAD,
      projectId: "project-a",
      payloadJson: JSON.stringify({ meta: { name: "review" } }),
    });
    yield* store.started(`script:${RUN}`, RUN);
    yield* store.admit({
      startKey: `script:${RUN_TWO}`,
      hostVersion: 1,
      callerThreadId: THREAD,
      projectId: "project-a",
      payloadJson: JSON.stringify({ meta: { name: "second" } }),
    });
    yield* store.started(`script:${RUN_TWO}`, RUN_TWO);
    yield* store.appendCall(RUN, "a·1", { label: "A", phase: "Plan", callHash: "h", call: {} });
    yield* store.setChild(RUN, "a·1", CHILD);
    const threads = Layer.mock(ThreadManagementService.ThreadManagementService)({});
    const services = yield* Layer.build(
      HttpRouter.serve(routesLayer.pipe(Layer.provide(Layer.succeedContext(stores))), {
        disableListenLog: true,
      }).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(Layer.mergeAll(auth, workflows, sessions, threads)),
      ),
    );
    const server = Context.get(services, HttpServer.HttpServer);
    const origin = HttpServer.formatAddress(server.address);
    const client = yield* HttpClient.HttpClient.pipe(Effect.provide(FetchHttpClient.layer));
    const open = Effect.gen(function* () {
      const received = yield* Queue.unbounded<ScriptThreadSignal>();
      const reader = yield* client
        .get(`${origin}/api/fork/workflows/threads/${THREAD}/events/stream`)
        .pipe(
          Effect.flatMap((response) =>
            response.stream.pipe(
              Stream.decodeText,
              Stream.runForEach((chunk) =>
                Effect.forEach(
                  chunk.split("\n").filter((line) => line.startsWith("data: ")),
                  (line) => Queue.offer(received, JSON.parse(line.slice(6)) as ScriptThreadSignal),
                ),
              ),
            ),
          ),
          Effect.forkChild({ startImmediately: true }),
        );
      const next = Queue.take(received).pipe(Effect.timeout("3 seconds"));
      return { reader, next };
    });
    const eventsOf = client
      .get(`${origin}/api/fork/workflows/runs/${RUN}/events?threadId=${THREAD}`)
      .pipe(
        Effect.flatMap((response) => response.json),
        Effect.map(
          (body) => body as { phases: Array<{ children: Array<{ threadId: string | null }> }> },
        ),
      );
    return { store, upstream, gets, tick, open, eventsOf };
  });

it.live(
  "opens with ready, announces fork writes for the thread's runs and drops the subscriber on disconnect",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { store, open } = yield* harness();
        const stream = yield* open;
        expect(yield* stream.next).toEqual({ type: "ready" });
        expect(threadSubscriberCount(THREAD)).toBe(1);
        yield* store.appendLog(RUN, { n: 1, text: "hello", phase: null });
        expect(yield* stream.next).toEqual({ type: "changed", runId: RUN });
        yield* Fiber.interrupt(stream.reader);
        yield* Effect.promise(() => expect.poll(() => threadSubscriberCount(THREAD)).toBe(0));
      }),
    ),
);

it.live("announces a child acquiring its thread with no fork write at all", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { upstream, tick, open, eventsOf } = yield* harness();
      const stream = yield* open;
      expect(yield* stream.next).toEqual({ type: "ready" });
      expect((yield* eventsOf).phases[0]!.children[0]!.threadId).toBeNull();
      upstream.set(CHILD, { status: "running", detail: null, threadId: "thread-child" });
      yield* tick;
      expect(yield* stream.next).toEqual({ type: "changed", runId: RUN });
      expect((yield* eventsOf).phases[0]!.children[0]!.threadId).toBe("thread-child");
    }),
  ),
);

it.live("announces an upstream pause, resume and cancel of the script or its child", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { upstream, tick, open } = yield* harness();
      const stream = yield* open;
      expect(yield* stream.next).toEqual({ type: "ready" });
      for (const [id, status] of [
        [CHILD, "paused"],
        [CHILD, "running"],
        [RUN, "cancelled"],
      ] as const) {
        upstream.set(id, { status, detail: null, threadId: null });
        yield* tick;
        expect(yield* stream.next).toEqual({ type: "changed", runId: RUN });
      }
    }),
  ),
);

it.live("says nothing for an upstream change that touches none of the thread's runs", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { store, upstream, gets, tick, open } = yield* harness();
      const stream = yield* open;
      expect(yield* stream.next).toEqual({ type: "ready" });
      const seeded = gets.count;
      upstream.set("unrelated-run", { status: "paused", detail: "x", threadId: "t" });
      yield* tick;
      yield* tick;
      // Each pass reads the script, its open child and the second script, so two passes end at six reads.
      yield* Effect.promise(() => expect.poll(() => gets.count).toBe(seeded + 6));
      yield* store.appendLog(RUN_TWO, { n: 1, text: "marker", phase: null });
      expect(yield* stream.next).toEqual({ type: "changed", runId: RUN_TWO });
    }),
  ),
);

it.live("ends the stream and drops its subscriber when the session is revoked", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const revoked = yield* Deferred.make<void>();
      const { open } = yield* harness({ revoked });
      const stream = yield* open;
      expect(yield* stream.next).toEqual({ type: "ready" });
      expect(threadSubscriberCount(THREAD)).toBe(1);
      yield* Deferred.succeed(revoked, undefined);
      yield* Fiber.join(stream.reader).pipe(Effect.timeout("3 seconds"));
      expect(threadSubscriberCount(THREAD)).toBe(0);
    }),
  ),
);
