import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { HttpClient, HttpRouter, HttpServer } from "effect/http";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { runSubscriberCount } from "./changes.ts";
import { routesLayer } from "./http.ts";
import * as Store from "./store.ts";

const THREAD = "thread-sse";
const RUN = "run-sse";

it.live("streams revisions as the run is written and drops the subscriber on disconnect", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
        authenticateHttpRequest: () =>
          Effect.succeed({ scopes: [AuthOrchestrationReadScope] } as never),
      });
      const workflows = Layer.mock(Workflows.Workflows)({});
      const closed = yield* Deferred.make<void>();
      // Stream.ensuring runs after the stream's own finalizers, so the subscriber is gone by then.
      const watched = Layer.effect(
        Store.WorkflowsJobStore,
        Effect.map(Store.WorkflowsJobStore, (inner) =>
          Store.WorkflowsJobStore.of({
            ...inner,
            changes: (runId) =>
              inner
                .changes(runId)
                .pipe(Stream.ensuring(Deferred.succeed(closed, undefined).pipe(Effect.asVoid))),
          }),
        ),
      ).pipe(Layer.provide(Store.layerMemory));
      const stores = yield* Layer.build(watched);
      const store = Context.get(stores, Store.WorkflowsJobStore);
      yield* store.admit({
        startKey: `script:${RUN}`,
        hostVersion: 1,
        callerThreadId: THREAD,
        projectId: "project-a",
        payloadJson: JSON.stringify({ meta: { name: "review" } }),
      });
      yield* store.started(`script:${RUN}`, RUN);
      const services = yield* Layer.build(
        HttpRouter.serve(routesLayer.pipe(Layer.provide(Layer.succeedContext(stores))), {
          disableListenLog: true,
        }).pipe(
          Layer.provideMerge(NodeHttpServer.layerTest),
          Layer.provide(Layer.mergeAll(auth, workflows)),
        ),
      );
      const server = Context.get(services, HttpServer.HttpServer);
      const origin = HttpServer.formatAddress(server.address);
      const events: Array<{ runId: string; revision: number }> = [];
      const first = yield* Deferred.make<void>();
      const second = yield* Deferred.make<void>();
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(FetchHttpClient.layer));
      const reader = yield* client
        .get(`${origin}/api/fork/workflows/runs/${RUN}/events/stream?threadId=${THREAD}`)
        .pipe(
          Effect.flatMap((response) =>
            response.stream.pipe(
              Stream.decodeText,
              Stream.runForEach((chunk) =>
                Effect.gen(function* () {
                  for (const line of chunk.split("\n")) {
                    if (!line.startsWith("data: ")) continue;
                    events.push(JSON.parse(line.slice(6)) as { runId: string; revision: number });
                    yield* Deferred.succeed(events.length === 1 ? first : second, undefined);
                  }
                }),
              ),
            ),
          ),
          Effect.forkChild({ startImmediately: true }),
        );
      yield* Deferred.await(first);
      expect(runSubscriberCount(RUN)).toBe(1);
      yield* store.appendLog(RUN, { n: 1, text: "hello", phase: null });
      yield* Deferred.await(second);
      expect(events[1]!.revision).toBeGreaterThan(events[0]!.revision);
      expect(events[1]!.runId).toBe(RUN);
      // Interrupting the request aborts the connection, as a closed browser tab would.
      yield* Fiber.interrupt(reader);
      yield* Deferred.await(closed);
      expect(runSubscriberCount(RUN)).toBe(0);
    }),
  ),
);
