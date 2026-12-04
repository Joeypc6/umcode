import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Fiber from "effect/Fiber";
import { HttpClient, HttpRouter, HttpServer } from "effect/http";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { routesLayer } from "./http.ts";
import { notifierLayer } from "./notify.ts";
import * as Store from "./store.ts";

const THREAD = "thread:sse";

it.live("drops the change subscriber when the client disconnects", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed(liveThreadShell(id as never)),
      });
      const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
        authenticateHttpRequest: () =>
          Effect.succeed({ scopes: [AuthOrchestrationReadScope] } as never),
      });
      const closed = yield* Deferred.make<void>();
      // Stream.ensuring runs after the stream's own finalizers, so the subscriber is gone by then.
      const watched = Layer.effect(
        Store.FrontsStore,
        Effect.map(Store.FrontsStore, (inner) =>
          Store.FrontsStore.of({
            ...inner,
            changes: (threadId) =>
              inner
                .changes(threadId)
                .pipe(Stream.ensuring(Deferred.succeed(closed, undefined).pipe(Effect.asVoid))),
          }),
        ),
      ).pipe(Layer.provideMerge(Store.layerMemory));
      const fronts = yield* Layer.build(
        notifierLayer.pipe(Layer.provideMerge(watched), Layer.provide(threads)),
      );
      const store = Context.get(fronts, Store.FrontsStore);
      const services = yield* Layer.build(
        HttpRouter.serve(routesLayer.pipe(Layer.provide(Layer.succeedContext(fronts))), {
          disableListenLog: true,
        }).pipe(
          Layer.provideMerge(NodeHttpServer.layerTest),
          Layer.provide(Layer.mergeAll(threads, auth)),
        ),
      );
      const server = Context.get(services, HttpServer.HttpServer);
      const origin = HttpServer.formatAddress(server.address);
      const first = yield* Deferred.make<void>();
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(FetchHttpClient.layer));
      const reader = yield* client.get(`${origin}/api/fork/fronts/events?threadId=${THREAD}`).pipe(
        Effect.flatMap((response) =>
          response.stream.pipe(Stream.runForEach(() => Deferred.succeed(first, undefined))),
        ),
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      expect(yield* store.subscriberCount(THREAD)).toBe(1);
      // Interrupting the request aborts the connection, as a closed browser tab would.
      yield* Fiber.interrupt(reader);
      yield* Deferred.await(closed);
      expect(yield* store.subscriberCount(THREAD)).toBe(0);
    }),
  ),
);
