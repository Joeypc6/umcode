import * as NodePlatformCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import { HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ServerHttp from "../../http.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import { routeLayer } from "./http.ts";
import * as Store from "./store.ts";

const THREAD = "thread:server";
const PORT = 13_773;
const APP_ORIGIN = "http://localhost:5733";
const metadata = {
  deviceType: "desktop" as const,
  os: "linux",
  browser: "Chrome",
  ipAddress: "::1",
};

const layerConfig = Layer.effect(
  ServerConfig.ServerConfig,
  Effect.map(ServerConfig.ServerConfig, (config) => ({
    ...config,
    mode: "web" as const,
    port: PORT,
    devUrl: new URL(APP_ORIGIN),
  })),
).pipe(Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "fronts-server-" })));

const layerAuth = EnvironmentAuth.layer.pipe(
  Layer.provide(ManagedPolicy.layerTest()),
  Layer.provideMerge(SqlitePersistence.layerMemory),
  Layer.provide(ServerSecretStore.layer),
  Layer.provide(ServerEnvironment.layerIdentity),
  Layer.provide(layerConfig),
);

const layerThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadShell: (id) => Effect.succeed(liveThreadShell(id as never)),
});

const setup = Effect.gen(function* () {
  const context = yield* Layer.build(
    Layer.mergeAll(layerAuth, layerThreads).pipe(
      Layer.provideMerge(layerConfig),
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodePlatformCrypto.layer)),
    ),
  );
  const auth = yield* Effect.service(EnvironmentAuth.EnvironmentAuth).pipe(
    Effect.provideContext(context),
  );
  const sessions = yield* Effect.service(SessionStore.SessionStore).pipe(
    Effect.provideContext(context),
  );
  const pairing = yield* auth.issuePairingCredential();
  const session = yield* auth.createBrowserSession(pairing.credential, metadata);
  const { stateDir } = yield* Effect.service(ServerConfig.ServerConfig).pipe(
    Effect.provideContext(context),
  );
  const fileSystem = yield* FileSystem.FileSystem;
  yield* fileSystem.makeDirectory(`${stateDir}/fork`, { recursive: true });
  const store = yield* Layer.build(Store.layerFile(`${stateDir}/fork/fronts.sqlite`));
  const seeded = yield* Effect.service(Store.FrontsStore).pipe(Effect.provideContext(store));
  yield* seeded.upsert(THREAD, {
    id: "a",
    title: "A",
    state: "parked",
    why: "w",
    unparkCondition: "c",
    ref: undefined,
  });
  const { handler, dispose } = HttpRouter.toWebHandler(
    Layer.mergeAll(routeLayer, ServerHttp.layerBrowserApiCors).pipe(
      Layer.provide(Layer.succeedContext(context)),
    ),
    { disableLogger: true },
  );
  yield* Effect.addFinalizer(() => Effect.promise(dispose));
  const cookie = `${sessions.cookieName}=${session.sessionToken}`;
  const send = (path: string, init: RequestInit & { readonly origin?: string } = {}) =>
    Effect.promise(() =>
      handler(
        new Request(`http://localhost:${PORT}${path}`, {
          ...init,
          headers: {
            host: `localhost:${PORT}`,
            cookie,
            ...(init.origin === undefined ? {} : { origin: init.origin }),
            ...(init.headers as Record<string, string> | undefined),
          },
        }),
        context,
      ),
    );
  // The legacy seed store is stale after the cutover, so assertions read through the route.
  const items = send(`/api/fork/fronts?threadId=${THREAD}`, { origin: APP_ORIGIN }).pipe(
    Effect.flatMap((response) =>
      Effect.promise(() => response.json() as Promise<{ readonly items: ReadonlyArray<unknown> }>),
    ),
    Effect.map((body) => body.items),
  );
  return { send, items };
});

const retire = (revision = 1) => JSON.stringify({ threadId: THREAD, id: "a", revision });

const json = { "content-type": "application/json" };

const run = <A, E>(body: Effect.Effect<A, E, FileSystem.FileSystem | Scope.Scope>) =>
  Effect.scoped(body).pipe(
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodePlatformCrypto.layer)),
  );

it.live("rejects a cookie POST from another origin and accepts the app origin", () =>
  run(
    Effect.gen(function* () {
      const { send, items } = yield* setup;
      const foreign = yield* send("/api/fork/fronts/retire", {
        method: "POST",
        origin: "http://localhost:3000",
        headers: { ...json, "sec-fetch-site": "same-site" },
        body: retire(),
      });
      expect(foreign.status).toBe(401);
      expect(yield* items).toHaveLength(1);
      const own = yield* send("/api/fork/fronts/retire", {
        method: "POST",
        origin: APP_ORIGIN,
        headers: json,
        body: retire(),
      });
      expect(own.status).toBe(200);
      expect(yield* items).toHaveLength(0);
    }),
  ),
);

it.live("answers the credentialed JSON preflight only for the app origin", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const preflight = (origin: string) =>
        send("/api/fork/fronts/retire", {
          method: "OPTIONS",
          origin,
          headers: {
            "access-control-request-method": "POST",
            "access-control-request-headers": "content-type",
          },
        });
      const allowed = yield* preflight(APP_ORIGIN);
      expect(allowed.status).toBe(204);
      expect(allowed.headers.get("access-control-allow-origin")).toBe(APP_ORIGIN);
      expect(allowed.headers.get("access-control-allow-credentials")).toBe("true");
      expect(allowed.headers.get("access-control-allow-methods")).toContain("POST");
      expect(allowed.headers.get("access-control-allow-methods")).toContain("PUT");
      expect(allowed.headers.get("access-control-allow-methods")).toContain("DELETE");
      expect(allowed.headers.get("access-control-allow-headers")?.toLowerCase()).toContain(
        "content-type",
      );
      const evil = yield* preflight("https://evil.example");
      // The dev middleware sets allow-credentials but never an allow-origin for a foreign origin.
      expect(evil.headers.get("access-control-allow-origin")).toBeNull();
    }),
  ),
);

it.live("refuses a non-JSON POST even from the app origin", () =>
  run(
    Effect.gen(function* () {
      const { send, items } = yield* setup;
      const response = yield* send("/api/fork/fronts/retire", {
        method: "POST",
        origin: APP_ORIGIN,
        headers: { "content-type": "text/plain" },
        body: retire(),
      });
      expect(response.status).toBe(415);
      expect(yield* items).toHaveLength(1);
    }),
  ),
);

it.live("caps declared and chunked bodies at 16 KiB", () =>
  run(
    Effect.gen(function* () {
      const { send, items } = yield* setup;
      const body = JSON.stringify({
        threadId: THREAD,
        id: "a",
        revision: 1,
        pad: "x".repeat(17 * 1024),
      });
      const declared = yield* send("/api/fork/fronts/retire", {
        method: "POST",
        origin: APP_ORIGIN,
        headers: { ...json, "content-length": String(body.length) },
        body,
      });
      expect(declared.status).toBe(413);
      const chunked = yield* send("/api/fork/fronts/retire", {
        method: "POST",
        origin: APP_ORIGIN,
        headers: json,
        body: new Blob([body]).stream(),
        duplex: "half",
      } as RequestInit & { readonly origin: string });
      expect(chunked.status).toBe(413);
      expect(yield* items).toHaveLength(1);
    }),
  ),
);

it.live("streams the current revision first over SSE", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const response = yield* send(`/api/fork/fronts/events?threadId=${THREAD}`, {
        origin: APP_ORIGIN,
      });
      expect(response.status).toBe(200);
      expect(response.headers.get("content-type")).toContain("text/event-stream");
      expect(response.headers.get("cache-control")).toBe("no-store, no-transform");
      const reader = response.body!.getReader();
      const first = yield* Effect.promise(() => reader.read());
      yield* Effect.promise(() => reader.cancel());
      expect(new TextDecoder().decode(first.value)).toBe(
        `data: {"threadId":"${THREAD}","revision":1}\n\n`,
      );
    }),
  ),
);
