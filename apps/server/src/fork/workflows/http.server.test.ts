import * as NodePlatformCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import { HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ServerHttp from "../../http.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { routeLayer } from "./http.ts";
import * as Store from "./store.ts";

const THREAD = "thread-server";
const RUN = "run-server";
const PORT = 13_774;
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
).pipe(Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "wf-server-" })));

const layerAuth = EnvironmentAuth.layer.pipe(
  Layer.provide(ManagedPolicy.layerTest()),
  Layer.provideMerge(SqlitePersistence.layerMemory),
  Layer.provide(ServerSecretStore.layer),
  Layer.provide(ServerEnvironment.layerIdentity),
  Layer.provide(layerConfig),
);

const cancelled: Array<string> = [];

const layerWorkflows = Layer.mock(Workflows.Workflows)({
  get: () =>
    Effect.succeed({
      run: { status: "running", detail: null, result: null, endedAt: null },
      steps: [],
      references: [],
    } as never),
  cancel: (runId) => Effect.sync(() => void cancelled.push(runId)),
});

const setup = Effect.gen(function* () {
  cancelled.length = 0;
  const context = yield* Layer.build(
    Layer.mergeAll(layerAuth, layerWorkflows).pipe(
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
  const store = yield* Layer.build(Store.layerFile(`${stateDir}/fork/workflows.sqlite`));
  const seeded = yield* Effect.service(Store.WorkflowsJobStore).pipe(Effect.provideContext(store));
  yield* seeded.admit({
    startKey: `script:${RUN}`,
    hostVersion: 1,
    callerThreadId: THREAD,
    projectId: "project-a",
    payloadJson: JSON.stringify({ meta: { name: "review" } }),
  });
  yield* seeded.started(`script:${RUN}`, RUN);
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
  return { send };
});

const stop = JSON.stringify({ threadId: THREAD });
const json = { "content-type": "application/json" };
const STOP = `/api/fork/workflows/runs/${RUN}/stop`;

const run = <A, E>(body: Effect.Effect<A, E, FileSystem.FileSystem | Scope.Scope>) =>
  Effect.scoped(body).pipe(
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodePlatformCrypto.layer)),
  );

it.live("rejects a cookie stop from another origin and accepts the app origin", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const foreign = yield* send(STOP, {
        method: "POST",
        origin: "http://localhost:3000",
        headers: { ...json, "sec-fetch-site": "same-site" },
        body: stop,
      });
      expect(foreign.status).toBe(401);
      expect(cancelled).toEqual([]);
      const own = yield* send(STOP, {
        method: "POST",
        origin: APP_ORIGIN,
        headers: json,
        body: stop,
      });
      expect(own.status).toBe(200);
      expect(cancelled).toEqual([RUN]);
    }),
  ),
);

it.live("rejects a cookie read from another origin", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const foreign = yield* send(`/api/fork/workflows/runs/${RUN}/events?threadId=${THREAD}`, {
        origin: "http://localhost:3000",
        headers: { "sec-fetch-site": "same-site" },
      });
      expect(foreign.status).toBe(401);
      const own = yield* send(`/api/fork/workflows/runs/${RUN}/events?threadId=${THREAD}`, {
        origin: APP_ORIGIN,
      });
      expect(own.status).toBe(200);
    }),
  ),
);

it.live("refuses a non-JSON stop and caps declared and chunked bodies at 16 KiB", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const text = yield* send(STOP, {
        method: "POST",
        origin: APP_ORIGIN,
        headers: { "content-type": "text/plain" },
        body: stop,
      });
      expect(text.status).toBe(415);
      const body = JSON.stringify({ threadId: THREAD, pad: "x".repeat(17 * 1024) });
      const declared = yield* send(STOP, {
        method: "POST",
        origin: APP_ORIGIN,
        headers: { ...json, "content-length": String(body.length) },
        body,
      });
      expect(declared.status).toBe(413);
      const chunked = yield* send(STOP, {
        method: "POST",
        origin: APP_ORIGIN,
        headers: json,
        body: new Blob([body]).stream(),
        duplex: "half",
      } as RequestInit & { readonly origin: string });
      expect(chunked.status).toBe(413);
      expect(cancelled).toEqual([]);
    }),
  ),
);

it.live("answers the credentialed JSON preflight only for the app origin", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const preflight = (origin: string) =>
        send(STOP, {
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
      const evil = yield* preflight("https://evil.example");
      expect(evil.headers.get("access-control-allow-origin")).toBeNull();
    }),
  ),
);
