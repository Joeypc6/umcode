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
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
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

const layerWorkflows = Layer.mock(Workflows.Workflows)({
  get: () =>
    Effect.succeed({
      run: {
        status: "running",
        detail: null,
        result: null,
        startedAt: "2026-01-01T00:00:00.000Z",
        updatedAt: "2026-01-01T00:00:00.000Z",
        endedAt: null,
      },
      steps: [],
      references: [],
    } as never),
});

const layerThreads = Layer.mock(ThreadManagementService.ThreadManagementService)({});

const setup = Effect.gen(function* () {
  const context = yield* Layer.build(
    Layer.mergeAll(layerAuth, layerWorkflows, layerThreads).pipe(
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

const EVENTS = `/api/fork/workflows/runs/${RUN}/events?threadId=${THREAD}`;
const THREAD_RUNS = `/api/fork/workflows/threads/${THREAD}/runs`;

const run = <A, E>(body: Effect.Effect<A, E, FileSystem.FileSystem | Scope.Scope>) =>
  Effect.scoped(body).pipe(
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodePlatformCrypto.layer)),
  );

it.live("rejects a cookie read from another origin and accepts the app origin", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      for (const path of [EVENTS, THREAD_RUNS]) {
        const foreign = yield* send(path, {
          origin: "http://localhost:3000",
          headers: { "sec-fetch-site": "same-site" },
        });
        expect(foreign.status).toBe(401);
        const own = yield* send(path, { origin: APP_ORIGIN });
        expect(own.status).toBe(200);
      }
    }),
  ),
);

it.live("rejects a cookie stream from another origin before it opens", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const foreign = yield* send(`/api/fork/workflows/threads/${THREAD}/events/stream`, {
        origin: "http://localhost:3000",
        headers: { "sec-fetch-site": "same-site" },
      });
      expect(foreign.status).toBe(401);
    }),
  ),
);

it.live("answers the credentialed preflight only for the app origin", () =>
  run(
    Effect.gen(function* () {
      const { send } = yield* setup;
      const preflight = (origin: string) =>
        send(THREAD_RUNS, {
          method: "OPTIONS",
          origin,
          headers: { "access-control-request-method": "GET" },
        });
      const allowed = yield* preflight(APP_ORIGIN);
      expect(allowed.status).toBe(204);
      expect(allowed.headers.get("access-control-allow-origin")).toBe(APP_ORIGIN);
      const evil = yield* preflight("https://evil.example");
      expect(evil.headers.get("access-control-allow-origin")).toBeNull();
    }),
  ),
);
