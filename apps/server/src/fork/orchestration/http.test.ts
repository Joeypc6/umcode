import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as Bus from "./bus.ts";
import { putMember } from "./membershipCache.ts";
import { routesLayer } from "./http.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";

const ROOT = "thread-root";

const harness = (
  scopes: ReadonlyArray<string>,
  revoked: Deferred.Deferred<void>,
  fake: FakeWorld,
) => {
  const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
    authenticateHttpRequest: () =>
      Effect.succeed({ scopes, sessionId: "session", proofKeyThumbprint: undefined } as never),
  });
  const sessions = Layer.succeed(SessionStore.SessionStore, {
    awaitInvalidation: () => Deferred.await(revoked),
  } as never);
  return HttpRouter.serve(routesLayer, { disableListenLog: true, disableLogger: true }).pipe(
    Layer.provide(Layer.mergeAll(fake.layer, auth, sessions)),
    Layer.build,
  );
};

const world = () => {
  const fake = new FakeWorld();
  fake.add(ROOT);
  fake.add("thread-plain");
  fake.child(ROOT, "thread-kid", "task-kid");
  return fake;
};

const json = (body: unknown) => HttpBody.text(JSON.stringify(body), "application/json");

const run = <A, E>(
  fake: FakeWorld,
  body: (
    client: HttpClient.HttpClient,
    revoked: Deferred.Deferred<void>,
  ) => Effect.Effect<A, E, OrchStore>,
  scopes: ReadonlyArray<string> = [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const revoked = yield* Deferred.make<void>();
      const store = yield* Layer.build(layerWithRoots([ROOT]));
      yield* harness(scopes, revoked, fake).pipe(Effect.provide(Layer.succeedContext(store)));
      return yield* body(yield* HttpClient.HttpClient, revoked).pipe(Effect.provideContext(store));
    }).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

it.live("lists enabled roots, their members and the role catalog, never cached", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        source: "delegate",
      });
      const response = yield* client.get("/api/fork/orchestration/modes");
      expect(response.headers["cache-control"]).toBe("no-store");
      const body = (yield* response.json) as any;
      expect(body).toMatchObject({ version: 1, truncated: false });
      expect(body.roots).toEqual([
        expect.objectContaining({
          threadId: ROOT,
          maxDepth: 3,
          maxActive: 24,
          summary: { active: 1, activeScripts: 0 },
        }),
      ]);
      expect(body.members).toEqual([
        { threadId: "thread-kid", rootThreadId: ROOT, roleSlug: "reviewer" },
      ]);
      expect(body.roles.map((role: any) => role.slug)).toEqual(
        expect.arrayContaining(["implementer", "speccer", "reviewer"]),
      );
    }),
  );
});

it.live("answers one member by id, 404 for anyone else", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        source: "delegate",
      });
      const kid = (yield* (yield* client.get("/api/fork/orchestration/members/thread-kid"))
        .json) as any;
      expect(kid).toMatchObject({
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        role: { slug: "reviewer" },
      });
      const root = (yield* (yield* client.get(`/api/fork/orchestration/members/${ROOT}`))
        .json) as any;
      expect(root).toMatchObject({ kind: "root", depth: 0, role: null });
      expect((yield* client.get("/api/fork/orchestration/members/thread-plain")).status).toBe(404);
    }),
  );
});

it.live(
  "switches a top-level thread on, refuses stale writes, subagents and unknown threads",
  () => {
    const fake = world();
    return run(fake, (client) =>
      Effect.gen(function* () {
        const put = (thread: string, body: unknown, headers: Record<string, string> = {}) =>
          client.put(`/api/fork/orchestration/threads/${thread}/mode`, {
            body: json(body),
            headers,
          });
        const on = yield* put("thread-plain", { enabled: true, expectedRevision: 0, maxDepth: 2 });
        expect(on.status).toBe(200);
        expect(((yield* on.json) as any).mode).toMatchObject({
          enabled: true,
          maxDepth: 2,
          revision: 1,
          source: "owner",
        });
        const stale = yield* put("thread-plain", { enabled: false, expectedRevision: 0 });
        expect(stale.status).toBe(409);
        expect(yield* stale.json).toMatchObject({ error: "stale", currentRevision: 1 });
        expect((yield* put("thread-kid", { enabled: true, expectedRevision: 0 })).status).toBe(422);
        expect((yield* put("thread-missing", { enabled: true, expectedRevision: 0 })).status).toBe(
          404,
        );
        expect(
          (yield* put("thread-plain", { enabled: true, expectedRevision: 1, maxDepth: 9 })).status,
        ).toBe(400);
        const wrongType = yield* client.put("/api/fork/orchestration/threads/thread-plain/mode", {
          body: HttpBody.text("{}", "text/plain"),
        });
        expect(wrongType.status).toBe(415);
        const off = yield* put("thread-plain", { enabled: false, expectedRevision: 1 });
        expect(((yield* off.json) as any).mode.enabled).toBe(false);
      }),
    );
  },
);

it.live("needs the operate scope to write and the read scope to read", () => {
  const fake = world();
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const write = yield* client.put("/api/fork/orchestration/threads/thread-plain/mode", {
          body: json({ enabled: true, expectedRevision: 0 }),
        });
        expect(write.status).toBe(403);
        expect((yield* client.get("/api/fork/orchestration/modes")).status).toBe(200);
      }),
    [AuthOrchestrationReadScope],
  ).pipe(
    Effect.andThen(
      run(
        fake,
        (client) =>
          Effect.gen(function* () {
            expect((yield* client.get("/api/fork/orchestration/modes")).status).toBe(403);
          }),
        [AuthOrchestrationOperateScope],
      ),
    ),
  );
});

it.live("reads the ops tree for a root and for any member, and 404s outsiders", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        taskId: "task-kid",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        source: "delegate",
      });
      putMember("thread-kid", {
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        parentThreadId: ROOT,
      });
      const fromRoot = (yield* (yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops`))
        .json) as any;
      const fromKid = (yield* (yield* client.get("/api/fork/orchestration/threads/thread-kid/ops"))
        .json) as any;
      expect(fromRoot.mode).toMatchObject({ threadId: ROOT, enabled: true });
      expect(fromRoot.tree.map((node: any) => [node.threadId, node.depth, node.kind])).toEqual([
        [ROOT, 0, "root"],
        ["thread-kid", 1, "subagent"],
      ]);
      expect(fromRoot.tree[1]).toMatchObject({
        role: { slug: "reviewer", label: "Reviewer" },
        tokens: { total: 0, unknown: true },
        status: "working",
      });
      expect(JSON.stringify(fromRoot)).not.toContain("transcript");
      expect(fromKid.tree).toHaveLength(2);
      expect((yield* client.get("/api/fork/orchestration/threads/thread-plain/ops")).status).toBe(
        404,
      );
    }),
  );
});

const events = <E>(response: { readonly stream: Stream.Stream<Uint8Array, E> }) =>
  response.stream.pipe(
    Stream.decodeText,
    Stream.splitLines,
    Stream.filter((line) => line.startsWith("data: ")),
    Stream.map((line) => JSON.parse(line.slice("data: ".length)) as { readonly type: string }),
  );

it.live("streams mode changes after ready, and ends when the session is revoked", () => {
  const fake = world();
  return run(fake, (client, revoked) =>
    Effect.gen(function* () {
      const first = yield* Deferred.make<void>();
      const gotChanged = yield* Deferred.make<void>();
      const response = yield* client.get("/api/fork/orchestration/modes/events");
      expect(response.headers["content-type"]).toContain("text/event-stream");
      const collected = yield* events(response).pipe(
        Stream.tap((event) =>
          event.type === "changed"
            ? Deferred.succeed(gotChanged, undefined)
            : Deferred.succeed(first, undefined),
        ),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      const put = yield* client.put("/api/fork/orchestration/threads/thread-plain/mode", {
        body: json({ enabled: true, expectedRevision: 0 }),
      });
      expect(put.status).toBe(200);
      yield* Deferred.await(gotChanged);
      yield* Deferred.succeed(revoked, undefined);
      const types = (yield* Fiber.join(collected)).map((event) => event.type);
      expect(types[0]).toBe("ready");
      expect(types).toContain("changed");
    }),
  );
});

it.live("streams ops changes for the root a member belongs to", () => {
  const fake = world();
  return run(fake, (client, revoked) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      putMember("thread-kid", {
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        parentThreadId: ROOT,
      });
      const first = yield* Deferred.make<void>();
      const gotChanged = yield* Deferred.make<void>();
      const response = yield* client.get("/api/fork/orchestration/threads/thread-kid/ops/events");
      const collected = yield* events(response).pipe(
        Stream.tap((event) =>
          event.type === "changed"
            ? Deferred.succeed(gotChanged, undefined)
            : Deferred.succeed(first, undefined),
        ),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      Bus.publish({ type: "summary", rootThreadId: "another-root" });
      Bus.publish({ type: "summary", rootThreadId: ROOT });
      yield* Deferred.await(gotChanged);
      yield* Deferred.succeed(revoked, undefined);
      const seen = yield* Fiber.join(collected);
      expect(seen[0]).toMatchObject({ type: "ready" });
      const changed = seen.filter((event: any) => event.type === "changed") as Array<any>;
      expect(changed).toHaveLength(1);
      expect(changed[0].sections).toEqual(["summary"]);
    }),
  );
});

it.live("narrows the ops reply to the requested sections and refuses unknown names", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const url = `/api/fork/orchestration/threads/${ROOT}/ops`;
      const partial = (yield* (yield* client.get(`${url}?sections=mode,tree`)).json) as any;
      expect(Object.keys(partial).sort()).toEqual(["mode", "tree", "version"]);
      const summaryOnly = (yield* (yield* client.get(`${url}?sections=summary`)).json) as any;
      expect(Object.keys(summaryOnly).sort()).toEqual(["summary", "version"]);
      const full = (yield* (yield* client.get(url)).json) as any;
      expect(Object.keys(full).sort()).toEqual(["mode", "summary", "tree", "version"]);
      expect((yield* client.get(`${url}?sections=tree,bogus`)).status).toBe(400);
      expect((yield* client.get(`${url}?sections=`)).status).toBe(400);
    }),
  );
});

it.live("answers 404 for a root deleted in the projection and for its members", () => {
  const fake = new FakeWorld();
  fake.add(ROOT, { deleted: true });
  fake.child(ROOT, "thread-kid", "task-kid");
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      expect((yield* client.get(`/api/fork/orchestration/members/${ROOT}`)).status).toBe(404);
      expect((yield* client.get("/api/fork/orchestration/members/thread-kid")).status).toBe(404);
    }),
  );
});
