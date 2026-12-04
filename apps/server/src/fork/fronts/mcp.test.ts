import { expect, it } from "@effect/vitest";
import { EnvironmentId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { AiError } from "effect/ai";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { FrontsToolkit, handlersLayer, slugFromTitle } from "./mcp.ts";
import { OrchStore } from "../orchestration/store.ts";
import * as OrchTestkit from "../orchestration/testkit.ts";
import * as Store from "./store.ts";

const threadId = ThreadId.make("thread:fronts");

const subagent = (over: Record<string, unknown>) =>
  ({ origin: "app_owned", status: "running", completedAt: null, ...over }) as never;

const scopeWith = (client: McpInvocationContext.McpClientCaller | undefined) =>
  Layer.succeed(McpInvocationContext.McpInvocationContext, {
    environmentId: EnvironmentId.make("environment:fronts"),
    requestNamespace: "provider:fronts",
    thread: {
      threadId,
      providerSessionId: "provider:fronts",
      providerInstanceId: ProviderInstanceId.make("codex"),
    },
    client,
    capabilities: new Set(["orchestration" as const]),
    issuedAt: 0,
  });

const threadsLayer = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadShell: () =>
    Effect.succeed({
      ...liveThreadShell(threadId),
      pullRequests: [{ watch: {} }, {}] as never,
    }),
  getThreadRecords: () =>
    Effect.succeed({
      subagents: [
        subagent({}),
        subagent({ status: "waiting" }),
        subagent({ status: "completed" }),
        subagent({ completedAt: {} }),
        subagent({ origin: "provider_native" }),
      ],
    } as never),
});

type Provided =
  | Store.FrontsStore
  | OrchStore
  | McpInvocationContext.McpInvocationContext
  | ThreadManagement.ThreadManagementService;

type Reply = Record<string, any>;

const run = (
  client: McpInvocationContext.McpClientCaller | undefined,
  body: (
    call: (params: Record<string, unknown>) => Effect.Effect<Reply, AiError.AiError, Provided>,
  ) => Effect.Effect<void, AiError.AiError, Provided>,
) =>
  Effect.gen(function* () {
    const toolkit = yield* FrontsToolkit;
    const call = (params: Record<string, unknown>) =>
      toolkit.handle("t3_fronts", params as never).pipe(
        Stream.unwrap,
        Stream.runCollect,
        Effect.map((parts) => parts.at(-1)?.result as Reply),
      );
    yield* body(call);
  }).pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(handlersLayer).pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            scopeWith(client),
            threadsLayer,
            Store.layerMemory,
            OrchTestkit.layerWithRoots([threadId]),
          ),
        ),
      ),
    ),
  );

const parked = {
  action: "upsert",
  title: "Bench rerun after #1331",
  state: "parked",
  why: "needs the new build",
  unparkCondition: "#1331 merged",
};

it.effect("upserts, lists, retires and accepts the remove alias", () =>
  run(undefined, (call) =>
    Effect.gen(function* () {
      const created = yield* call(parked);
      expect(created.changed).toMatchObject({ id: "bench-rerun-after-1331", revision: 1 });
      expect(created.open).toEqual({
        total: 4,
        runningDelegates: 2,
        watchedPullRequests: 1,
        parked: 1,
        needsOwner: 0,
      });
      const updated = yield* call({
        ...parked,
        state: "needs_owner",
        id: "bench-rerun-after-1331",
      });
      expect(updated.changed).toMatchObject({ revision: 2, state: "needs_owner" });
      expect((yield* call({ action: "list" })).items).toHaveLength(1);
      const retired = yield* call({
        action: "retire",
        id: "bench-rerun-after-1331",
        reason: "done",
      });
      expect(retired.items).toEqual([]);
      yield* call({ ...parked, id: "again" });
      const removed = yield* call({ action: "remove", id: "again" });
      expect(removed.open.parked).toBe(0);
    }),
  ),
);

it.effect("refuses incomplete upserts, unknown ids and the 51st open front", () =>
  run(undefined, (call) =>
    Effect.gen(function* () {
      expect(yield* call({ action: "upsert", title: "Only a title" })).toMatchObject({
        code: "invalid_request",
        message: "upsert needs title, state, why and unparkCondition.",
      });
      expect(yield* call({ action: "retire", id: "missing" })).toMatchObject({
        code: "invalid_request",
        message: 'No open front "missing".',
      });
      expect(yield* call({ action: "retire" })).toMatchObject({ code: "invalid_request" });
      for (let index = 0; index < 50; index++) yield* call({ ...parked, id: `f${index}` });
      expect(yield* call({ ...parked, id: "one-too-many" })).toMatchObject({
        code: "invalid_request",
        message: "This thread already has 50 open fronts; retire one first.",
      });
    }),
  ),
);

it.effect("lets a read-only client list but not write", () =>
  run({ sessionId: "s", label: "reader", access: "read-only" }, (call) =>
    Effect.gen(function* () {
      expect((yield* call({ action: "list" })).items).toEqual([]);
      expect(yield* call(parked)).toMatchObject({ code: "capability_denied" });
    }),
  ),
);

it("derives slugs that match the id pattern", () => {
  expect(slugFromTitle("Bench rerun after #1331")).toBe("bench-rerun-after-1331");
  expect(slugFromTitle("???")).toBe("front");
  expect(slugFromTitle("x".repeat(80))).toHaveLength(48);
});
