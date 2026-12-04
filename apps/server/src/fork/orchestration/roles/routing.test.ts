import { expect, it } from "@effect/vitest";
import {
  OrchestratorMcpFailure,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import type * as McpInvocationContext from "../../../mcp/McpInvocationContext.ts";
import { delegateRouted, failoverClientRequestId, forkDelegate } from "../delegate.ts";
import { OrchStore } from "../store.ts";
import { FakeRouting, FakeWorld, fakeProvider, layerWithRoots } from "../testkit.ts";
import { resetLiveRolesForTests } from "./cache.ts";
import { resetRolesSnapshotForTests, saveRole } from "./store.ts";

const scope = {
  environmentId: "environment:local",
  requestNamespace: "ns",
  thread: { threadId: "root", providerSessionId: "s", providerInstanceId: "codex" },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
} as unknown as McpInvocationContext.McpInvocationScope;

const resultOf = (taskId: string, childThreadId: string) =>
  ({
    taskId,
    childThreadId,
    childRunId: null,
    childNodeId: taskId,
    status: "running",
    workState: "working",
  }) as unknown as OrchestratorMcpDelegateTaskResult;

const effort = {
  id: "effort",
  label: "Effort",
  type: "select",
  role: "reasoning",
  options: [
    { id: "low", label: "Low" },
    { id: "high", label: "High" },
  ],
} as const;
const mode = {
  id: "agent_mode",
  label: "Mode",
  type: "select",
  role: "mode",
  options: [{ id: "yolo", label: "Yolo" }],
} as const;

const claude = fakeProvider({
  instanceId: "claudeAgent",
  models: [{ slug: "claude-opus", capabilities: { optionDescriptors: [effort, mode] } }],
  exhausted: { resetsAt: "2099-01-01T00:00:00.000Z" },
});
const freshClaude = fakeProvider({
  instanceId: "claudeAgent",
  models: [{ slug: "claude-opus", capabilities: { optionDescriptors: [effort, mode] } }],
});
const codex = fakeProvider({
  instanceId: "codex",
  driver: "codex",
  models: [{ slug: "gpt-5", capabilities: { optionDescriptors: [effort] } }],
});

const opus = { providerInstanceId: "claudeAgent", model: "claude-opus" };
const gpt = { providerInstanceId: "codex", model: "gpt-5" };

const harness = (
  providers: ReadonlyArray<ReturnType<typeof fakeProvider>>,
  rootMode: "full-access" | "approval-required" = "full-access",
) => {
  const world = new FakeWorld();
  world.add("root", { runtimeMode: rootMode });
  const routing = new FakeRouting(providers);
  return {
    world,
    routing,
    layer: Layer.mergeAll(layerWithRoots(["root"]), world.layer, routing.layer()),
  };
};

const setup = (chain: ReadonlyArray<object>) =>
  Effect.gen(function* () {
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    if (chain.length > 0)
      yield* saveRole("reviewer", { chain: chain as never, expectedRevision: 1 });
  });

const routeOfMember = (childThreadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = yield* store.getMember(childThreadId);
    return row?.routeJson === null || row === null ? null : JSON.parse(row.routeJson);
  });

it.effect(
  "routes delegate_task's role to fallback 1 past an exhausted primary and records the route",
  () => {
    const { layer } = harness([claude, codex]);
    return Effect.gen(function* () {
      yield* setup([opus, { ...gpt, options: [{ id: "effort", value: "high" }] }]);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const result = yield* forkDelegate(
        scope,
        { task: "Review it", role: "review" } as never,
        (next) => {
          seen.push(next);
          return Effect.succeed(resultOf("task-1", "child-1"));
        },
      );
      expect(result.taskId).toBe("task-1");
      expect(seen[0]!.target).toEqual({
        providerInstanceId: "codex",
        model: "gpt-5",
        options: [{ id: "effort", value: "high" }],
      });
      expect(seen[0]!.role).toBe("review");
      expect(yield* routeOfMember("child-1")).toMatchObject({
        roleSlug: "reviewer",
        via: "reviewer",
        entryIndex: 1,
        target: { providerInstanceId: "codex", model: "gpt-5", effort: "high" },
        skipped: [{ reason: "usage_exhausted", until: "2099-01-01T00:00:00.000Z" }],
      });
    }).pipe(Effect.provide(layer));
  },
);

it.effect("keeps an explicit target and an unconfigured role as the caller sent them", () => {
  const { layer } = harness([freshClaude, codex]);
  return Effect.gen(function* () {
    yield* setup([]);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const run = (taskId: string) => (next: OrchestratorMcpDelegateTaskInput) => {
      seen.push(next);
      return Effect.succeed(resultOf(taskId, `child-${taskId}`));
    };
    const unconfigured = yield* delegateRouted(scope, { task: "Review it" } as never, run("u"), {
      roleSlug: "reviewer",
    });
    expect(unconfigured.route).toEqual({
      roleSlug: "reviewer",
      via: "unconfigured",
      entryIndex: -1,
      target: null,
      skipped: [],
    });
    expect(seen[0]!.target).toBeUndefined();
    expect(yield* routeOfMember("child-u")).toMatchObject({ via: "unconfigured" });
    expect(yield* (yield* OrchStore).getMember("child-u")).toMatchObject({
      roleSlug: "reviewer",
      roleSource: "orch_delegate",
    });
    yield* saveRole("reviewer", { chain: [opus], expectedRevision: 1 });
    const explicit = yield* delegateRouted(
      scope,
      { task: "Review it", role: "review", target: { model: "gpt-5" } } as never,
      run("e"),
    );
    expect(explicit.route).toMatchObject({ via: "explicit", target: null });
    expect(seen[1]!.target).toEqual({ model: "gpt-5" });
  }).pipe(Effect.provide(layer));
});

it.effect(
  "drops an entry's agent-mode pick for a narrower caller and merges the caller's options",
  () => {
    const { layer } = harness([freshClaude, codex], "approval-required");
    return Effect.gen(function* () {
      yield* setup([
        {
          ...opus,
          options: [
            { id: "agent_mode", value: "yolo" },
            { id: "effort", value: "low" },
          ],
        },
      ]);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      yield* forkDelegate(
        scope,
        {
          task: "Review it",
          role: "review",
          target: { options: [{ id: "effort", value: "high" }] },
        } as never,
        (next) => {
          seen.push(next);
          return Effect.succeed(resultOf("task-1", "child-1"));
        },
      );
      expect(seen[0]!.target).toEqual({
        providerInstanceId: "claudeAgent",
        model: "claude-opus",
        options: [{ id: "effort", value: "high" }],
      });
    }).pipe(Effect.provide(layer));
  },
);

it.effect(
  "fails over once on a start refusal and a replay attaches to the dispatched fallback",
  () => {
    const { layer } = harness([freshClaude, codex]);
    return Effect.gen(function* () {
      yield* setup([opus, gpt]);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const run = (next: OrchestratorMcpDelegateTaskInput) => {
        seen.push(next);
        return next.target?.providerInstanceId === "claudeAgent"
          ? Effect.fail(
              new OrchestratorMcpFailure({
                code: "provider_unavailable",
                message: "Claude is down",
              }),
            )
          : Effect.succeed(resultOf("task-fb", "child-fb"));
      };
      const request = { task: "Review it", clientRequestId: "req-1" } as never;
      const first = yield* delegateRouted(scope, request, run, { roleSlug: "reviewer" });
      expect(first.result.taskId).toBe("task-fb");
      expect(seen.map((next) => [next.target?.providerInstanceId, next.clientRequestId])).toEqual([
        ["claudeAgent", "req-1"],
        ["codex", failoverClientRequestId("command:mcp:ns:delegate-task:req-1", 1)],
      ]);
      expect(first.route).toMatchObject({
        entryIndex: 1,
        skipped: [{ reason: "start_refused", detail: "Claude is down" }],
      });
      const store = yield* OrchStore;
      const live = (yield* store.liveReservations("root")).filter(
        (row) => row.state !== "released",
      );
      expect(live).toHaveLength(1);
      expect(live[0]).toMatchObject({ childThreadId: "child-fb" });

      const replay = yield* delegateRouted(scope, request, run, { roleSlug: "reviewer" });
      expect(replay.result.taskId).toBe("task-fb");
      expect(seen).toHaveLength(3);
      expect(seen[2]).toMatchObject({
        target: { providerInstanceId: "codex" },
        clientRequestId: seen[1]!.clientRequestId,
      });
      expect(replay.route?.entryIndex).toBe(1);
    }).pipe(Effect.provide(layer));
  },
);

it.effect("refuses with every skip reason when no entry is usable", () => {
  const { layer, routing } = harness([claude]);
  routing.capable = [];
  return Effect.gen(function* () {
    yield* setup([opus, gpt]);
    const failure = yield* Effect.flip(
      forkDelegate(scope, { task: "Review it", role: "review" } as never, () =>
        Effect.succeed(resultOf("never", "never")),
      ),
    );
    expect(failure).toMatchObject({ code: "invalid_request" });
    expect(failure.message).toContain("No usable target for role reviewer");
    expect(failure.message).toContain("claudeAgent/claude-opus → not_orchestration_capable");
    expect(failure.message).toContain("codex/gpt-5 → instance_missing");
    const store = yield* OrchStore;
    expect(yield* store.activeCount("root")).toBe(0);
  }).pipe(Effect.provide(layer));
});
