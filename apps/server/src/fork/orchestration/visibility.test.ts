import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { requireMember, requireScriptCaller } from "./gate.ts";
import { applyMode } from "./membership.ts";
import { deleteBoundRoot, putMember, resetForTests, setBoundRoot } from "./membershipCache.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";
import {
  achatBoundRoots,
  canStartScripts,
  forkThreadOnlyPredicates,
  orchestrationMembersOnly,
  orchestrationScriptCallers,
  refusalText,
} from "./visibility.ts";

const scopeOf = (threadId: string | undefined): McpInvocationContext.McpInvocationScope =>
  ({
    environmentId: "environment:local",
    requestNamespace: "ns",
    thread:
      threadId === undefined
        ? undefined
        : { threadId, providerSessionId: "s", providerInstanceId: "codex" },
    client:
      threadId === undefined
        ? { sessionId: "s", label: "outside", access: "full-access" }
        : undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  }) as never;

const asScope = <A>(scope: McpInvocationContext.McpInvocationScope, predicate: () => A) =>
  Effect.sync(predicate).pipe(
    Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
  );

const mode = {
  enabledAt: "x",
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: true,
  unassignedCanDelegate: false,
  quietAfterMs: 540_000,
};

const seedCache = (over: Partial<typeof mode> = {}) => {
  resetForTests();
  applyMode({
    threadId: "root",
    enabled: true,
    maxDepth: over.maxDepth ?? 3,
    maxActive: 24,
    scriptsForLeads: over.scriptsForLeads ?? true,
    unassignedCanDelegate: false,
    requireReviewedPlan: false,
    quietAfterMs: 540_000,
    source: "owner",
    revision: 1,
    enabledAt: "x",
    disabledAt: null,
    deletedAt: null,
    updatedAt: "x",
  });
  putMember("lead", {
    rootThreadId: "root",
    depth: 1,
    kind: "subagent",
    parentThreadId: "root",
    roleSlug: "lead",
  });
  putMember("edge", {
    rootThreadId: "root",
    depth: 3,
    kind: "subagent",
    parentThreadId: "lead",
    roleSlug: "lead",
  });
  putMember("worker", {
    rootThreadId: "root",
    depth: 1,
    kind: "subagent",
    parentThreadId: "root",
    roleSlug: "implementer",
  });
};

it.effect("shows members-only tools to the root and its members, and to no one else", () =>
  Effect.gen(function* () {
    seedCache();
    const seen = (id: string | undefined) => asScope(scopeOf(id), orchestrationMembersOnly);
    expect(yield* seen("root")).toBe(true);
    expect(yield* seen("lead")).toBe(true);
    expect(yield* seen("edge")).toBe(true);
    expect(yield* seen("stranger")).toBe(false);
    expect(yield* seen(undefined)).toBe(false);
  }),
);

it.effect(
  "shows the script tool to the root, and to leads below the depth cap only when allowed",
  () =>
    Effect.gen(function* () {
      const seen = (id: string) => asScope(scopeOf(id), orchestrationScriptCallers);
      seedCache();
      expect(yield* seen("root")).toBe(true);
      expect(yield* seen("lead")).toBe(true);
      expect(yield* seen("edge")).toBe(false);
      expect(yield* seen("worker")).toBe(false);
      expect(yield* seen("stranger")).toBe(false);
      seedCache({ scriptsForLeads: false });
      expect(yield* seen("root")).toBe(true);
      expect(yield* seen("lead")).toBe(false);
    }),
);

it.effect("shows the a-chat tool only to a root with an active binding", () =>
  Effect.gen(function* () {
    const seen = (id: string | undefined) => asScope(scopeOf(id), achatBoundRoots);
    seedCache();
    expect(yield* seen("root")).toBe(false);
    setBoundRoot("root", { identity: "@umcode/main", revision: 1 });
    expect(yield* seen("root")).toBe(true);
    expect(yield* seen("lead")).toBe(false);
    expect(yield* seen("edge")).toBe(false);
    expect(yield* seen("stranger")).toBe(false);
    expect(yield* seen(undefined)).toBe(false);
    setBoundRoot("stranger", { identity: "@umcode/other", revision: 1 });
    expect(yield* seen("stranger")).toBe(false);
    deleteBoundRoot("root");
    expect(yield* seen("root")).toBe(false);
  }),
);

it("follows upstream's rule when there is no request scope", () => {
  expect(orchestrationMembersOnly()).toBe(true);
  expect(orchestrationScriptCallers()).toBe(true);
  expect(achatBoundRoots()).toBe(true);
});

it("exposes exactly the three thread-only predicates", () => {
  expect(forkThreadOnlyPredicates).toEqual([
    orchestrationMembersOnly,
    orchestrationScriptCallers,
    achatBoundRoots,
  ]);
  expect(canStartScripts({ rootThreadId: "r", depth: 0, kind: "root" }, undefined)).toBe(true);
  expect(canStartScripts({ rootThreadId: "r", depth: 1, kind: "subagent" }, undefined)).toBe(false);
  expect(canStartScripts({ rootThreadId: "r", depth: 3, kind: "subagent" }, mode)).toBe(false);
});

const world = () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.add("stranger");
  return fake;
};

it.effect(
  "refuses a non-member at the handler even when a stale tool list offered the tool",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      const refused = yield* requireMember(scopeOf("stranger") as never, "t3_fronts").pipe(
        Effect.flip,
      );
      expect(refused).toMatchObject({ code: "invalid_request", message: refusalText("t3_fronts") });
      const noThread = yield* requireMember(scopeOf(undefined) as never, "t3_fronts").pipe(
        Effect.flip,
      );
      expect(noThread.message).toContain("t3_fronts");
      const allowed = yield* requireMember(scopeOf("root") as never, "t3_fronts");
      expect(allowed.membership).toMatchObject({ kind: "root", rootThreadId: "root" });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer)));
  },
);

it.effect("authoritatively admits a member whose cache entry has not arrived yet", () => {
  const fake = world();
  return Effect.gen(function* () {
    resetForTests();
    const allowed = yield* requireMember(scopeOf("lead") as never, "t3_orch_tree");
    expect(allowed.membership).toMatchObject({ kind: "subagent", depth: 1, rootThreadId: "root" });
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer)));
});

it.effect("keeps scripts to the root and, when allowed, to leads above the depth cap", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* requireScriptCaller(scopeOf("root") as never, "t3_workflow_script");
    const roleless = yield* requireScriptCaller(
      scopeOf("lead") as never,
      "t3_workflow_script",
    ).pipe(Effect.flip);
    expect(roleless.message).toContain("do not delegate");
    applyMode(
      yield* store.putMode(
        "root",
        { enabled: true, unassignedCanDelegate: true, source: "owner" },
        1,
      ),
    );
    yield* requireScriptCaller(scopeOf("lead") as never, "t3_workflow_script");
    applyMode(
      yield* store.putMode("root", { enabled: true, scriptsForLeads: false, source: "owner" }, 2),
    );
    const refused = yield* requireScriptCaller(scopeOf("lead") as never, "t3_workflow_script").pipe(
      Effect.flip,
    );
    expect(refused.message).toContain("not available at this depth");
    yield* requireScriptCaller(scopeOf("root") as never, "t3_workflow_script");
    const outsider = yield* requireScriptCaller(
      scopeOf("stranger") as never,
      "t3_workflow_script",
    ).pipe(Effect.flip);
    expect(outsider.message).toBe(refusalText("t3_workflow_script"));
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer)));
});
