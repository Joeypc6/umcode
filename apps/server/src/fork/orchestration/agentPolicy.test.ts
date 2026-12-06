import { expect, it } from "@effect/vitest";

import type { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { AgentPolicyService } from "../../orchestration-v2/AgentPolicy.ts";
import {
  agentPolicyOf,
  delegationRefusal,
  effectiveCanDelegate,
  layer,
  memberCanDelegate,
} from "./agentPolicy.ts";
import { putMember, putRoot, resetForTests } from "./membershipCache.ts";
import { resetRolesSnapshotForTests } from "./roles/store.ts";

const mode = (
  over: { maxDepth?: number; unassignedCanDelegate?: boolean; scripts?: boolean } = {},
) => ({
  enabledAt: "2026-01-01T00:00:00.000Z",
  maxDepth: over.maxDepth ?? 3,
  maxActive: 24,
  scriptsForLeads: over.scripts ?? true,
  unassignedCanDelegate: over.unassignedCanDelegate ?? false,
  quietAfterMs: 540_000,
});

const member = (
  depth: number,
  roleSlug: string | null,
  kind: "subagent" | "script_worker" = "subagent",
) => ({ rootThreadId: "root", depth, kind, parentThreadId: "root", roleSlug });

const seed = (over: Parameters<typeof mode>[0] = {}) => {
  resetForTests();
  resetRolesSnapshotForTests();
  putRoot("root", mode(over));
  putMember("lead", member(1, "lead"));
  putMember("implementer", member(1, "implementer"));
  putMember("plain", member(1, null));
  putMember("script", member(1, null, "script_worker"));
  putMember("edge-lead", member(3, "lead"));
  putMember("ghost", member(1, "deleted-custom-role"));
};

it("resolves the root, a lead and a worker to their policy kinds", () => {
  seed();
  expect(agentPolicyOf("root")).toMatchObject({
    kind: "root",
    depth: 0,
    maxDepth: 3,
    nativeSubagents: false,
    nativeTodos: false,
    deepMember: false,
  });
  expect(agentPolicyOf("lead")).toMatchObject({ kind: "lead", depth: 1, nativeTodos: false });
  expect(agentPolicyOf("implementer")).toMatchObject({
    kind: "worker",
    depth: 1,
    nativeTodos: true,
    nativeSubagents: false,
  });
});

it("makes a role-less member a worker unless the root lets it delegate", () => {
  seed();
  expect(agentPolicyOf("plain")?.kind).toBe("worker");
  expect(effectiveCanDelegate("plain")).toBe(false);
  seed({ unassignedCanDelegate: true });
  expect(agentPolicyOf("plain")?.kind).toBe("lead");
  expect(effectiveCanDelegate("plain")).toBe(true);
  expect(agentPolicyOf("implementer")?.kind).toBe("worker");
});

it("treats a deleted role like a role-less member", () => {
  seed();
  expect(agentPolicyOf("ghost")?.kind).toBe("worker");
  seed({ unassignedCanDelegate: true });
  expect(agentPolicyOf("ghost")?.kind).toBe("lead");
});

it("never lets a script worker or a member at the depth limit delegate", () => {
  seed({ unassignedCanDelegate: true });
  expect(agentPolicyOf("script")?.kind).toBe("worker");
  expect(agentPolicyOf("edge-lead")).toMatchObject({ kind: "worker", depth: 3 });
  expect(agentPolicyOf("edge-lead")?.deepMember).toBe(true);
  expect(
    memberCanDelegate({ rootThreadId: "root", kind: "subagent", depth: 3, roleSlug: "lead" }),
  ).toBe(false);
  expect(memberCanDelegate({ rootThreadId: "root", kind: "root", depth: 0, roleSlug: null })).toBe(
    true,
  );
});

it("gives non-members no policy and no restriction", () => {
  seed();
  expect(agentPolicyOf("stranger")).toBeNull();
  expect(effectiveCanDelegate("stranger")).toBe(true);
  expect(
    memberCanDelegate({ rootThreadId: "gone", kind: "subagent", depth: 1, roleSlug: "lead" }),
  ).toBe(false);
});

it("changes the policy key when the role or the root's script setting changes", () => {
  seed();
  const lead = agentPolicyOf("lead")!;
  seed({ scripts: false });
  expect(agentPolicyOf("lead")!.key).not.toBe(lead.key);
  expect(agentPolicyOf("lead")!.scriptsForLeads).toBe(false);
  expect(agentPolicyOf("implementer")!.key).not.toBe(lead.key);
});

it("words the refusal by role, role-less and script worker", () => {
  seed();
  expect(
    delegationRefusal({
      rootThreadId: "root",
      kind: "subagent",
      depth: 1,
      roleSlug: "implementer",
    }),
  ).toBe("Your role (implementer) does not delegate; do this work yourself.");
  expect(
    delegationRefusal({ rootThreadId: "root", kind: "subagent", depth: 1, roleSlug: null }),
  ).toContain("no role");
  expect(
    delegationRefusal({ rootThreadId: "root", kind: "script_worker", depth: 1, roleSlug: null }),
  ).toContain("Workflow workers");
});

it.effect("serves the same policies through the service layer", () =>
  Effect.gen(function* () {
    seed();
    const service = yield* AgentPolicyService;
    expect(service.forThread("lead" as ThreadId)?.kind).toBe("lead");
    expect(service.forThread("stranger" as ThreadId)).toBeNull();
  }).pipe(Effect.provide(layer)),
);
