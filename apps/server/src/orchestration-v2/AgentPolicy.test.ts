import { makeAgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { AgentPolicyService, AgentToolPolicy, layer, resolver } from "./AgentPolicy.ts";

const policy = (kind: "root" | "lead" | "worker", scriptsForLeads = true) =>
  makeAgentPolicy({
    kind,
    depth: kind === "root" ? 0 : 1,
    maxDepth: 3,
    scriptsForLeads,
    nativeTodos: false,
  });

const root = policy("root");
const lead = policy("lead");
const worker = policy("worker");

const TABLE: ReadonlyArray<readonly [string, boolean, boolean, boolean]> = [
  ["t3_orch_delegate", true, true, false],
  ["t3_orch_roles", true, true, false],
  ["delegate_task", true, true, false],
  ["orchestrator_capabilities", true, true, false],
  ["t3_orch_plan", true, true, false],
  ["task_cancel", true, true, false],
  ["task_status", true, true, false],
  ["t3_workflow_stop", true, true, false],
  ["t3_fronts", false, false, false],
  ["t3_thread_interrupt", false, false, false],
  ["t3_thread_wait", false, false, true],
  ["create_threads", true, false, false],
  ["t3_thread_launch", true, false, false],
  ["t3_todos", true, true, true],
  ["t3_orch_tree", true, true, true],
  ["t3_orch_question", true, true, true],
  ["t3_thread_read", true, true, true],
  ["t3_thread_send", true, true, true],
  ["t3_background_wait", true, true, true],
  ["t3_achat", true, true, true],
  ["preview_open", true, true, true],
  ["tool_search", true, true, true],
];

it("follows the tool table for the root, a lead and a worker", () => {
  for (const [tool, forRoot, forLead, forWorker] of TABLE) {
    expect(AgentToolPolicy.allows(tool, root), `root ${tool}`).toBe(forRoot);
    expect(AgentToolPolicy.allows(tool, lead), `lead ${tool}`).toBe(forLead);
    expect(AgentToolPolicy.allows(tool, worker), `worker ${tool}`).toBe(forWorker);
  }
});

it("lets leads run scripts only when the root allows it", () => {
  expect(AgentToolPolicy.allows("t3_workflow_script", root)).toBe(true);
  expect(AgentToolPolicy.allows("t3_workflow_script", lead)).toBe(true);
  expect(AgentToolPolicy.allows("t3_workflow_script", policy("lead", false))).toBe(false);
  expect(AgentToolPolicy.allows("t3_workflow_script", policy("root", false))).toBe(true);
  expect(AgentToolPolicy.allows("t3_workflow_script", worker)).toBe(false);
});

it("allows every tool when there is no policy", () => {
  for (const [tool] of TABLE) expect(AgentToolPolicy.allows(tool, null)).toBe(true);
  expect(AgentToolPolicy.allows("t3_workflow_script", null)).toBe(true);
});

it.effect("resolves to null without a service and to the service's policy with one", () =>
  Effect.gen(function* () {
    const none = yield* resolver;
    expect(none("thread-1" as never)).toBeNull();
    const withDefault = yield* resolver.pipe(Effect.provide(layer));
    expect(withDefault("thread-1" as never)).toBeNull();
    const custom = yield* resolver.pipe(
      Effect.provideService(AgentPolicyService, { forThread: () => lead }),
    );
    expect(custom("thread-1" as never)).toBe(lead);
  }),
);
