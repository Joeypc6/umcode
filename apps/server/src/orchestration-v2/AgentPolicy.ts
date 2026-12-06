import type { ThreadId } from "@t3tools/contracts";
import type { AgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import { WORKFLOW_SCRIPT_TOOL } from "../fork/workflows/wire.ts";

export type { AgentPolicy } from "@t3tools/provider-core/server/agentPolicy";

export class AgentPolicyService extends Context.Service<
  AgentPolicyService,
  { readonly forThread: (threadId: ThreadId) => AgentPolicy | null }
>()("t3/orchestration-v2/AgentPolicy/AgentPolicyService") {}

export const layer = Layer.succeed(AgentPolicyService, { forThread: () => null });

/** Resolves at layer build; a missing service or a thread outside a tree gives null. */
export const resolver = Effect.gen(function* () {
  const service = yield* Effect.serviceOption(AgentPolicyService);
  return (threadId: ThreadId): AgentPolicy | null =>
    Option.isSome(service) ? service.value.forThread(threadId) : null;
});

const DELEGATING = new Set([
  "t3_orch_delegate",
  "t3_orch_roles",
  "delegate_task",
  "orchestrator_capabilities",
  "t3_orch_plan",
  "task_cancel",
  "task_status",
  "t3_workflow_stop",
]);
const NEVER = new Set(["t3_fronts", "t3_thread_interrupt"]);
const ROOT_ONLY = new Set(["create_threads", "t3_thread_launch"]);

export const AgentToolPolicy = {
  /** One table for MCP listing, calls and tool_search; a null policy allows everything. */
  allows: (toolName: string, policy: AgentPolicy | null): boolean => {
    if (policy === null) return true;
    if (NEVER.has(toolName)) return false;
    if (DELEGATING.has(toolName)) return policy.kind !== "worker";
    if (toolName === WORKFLOW_SCRIPT_TOOL) {
      return policy.kind === "root" || (policy.kind === "lead" && policy.scriptsForLeads);
    }
    if (ROOT_ONLY.has(toolName)) return policy.kind === "root";
    if (toolName === "t3_thread_wait") return policy.kind === "worker";
    return true;
  },
};
