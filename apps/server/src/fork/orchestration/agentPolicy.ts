import { makeAgentPolicy, type AgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import * as Layer from "effect/Layer";

import { AgentPolicyService } from "../../orchestration-v2/AgentPolicy.ts";
import { membershipOf, rootModeOf, type Membership } from "./membershipCache.ts";
import { roleRow } from "./roles/store.ts";

export interface DelegationSubject {
  readonly rootThreadId: string;
  readonly kind: Membership["kind"];
  readonly depth: number;
  readonly roleSlug: string | null;
}

/** Roles that no longer exist fall back to the role-less rule. */
export const memberCanDelegate = (subject: DelegationSubject): boolean => {
  if (subject.kind === "root") return true;
  if (subject.kind === "script_worker") return false;
  const mode = rootModeOf(subject.rootThreadId);
  if (mode === undefined || subject.depth >= mode.maxDepth) return false;
  const role = roleRow(subject.roleSlug);
  return role === undefined ? mode.unassignedCanDelegate : role.canDelegate;
};

export const delegationRefusal = (subject: DelegationSubject): string =>
  subject.kind === "script_worker"
    ? "Workflow workers do not delegate; do this work yourself."
    : subject.roleSlug !== null && roleRow(subject.roleSlug) !== undefined
      ? `Your role (${subject.roleSlug}) does not delegate; do this work yourself.`
      : "You have no role, and role-less agents do not delegate in this tree; do this work yourself.";

/** Threads outside a tree are never restricted. */
export const effectiveCanDelegate = (threadId: string): boolean => {
  const member = membershipOf(threadId);
  return member === undefined ? true : memberCanDelegate(member);
};

export const agentPolicyOf = (threadId: string): AgentPolicy | null => {
  const member = membershipOf(threadId);
  if (member === undefined) return null;
  const mode = rootModeOf(member.rootThreadId);
  if (mode === undefined) return null;
  const kind = member.kind === "root" ? "root" : memberCanDelegate(member) ? "lead" : "worker";
  return makeAgentPolicy({
    kind,
    depth: member.depth,
    maxDepth: mode.maxDepth,
    scriptsForLeads: mode.scriptsForLeads,
    nativeTodos: kind === "worker",
  });
};

export const layer = Layer.succeed(AgentPolicyService, {
  forThread: (threadId) => agentPolicyOf(threadId),
});
