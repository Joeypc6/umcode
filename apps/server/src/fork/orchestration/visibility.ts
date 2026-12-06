import * as Context from "effect/Context";
import * as Fiber from "effect/Fiber";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { memberCanDelegate } from "./agentPolicy.ts";
import { activeBindingOf, membershipOf, rootModeOf } from "./membershipCache.ts";

const scopeNow = () => {
  const fiber = Fiber.getCurrent();
  return fiber && Context.getOrUndefined(fiber.context, McpInvocationContext.McpInvocationContext);
};

/** Discovery only; handlers still refuse non-members. No scope means no request fiber, as upstream's rule. */
export const orchestrationMembersOnly = (): boolean => {
  const scope = scopeNow();
  if (scope === undefined) return true;
  if (scope.thread === undefined) return false;
  return membershipOf(scope.thread.threadId) !== undefined;
};

export const canStartScripts = (
  membership: { readonly rootThreadId: string; readonly depth: number; readonly kind: string },
  mode: { readonly scriptsForLeads: boolean; readonly maxDepth: number } | undefined,
): boolean =>
  membership.kind === "root" ||
  (mode !== undefined && mode.scriptsForLeads && membership.depth < mode.maxDepth);

export const orchestrationScriptCallers = (): boolean => {
  const scope = scopeNow();
  if (scope === undefined) return true;
  if (scope.thread === undefined) return false;
  const membership = membershipOf(scope.thread.threadId);
  return (
    membership !== undefined &&
    memberCanDelegate(membership) &&
    canStartScripts(membership, rootModeOf(membership.rootThreadId))
  );
};

export const achatBoundRoots = (): boolean => {
  const scope = scopeNow();
  if (scope === undefined) return true;
  if (scope.thread === undefined) return false;
  const membership = membershipOf(scope.thread.threadId);
  return membership?.kind === "root" && activeBindingOf(membership.rootThreadId) !== undefined;
};

export const forkThreadOnlyPredicates: ReadonlyArray<() => boolean> = [
  orchestrationMembersOnly,
  orchestrationScriptCallers,
  achatBoundRoots,
];

export const refusalText = (tool: string): string =>
  `${tool} works only in Umcode Orchestration Mode threads. The owner switches a thread to orchestration from its sidebar menu.`;
