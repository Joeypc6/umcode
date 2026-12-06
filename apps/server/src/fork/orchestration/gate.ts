import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { delegationRefusal, memberCanDelegate } from "./agentPolicy.ts";
import { resolveMembership } from "./membership.ts";
import { type Membership } from "./membershipCache.ts";
import { OrchStore } from "./store.ts";
import { canStartScripts, refusalText } from "./visibility.ts";

const refuse = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

/** The handler gate: authoritative, so a stale tool list never reaches a non-member's handler. */
export const requireMember = Effect.fn("OrchGate.requireMember")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  tool: string,
) {
  const caller = yield* McpInvocationContext.requireThreadScope(scope, tool);
  const membership = yield* resolveMembership(caller.thread.threadId).pipe(
    Effect.mapError(
      (error) =>
        new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
    ),
  );
  if (membership === null) return yield* refuse(refusalText(tool));
  return { ...caller, membership } as typeof caller & { readonly membership: Membership };
});

export const requireScriptCaller = Effect.fn("OrchGate.requireScriptCaller")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  tool: string,
) {
  const caller = yield* requireMember(scope, tool);
  if (!memberCanDelegate(caller.membership)) {
    return yield* refuse(delegationRefusal(caller.membership));
  }
  const store = yield* OrchStore;
  const mode = yield* store
    .getMode(caller.membership.rootThreadId)
    .pipe(
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
      ),
    );
  if (mode === null || !canStartScripts(caller.membership, mode)) {
    return yield* refuse(
      `${tool} is not available at this depth of the orchestration tree; the owner allows scripts for leads in the Ops dock.`,
    );
  }
  return caller;
});
