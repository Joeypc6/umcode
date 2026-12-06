import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import { IntraTreeSendGuard } from "../../orchestration-v2/IntraTreeSendGuard.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { resolveMembership } from "./membership.ts";
import { OrchStore } from "./store.ts";

const isFailure = Schema.is(OrchestratorMcpFailure);

export const refuseIntraTreeSend = Effect.fn("OrchSendGuard.refuse")(function* (
  tool: string,
  callerThreadId: string,
  targetThreadId: string,
) {
  if (targetThreadId === callerThreadId) return;
  const caller = yield* resolveMembership(callerThreadId);
  if (caller === null) return;
  const target = yield* resolveMembership(targetThreadId);
  if (target === null || target.rootThreadId !== caller.rootThreadId) return;
  return yield* new OrchestratorMcpFailure({
    code: "invalid_request",
    message: `${tool} does not message agents in your own orchestration tree. Use t3_orch_send for agents below you; questions go up with t3_orch_ask_parent.`,
  });
});

export const sendGuardLayer = Layer.effect(
  IntraTreeSendGuard,
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    return {
      check: Effect.fn("OrchSendGuard.check")(function* (tool, callerThreadId, targetThreadId) {
        return yield* refuseIntraTreeSend(tool, callerThreadId, targetThreadId).pipe(
          Effect.provideService(OrchStore, store),
          Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
          Effect.mapError((error) =>
            isFailure(error)
              ? error
              : new OrchestratorMcpFailure({
                  code: "orchestration_error",
                  message: String(error.message),
                }),
          ),
        );
      }),
    };
  }),
);
