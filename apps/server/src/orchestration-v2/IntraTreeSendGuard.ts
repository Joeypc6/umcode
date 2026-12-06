import type { OrchestratorMcpFailure, ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

export class IntraTreeSendGuard extends Context.Service<
  IntraTreeSendGuard,
  {
    readonly check: (
      tool: string,
      callerThreadId: ThreadId,
      targetThreadId: ThreadId,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
  }
>()("t3/orchestration-v2/IntraTreeSendGuard") {}

export type SendGuardCheck = IntraTreeSendGuard["Service"]["check"];

/** Captured at handler-layer build; without the service every send is non-tree. */
export const resolveGuard = Effect.map(
  Effect.serviceOption(IntraTreeSendGuard),
  Option.match({
    onNone: () => (): Effect.Effect<void, OrchestratorMcpFailure> => Effect.void,
    onSome: (guard) => guard.check,
  }),
);
