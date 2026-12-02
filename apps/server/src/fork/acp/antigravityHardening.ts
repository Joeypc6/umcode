import { antigravitySettleHeldTurn } from "./antigravityHeldTurnOutcome.ts";
import { makeAntigravityPromptFailure } from "./antigravityPromptFailure.ts";
import {
  makeAntigravityRegistry,
  makeTrackAntigravityRuntime,
  type AntigravityRegistry,
} from "./antigravityRuntimeRecord.ts";
import { makeGuardAntigravitySteers } from "./antigravitySteerGuard.ts";

export const makeAntigravityHardening = (
  registry: AntigravityRegistry = makeAntigravityRegistry(),
) => ({
  registry,
  trackAntigravityRuntime: makeTrackAntigravityRuntime(registry),
  guardAntigravitySteers: makeGuardAntigravitySteers(registry),
  antigravityPromptFailure: makeAntigravityPromptFailure(registry),
  antigravitySettleHeldTurn,
});

const hardening = makeAntigravityHardening();

export const trackAntigravityRuntime = hardening.trackAntigravityRuntime;
export const guardAntigravitySteers = hardening.guardAntigravitySteers;
export const antigravityPromptFailure = hardening.antigravityPromptFailure;
export { antigravitySettleHeldTurn };
