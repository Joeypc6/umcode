import type { OrchestrationV2ProviderFailure, ServerProvider } from "@t3tools/contracts";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { OrchStore, type CooldownRow } from "../store.ts";
import type { CooldownDuration, CooldownReason, CooldownView } from "../wire.ts";
import { canonicalModel } from "./modelMatch.ts";
import { publishRoles } from "./store.ts";

const MINUTE = 60_000;
const CAP_MS = 24 * 60 * MINUTE;
const RATE_LIMIT = /rate.?limit|429|too many requests/i;
const CAPACITY = /overloaded|capacity|529|503|unavailable/i;

// Entry gate 2.0 (entryGate.test.ts): these adapters record the provider turn before the prompt leaves; Codex sends first.
export const TURN_BEFORE_PROMPT: ReadonlySet<string> = new Set([
  "claudeAgent",
  "acpRegistry",
  "antigravity",
  "kiro",
  "fx",
]);

type Failure = Pick<OrchestrationV2ProviderFailure, "class" | "message" | "code" | "retryable"> & {
  readonly resetAt?: string | null | undefined;
};

/** The cooldown row a failure raises: usage limits, retryable rate limits and capacity errors only. */
export const limitReasonOf = (failure: Failure): Exclude<CooldownReason, "owner"> | undefined => {
  if (failure.class === "usage_limit") return "usage_limit";
  if (failure.class !== "provider_error" || failure.retryable !== true) return undefined;
  const text = `${failure.code ?? ""} ${failure.message}`;
  if (RATE_LIMIT.test(text)) return "rate_limit";
  if (CAPACITY.test(text)) return "capacity";
  return undefined;
};

/** A failure that proves the prompt never reached the provider: a limit or auth refusal with no provider turn, on an adapter that records the turn first. */
export const isPreExecutionFailure = (
  failure: Failure,
  providerTurns: number,
  driver: string | null,
): boolean =>
  providerTurns === 0 &&
  driver !== null &&
  TURN_BEFORE_PROMPT.has(driver) &&
  (limitReasonOf(failure) !== undefined || failure.class === "permission_error");

const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

const soonestExhaustedReset = (provider: ServerProvider | undefined, now: number) => {
  const resets = (provider?.usageLimits?.windows ?? [])
    .filter((window) => (window.usedPercent ?? 0) >= 100)
    .map((window) => (window.resetsAt ? Date.parse(window.resetsAt) : Number.NaN))
    .filter((at) => Number.isFinite(at) && at > now);
  return resets.length === 0 ? undefined : Math.min(...resets);
};

export interface FailureCooldownInput {
  readonly failure: Failure;
  readonly providerInstanceId: string;
  readonly model: string;
  readonly provider: ServerProvider | undefined;
  readonly sourceThreadId: string;
  readonly now: number;
}

export const cooldownFromFailure = (input: FailureCooldownInput): CooldownRow | undefined => {
  const reason = limitReasonOf(input.failure);
  if (reason === undefined) return undefined;
  const { now, provider } = input;
  const model = provider === undefined ? input.model : canonicalModel(provider, input.model);
  let key = model;
  let until = now + 5 * MINUTE;
  if (reason === "usage_limit") {
    const window = exhaustedUsageWindow(provider, now, model);
    if (window !== undefined && window.modelIds === undefined) key = "*";
    const resetAt = input.failure.resetAt ? Date.parse(input.failure.resetAt) : Number.NaN;
    until =
      Number.isFinite(resetAt) && resetAt > now
        ? resetAt
        : (soonestExhaustedReset(provider, now) ?? now + 15 * MINUTE);
  }
  return {
    providerInstanceId: input.providerInstanceId,
    model: key,
    reason,
    sourceThreadId: input.sourceThreadId,
    detail: input.failure.message.slice(0, 300),
    startedAt: iso(now),
    untilAt: iso(Math.min(until, now + CAP_MS)),
  };
};

export const ownerCooldown = (input: {
  readonly providerInstanceId: string;
  readonly model: string;
  readonly duration: CooldownDuration;
  readonly provider: ServerProvider | undefined;
  readonly now: number;
}): CooldownRow => {
  const { now } = input;
  const until =
    input.duration === "15m"
      ? now + 15 * MINUTE
      : input.duration === "1h"
        ? now + 60 * MINUTE
        : (soonestExhaustedReset(input.provider, now) ?? now + 60 * MINUTE);
  return {
    providerInstanceId: input.providerInstanceId,
    model:
      input.model === "*" || input.provider === undefined
        ? input.model
        : canonicalModel(input.provider, input.model),
    reason: "owner",
    sourceThreadId: null,
    detail: null,
    startedAt: iso(now),
    untilAt: iso(Math.min(until, now + CAP_MS)),
  };
};

export const cooldownView = (row: CooldownRow): CooldownView => ({
  providerInstanceId: row.providerInstanceId,
  model: row.model,
  reason: row.reason,
  sourceThreadId: row.sourceThreadId,
  detail: row.detail,
  startedAt: row.startedAt,
  until: row.untilAt,
});

export const putCooldown = Effect.fn("OrchCooldowns.put")(function* (row: CooldownRow) {
  const store = yield* OrchStore;
  const saved = yield* store.putCooldown(row);
  publishRoles();
  return saved;
});

export const clearCooldown = Effect.fn("OrchCooldowns.clear")(function* (
  providerInstanceId: string,
  model: string,
) {
  const store = yield* OrchStore;
  const deleted = yield* store.deleteCooldown(providerInstanceId, model);
  if (deleted) publishRoles();
  return deleted;
});
