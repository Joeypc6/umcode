// @effect-diagnostics globalDate:off
import { describe, expect, it } from "@effect/vitest";

import { fakeProvider } from "../testkit.ts";
import { cooldownFromFailure, limitReasonOf, ownerCooldown } from "./cooldowns.ts";

const NOW = Date.parse("2026-12-04T12:00:00.000Z");
const at = (ms: number) => new Date(ms).toISOString();
const MINUTE = 60_000;

const failure = (over: Record<string, unknown>) =>
  ({ class: "provider_error", message: "boom", code: null, retryable: true, ...over }) as never;

const claude = fakeProvider({ instanceId: "claudeAgent", models: ["claude-opus"] });

describe("limitReasonOf", () => {
  it("reads usage limits, retryable rate limits and capacity errors only", () => {
    expect(limitReasonOf(failure({ class: "usage_limit", retryable: false }))).toBe("usage_limit");
    expect(limitReasonOf(failure({ message: "429 Too Many Requests" }))).toBe("rate_limit");
    expect(limitReasonOf(failure({ code: "rate_limit_exceeded" }))).toBe("rate_limit");
    expect(limitReasonOf(failure({ message: "Overloaded" }))).toBe("capacity");
    expect(limitReasonOf(failure({ message: "429", retryable: false }))).toBeUndefined();
    expect(limitReasonOf(failure({ message: "syntax error" }))).toBeUndefined();
    expect(limitReasonOf(failure({ class: "permission_error" }))).toBeUndefined();
  });
});

describe("cooldownFromFailure", () => {
  const base = {
    providerInstanceId: "claudeAgent",
    model: "claude-opus",
    provider: claude,
    sourceThreadId: "thread-a",
    now: NOW,
  };

  it("cools a rate limit for five minutes on the canonical model", () => {
    expect(cooldownFromFailure({ ...base, failure: failure({ message: "429" }) })).toEqual({
      providerInstanceId: "claudeAgent",
      model: "claude-opus",
      reason: "rate_limit",
      sourceThreadId: "thread-a",
      detail: "429",
      startedAt: at(NOW),
      untilAt: at(NOW + 5 * MINUTE),
    });
  });

  it("cools a usage limit until its resetAt, or the exhausted window, or fifteen minutes", () => {
    const withReset = cooldownFromFailure({
      ...base,
      failure: failure({ class: "usage_limit", resetAt: at(NOW + 90 * MINUTE) }),
    });
    expect(withReset?.untilAt).toBe(at(NOW + 90 * MINUTE));
    const exhausted = fakeProvider({
      instanceId: "claudeAgent",
      models: ["claude-opus"],
      exhausted: { resetsAt: at(NOW + 40 * MINUTE) },
    });
    const fromWindow = cooldownFromFailure({
      ...base,
      provider: exhausted,
      failure: failure({ class: "usage_limit" }),
    });
    expect(fromWindow).toMatchObject({ model: "*", untilAt: at(NOW + 40 * MINUTE) });
    const scoped = fakeProvider({
      instanceId: "claudeAgent",
      models: ["claude-opus"],
      exhausted: { resetsAt: at(NOW + 40 * MINUTE), modelIds: ["claude-opus"] },
    });
    expect(
      cooldownFromFailure({ ...base, provider: scoped, failure: failure({ class: "usage_limit" }) })
        ?.model,
    ).toBe("claude-opus");
    expect(
      cooldownFromFailure({ ...base, failure: failure({ class: "usage_limit" }) })?.untilAt,
    ).toBe(at(NOW + 15 * MINUTE));
  });

  it("caps any cooldown at 24 hours and ignores non-limit failures", () => {
    const far = cooldownFromFailure({
      ...base,
      failure: failure({ class: "usage_limit", resetAt: at(NOW + 72 * 60 * MINUTE) }),
    });
    expect(far?.untilAt).toBe(at(NOW + 24 * 60 * MINUTE));
    expect(
      cooldownFromFailure({ ...base, failure: failure({ message: "nope", retryable: false }) }),
    ).toBeUndefined();
  });
});

describe("ownerCooldown", () => {
  it("takes 15 minutes, an hour, or the soonest exhausted reset, else an hour", () => {
    const input = { providerInstanceId: "claudeAgent", model: "*", provider: claude, now: NOW };
    expect(ownerCooldown({ ...input, duration: "15m" }).untilAt).toBe(at(NOW + 15 * MINUTE));
    expect(ownerCooldown({ ...input, duration: "1h" }).untilAt).toBe(at(NOW + 60 * MINUTE));
    expect(ownerCooldown({ ...input, duration: "until_reset" }).untilAt).toBe(
      at(NOW + 60 * MINUTE),
    );
    const exhausted = fakeProvider({
      instanceId: "claudeAgent",
      models: ["claude-opus"],
      exhausted: { resetsAt: at(NOW + 200 * MINUTE) },
    });
    expect(ownerCooldown({ ...input, provider: exhausted, duration: "until_reset" })).toMatchObject(
      { model: "*", reason: "owner", untilAt: at(NOW + 200 * MINUTE) },
    );
  });
});
