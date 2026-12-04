// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";

import { isPreExecutionFailure, TURN_BEFORE_PROMPT } from "./cooldowns.ts";

const repo = NodePath.resolve(import.meta.dirname, "../../../../../..");
const source = (path: string) => NodeFS.readFileSync(NodePath.join(repo, path), "utf8");

const before = (text: string, first: string, second: string) => {
  const a = text.indexOf(first);
  const b = text.indexOf(second, a);
  expect(a, `missing ${first}`).toBeGreaterThanOrEqual(0);
  expect(b, `missing ${second} after ${first}`).toBeGreaterThan(a);
};

const limit = { class: "usage_limit", message: "limit", code: null, retryable: false } as const;
const auth = { class: "permission_error", message: "auth", code: null, retryable: false } as const;

const DRIVERS = ["claudeAgent", "acpRegistry", "antigravity", "kiro", "fx", "codex", null];

describe("entry gate 2.0: no adapter proves its turn row is stored before the prompt leaves", () => {
  it("Claude and ACP only queue the running turn; a separate consumer stores it", () => {
    const claude = source("apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts");
    before(
      claude,
      "const emitProviderEvent = (event: ProviderAdapter.ProviderAdapterV2Event) => {",
      "return Queue.offer(events, event).pipe(Effect.asVoid);",
    );
    const acp = source("packages/provider-acp/src/server/adapter.ts");
    expect(acp).toContain(
      "const emitProviderEvent = (event: ProviderAdapter.ProviderAdapterV2Event) =>\n          Queue.offer(events, event).pipe(Effect.asVoid);",
    );
    const runs = source("apps/server/src/orchestration-v2/RunExecutionService.ts");
    before(runs, "const providerEventFiber = yield* eventSink", ".consumeProviderEvents(");
  });

  it("a failed start interrupts that consumer, so a missing turn row proves nothing", () => {
    const runs = source("apps/server/src/orchestration-v2/RunExecutionService.ts");
    before(
      runs,
      '"orchestration V2 provider turn start failed"',
      "Effect.andThen(Fiber.interrupt(providerEventFiber))",
    );
  });

  it("Codex sends turn/start before it registers the provider turn", () => {
    const codex = source("apps/server/src/orchestration-v2/Adapters/CodexAdapterV2.ts");
    before(
      codex,
      '.request("turn/start", turnStartParams)',
      "yield* registerRootTurn({\n              ...pendingTurn,",
    );
  });

  it("so every driver retries only positively identified start refusals", () => {
    expect(TURN_BEFORE_PROMPT.size).toBe(0);
    for (const driver of DRIVERS) {
      expect(isPreExecutionFailure(limit, 0, driver), String(driver)).toBe(false);
      expect(isPreExecutionFailure(auth, 0, driver), String(driver)).toBe(false);
    }
  });
});
