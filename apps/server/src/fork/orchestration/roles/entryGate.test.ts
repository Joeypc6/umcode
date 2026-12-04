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

describe("entry gate 2.0: a provider turn row exists before the prompt leaves", () => {
  it("Claude announces the running provider turn, then offers the user message", () => {
    const claude = source("apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts");
    const attach = claude.indexOf("// An init that arrived before this turn attached");
    before(claude.slice(attach), 'type: "provider_turn.updated"', "const offerUserMessage =");
    expect(claude.slice(attach)).toContain(
      "yield* attachTurn;\n              yield* offerUserMessage;",
    );
    expect(isPreExecutionFailure(limit, 0, "claudeAgent")).toBe(true);
  });

  it("ACP emits the running provider turn before runtime.prompt, for every ACP-built driver", () => {
    const acp = source("packages/provider-acp/src/server/adapter.ts");
    before(
      acp,
      'type: "provider_turn.updated",\n              driver,\n              threadId: turnInput.threadId,\n              providerTurn: runningTurn,',
      "runtime.prompt({ prompt: promptParts!.prompt }, promptOptions)",
    );
    for (const path of [
      "apps/server/src/orchestration-v2/Adapters/AntigravityAdapterV2.ts",
      "packages/provider-acp-registry/src/server/adapter.ts",
      "packages/provider-kiro/src/server/adapter.ts",
      "packages/provider-fx/src/server/adapter.ts",
    ]) {
      expect(source(path), path).toContain("makeAcpAdapterV2");
    }
    for (const driver of ["acpRegistry", "antigravity", "kiro", "fx"]) {
      expect(isPreExecutionFailure(limit, 0, driver), driver).toBe(true);
    }
  });

  it("Codex sends turn/start before it registers the provider turn, so it retries only start refusals", () => {
    const codex = source("apps/server/src/orchestration-v2/Adapters/CodexAdapterV2.ts");
    before(
      codex,
      '.request("turn/start", turnStartParams)',
      "yield* registerRootTurn({\n              ...pendingTurn,",
    );
    expect(TURN_BEFORE_PROMPT.has("codex")).toBe(false);
    expect(isPreExecutionFailure(limit, 0, "codex")).toBe(false);
    expect(isPreExecutionFailure(limit, 1, "claudeAgent")).toBe(false);
    expect(isPreExecutionFailure(limit, 0, null)).toBe(false);
  });
});
