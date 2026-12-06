import * as NodeAssert from "node:assert/strict";

import { T3_CODE_DEVICE_TOOL_INSTRUCTIONS } from "@t3tools/provider-core/server/orchestrationInstructions";
import { makeAgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import { describe, it } from "vite-plus/test";

import {
  buildCodexAdditionalContext,
  CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES,
} from "./CodexDeveloperInstructions.ts";

describe("buildCodexAdditionalContext", () => {
  describe.each([
    { model: "custom-model", modelName: "Custom 🦊 Model", reasoningEffort: "xhigh" },
  ])("with runtime $model", (runtime) => {
    it.each([undefined, { browser: true, device: true }])(
      "keeps every entry within Codex's per-entry cap with tools %j",
      (availability) => {
        const context = buildCodexAdditionalContext(runtime, availability);

        for (const [key, entry] of Object.entries(context)) {
          // Codex counts ceil(UTF-8 bytes / 4) tokens, excluding keys and wrappers.
          const bytes = Buffer.byteLength(entry.value, "utf8");
          const limit = CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES;
          NodeAssert.ok(
            bytes <= limit,
            `${key}: ${bytes} UTF-8 bytes exceeds Codex's ${limit}-byte per-entry cap by ${bytes - limit} bytes; split the instructions into separate entries to avoid silent truncation`,
          );
        }
      },
    );
  });
});

describe("Codex runtime context", () => {
  it("flattens multiline metadata into single-line runtime info", () => {
    const instructions = runtimeInstructions({
      model: "gpt\n5.3\ncodex",
      reasoningEffort: " high\neffort ",
    });

    NodeAssert.match(instructions, /as gpt 5\.3 codex with high effort reasoning effort/);
    NodeAssert.doesNotMatch(instructions, /<runtime_info>[^<]*\n/);
  });
});

describe("Codex orchestration context", () => {
  it("routes every subagent through T3 delegation by default", () => {
    const orchestration = Object.entries(buildCodexAdditionalContext({ model: "gpt-6.1-sol" }))
      .filter(([key]) => key.startsWith("t3_code_orchestration_"))
      .map(([, entry]) => entry.value)
      .join("\n");

    NodeAssert.ok(orchestration.includes("Use `delegate_task` for subagents"));
    NodeAssert.ok(
      orchestration.includes("Every new delegate review or re-check is a new `delegate_task`"),
    );
    NodeAssert.ok(orchestration.includes("never a `t3_thread_send`"));
    NodeAssert.ok(!orchestration.includes("spawn_agent"));
    NodeAssert.ok(!orchestration.includes("inheritedOptions"));
    NodeAssert.ok(!orchestration.includes("Prefer native"));
    // The ACP terminal fallback is ACP-only; Codex agents never need it.
    NodeAssert.ok(!orchestration.includes("acp-mcp-call"));
  });

  it("adds the root, lead or worker contract when the thread has a policy", () => {
    const policy = (kind: "root" | "lead" | "worker") =>
      makeAgentPolicy({
        kind,
        depth: kind === "root" ? 0 : 1,
        maxDepth: 3,
        scriptsForLeads: true,
        nativeTodos: kind === "worker",
      });
    const text = (kind: "root" | "lead" | "worker") => {
      const entries = Object.entries(
        buildCodexAdditionalContext(
          { model: "gpt-6.1-sol" },
          { browser: false, device: false, agentPolicy: policy(kind) },
        ),
      ).filter(([key]) => key.startsWith("t3_code_orchestration_"));
      for (const [, entry] of entries) {
        NodeAssert.ok(new TextEncoder().encode(entry.value).length <= 4000);
      }
      return entries.map(([, entry]) => entry.value).join("\n");
    };

    NodeAssert.ok(text("root").includes("t3_orch_delegate"));
    NodeAssert.ok(text("lead").includes("t3_orch_delegate"));
    NodeAssert.ok(!text("worker").includes("t3_orch_delegate"));
    NodeAssert.ok(!text("worker").includes("spawn_agent"));
  });

  it("keeps the non-tree context byte-identical to main and tree text free of retired tools", async () => {
    const sha = async (value: string) =>
      Array.from(
        new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value))),
        (byte) => byte.toString(16).padStart(2, "0"),
      ).join("");
    const orchestration = Object.entries(buildCodexAdditionalContext({ model: "gpt-6.1-sol" }))
      .filter(([key]) => key.startsWith("t3_code_orchestration_"))
      .map(([, entry]) => entry.value);
    NodeAssert.deepEqual(await Promise.all(orchestration.map(sha)), [
      "44b89045ef7b3a961f05077ef3764896e264d56cea607e4cd21bbd23e4d5302e",
      "74c059dc589f2ae262039aad71fe9c5fa014368dad39f5202e774031248bb5e7",
      "ac7bb65afd9126b9de59b27c3cf4643f702f3b0cbe65b99af149014fe6ec7597",
    ]);

    for (const [kind, depth] of [
      ["root", 0],
      ["lead", 1],
      ["lead", 2],
      ["worker", 1],
      ["worker", 3],
    ] as const) {
      const policy = makeAgentPolicy({
        kind,
        depth,
        maxDepth: 3,
        scriptsForLeads: true,
        nativeTodos: kind === "worker",
      });
      const text = Object.entries(
        buildCodexAdditionalContext(
          { model: "gpt-6.1-sol" },
          { browser: false, device: false, agentPolicy: policy },
        ),
      )
        .filter(([key]) => key.startsWith("t3_code_orchestration_"))
        .map(([, entry]) => entry.value)
        .join("\n");
      NodeAssert.ok(!text.includes("t3_thread_wait"), `${kind}${depth}`);
      NodeAssert.ok(!text.includes("t3_orch_question ask_parent"), `${kind}${depth}`);
      NodeAssert.equal(text.includes("request_secret"), policy.canAskUser, `${kind}${depth}`);
      if (kind !== "root") NodeAssert.ok(!text.includes("t3_thread_send"), `${kind}${depth}`);
    }
  });
});

describe("Codex device context", () => {
  it("adds the shared device block only when the session holds device access", () => {
    const tools = (device: boolean) =>
      buildCodexAdditionalContext({ model: "gpt-6.1-sol" }, { browser: true, device }).t3_code_tools
        ?.value ?? "";

    NodeAssert.ok(tools(true).includes(T3_CODE_DEVICE_TOOL_INSTRUCTIONS));
    NodeAssert.ok(!tools(true).includes("ToolSearch"));
    NodeAssert.ok(!tools(false).includes("## T3 Code devices"));
  });
});

function runtimeInstructions(runtime: Parameters<typeof buildCodexAdditionalContext>[0]) {
  return buildCodexAdditionalContext(runtime).t3_code_runtime!.value;
}
