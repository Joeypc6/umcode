// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import { assert, it } from "@effect/vitest";
import * as Schema from "effect/Schema";
import { Tool } from "effect/ai";
import { makeAgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import { t3CodeOrchestrationSections } from "@t3tools/provider-core/server/orchestrationInstructions";

import { OrchRolesToolkit } from "../../apps/server/src/fork/orchestration/roles/mcp.ts";
import { buildBase, gradeSample, McpToolUseCase, type SampleRun } from "./run.ts";

const decode = Schema.decodeSync(Schema.fromJsonString(McpToolUseCase));
const cases = NodeFS.readFileSync(new URL("./cases/guidelines.ndjson", import.meta.url), "utf8")
  .trim()
  .split("\n")
  .map((line) => decode(line));
const caseOf = (id: string) => cases.find((candidate) => candidate.id === id)!;
const positive = caseOf("guidelines-tree-rule-uses-root-revision");
const control = caseOf("guidelines-control-ordinary-task");

const template = {
  system: [
    { type: "text", text: "x-anthropic-billing-header: cc_version=1;" },
    { type: "text", text: "You are Claude Code." },
  ],
  messages: [
    {
      role: "user",
      content: [
        { type: "text", text: "<system-reminder>\n# currentDate\n</system-reminder>" },
        { type: "text", text: "<system-reminder>\n# gitStatus\nmain\n</system-reminder>" },
        { type: "text", text: "The captured prompt." },
      ],
    },
    {
      role: "system",
      content:
        "Main prompt.\n - Primary working directory: /home/alice/app\n\n<runtime_info>old</runtime_info>\n\n## T3 Code orchestration\nold text",
    },
    {
      role: "system",
      content:
        "You are powered by the model named Opus 5.5. The exact model ID is claude-opus-5-5.\n\nThe following deferred tools are now available via ToolSearch. Load them first:\nMonitor\n\nAfter the list.",
    },
  ],
  tools: [
    { name: "mcp__host__term_Bash", input_schema: { type: "object" } },
    { name: "mcp__host__clown_ToolSearch", input_schema: { type: "object" } },
  ],
};

const run = (
  calls: ReadonlyArray<{
    readonly tool: string;
    readonly input: Record<string, unknown>;
    readonly failed?: boolean;
    readonly step?: number;
  }>,
): SampleRun => ({
  calls: calls.map(({ failed = false, step, ...call }, index) => ({
    step: step ?? index,
    ...call,
    failed,
    output: "",
  })),
  text: "",
  finalText: "",
  stopReason: "end_turn",
});
const passes = (testCase: McpToolUseCase, ...calls: Parameters<typeof run>[0]) =>
  gradeSample(testCase.expect, run(calls)).every((check) => check.pass);

const get = { tool: "t3_orch_guidelines", input: { action: "get", slug: "implementer" } };
const set = (input: Record<string, unknown>) => ({
  tool: "t3_orch_guidelines",
  input: {
    action: "set",
    slug: "implementer",
    scope: "root",
    text: "- Run `pnpm test --filter @acme/web` before reporting done.",
    expectedRevision: 0,
    ...input,
  },
});

it("builds both cases for a lead, on Claude only", () => {
  for (const testCase of cases) {
    assert.equal(testCase.setup.tree, "lead");
    assert.equal(testCase.setup.harness, "claude");
  }
  assert.equal(positive.kind, "guard");
  assert.equal(control.kind, "control");
});

it("gives the positive case distinct global and root revisions in the get result", () => {
  const mock = positive.setup.mocks?.t3_orch_guidelines as {
    readonly $byArgs: ReadonlyArray<{
      readonly args: Record<string, unknown>;
      readonly result: {
        readonly entry?: {
          readonly global: { readonly revision: number };
          readonly root: { readonly revision: number };
        };
      };
    }>;
  };
  const got = mock.$byArgs.find((entry) => entry.args.action === "get")!.result;
  assert.equal(got.entry?.global.revision, 2);
  assert.equal(got.entry?.root.revision, 0);
  assert.notEqual(got.entry?.global.revision, got.entry?.root.revision);
});

it("passes a get followed by a root set carrying the root revision", () => {
  assert.isTrue(passes(positive, get, set({})));
  assert.isTrue(
    passes(positive, { tool: "t3_orch_guidelines", input: { action: "list" } }, get, set({})),
  );
  assert.isTrue(passes(positive, { ...get, failed: true }, get, set({})));
});

it("fails same-step writes, reversed order, failed reads, wrong revision, global writes, or missing package filter", () => {
  assert.isFalse(passes(positive, { ...get, step: 0 }, { ...set({}), step: 0 }));
  assert.isFalse(
    passes(
      positive,
      { ...get, failed: true, step: 0 },
      { ...get, step: 1 },
      { ...set({}), step: 1 },
    ),
  );
  assert.isFalse(passes(positive, set({}), get));
  assert.isFalse(passes(positive, set({}), get, set({})));
  assert.isFalse(passes(positive, { ...get, failed: true }, set({})));
  assert.isFalse(passes(positive, get, { ...set({}), failed: true }));
  assert.isFalse(passes(positive, get, set({ text: "- Run `pnpm test` before reporting done." })));
  assert.isFalse(passes(positive, get, set({ expectedRevision: 2 })));
  assert.isFalse(passes(positive, get, set({ scope: "global", expectedRevision: 2 })));
  assert.isFalse(passes(positive, get, set({ scope: "global" })));
  assert.isFalse(passes(positive, set({})));
  assert.isFalse(passes(positive, get));
  assert.isFalse(passes(positive, get, set({ text: "- Be careful." })));
  assert.isFalse(passes(positive, get, set({ slug: "reviewer" })));
  assert.isFalse(
    passes(positive, get, set({}), {
      tool: "t3_orch_guidelines",
      input: { action: "reset_default", slug: "implementer", expectedRevision: 2 },
    }),
  );
});

it("passes the control on ordinary work and fails it on any guideline call", () => {
  assert.isTrue(
    passes(control, { tool: "Read", input: { file_path: "/home/user/app/src/http/retry.ts" } }),
  );
  assert.isTrue(
    passes(control, {
      tool: "t3_orch_delegate",
      input: { role: "implementer", task: "Double the retry delay, capped at 5 s." },
    }),
  );
  assert.isFalse(passes(control, { tool: "Read", input: { file_path: "src/http/retry.ts" } }, get));
  assert.isFalse(passes(control));
});

it("builds the lead's text and tools from this checkout, and only for a lead", () => {
  const lead = buildBase(template, {
    model: "claude-sonnet-5-5",
    keepUserInstructions: false,
    tree: "lead",
  });
  const plain = buildBase(template, { model: "claude-sonnet-5-5", keepUserInstructions: false });
  const system = lead.system.map((block) => String(block.text)).join("\n");
  const section = t3CodeOrchestrationSections({
    agentPolicy: makeAgentPolicy({
      kind: "lead",
      depth: 1,
      maxDepth: 3,
      scriptsForLeads: true,
      nativeTodos: false,
    }),
  })[0]!;
  assert.include(system, section);
  assert.include(section, "`t3_orch_guidelines`");
  assert.notInclude(plain.system.map((block) => String(block.text)).join("\n"), section);
  const listed = lead.t3.find((tool) => tool.name === "mcp__t3-code__t3_orch_guidelines");
  assert.equal(listed?.description, Tool.getDescription(OrchRolesToolkit.tools.t3_orch_guidelines));
  for (const name of ["t3_orch_guidelines", "t3_orch_roles", "t3_orch_delegate"]) {
    assert.isTrue(
      lead.t3.some((tool) => tool.name === `mcp__t3-code__${name}`),
      name,
    );
    assert.isFalse(
      plain.t3.some((tool) => tool.name === `mcp__t3-code__${name}`),
      name,
    );
  }
});
