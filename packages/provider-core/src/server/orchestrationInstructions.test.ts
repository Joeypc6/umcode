import { assert, describe, it } from "@effect/vitest";

import { makeAgentPolicy } from "./agentPolicy.ts";
import {
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH,
  T3_CODE_ORCHESTRATION_INSTRUCTIONS,
  t3AcpPromptWithInstructions,
  t3CodeOrchestrationInstructions,
  t3CodeOrchestrationSections,
  t3OrchestrationPrompt,
  t3OrchestrationSystemPrompt,
} from "./orchestrationInstructions.ts";

describe("T3 device instructions", () => {
  it("route device work through device_open and give Claude the line that loads the tools", () => {
    for (const intent of [
      "`device_list`",
      "`device_open`",
      "`agent-device`",
      "ssh",
      "`hostId`",
      "`deviceId`",
    ]) {
      assert.include(T3_CODE_DEVICE_TOOL_INSTRUCTIONS, intent);
    }
    // device_open rejects `id`, which is only device_list's field for the device.
    assert.notInclude(T3_CODE_DEVICE_TOOL_INSTRUCTIONS, "`id`");
    assert.notInclude(T3_CODE_DEVICE_TOOL_INSTRUCTIONS, "ToolSearch");
    const loadLine =
      " Load them with ToolSearch `select:mcp__t3-code__device_list,mcp__t3-code__device_open,mcp__t3-code__device_screenshot,mcp__t3-code__device_close`.";
    assert.include(T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH, loadLine);
    assert.equal(
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH.replace(loadLine, ""),
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
    );
  });

  it("open the app before the returned command's snapshots, screenshots and input", () => {
    assert.include(
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
      "its snapshots, screenshots and input need `open <app>` first,",
    );
  });

  it("keep the failure rule from taking over or closing a session another thread holds", () => {
    // agent-device's DEVICE_IN_USE advice is to rerun with the owner's --session or close it first.
    assert.include(
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
      "follow its advice once, but never reuse or close another session unless the user explicitly asked; if it still fails,",
    );
  });

  it("reach OpenCode and Cursor only when the session holds device access", () => {
    assert.include(t3OrchestrationSystemPrompt(true, true), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(t3OrchestrationSystemPrompt(true, false), "## T3 Code devices");
    assert.isUndefined(t3OrchestrationSystemPrompt(false, true));

    const firstRun = (hasDeviceTools: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools,
        orchestrationDelivered: false,
        deviceInstructionsDelivered: false,
      });
    assert.include(firstRun(true), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(firstRun(false), "## T3 Code devices");

    const laterRun = (deviceInstructionsDelivered: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools: true,
        orchestrationDelivered: true,
        deviceInstructionsDelivered,
      });
    assert.include(laterRun(false), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(laterRun(false), T3_CODE_ORCHESTRATION_INSTRUCTIONS.trim());
    assert.equal(laterRun(true), "Check the login screen.");

    // A provider's own guidance reaches a conversation that already had the rest.
    const providerRun = (providerInstructionsDelivered: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools: false,
        orchestrationDelivered: true,
        deviceInstructionsDelivered: false,
        providerInstructions: "Mark awaited shells.",
        providerInstructionsDelivered,
      });
    assert.include(providerRun(false), "Mark awaited shells.");
    assert.notInclude(providerRun(false), T3_CODE_ORCHESTRATION_INSTRUCTIONS.trim());
    assert.equal(providerRun(true), "Check the login screen.");
  });

  it("reach ACP agents again when device access changes mid-thread", () => {
    const state = { interactionMode: "default", hasT3Mcp: true, hasDeviceTools: false } as const;
    const withDevices = t3AcpPromptWithInstructions({
      prompt: "Check the login screen.",
      state: { ...state, hasDeviceTools: true },
      previousState: state,
    });
    assert.include(withDevices, T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.equal(
      t3AcpPromptWithInstructions({ prompt: "Again.", state, previousState: state }),
      "Again.",
    );
    assert.notInclude(t3AcpPromptWithInstructions({ prompt: "Hi.", state }), "## T3 Code devices");
    const withProxy = t3AcpPromptWithInstructions({
      prompt: "Render a chart.",
      state: { ...state, toolExposure: "deferred-proxy" },
    });
    assert.include(withProxy, "including `delegate_task`");
    assert.include(withProxy, "tool_call({ name, arguments })");
    assert.notInclude(t3AcpPromptWithInstructions({ prompt: "Hi.", state }), "tool_call(");
  });
});

const policyFor = (kind: "root" | "lead" | "worker", depth: number) =>
  makeAgentPolicy({
    kind,
    depth,
    maxDepth: 3,
    scriptsForLeads: true,
    nativeTodos: kind === "worker",
  });

const bytes = (text: string) => new TextEncoder().encode(text).length;

describe("T3 orchestration instructions by agent policy", () => {
  it("never steers non-members to native subagents unless asked", () => {
    const [section] = t3CodeOrchestrationSections();
    assert.include(section, "Use `delegate_task` for subagents");
    assert.notInclude(section, "Claude `Agent`");
    assert.notInclude(section, "spawn_agent");
    assert.include(T3_CODE_ORCHESTRATION_INSTRUCTIONS, "Use `delegate_task` for subagents");
    const [native] = t3CodeOrchestrationSections({ nativeSubagents: true });
    assert.include(native, "Claude `Agent`");
  });

  it("keeps non-member sections identical with or without a null policy", () => {
    assert.deepEqual(
      t3CodeOrchestrationSections({ agentPolicy: null }),
      t3CodeOrchestrationSections(),
    );
  });

  it("keeps every section of every variant under Codex's 4,000-byte entry limit", () => {
    for (const policy of [
      undefined,
      policyFor("root", 0),
      policyFor("lead", 1),
      policyFor("worker", 1),
      policyFor("worker", 2),
    ]) {
      for (const section of t3CodeOrchestrationSections({ agentPolicy: policy })) {
        assert.isAtMost(bytes(section), 4000);
      }
    }
  });

  it("tells the root to coordinate and delegate edits and heavy verification", () => {
    const [section] = t3CodeOrchestrationSections({ agentPolicy: policyFor("root", 0) });
    for (const part of [
      "Delegate implementation, code edits and heavy verification to subagents",
      "quick reads and triage yourself",
      "`t3_orch_delegate`",
      "`delegate_task` only for a specific model or a linked environment",
      "Native subagent and Workflow tools are off",
      "`t3_thread_send` on its `childThreadId`",
      "`freshReview` with a `reason`",
      "`task_cancel`",
      "end your turn while delegates run",
      "`t3_todos` and `t3_orch_plan`",
      "`t3_orch_question answer`",
      "only the owner can make",
    ]) {
      assert.include(section, part);
    }
  });

  it("drops the contradicting generic bullets for every policy kind", () => {
    for (const policy of [policyFor("root", 0), policyFor("lead", 1), policyFor("worker", 1)]) {
      const [section] = t3CodeOrchestrationSections({ agentPolicy: policy });
      for (const stale of [
        "never a `t3_thread_send`",
        "Every new delegate review or re-check is a new",
        "As a subagent or child, do the work yourself. Start no subagents unless your task says to.",
        "Claude `Agent`",
        "Workflow only when asked",
      ]) {
        assert.notInclude(section, stale);
      }
    }
  });

  it("adds the parent-first question rule for leads and the owner rule only for the root", () => {
    const [lead] = t3CodeOrchestrationSections({ agentPolicy: policyFor("lead", 1) });
    assert.include(lead, "`t3_orch_question ask_parent`");
    assert.include(lead, "`t3_orch_question escalate`");
    assert.include(lead, "Never ask the user directly");
    assert.include(lead, "you coordinate your part of the tree");
    const [root] = t3CodeOrchestrationSections({ agentPolicy: policyFor("root", 0) });
    assert.notInclude(root, "ask_parent");
  });

  it("tells workers at every depth to do the work themselves and never ask the user", () => {
    const [shallow] = t3CodeOrchestrationSections({ agentPolicy: policyFor("worker", 1) });
    const [deep] = t3CodeOrchestrationSections({ agentPolicy: policyFor("worker", 2) });
    for (const section of [shallow, deep]) {
      assert.include(section, "Do the work yourself. You cannot start subagents");
      assert.include(section, "never ask the user directly");
      assert.notInclude(section, "before asking the user");
      assert.notInclude(section, "t3_orch_delegate");
      assert.notInclude(section, "task_cancel");
    }
  });

  it("carries the policy into every prompt channel", () => {
    const worker = policyFor("worker", 2);
    assert.include(
      t3OrchestrationSystemPrompt(true, false, worker) ?? "",
      "You cannot start subagents",
    );
    assert.notInclude(t3OrchestrationSystemPrompt(true, false) ?? "", "You cannot start subagents");
    const firstRun = t3OrchestrationPrompt({
      prompt: "Go.",
      hasT3Mcp: true,
      hasDeviceTools: false,
      orchestrationDelivered: false,
      deviceInstructionsDelivered: false,
      agentPolicy: worker,
    });
    assert.include(firstRun, "You cannot start subagents");
    assert.include(
      t3CodeOrchestrationInstructions({ agentPolicy: policyFor("root", 0) }),
      "You coordinate.",
    );
  });

  it("reinjects ACP instructions when the policy changes and not otherwise", () => {
    const state = { interactionMode: "default", hasT3Mcp: true, hasDeviceTools: false } as const;
    const worker = policyFor("worker", 1);
    const first = t3AcpPromptWithInstructions({
      prompt: "Go.",
      state: { ...state, agentPolicyKey: worker.key },
      agentPolicy: worker,
    });
    assert.include(first, "You cannot start subagents");
    assert.equal(
      t3AcpPromptWithInstructions({
        prompt: "Again.",
        state: { ...state, agentPolicyKey: worker.key },
        previousState: { ...state, agentPolicyKey: worker.key },
        agentPolicy: worker,
      }),
      "Again.",
    );
    const root = policyFor("root", 0);
    const promoted = t3AcpPromptWithInstructions({
      prompt: "Now coordinate.",
      state: { ...state, agentPolicyKey: root.key },
      previousState: state,
      agentPolicy: root,
    });
    assert.include(promoted, "You coordinate.");
    assert.equal(
      t3AcpPromptWithInstructions({
        prompt: "Same.",
        state: { ...state, agentPolicyKey: null },
        previousState: state,
      }),
      "Same.",
    );
  });

  it("keys policies by every field that changes behaviour", () => {
    const base = policyFor("lead", 1);
    assert.notEqual(base.key, policyFor("worker", 1).key);
    assert.notEqual(base.key, policyFor("lead", 2).key);
    assert.notEqual(base.key, makeAgentPolicy({ ...base, scriptsForLeads: false }).key);
    assert.equal(base.key, policyFor("lead", 1).key);
    assert.isFalse(policyFor("worker", 2).canAskUser);
    assert.isFalse(policyFor("worker", 1).canAskUser);
    assert.isFalse(policyFor("lead", 2).canAskUser);
    assert.isTrue(base.canAskUser);
    assert.isTrue(policyFor("root", 0).canAskUser);
    assert.match(base.key, /^v2:lead:1\/3:s1:t0:u1$/);
    assert.isFalse(base.nativeSubagents);
  });
});
