import type { WorkflowRun } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  buildScriptRun,
  groupScriptRuns,
  isActiveRun,
  isLiveScript,
  NO_PHASE,
  VISIBLE_LOGS,
} from "./tree";
import type { ScriptChild, ScriptRunEvents, ScriptThreadRun } from "./wire";

const run = (over: Partial<WorkflowRun> & { runId: string }): WorkflowRun => ({
  workflow: "umcode-agent",
  version: 1,
  title: over.runId,
  status: "running",
  detail: null,
  result: null,
  pauses: 0,
  retired: false,
  resumesAt: null,
  parentRunId: null,
  parentStep: null,
  startedAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  ...over,
});

const script = run({ runId: "s1", workflow: "umcode-script", title: "review" });
const agent = (id: string, over: Partial<WorkflowRun> = {}) =>
  run({
    runId: id,
    parentRunId: "s1",
    tags: ["script:s1", `call:${id}`, "phase:Plan"],
    ...over,
  });

const call = (name: string, over: Partial<ScriptChild> = {}): ScriptChild => ({
  callName: name,
  label: name,
  childRunId: null,
  threadId: null,
  status: "starting",
  ...over,
});

const events = (over: Partial<ScriptRunEvents> = {}): ScriptRunEvents => ({
  version: 1,
  runId: "s1",
  job: { name: "review", status: "running", state: "running", outcome: null },
  logs: [],
  budget: { total: 500, spent: 120, usageUnknown: false },
  phases: [],
  ...over,
});

describe("groupScriptRuns", () => {
  it("returns only script runs, each with the agent runs it invoked", () => {
    const groups = groupScriptRuns([
      agent("a1"),
      agent("a2"),
      script,
      run({ runId: "other", workflow: "triage" }),
      run({ runId: "s2", workflow: "umcode-script", startedAt: "2026-01-02T00:00:00.000Z" }),
    ]);
    expect(groups.map((group) => group.script.runId)).toEqual(["s2", "s1"]);
    expect(groups[1]!.agents.map((candidate) => candidate.runId).toSorted()).toEqual(["a1", "a2"]);
    expect(groups[0]!.agents).toEqual([]);
  });

  it("is empty when a thread has no script run", () => {
    expect(groupScriptRuns([run({ runId: "x", workflow: "triage" })])).toEqual([]);
    expect(groupScriptRuns([])).toEqual([]);
  });
});

describe("groupScriptRuns with the fork's own list", () => {
  const parent = (over: Partial<ScriptThreadRun> = {}): ScriptThreadRun => ({
    runId: "s1",
    name: "review",
    status: "running",
    state: "running",
    outcome: null,
    startedAt: "2026-01-01T00:00:00.000Z",
    endedAt: null,
    updatedAt: "2026-01-01T00:00:05.000Z",
    ...over,
  });

  it("keeps a script that 500 newer agent runs pushed out of upstream's list", () => {
    const children = Array.from({ length: 500 }, (_, n) =>
      agent(`a${n}`, { startedAt: `2026-01-01T01:${String(n % 60).padStart(2, "0")}:00.000Z` }),
    );
    expect(groupScriptRuns(children, [])).toEqual([]);
    const groups = groupScriptRuns(children, [], [parent()]);
    expect(groups).toHaveLength(1);
    expect(groups[0]!.script).toMatchObject({
      runId: "s1",
      workflow: "umcode-script",
      title: "review",
      status: "running",
      endedAt: null,
    });
    expect(groups[0]!.agents).toHaveLength(500);
    expect(isActiveRun(groups[0]!.script)).toBe(true);
  });

  it("takes upstream's row when both list the script at the same timestamp, and adds only the missing one", () => {
    const groups = groupScriptRuns(
      [script, agent("a1")],
      [],
      [
        parent({ status: "stopped", updatedAt: script.updatedAt }),
        parent({ runId: "s2", startedAt: "2026-01-02T00:00:00.000Z" }),
      ],
    );
    expect(groups.map((group) => group.script.runId)).toEqual(["s2", "s1"]);
    expect(groups[1]!.script.status).toBe("running");
    expect(groups[1]!.agents.map((candidate) => candidate.runId)).toEqual(["a1"]);
    expect(groups[0]!.agents).toEqual([]);
  });

  it("carries an ended script's end and shows an unknown status as stopped", () => {
    const [ended] = groupScriptRuns([], [], [parent({ status: "completed", endedAt: "now" })]);
    expect(ended!.script).toMatchObject({ status: "completed", endedAt: "now" });
    const [odd] = groupScriptRuns([], [], [parent({ status: "mystery" })]);
    expect(odd!.script.status).toBe("stopped");
  });
});

describe("buildScriptRun", () => {
  const group = (agents: ReadonlyArray<WorkflowRun>) => ({ script, agents });

  it("builds phases from the agent runs' phase tags when the fork has not answered yet", () => {
    const view = buildScriptRun(
      group([
        agent("a1", { startedAt: "2026-01-01T00:00:02.000Z" }),
        agent("a2", { startedAt: "2026-01-01T00:00:01.000Z", tags: ["script:s1", "phase:Ship"] }),
        agent("a3", { startedAt: "2026-01-01T00:00:03.000Z", tags: ["script:s1", "phase:"] }),
      ]),
      undefined,
    );
    expect(view.phases.map((phase) => phase.phase)).toEqual(["Ship", "Plan", NO_PHASE]);
    expect(view.budget).toBeNull();
    expect(view.logs).toEqual([]);
    expect(view.active).toBe(true);
  });

  it("joins thread ids and outcomes from the fork's calls, in call order", () => {
    const view = buildScriptRun(
      group([
        agent("a1", { status: "completed", endedAt: "now" }),
        agent("a2", { status: "paused", detail: "needs you" }),
      ]),
      events({
        phases: [
          {
            phase: "Plan",
            children: [
              call("a·1", {
                label: "Alpha",
                childRunId: "a1",
                threadId: "thread-a1",
                status: "settled",
                outcome: "failed",
                reason: "bad json",
              }),
              call("a·2", { childRunId: "a2", threadId: "thread-a2", status: "paused" }),
            ],
          },
          {
            phase: "Ship",
            children: [call("a·3", { status: "refused", reason: "BudgetExceeded" })],
          },
        ],
      }),
    );
    expect(view.phases.map((phase) => phase.phase)).toEqual(["Plan", "Ship"]);
    expect(view.phases[0]!.children).toMatchObject([
      { label: "Alpha", state: "failed", threadId: "thread-a1", detail: "bad json" },
      { state: "paused", threadId: "thread-a2", detail: "needs you" },
    ]);
    expect(view.phases[1]!.children).toMatchObject([
      { runId: null, state: "failed", detail: "BudgetExceeded", threadId: null },
    ]);
    expect(view.counts).toEqual({ running: 0, paused: 1, completed: 0, failed: 2 });
  });

  it("carries a call's hold reason and model, and none for an unlisted agent run", () => {
    const view = buildScriptRun(
      group([agent("a1"), agent("a9")]),
      events({
        phases: [
          {
            phase: "Plan",
            children: [
              call("a·1", {
                childRunId: "a1",
                status: "running",
                holdReason: "capacity",
                model: "m1",
              }),
            ],
          },
        ],
      }),
    );
    const all = view.phases.flatMap((phase) => phase.children);
    expect(all).toMatchObject([
      { runId: "a1", holdReason: "capacity", model: "m1" },
      { runId: "a9", holdReason: null, model: null },
    ]);
  });

  it("keeps agent runs the fork has not listed and counts each run once", () => {
    const view = buildScriptRun(
      group([agent("a1"), agent("a9", { status: "cancelled", endedAt: "now" })]),
      events({
        phases: [
          { phase: "Plan", children: [call("a·1", { childRunId: "a1", status: "running" })] },
        ],
      }),
    );
    const all = view.phases.flatMap((phase) => phase.children);
    expect(all.map((child) => child.runId)).toEqual(["a1", "a9"]);
    expect(view.counts).toEqual({ running: 1, paused: 0, completed: 0, failed: 1 });
  });

  it("carries the budget, flags unknown usage and keeps the last log lines", () => {
    const logs = Array.from({ length: VISIBLE_LOGS + 5 }, (_, n) => ({
      phase: null,
      text: `line ${n}`,
      at: "t",
    }));
    const view = buildScriptRun(
      group([]),
      events({ logs, budget: { total: null, spent: 7, usageUnknown: true } }),
    );
    expect(view.budget).toEqual({ total: null, spent: 7, usageUnknown: true });
    expect(view.logs).toHaveLength(VISIBLE_LOGS);
    expect(view.logs.at(-1)!.text).toBe(`line ${VISIBLE_LOGS + 4}`);
  });
});

describe("isActiveRun", () => {
  it("is true until the run has ended", () => {
    expect(isActiveRun({ status: "running" })).toBe(true);
    expect(isActiveRun({ status: "waiting" })).toBe(true);
    expect(isActiveRun({ status: "paused" })).toBe(true);
    for (const status of ["completed", "stopped", "cancelled", "skipped"] as const) {
      expect(isActiveRun({ status })).toBe(false);
    }
  });
});

describe("reconciliation and child statuses", () => {
  it("reconciles stale upstream rows against fresher fork parents and tracks finalization", () => {
    const stale = run({
      runId: "s1",
      workflow: "umcode-script",
      title: "review",
      status: "running",
      endedAt: null,
      updatedAt: "2026-01-01T00:00:00.000Z",
    });
    const [ended] = groupScriptRuns(
      [stale],
      [],
      [
        {
          runId: "s1",
          name: "review",
          status: "completed",
          state: "ended",
          outcome: "completed",
          startedAt: "2026-01-01T00:00:00.000Z",
          endedAt: "2026-01-01T00:02:00.000Z",
          updatedAt: "2026-01-01T00:02:00.000Z",
        },
      ],
    );
    expect(ended!.script.status).toBe("completed");
    expect(isLiveScript(ended!)).toBe(false);

    const cancelled = run({
      runId: "s2",
      workflow: "umcode-script",
      title: "review",
      status: "cancelled",
      endedAt: "2026-01-01T00:01:00.000Z",
      updatedAt: "2026-01-01T00:01:00.000Z",
    });
    const [draining] = groupScriptRuns(
      [cancelled],
      [],
      [
        {
          runId: "s2",
          name: "review",
          status: "cancelled",
          state: "stopping",
          outcome: null,
          startedAt: "2026-01-01T00:00:00.000Z",
          endedAt: "2026-01-01T00:01:00.000Z",
          updatedAt: "2026-01-01T00:01:00.000Z",
        },
      ],
    );
    expect(isLiveScript(draining!)).toBe(true);
    expect(
      isLiveScript(
        draining!,
        events({
          job: { name: "review", status: "cancelled", state: "ended", outcome: "cancelled" },
        }),
      ),
    ).toBe(false);
  });

  it("uses recognized child statuses from events even when the child is missing from about", () => {
    const view = buildScriptRun(
      { script, agents: [] },
      events({
        phases: [
          {
            phase: "Work",
            children: [
              call("c1", { childRunId: "r1", status: "paused" }),
              call("c2", { childRunId: "r2", status: "cancelled" }),
              call("c3", { childRunId: "r3", status: "completed" }),
              call("c4", { childRunId: "r4", status: "stopped" }),
            ],
          },
        ],
      }),
    );
    expect(view.phases[0]!.children.map((child) => child.state)).toEqual([
      "paused",
      "failed",
      "completed",
      "failed",
    ]);
    expect(view.counts).toEqual({ running: 0, paused: 1, completed: 1, failed: 2 });
  });
});
