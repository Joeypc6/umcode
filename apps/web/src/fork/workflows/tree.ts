import { groupWorkflowRuns } from "@t3tools/client-runtime/workflows";
import { WorkflowRunStatus, type WorkflowQuestion, type WorkflowRun } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import type {
  ScriptBudget,
  ScriptChild,
  ScriptJob,
  ScriptLog,
  ScriptRunEvents,
  ScriptThreadRun,
} from "./wire";

const SCRIPT_WORKFLOW = "umcode-script";
const AGENT_WORKFLOW = "umcode-agent";
export const NO_PHASE = "(no phase)";
export const VISIBLE_LOGS = 20;

export type ChildState = "running" | "paused" | "completed" | "failed";

export interface ScriptChildView {
  readonly key: string;
  readonly runId: string | null;
  readonly label: string;
  readonly state: ChildState;
  readonly detail: string | null;
  readonly threadId: string | null;
  readonly holdReason: "paused" | "capacity" | null;
  readonly model: string | null;
}

export interface ScriptPhaseView {
  readonly phase: string;
  readonly children: ReadonlyArray<ScriptChildView>;
}

export interface ScriptGroup {
  readonly script: WorkflowRun;
  readonly agents: ReadonlyArray<WorkflowRun>;
  readonly forkState?: ScriptJob["state"] | null;
}

interface ScriptLogView extends ScriptLog {
  readonly key: string;
}

export interface ScriptRunView {
  readonly script: WorkflowRun;
  readonly phases: ReadonlyArray<ScriptPhaseView>;
  readonly counts: Readonly<Record<ChildState, number>>;
  readonly budget: ScriptBudget | null;
  readonly logs: ReadonlyArray<ScriptLogView>;
  readonly active: boolean;
}

const ACTIVE = new Set<WorkflowRun["status"]>(["running", "waiting", "paused"]);

/** A run whose upstream status has not ended. */
export const isActiveRun = (run: Pick<WorkflowRun, "status">): boolean => ACTIVE.has(run.status);

/** True while a script is still running or finalizing in the fork store. */
export const isLiveScript = (group: ScriptGroup, events?: ScriptRunEvents): boolean => {
  if (events !== undefined) return events.job.state !== "ended";
  if (group.forkState != null) return group.forkState !== "ended";
  return isActiveRun(group.script);
};

const phaseOf = (run: WorkflowRun): string => {
  const tag = run.tags?.find((candidate) => candidate.startsWith("phase:"));
  return tag === undefined || tag === "phase:" ? NO_PHASE : tag.slice("phase:".length);
};

const isRunStatus = Schema.is(WorkflowRunStatus);

// A script the fork lists but upstream's capped about list no longer holds, shaped as upstream would list it.
const parentView = (parent: ScriptThreadRun): WorkflowRun => ({
  runId: parent.runId,
  workflow: SCRIPT_WORKFLOW,
  version: 1,
  title: parent.name,
  status: isRunStatus(parent.status) ? parent.status : "stopped",
  detail: null,
  result: null,
  pauses: 0,
  retired: false,
  resumesAt: null,
  parentRunId: null,
  parentStep: null,
  startedAt: parent.startedAt,
  updatedAt: parent.updatedAt,
  endedAt: parent.endedAt,
});

// Reconcile a cached upstream row with a fresher fork parent so stale about rows cannot keep a finished run open.
const reconcileParent = (run: WorkflowRun, parent: ScriptThreadRun): WorkflowRun => {
  const fresher =
    parent.updatedAt > run.updatedAt ||
    (parent.state === "ended" && run.endedAt === null) ||
    (parent.endedAt !== null && run.endedAt === null);
  if (!fresher) return run;
  return {
    ...run,
    status: isRunStatus(parent.status) ? parent.status : run.status,
    endedAt: parent.endedAt ?? (parent.state === "ended" ? parent.updatedAt : run.endedAt),
    updatedAt: parent.updatedAt > run.updatedAt ? parent.updatedAt : run.updatedAt,
  };
};

/** The script runs about a thread, newest first, each with the agent runs it invoked. */
export function groupScriptRuns(
  runs: ReadonlyArray<WorkflowRun>,
  questions: ReadonlyArray<WorkflowQuestion> = [],
  forkParents: ReadonlyArray<ScriptThreadRun> = [],
): ReadonlyArray<ScriptGroup> {
  const groups = groupWorkflowRuns([], runs, questions);
  const roots = [
    ...groups.needsYou,
    ...groups.workflows.flatMap((section) => [...section.active, ...section.finished]),
  ];
  const forkByRun = new Map(forkParents.map((parent) => [parent.runId, parent]));
  const listed: Array<ScriptGroup> = roots
    .filter((node) => node.run.workflow === SCRIPT_WORKFLOW)
    .map((node) => {
      const parent = forkByRun.get(node.run.runId);
      return {
        script: parent === undefined ? node.run : reconcileParent(node.run, parent),
        agents: node.children
          .map((child) => child.run)
          .filter((run) => run.workflow === AGENT_WORKFLOW),
        forkState: parent?.state ?? null,
      };
    });
  const known = new Set(listed.map((group) => group.script.runId));
  const pushedOut = forkParents
    .filter((parent) => !known.has(parent.runId))
    .map((parent) => ({
      script: parentView(parent),
      agents: runs.filter(
        (run) => run.workflow === AGENT_WORKFLOW && run.parentRunId === parent.runId,
      ),
      forkState: parent.state,
    }));
  return [...listed, ...pushedOut].toSorted((left, right) =>
    right.script.startedAt.localeCompare(left.script.startedAt),
  );
}

const stateOfRun = (status: WorkflowRun["status"]): ChildState =>
  status === "paused"
    ? "paused"
    : status === "completed"
      ? "completed"
      : status === "running" || status === "waiting"
        ? "running"
        : "failed";

const stateOf = (run: WorkflowRun | undefined, call: ScriptChild | undefined): ChildState => {
  if (call?.status === "refused") return "failed";
  if (call?.outcome !== undefined) return call.outcome === "failed" ? "failed" : "completed";
  if (call !== undefined && isRunStatus(call.status)) return stateOfRun(call.status);
  if (run !== undefined) return stateOfRun(run.status);
  if (call?.status === "failed") return "failed";
  return "running";
};

const detailOf = (run: WorkflowRun | undefined, call: ScriptChild | undefined): string | null =>
  call?.reason ?? (run === undefined ? null : run.detail);

// Lines carry no id, so identical ones are told apart by how many came before them.
const keyedLogs = (logs: ReadonlyArray<ScriptLog>): ReadonlyArray<ScriptLogView> => {
  const seen = new Map<string, number>();
  return logs.map((line) => {
    const base = `${line.at}|${line.phase ?? ""}|${line.text}`;
    const n = seen.get(base) ?? 0;
    seen.set(base, n + 1);
    return { ...line, key: `${base}|${n}` };
  });
};

const COUNTS_ZERO = { running: 0, paused: 0, completed: 0, failed: 0 } as const;

/** What the panel shows of one script: upstream's agent runs in call order, joined to the fork's calls for threads and unstarted calls. */
export function buildScriptRun(
  group: ScriptGroup,
  events: ScriptRunEvents | undefined,
): ScriptRunView {
  const runs = new Map(group.agents.map((run) => [run.runId, run]));
  const calls = (events?.phases ?? []).flatMap((phase) =>
    phase.children.map((call) => ({ phase: phase.phase, call })),
  );
  const seen = new Set<string>();
  const ordered: Array<{ phase: string; view: ScriptChildView }> = [];
  for (const { phase, call } of calls) {
    const run = call.childRunId === null ? undefined : runs.get(call.childRunId);
    if (run !== undefined) seen.add(run.runId);
    ordered.push({
      phase,
      view: {
        key: call.callName,
        runId: call.childRunId,
        label: call.label ?? run?.title ?? call.callName,
        state: stateOf(run, call),
        detail: detailOf(run, call),
        threadId: call.threadId,
        holdReason: call.holdReason ?? null,
        model: call.model ?? null,
      },
    });
  }
  const unlisted = group.agents
    .filter((run) => !seen.has(run.runId))
    .toSorted((left, right) => left.startedAt.localeCompare(right.startedAt));
  for (const run of unlisted) {
    ordered.push({
      phase: phaseOf(run),
      view: {
        key: run.runId,
        runId: run.runId,
        label: run.title,
        state: stateOfRun(run.status),
        detail: run.detail,
        threadId: null,
        holdReason: null,
        model: null,
      },
    });
  }
  const phases: Array<{ phase: string; children: Array<ScriptChildView> }> = [];
  const counts = { ...COUNTS_ZERO } as Record<ChildState, number>;
  for (const { phase, view } of ordered) {
    counts[view.state] += 1;
    const existing = phases.find((candidate) => candidate.phase === phase);
    if (existing === undefined) phases.push({ phase, children: [view] });
    else existing.children.push(view);
  }
  const script =
    events !== undefined && isRunStatus(events.job.status)
      ? {
          ...group.script,
          status: events.job.status,
          endedAt:
            events.job.state === "ended"
              ? (group.script.endedAt ?? group.script.updatedAt)
              : group.script.endedAt,
        }
      : group.script;
  return {
    script,
    phases,
    counts,
    budget: events?.budget ?? null,
    logs: keyedLogs((events?.logs ?? []).slice(-VISIBLE_LOGS)),
    active: isLiveScript(group, events),
  };
}
