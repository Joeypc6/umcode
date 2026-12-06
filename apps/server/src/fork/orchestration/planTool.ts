import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { memberCanDelegate } from "./agentPolicy.ts";
import { requireMember } from "./gate.ts";
import {
  addPlanDecision,
  addPlanFinding,
  addPlanNode,
  getPlanBrief,
  getPlanCoverage,
  getPlanDecisions,
  getPlanReady,
  getPlanTree,
  getPlanValidate,
  initPlan,
  removePlanNode,
  updatePlanFinding,
  updatePlanNode,
  updatePlanPolicy,
  verifyPlanLane,
  type PlanError,
} from "./plan.ts";
import {
  PlanFindingStatus,
  PlanNodeStatus,
  PlanToolInput,
  PlanToolResult,
  type PlanToolAction,
} from "./planWire.ts";
import { OrchStore } from "./store.ts";
import { orchestrationMembersOnly } from "./visibility.ts";

const READ_ACTIONS: ReadonlySet<PlanToolAction> = new Set([
  "plan_tree",
  "plan_ready",
  "plan_validate",
  "plan_brief",
  "plan_coverage",
  "plan_decisions",
]);

const isReadAction = (input: PlanToolInput): boolean => READ_ACTIONS.has(input.action);

const PlanTool = Tool.make("t3_orch_plan", {
  description:
    'The orchestration plan for this tree: a DAG of nodes (seam, lane, build, review, decision) with owned files, interfaces, findings and owner decisions. Read: plan_tree (live tree and open-front counts), plan_ready, plan_validate (Gate-1), plan_brief, plan_coverage, plan_decisions. Coordinator only: plan_init, plan_add_node, plan_update_node, plan_remove_node, plan_policy, plan_verify_lane (marks file-owning nodes done), finding_update. Anyone: finding_add (on work nodes). Root and depth-1 leads: decision_add. Only the owner resolves decisions or defers findings, in the Ops dock. Launch a ready node with t3_orch_delegate planNodeId. Workspace: plan_init `workspace:{mode:"shared",path}` runs every lane in one existing checkout instead of a worktree each; verify then diffs content snapshots, ignores gitignored files, and reports siblings\' concurrent edits as foreign. `ambientFiles` (shared only) are globs such as lockfiles that any lane may touch. Direct completion: plan_init nodes may start `status:"done"`, and plan_update_node moves pending to done once prerequisites are done and no findings are open; file-owning nodes need notes and no launch history (adopted work), `attestedSha` names a commit that exists in the workspace. `reviewSlot` on a review node names one persistent reviewer that later review nodes of the slot reuse; one running node per slot.',
  parameters: PlanToolInput,
  success: PlanToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Manage the orchestration plan DAG")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const PlanToolkit = Toolkit.make(PlanTool);

const isFailure = Schema.is(OrchestratorMcpFailure);
const isNodeStatus = Schema.is(PlanNodeStatus);
const isFindingStatus = Schema.is(PlanFindingStatus);

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const needs = <A>(value: A | undefined, message: string) =>
  value === undefined ? Effect.fail(invalid(message)) : Effect.succeed(value);

const requireRoot = (kind: string, action: PlanToolAction) =>
  kind === "root"
    ? Effect.void
    : Effect.fail(invalid(`Only the orchestration root can run ${action}.`));

const toMcpFailure = (error: PlanError | OrchestratorMcpFailure): OrchestratorMcpFailure => {
  if (isFailure(error)) return error;
  switch (error._tag) {
    case "PlanStale":
      return invalid(`stale: ${error.message}`);
    case "PlanNotFound":
    case "PlanConflictError":
    case "PlanInvalid":
    case "PlanForbidden":
      return invalid(error.message);
    case "OrchStoreError":
      return new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });
  }
};

const handle = Effect.fn("orchestration.plan")(function* (input: PlanToolInput) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_orch_plan");
  const rootThreadId = caller.membership.rootThreadId;
  const callerId = caller.thread.threadId;
  const callerKind = caller.membership.kind;

  if (
    input.action !== "plan_init" &&
    (input.workspace !== undefined || input.ambientFiles !== undefined)
  ) {
    return yield* invalid("workspace and ambientFiles are set only by plan_init.");
  }

  switch (input.action) {
    case "plan_init": {
      yield* requireRoot(callerKind, input.action);
      const title = yield* needs(input.title, "plan_init requires title.");
      const view = yield* initPlan({
        rootThreadId,
        callerId,
        title,
        replace: input.replace,
        expectedRevision: input.expectedRevision,
        policy: input.policy,
        nodes: input.nodes,
        workspace: input.workspace,
        ambientFiles: input.ambientFiles,
      });
      return {
        action: "plan_init",
        planId: view.plan?.planId ?? null,
        ...(view.plan === null ? {} : { planRevision: view.plan.revision }),
        view,
        gate: view.gate,
        counts: view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_add_node": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_add_node requires nodeId.");
      const title = yield* needs(input.title, "plan_add_node requires title.");
      const kind = yield* needs(input.kind, "plan_add_node requires kind.");
      if (input.attestedSha !== undefined) {
        return yield* invalid("plan_add_node does not take attestedSha; use plan_update_node.");
      }
      if (input.reviewSlot === null) {
        return yield* invalid("plan_add_node reviewSlot cannot be null.");
      }
      const added = yield* addPlanNode({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        node: {
          nodeId,
          title,
          kind,
          ...(input.dependsOn === undefined ? {} : { dependsOn: input.dependsOn }),
          ...(input.ownedFiles === undefined ? {} : { ownedFiles: input.ownedFiles }),
          ...(input.produces === undefined ? {} : { produces: input.produces }),
          ...(input.consumes === undefined ? {} : { consumes: input.consumes }),
          ...(input.allowEmpty === undefined ? {} : { allowEmpty: input.allowEmpty }),
          ...(input.artifactPath === undefined ? {} : { artifactPath: input.artifactPath }),
          ...(input.notes === undefined ? {} : { notes: input.notes }),
          ...(input.sortKey === undefined ? {} : { sortKey: input.sortKey }),
          ...(input.reviewSlot === undefined ? {} : { reviewSlot: input.reviewSlot }),
        },
      });
      return {
        action: "plan_add_node",
        planId: added.planId,
        planRevision: added.planRevision,
        node: added.node,
        gate: added.view.gate,
        counts: added.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_update_node": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_update_node requires nodeId.");
      let nodeStatus: PlanNodeStatus | undefined;
      if (input.status !== undefined) {
        if (!isNodeStatus(input.status)) {
          return yield* invalid(
            `Invalid node status "${input.status}"; expected pending, running, done, failed, or blocked.`,
          );
        }
        nodeStatus = input.status;
      }
      const updated = yield* updatePlanNode({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        nodeId,
        title: input.title,
        status: nodeStatus,
        dependsOn: input.dependsOn,
        ownedFiles: input.ownedFiles,
        produces: input.produces,
        consumes: input.consumes,
        allowEmpty: input.allowEmpty,
        artifactPath: input.artifactPath,
        notes: input.notes,
        sortKey: input.sortKey,
        threadId: input.threadId,
        baseRef: input.baseRef,
        attestedSha: input.attestedSha,
        reviewSlot: input.reviewSlot,
      });
      return {
        action: "plan_update_node",
        planId: updated.planId,
        planRevision: updated.planRevision,
        node: updated.node,
        gate: updated.view.gate,
        counts: updated.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_remove_node": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_remove_node requires nodeId.");
      const removed = yield* removePlanNode({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        nodeId,
      });
      return {
        action: "plan_remove_node",
        planId: removed.planId,
        planRevision: removed.planRevision,
        removedNodeId: removed.removedNodeId,
        gate: removed.view.gate,
        counts: removed.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_policy": {
      yield* requireRoot(callerKind, input.action);
      const policy = yield* needs(input.policy, "plan_policy requires policy.");
      const updated = yield* updatePlanPolicy({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        policy,
      });
      return {
        action: "plan_policy",
        planId: updated.planId,
        planRevision: updated.planRevision,
        policy: updated.policy,
        policyRevision: updated.policyRevision,
      } satisfies PlanToolResult;
    }

    case "plan_tree": {
      const res = yield* getPlanTree(rootThreadId, input.planId);
      return {
        action: "plan_tree",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        tree: res.tree,
        gate: res.view.gate,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_ready": {
      const res = yield* getPlanReady(rootThreadId, input.planId);
      return {
        action: "plan_ready",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        ready: res.ready,
        gate: res.view.gate,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_validate": {
      const res = yield* getPlanValidate(rootThreadId, input.planId);
      return {
        action: "plan_validate",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        gate: res.gate,
        counts: res.counts,
      } satisfies PlanToolResult;
    }

    case "plan_brief": {
      const nodeId = yield* needs(input.nodeId, "plan_brief requires nodeId.");
      const res = yield* getPlanBrief(rootThreadId, nodeId, input.planId);
      return {
        action: "plan_brief",
        planId: res.planId,
        planRevision: res.planRevision,
        brief: res.brief,
        node: res.node,
      } satisfies PlanToolResult;
    }

    case "plan_coverage": {
      const res = yield* getPlanCoverage(rootThreadId, input.planId);
      return {
        action: "plan_coverage",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        findings: res.findings,
        counts: res.counts,
      } satisfies PlanToolResult;
    }

    case "plan_decisions": {
      const res = yield* getPlanDecisions(rootThreadId, input.planId);
      return {
        action: "plan_decisions",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        decisions: res.decisions,
        counts: res.counts,
      } satisfies PlanToolResult;
    }

    case "plan_verify_lane": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_verify_lane requires nodeId.");
      const res = yield* verifyPlanLane({
        rootThreadId,
        callerId,
        nodeId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        baseRef: input.baseRef,
        markDone: input.markDone,
      });
      return {
        action: "plan_verify_lane",
        planId: res.planId,
        planRevision: res.planRevision,
        verify: res.verify,
        node: res.node,
      } satisfies PlanToolResult;
    }

    case "finding_add": {
      const source = yield* needs(input.source, "finding_add requires source.");
      const severity = yield* needs(input.severity, "finding_add requires severity.");
      const summary = yield* needs(input.summary, "finding_add requires summary.");
      const res = yield* addPlanFinding({
        rootThreadId,
        callerId,
        planId: input.planId,
        source,
        severity,
        summary,
        nodeId: input.nodeId,
        note: input.note,
      });
      return {
        action: "finding_add",
        planId: res.planId,
        planRevision: res.planRevision,
        finding: res.finding,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }

    case "finding_update": {
      yield* requireRoot(callerKind, input.action);
      const findingId = yield* needs(input.findingId, "finding_update requires findingId.");
      let findingStatus: PlanFindingStatus | undefined;
      if (input.status !== undefined) {
        if (!isFindingStatus(input.status)) {
          return yield* invalid(
            `Invalid finding status "${input.status}"; expected open, assigned, or verified_closed.`,
          );
        }
        findingStatus = input.status;
      }
      const res = yield* updatePlanFinding({
        rootThreadId,
        callerId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        findingId,
        nodeId: input.nodeId,
        status: findingStatus,
        note: input.note,
      });
      return {
        action: "finding_update",
        planId: res.planId,
        planRevision: res.planRevision,
        finding: res.finding,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }

    case "decision_add": {
      const isRoot = callerKind === "root";
      const isLead =
        callerKind === "subagent" &&
        caller.membership.depth === 1 &&
        memberCanDelegate(caller.membership);
      if (!isRoot && !isLead) {
        return yield* invalid(
          "Only the orchestration root and depth-1 leads add owner decisions. Ask your parent with t3_orch_question ask_parent; it escalates if the owner must decide.",
        );
      }
      const question = yield* needs(input.question, "decision_add requires question.");
      const res = yield* addPlanDecision({
        rootThreadId,
        callerId,
        canGate: isRoot,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        question,
        options: input.options,
        linkedFindingIds: input.linkedFindingIds,
        nodeId: input.nodeId,
        title: input.title,
        dependsOn: input.dependsOn,
        gates: input.gates,
        sortKey: input.sortKey,
      });
      return {
        action: "decision_add",
        planId: res.planId,
        planRevision: res.planRevision,
        decision: res.decision,
        node: res.node,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }
  }
}, Effect.mapError(toMcpFailure));

export const planHandlersLayer = McpToolAccess.toLayer(PlanToolkit, {
  t3_orch_plan: McpToolAccess.either(
    isReadAction,
    McpToolAccess.readsAsCaller(handle),
    McpToolAccess.actsAsCaller(handle),
  ),
});
