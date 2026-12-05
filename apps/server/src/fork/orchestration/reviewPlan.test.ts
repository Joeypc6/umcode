import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  NodeId,
  OrchestratorMcpFailure,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { applyMode } from "./membership.ts";
import { initPlan, launchPlanNode, resetPlanRuntimeForTests } from "./plan.ts";
import { runRawGit } from "./planVerify.ts";
import { Phase3World, member, scopeFor } from "./phase3.testkit.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { OrchRolesToolkit, rolesHandlersLayer } from "./roles/mcp.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { OrchStore, type OrchStoreError } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:rp-root";
const REV = "thread:rp-reviewer";
const FRESH = "thread:rp-fresh";
const PROJECT_ID = ProjectId.make("project:rp");

const makeScope = (namespace: string): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment:rp"),
  requestNamespace: namespace,
  thread: {
    threadId: ThreadId.make(ROOT),
    providerSessionId: namespace,
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
});

const vcsLayer = VcsProcess.layer.pipe(Layer.provide(NodeServices.layer));

type Dispatch = Parameters<typeof launchPlanNode<string>>[0]["dispatch"];
type Launch = Parameters<Dispatch>[0];

const recorder =
  (seen: Array<Launch>, child = REV, task = "task-rev"): Dispatch =>
  (launch) =>
    Effect.sync(() => {
      seen.push(launch);
      return { childThreadId: child, taskId: task, raw: "ok" };
    });

const reviewerWorld = () =>
  new Phase3World().idle(ROOT).idle(REV).idle(FRESH).task(ROOT, {
    id: "task-rev",
    childThreadId: REV,
    status: "completed",
  });

const env = (world: Phase3World) =>
  Layer.mergeAll(layerWithRoots([ROOT]), world.layer, NodeServices.layer, vcsLayer);

const reviewPlan = Effect.gen(function* () {
  const store = yield* OrchStore;
  yield* member(REV, ROOT, ROOT, {
    roleSlug: "reviewer",
    roleSource: "orch_delegate",
    taskId: "task-rev",
  });
  const view = yield* initPlan({
    rootThreadId: ROOT,
    callerId: ROOT,
    title: "Review Plan",
    nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
  });
  return { store, planId: view.plan!.planId };
});

const launch = (
  dispatch: Dispatch,
  over: {
    clientRequestId?: string;
    freshReview?: boolean;
    isolation?: "shared" | "worktree";
    reviewer?: {
      roleSlug: string;
      excludeModels?: ReadonlyArray<string>;
      runtimeMode?: string;
      interactionMode?: string;
    };
  } = {},
) =>
  launchPlanNode({
    scope: makeScope("session-1"),
    rootThreadId: ROOT,
    callerKind: "root",
    planNodeId: "rv",
    task: "Re-check the fixes.",
    dispatch,
    ...over,
  });

describe("a review plan node's relaunch", () => {
  it.effect("sends the re-check to its previous reviewer and replays idempotently", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      expect(seen[0]!.reuse).toBeUndefined();
      expect(seen[0]!.note).toBeUndefined();
      expect(seen[0]!.task).toContain("## Plan Scope: rv");
      yield* store.plans.transitionNodeToPending(planId, "rv");
      expect((yield* store.plans.getNode(planId, "rv"))?.lastThreadId).toBe(REV);

      yield* launch(recorder(seen), { clientRequestId: "alias-1" });
      const reused = seen[1]!;
      expect(reused.reuse).toEqual({ threadId: REV, round: 2 });
      expect(reused.task.startsWith(`[Plan ${planId} node rv, re-check round 2]`)).toBe(true);
      expect(reused.task).toContain("Re-check the fixes.");
      expect(reused.task).not.toContain("## Plan Scope");
      expect(reused.clientRequestId).toMatch(new RegExp(`^plan:${planId}:rv:la_`));
      const running = (yield* store.plans.getNode(planId, "rv"))!;
      expect(running).toMatchObject({
        status: "running",
        launchCount: 2,
        threadId: REV,
        taskId: "task-rev",
        clientRequestAlias: "alias-1",
      });
      expect(running.dispatchCommandId).toMatch(/^plan-reuse:/);

      yield* launch(recorder(seen), { clientRequestId: "alias-1" });
      expect(seen[2]).toMatchObject({
        reuse: { threadId: REV, round: 2 },
        task: reused.task,
        clientRequestId: reused.clientRequestId,
      });
      expect((yield* store.plans.getNode(planId, "rv"))?.launchCount).toBe(2);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("launches a new reviewer and says why when the old one was cancelled", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      world.task(ROOT, { id: "task-rev", childThreadId: REV, status: "cancelled" });
      yield* launch(recorder(seen, FRESH, "task-fresh"));
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.task).toContain("## Plan Scope: rv");
      expect(seen[1]!.note).toContain("was not reused: its task was cancelled");
      const node = (yield* store.plans.getNode(planId, "rv"))!;
      expect(node).toMatchObject({ launchCount: 2, threadId: FRESH, lastThreadId: REV });
      expect(node.dispatchCommandId).not.toMatch(/^plan-reuse:/);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("launches a new reviewer when the old thread is gone or its member was deleted", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* store.softDeleteMember(REV, "2026-01-01T00:00:00.000Z");
      yield* launch(recorder(seen, FRESH, "task-fresh"));
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.note).toContain("its thread was deleted");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("starts a new reviewer on freshReview even when the old one is reusable", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* launch(recorder(seen, FRESH, "task-fresh"), { freshReview: true });
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.note).toBeUndefined();
      expect(seen[1]!.task).toContain("## Plan Scope: rv");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("names the new head and the previous one in the re-check", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-rp-git-" });
      const git = (args: ReadonlyArray<string>) =>
        runRawGit({ operation: "rp", cwd: dir, args, maxOutputBytes: 65536 });
      const head = Effect.map(git(["rev-parse", "HEAD"]), (res) =>
        res.stdout.toString("ascii").trim(),
      );
      yield* git(["init", "-b", "main"]);
      yield* git(["config", "user.email", "t@e.com"]);
      yield* git(["config", "user.name", "T"]);
      yield* fs.writeFileString(path.join(dir, "a.ts"), "export const a = 1;\n");
      yield* git(["add", "a.ts"]);
      yield* git(["commit", "-m", "one"]);
      const first = yield* head;
      world.thread(ROOT, { projectId: PROJECT_ID, worktreePath: dir } as never);
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      expect((yield* store.plans.getNode(planId, "rv"))?.claimRootHead).toBe(first);
      yield* fs.writeFileString(path.join(dir, "a.ts"), "export const a = 2;\n");
      yield* git(["commit", "-am", "two"]);
      const second = yield* head;
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* launch(recorder(seen));
      expect(seen[1]!.task.split("\n")[0]).toBe(
        `[Plan ${planId} node rv, re-check round 2] Review head ${second} (previous ${first}).`,
      );
    }).pipe(Effect.scoped, Effect.provide(env(world)));
  });
});

describe("a review plan node's reuse constraints", () => {
  const relaunch = (
    world: Phase3World,
    over: Parameters<typeof launch>[1],
    setup: Effect.Effect<unknown, OrchStoreError, OrchStore> = Effect.void,
  ) => {
    resetPlanRuntimeForTests();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      yield* setup;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* launch(recorder(seen, FRESH, "task-fresh"), over);
      return seen[1]!;
    }).pipe(Effect.provide(env(world)));
  };

  it.effect("reuses the reviewer when every requirement holds", () => {
    const world = reviewerWorld().idle(REV, { worktreePath: "/wt/rev" } as never);
    return relaunch(world, {
      isolation: "worktree",
      reviewer: {
        roleSlug: "reviewer",
        excludeModels: ["other-model"],
        runtimeMode: "full-access",
      },
    }).pipe(
      Effect.map((second) => {
        expect(second.reuse).toEqual({ threadId: REV, round: 2 });
      }),
    );
  });

  it.effect("starts a new reviewer when the role differs", () =>
    relaunch(reviewerWorld(), { reviewer: { roleSlug: "spec-reviewer" } }).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("was not reused: it ran as role reviewer, not spec-reviewer");
      }),
    ),
  );

  it.effect("starts a new reviewer when its recorded subject is another plan node", () =>
    relaunch(reviewerWorld(), {}, member(REV, ROOT, ROOT, { reviewSubject: "plan:other:rv" })).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("it reviews a different subject");
      }),
    ),
  );

  it.effect("starts a new reviewer when its model is excluded", () =>
    Effect.gen(function* () {
      for (const excluded of ["gpt-5", "codex/gpt-5"]) {
        const second = yield* relaunch(reviewerWorld(), {
          reviewer: { roleSlug: "reviewer", excludeModels: [excluded] },
        });
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("is excluded by excludeModels");
      }
    }),
  );

  it.effect("starts a new reviewer when its runtime mode differs from the request", () =>
    relaunch(reviewerWorld(), {
      reviewer: { roleSlug: "reviewer", runtimeMode: "approval-required" },
    }).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("it runs in full-access mode, not approval-required");
      }),
    ),
  );

  it.effect(
    "starts a new reviewer when worktree isolation is asked and its checkout is shared",
    () =>
      Effect.gen(function* () {
        const shared = yield* relaunch(reviewerWorld(), { isolation: "worktree" });
        expect(shared.reuse).toBeUndefined();
        expect(shared.note).toContain("shared checkout");
        const sameAsRoot = yield* relaunch(
          reviewerWorld()
            .idle(ROOT, { worktreePath: "/wt/root" } as never)
            .idle(REV, { worktreePath: "/wt/root" } as never),
          { isolation: "worktree" },
        );
        expect(sameAsRoot.reuse).toBeUndefined();
      }),
  );

  it.effect("starts a new reviewer when the old one's thread was archived", () =>
    relaunch(
      reviewerWorld().idle(REV, { archivedAt: "2026-01-01T00:00:00.000Z" } as never),
      {},
    ).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("was not reused: its thread is archived");
      }),
    ),
  );
});

const handlerEnv = (world: Phase3World) => {
  const delegated: Array<string> = [];
  const sent: Array<Record<string, unknown>> = [];
  const detail = (taskId: string, childThreadId: string) =>
    ({
      taskId: NodeId.make(taskId),
      childThreadId: ThreadId.make(childThreadId),
      childRunId: null,
      childNodeId: NodeId.make("node:child-root"),
      status: "running",
      workState: "working",
      hasPendingChildRuns: false,
      latestTerminalRunId: null,
      latestTerminalStatus: null,
      latestTerminalSummary: null,
      latestTerminalResultContextTransferId: null,
      providerInstanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5",
      summary: null,
      resultContextTransferId: null,
      hasPendingQuestion: false,
      pendingApproval: null,
      waitTimedOut: false,
    }) as never;
  const children = [REV, FRESH, "thread:rp-third", "thread:rp-fourth"];
  const fakeMcp = Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({
    delegateTask: () =>
      Effect.sync(() => {
        const index = delegated.length;
        const child = children[index]!;
        delegated.push(child);
        world.idle(child).task(ROOT, {
          id: `node:task-${index}`,
          childThreadId: child,
          status: "completed",
        });
        return detail(`node:task-${index}`, child);
      }),
    sendToThread: (_scope, input) =>
      Effect.sync(() => {
        sent.push(input as never);
        return {
          threadId: input.threadId,
          messageId: "message:rp",
          runId: "run:rp",
          taskId: NodeId.make("node:task-recheck"),
          status: "running",
          delivery: "queued",
        } as never;
      }),
    taskStatus: (_scope, taskId) => Effect.succeed(detail(taskId, REV)),
  });
  const threads = Layer.mock(ThreadManagementService.ThreadManagementService)({
    hasReceipt: () => Effect.succeed(false),
    getThreadShell: (id) =>
      Effect.sync(() => {
        const base = world.shells.get(id);
        return base === undefined
          ? null
          : ({
              ...liveThreadShell(id),
              projectId: PROJECT_ID,
              modelSelection: { instanceId: "codex", model: "gpt-5" },
              runtimeMode: "full-access",
              ...base,
            } as never);
      }),
    getThreadRecords: (id, _fields, filter) =>
      Effect.succeed({
        thread: {},
        runs: [],
        subagents: (world.tasks.get(id) ?? [])
          .filter(
            (task) =>
              filter?.subagentIds === undefined || filter.subagentIds.includes(task.id as never),
          )
          .map((task) => ({
            id: task.id,
            origin: "app_owned",
            status: task.status,
            result: null,
            childThreadId: task.childThreadId,
          })),
      } as never),
    listAppOwnedChildThreadIds: () => Effect.succeed([]),
  });
  const layer = McpToolAccess.HandlersLayer.layer(rolesHandlersLayer).pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        threads,
        layerWithRoots([ROOT]),
        NodeServices.layer,
        vcsLayer,
        fakeMcp,
        ServerSettings.layerTest({ providerInstances: {} } as never),
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([]),
          refreshInstance: () => Effect.succeed([]),
          refreshWorkspaceSnapshot: () => Effect.succeed([]),
        }),
        Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
          list: () => Effect.succeed([]),
        } as never),
        Layer.mock(ProjectService.ProjectService)({
          getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: "/work" } as never),
        }),
      ),
    ),
  );
  return { delegated, sent, layer };
};

const enableMode = Effect.gen(function* () {
  const store = yield* OrchStore;
  applyMode(yield* store.putMode(ROOT, { enabled: true, maxDepth: 2, source: "owner" }, 1));
  yield* saveRole("reviewer", { chain: [], expectedRevision: 1 });
});

const callDelegate = (params: Record<string, unknown>) =>
  Effect.gen(function* () {
    const toolkit = yield* OrchRolesToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_delegate", params as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    return parts.at(-1)!;
  }).pipe(Effect.provide(scopeFor(ROOT)));

const failureOf = (part: { readonly result: unknown }) =>
  (part.result as OrchestratorMcpFailure).message;

describe("t3_orch_delegate reviewer continuity", () => {
  it.effect("keeps a reviewer per subject and lets freshReview with a reason start another", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const store = yield* OrchStore;
      const first = yield* callDelegate({ role: "reviewer", task: "Review", subject: " PR-12 " });
      expect(first.isFailure).toBe(false);
      expect(yield* store.getMember(REV)).toMatchObject({
        reviewSubject: "pr-12",
        roleSlug: "reviewer",
      });

      const again = yield* callDelegate({ role: "reviewer", task: "Re-check", subject: "pr-12" });
      expect(again.isFailure).toBe(true);
      expect(failureOf(again)).toContain(`"threadId":"${REV}"`);
      expect(failureOf(again)).toContain('subject "pr-12"');
      expect(delegated).toEqual([REV]);

      const other = yield* callDelegate({ role: "reviewer", task: "Review", subject: "pr-13" });
      expect(other.isFailure).toBe(false);

      const noReason = yield* callDelegate({
        role: "reviewer",
        task: "Second",
        subject: "pr-12",
        freshReview: true,
      });
      expect(noReason.isFailure).toBe(true);
      expect(failureOf(noReason)).toContain("freshReview needs a reason");
      const blankReason = yield* callDelegate({
        role: "reviewer",
        task: "Second",
        subject: "pr-12",
        freshReview: true,
        reason: "   ",
      });
      expect(failureOf(blankReason)).toContain("freshReview needs a reason");
      expect(delegated).toHaveLength(2);

      const fresh = yield* callDelegate({
        role: "reviewer",
        task: "Second",
        subject: "pr-12",
        freshReview: true,
        reason: " independent opinion ",
      });
      expect(fresh.isFailure).toBe(false);
      expect((fresh.result as { route: { freshReview?: unknown } }).route.freshReview).toEqual({
        reason: "independent opinion",
      });
      expect(delegated).toHaveLength(3);
    }).pipe(Effect.provide(layer));
  });

  it.effect("refuses an empty subject and ignores review fields for other roles", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const blank = yield* callDelegate({ role: "reviewer", task: "Review", subject: "   " });
      expect(blank.isFailure).toBe(true);
      expect(failureOf(blank)).toContain("subject must be");
      for (const index of [0, 1]) {
        const plain = yield* callDelegate({
          role: "implementer",
          task: `Build ${index}`,
          subject: "pr-1",
        });
        expect(plain.isFailure).toBe(false);
      }
      expect(delegated).toHaveLength(2);
    }).pipe(Effect.provide(layer));
  });

  it.effect("re-checks a plan review node through its reviewer and reports it as reused", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, sent, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Plan",
        nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
      });
      const planId = view.plan!.planId;
      const first = yield* callDelegate({ role: "reviewer", planNodeId: "rv", task: "Review" });
      expect(first.isFailure).toBe(false);
      expect(yield* store.getMember(REV)).toMatchObject({
        reviewSubject: `plan:${planId}:rv`,
        roleSlug: "reviewer",
      });
      yield* store.plans.transitionNodeToPending(planId, "rv");

      const second = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv",
        task: "Re-check the fixes.",
      });
      expect(second.isFailure).toBe(false);
      expect(delegated).toEqual([REV]);
      expect(sent).toHaveLength(1);
      expect(sent[0]).toMatchObject({ threadId: REV, mode: "queue" });
      expect(String(sent[0]!.message)).toContain(`[Plan ${planId} node rv, re-check round 2]`);
      expect(String(sent[0]!.message)).toContain("Re-check the fixes.");
      expect(second.result).toMatchObject({
        childThreadId: REV,
        reused: { previousThreadId: REV, round: 2 },
        route: { via: "reused" },
        guidelines: null,
      });
      expect((yield* store.plans.getNode(planId, "rv"))?.taskId).toBe("node:task-recheck");

      yield* store.plans.transitionNodeToPending(planId, "rv");
      const fresh = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv",
        task: "Another view",
        freshReview: true,
        reason: "second opinion",
      });
      expect(fresh.isFailure).toBe(false);
      expect(delegated).toEqual([REV, FRESH]);
      expect(sent).toHaveLength(1);
    }).pipe(Effect.provide(layer));
  });
  it.effect("never re-checks through a reviewer whose model excludeModels rules out", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, sent, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Plan",
        nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
      });
      const planId = view.plan!.planId;
      yield* callDelegate({ role: "reviewer", planNodeId: "rv", task: "Review" });
      yield* store.plans.transitionNodeToPending(planId, "rv");
      const second = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv",
        task: "Re-check",
        excludeModels: ["gpt-5"],
      });
      expect(sent).toHaveLength(0);
      expect(delegated).toEqual([REV]);
      expect(second.isFailure).toBe(true);
      expect(failureOf(second)).toContain("excludeModels");
    }).pipe(Effect.provide(layer));
  });

  it.effect(
    "falls back to fresh when interactionMode differs or the prior review result is unsettled",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World()
        .idle(ROOT)
        .idle(REV, {
          interactionMode: "default",
          forkedFrom: { type: "node", nodeId: NodeId.make("task-rev") },
        } as never)
        .idle(FRESH)
        .task(ROOT, {
          id: "task-rev",
          childThreadId: REV,
          status: "completed",
          result: "approved",
        });
      return Effect.gen(function* () {
        const { store, planId } = yield* reviewPlan;
        const seen: Array<Launch> = [];
        yield* launch(recorder(seen), { reviewer: { roleSlug: "reviewer" } });
        yield* store.plans.transitionNodeToPending(planId, "rv");
        yield* launch(recorder(seen, FRESH, "task-plan-mode"), {
          reviewer: { roleSlug: "reviewer", interactionMode: "plan" },
        });
        expect(seen[1]!.reuse).toBeUndefined();
        expect(seen[1]!.note).toContain("interaction mode");

        world.task(ROOT, {
          id: "task-rev",
          childThreadId: REV,
          status: "completed",
          result: null,
        });
        yield* store.plans.transitionNodeToPending(planId, "rv");
        yield* store.plans.claimNode(planId, "rv", {
          launchAttemptId: "la_set_last",
          dispatchCommandId: "cmd-last",
          clientRequestAlias: null,
          claimRootHead: null,
        });
        yield* store.plans.bindNodeExecution(planId, "rv", {
          launchAttemptId: "la_set_last",
          threadId: REV,
          taskId: "task-rev",
        });
        yield* store.plans.transitionNodeToPending(planId, "rv");
        yield* launch(recorder(seen, FRESH, "task-unsettled"), {
          reviewer: { roleSlug: "reviewer" },
        });
        expect(seen[2]!.reuse).toBeUndefined();
        expect(seen[2]!.note).toContain("previous result has not reached the parent");
      }).pipe(Effect.provide(env(world)));
    },
  );
});
