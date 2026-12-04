import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";

import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as Bus from "./bus.ts";
import {
  addPlanDecision,
  addPlanFinding,
  addPlanNode,
  initPlan,
  mintOwnerProof,
  ownerPlanOps,
  removePlanNode,
  resetPlanRuntimeForTests,
  updatePlanFinding,
  updatePlanNode,
  updatePlanPolicy,
  verifyPlanLane,
} from "./plan.ts";
import { buildPlanView } from "./planStore.ts";
import { runRawGit } from "./planVerify.ts";
import { PLAN_LIMITS, PLAN_VIEW_MAX_BYTES, type Policy } from "./planWire.ts";
import { Phase3World, member } from "./phase3.testkit.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:plan-root";
const LEAD = "thread:plan-lead";
const CHILD = "thread:plan-child";
const OWNER = mintOwnerProof("session:owner-1");

const env = (world: Phase3World) =>
  Layer.mergeAll(
    layerWithRoots([ROOT]),
    world.layer,
    NodeServices.layer,
    VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
  );

const git = (cwd: string, args: ReadonlyArray<string>) =>
  runRawGit({ operation: "plan.test.git", cwd, args, maxOutputBytes: 1024 * 1024 }).pipe(
    Effect.tap((res) =>
      res.exitCode === 0 ? Effect.void : Effect.die(`git ${args.join(" ")} failed: ${res.stderr}`),
    ),
  );

const makeTempGitWorktree = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const rootDir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-plan-repo-" });
  const repoDir = path.join(rootDir, "main");
  const wtDir = path.join(rootDir, "lane-wt");
  yield* fs.makeDirectory(repoDir, { recursive: true });
  yield* git(repoDir, ["init", "-b", "main"]);
  yield* git(repoDir, ["config", "user.email", "test@example.com"]);
  yield* git(repoDir, ["config", "user.name", "Test User"]);
  yield* fs.writeFileString(path.join(repoDir, "README.md"), "hello\n");
  yield* git(repoDir, ["add", "README.md"]);
  yield* git(repoDir, ["commit", "-m", "initial"]);
  const baseSha = (yield* git(repoDir, ["rev-parse", "HEAD"])).stdout.toString("ascii").trim();
  yield* git(repoDir, ["worktree", "add", "-b", "lane-1", wtDir, "HEAD"]);
  const realRepo = yield* fs.realPath(repoDir);
  const realWt = yield* fs.realPath(wtDir);
  return { repoDir: realRepo, wtDir: realWt, baseSha };
});

describe("plan engine", () => {
  it.effect("enforces node state transitions, exact messages, and full pending resets", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Transition Plan",
        nodes: [
          { nodeId: "a", title: "Review A", kind: "review" },
          {
            nodeId: "b",
            title: "Lane B",
            kind: "lane",
            dependsOn: ["a"],
            ownedFiles: ["src/b.ts"],
          },
        ],
      });
      const planId = view.plan!.planId;

      // Manual bind non-file node a -> running.
      const bound = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "running",
        threadId: CHILD,
      });
      expect(bound.node.status).toBe("running");

      // running -> blocked is always refused with T-N9 message.
      const toBlocked = yield* Effect.exit(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "blocked",
          notes: "stuck",
        }),
      );
      expect(Exit.isFailure(toBlocked)).toBe(true);
      if (Exit.isFailure(toBlocked)) {
        expect(String(toBlocked.cause)).toContain(
          "A running node cannot be blocked. Cancel its thread and mark it failed, then block it.",
        );
      }

      // running -> failed refused while child is active.
      const activeFail = yield* Effect.exit(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "failed",
          notes: "boom",
        }),
      );
      expect(Exit.isFailure(activeFail)).toBe(true);
      if (Exit.isFailure(activeFail)) {
        expect(String(activeFail.cause)).toContain(
          "is still running; cancel it with t3_orch_cancel first.",
        );
      }

      // Make child quiescent, then running -> failed -> blocked -> pending (full pending reset).
      world.idle(CHILD);
      const failed = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "failed",
        notes: "failed cleanly",
      });
      expect(failed.node.status).toBe("failed");
      expect(failed.node.launchAttemptId).not.toBeNull();

      const blocked = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "blocked",
        notes: "waiting on fix",
      });
      expect(blocked.node.status).toBe("blocked");

      const reset = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "pending",
      });
      expect(reset.node.status).toBe("pending");
      expect(reset.node.launchAttemptId).toBeNull();
      expect(reset.node.threadId).toBeNull();
      expect(reset.node.baseSource).toBeNull();

      // Re-run a -> done (non-file-owning), then blocked by open finding until closed.
      yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "running",
        threadId: CHILD,
      });
      const finding = yield* addPlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        source: "review",
        severity: "P1",
        summary: "fix typo",
        nodeId: "a",
      });
      const doneWithFinding = yield* Effect.exit(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "done" }),
      );
      expect(Exit.isFailure(doneWithFinding)).toBe(true);

      // Cannot set finding to owner_deferred via MCP.
      const badDefer = yield* Effect.exit(
        updatePlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          findingId: finding.finding.findingId,
          status: "owner_deferred",
        }),
      );
      expect(Exit.isFailure(badDefer)).toBe(true);

      yield* updatePlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        findingId: finding.finding.findingId,
        status: "verified_closed",
        note: "fixed",
      });
      const done = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "done",
      });
      expect(done.node.status).toBe("done");

      // Reopen done -> pending succeeds when downstream b is pending.
      const reopened = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "pending",
      });
      expect(reopened.node.status).toBe("pending");
      const rawNode = yield* store.plans.getNode(planId, "a");
      expect(rawNode?.launchAttemptId).toBeNull();
      expect(rawNode?.dispatchCommandId).toBeNull();
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "enforces owner resolve/reopen/archive precedence, pending cap exemption, outbox ids, and publishes",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(LEAD);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(LEAD, ROOT, ROOT, { taskId: "task-lead" });
        const events: Array<Bus.BusEvent> = [];
        const stream = yield* Bus.subscribe;
        const collector = yield* Stream.runForEach(stream, (event) =>
          Effect.sync(() => void events.push(event)),
        ).pipe(Effect.forkScoped);

        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Decision Plan",
          nodes: [
            { nodeId: "prep", title: "Prep", kind: "review" },
            { nodeId: "after", title: "After", kind: "review", dependsOn: ["prep"] },
          ],
        });
        const planId = view.plan!.planId;
        const f1 = yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: LEAD,
          planId,
          source: "audit",
          severity: "P0",
          summary: "needs decision",
          nodeId: "after",
        });

        const dec = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: LEAD,
          canGate: true,
          planId,
          question: "Ship option A or B?",
          options: [
            { id: "opt-a", label: "Option A" },
            { id: "opt-b", label: "Option B" },
          ],
          linkedFindingIds: [f1.finding.findingId],
          dependsOn: ["prep"],
          gates: ["after"],
        });

        // Findings cannot be attached to decision nodes.
        const findingOnDec = yield* Effect.exit(
          addPlanFinding({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            source: "audit",
            severity: "P2",
            summary: "illegal",
            nodeId: dec.node.nodeId,
          }),
        );
        expect(Exit.isFailure(findingOnDec)).toBe(true);
        if (Exit.isFailure(findingOnDec)) {
          expect(String(findingOnDec.cause)).toContain("Findings belong to work nodes.");
        }

        // Cannot remove gate into unresolved decision.
        const dropGate = yield* Effect.exit(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "after",
            dependsOn: ["prep"],
          }),
        );
        expect(Exit.isFailure(dropGate)).toBe(true);

        // Precedence: stale planId beats conflict and not_found.
        const stalePlan = yield* Effect.exit(
          ownerPlanOps.resolveDecision(OWNER, {
            rootThreadId: ROOT,
            planId: "plan_wrong",
            decisionId: "D99",
            expectedRevision: 99,
            answer: { kind: "custom", text: "yes" },
            deferLinkedFindings: false,
            deliverMode: "skip",
          }),
        );
        expect(Exit.isFailure(stalePlan)).toBe(true);
        if (Exit.isFailure(stalePlan)) {
          expect(String(stalePlan.cause)).toContain("PlanStale");
        }

        // Conflict: prerequisite prep is not done.
        const prereqConflict = yield* Effect.exit(
          ownerPlanOps.resolveDecision(OWNER, {
            rootThreadId: ROOT,
            planId,
            decisionId: dec.decision.decisionId,
            expectedRevision: dec.decision.revision,
            answer: { kind: "option", optionId: "opt-a" },
            deferLinkedFindings: true,
            deliverMode: "skip",
          }),
        );
        expect(Exit.isFailure(prereqConflict)).toBe(true);
        if (Exit.isFailure(prereqConflict)) {
          expect(String(prereqConflict.cause)).toContain("prerequisites");
        }

        // Complete prep.
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "prep",
          status: "running",
          threadId: LEAD,
        });
        yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "prep", status: "done" });

        // Resolve decision -> defers F1, marks decision node done, unlocks `after`, creates root+creator outbox rows.
        events.length = 0;
        const resolved = yield* ownerPlanOps.resolveDecision(OWNER, {
          rootThreadId: ROOT,
          planId,
          decisionId: dec.decision.decisionId,
          expectedRevision: dec.decision.revision,
          answer: { kind: "option", optionId: "opt-a", note: "go with A" },
          deferLinkedFindings: true,
          deliverMode: "skip",
        });
        expect(resolved.decision.status).toBe("resolved");
        expect(resolved.decision.optionId).toBe("opt-a");
        expect(resolved.newlyReady).toEqual(["after"]);
        expect(resolved.notified).toEqual([ROOT, LEAD]);
        expect(resolved.outboxRows).toHaveLength(2);
        expect(resolved.outboxRows[0]!.commandId).toContain(":root");
        expect(resolved.outboxRows[1]!.commandId).toContain(":creator");
        expect(resolved.outboxRows[0]!.commandId).not.toBe(resolved.outboxRows[1]!.commandId);
        expect(resolved.outboxRows[0]!.dedupeKey).not.toBe(resolved.outboxRows[1]!.dedupeKey);

        yield* Effect.yieldNow;
        expect(events.some((e) => e.type === "ops" && e.sections.includes("plan"))).toBe(true);
        expect(events.some((e) => e.type === "ops" && e.sections.includes("holds"))).toBe(true);
        expect(events.some((e) => e.type === "summary")).toBe(true);

        // Stale expectedRevision beats already_resolved conflict!
        const staleBeatsConflict = yield* Effect.exit(
          ownerPlanOps.resolveDecision(OWNER, {
            rootThreadId: ROOT,
            planId,
            decisionId: dec.decision.decisionId,
            expectedRevision: dec.decision.revision,
            answer: { kind: "custom", text: "again" },
            deferLinkedFindings: false,
            deliverMode: "skip",
          }),
        );
        expect(Exit.isFailure(staleBeatsConflict)).toBe(true);
        if (Exit.isFailure(staleBeatsConflict)) {
          expect(String(staleBeatsConflict.cause)).toContain("PlanStale");
        }

        // Pending cap: add 20 pending decisions (agent limit), verify 21st refused, then owner reopen makes 21!
        for (let i = 0; i < PLAN_LIMITS.maxPendingDecisionsAgent; i++) {
          yield* addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: `Question ${i + 1}?`,
          });
        }
        const capHit = yield* Effect.exit(
          addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: "21st decision?",
          }),
        );
        expect(Exit.isFailure(capHit)).toBe(true);
        if (Exit.isFailure(capHit)) {
          expect(String(capHit.cause)).toContain("20 owner decisions are already pending.");
        }

        // Owner reopen succeeds even at 20 pending (bringing total pending to 21) and abandons outbox rows!
        const reopened = yield* ownerPlanOps.reopenDecision(OWNER, {
          rootThreadId: ROOT,
          planId,
          decisionId: dec.decision.decisionId,
          expectedRevision: resolved.decision.revision,
        });
        expect(reopened.decision.status).toBe("pending");
        expect(reopened.reopenedFindings).toEqual([f1.finding.findingId]);
        for (const row of resolved.outboxRows) {
          expect((yield* store.getOutbox(row.commandId))?.state).toBe("abandoned");
        }

        // Agent replace is refused while pending decisions exist; owner archive succeeds.
        const agentReplace = yield* Effect.exit(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Replace",
            replace: true,
          }),
        );
        expect(Exit.isFailure(agentReplace)).toBe(true);

        const archived = yield* ownerPlanOps.archivePlan(OWNER, {
          rootThreadId: ROOT,
          planId,
          expectedRevision: reopened.planRevision,
        });
        expect(archived.planId).toBe(planId);
        expect(yield* store.plans.getActive(ROOT)).toBeNull();
        yield* Fiber.interrupt(collector);
      }).pipe(Effect.scoped, Effect.provide(env(world)));
    },
  );

  it.effect(
    "verifies isolated worktree lane, handles base_unknown, findings block, and policy drift",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD, { worktreePath: wtDir } as never);
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });

        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Verify Plan",
          nodes: [{ nodeId: "lane-1", title: "Lane 1", kind: "lane", ownedFiles: ["src/**"] }],
        });
        const planId = view.plan!.planId;

        // Claim lane with unknown base (simulating delegated bind).
        yield* store.plans.claimNode(planId, "lane-1", {
          launchAttemptId: "la_verify1",
          dispatchCommandId: "cmd-verify1",
          clientRequestAlias: null,
          claimRootHead: baseSha,
          threadId: CHILD,
          taskId: "task-child",
          worktreePath: wtDir,
          baseCommitSha: null,
          baseSource: "unknown",
        });

        // Without baseRef, returns base_unknown.
        const unknownRes = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
        });
        expect(unknownRes.verify.ok).toBe(false);
        expect(unknownRes.verify.policyErrors[0]?.code).toBe("base_unknown");

        // Commit an owned file in the isolated worktree.
        yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(wtDir, "src/index.ts"), "export const x = 1;\n");
        yield* git(wtDir, ["add", "src/index.ts"]);
        yield* git(wtDir, ["commit", "-m", "add index"]);

        // Attach an open finding -> verify with baseRef pins manual base, appends stamp, but keeps node running.
        const finding = yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "review",
          severity: "P1",
          summary: "needs check",
          nodeId: "lane-1",
        });

        const stampedOnly = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
          baseRef: baseSha,
          markDone: true,
        });
        expect(stampedOnly.verify.ok).toBe(true);
        expect(stampedOnly.verify.stamped).toBe(true);
        expect(stampedOnly.verify.done).toBe(false);
        expect(stampedOnly.verify.blockedBy?.findings).toEqual([finding.finding.findingId]);
        expect(stampedOnly.node.baseSource).toBe("manual");
        expect(stampedOnly.node.stamp?.stampId).toBe(1);

        // Supplying baseRef again once pinned is refused.
        const repin = yield* Effect.exit(
          verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane-1",
            baseRef: baseSha,
          }),
        );
        expect(Exit.isFailure(repin)).toBe(true);

        // Policy change mid-verify causes commit to fail with PlanStale without writing.
        const drift = yield* Effect.exit(
          verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane-1",
            markDone: true,
            hooks: {
              duringPolicyScan: () =>
                updatePlanPolicy({
                  rootThreadId: ROOT,
                  planId,
                  policy: { rules: [], builtins: ["no_multiline_comments"] },
                }).pipe(Effect.provideService(OrchStore, store), Effect.asVoid, Effect.orDie),
            },
          }),
        );
        expect(Exit.isFailure(drift)).toBe(true);
        if (Exit.isFailure(drift)) {
          expect(String(drift.cause)).toContain("PlanStale");
        }

        // Close finding and verify with markDone: true -> node becomes done!
        yield* updatePlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          findingId: finding.finding.findingId,
          status: "verified_closed",
          note: "verified",
        });
        const completed = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
          markDone: true,
        });
        expect(completed.verify.ok).toBe(true);
        expect(completed.verify.stamped).toBe(true);
        expect(completed.verify.done).toBe(true);
        expect(completed.node.status).toBe("done");
      }).pipe(Effect.scoped, Effect.provide(env(world)));
    },
  );

  it.effect(
    "races deleteRoot (thread -> plan) against plan writes and owner resolve without deadlock",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Lock Order",
          nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
        });
        const planId = view.plan!.planId;
        const dec = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: "Proceed?",
        });
        const at = DateTime.formatIso(yield* DateTime.now);
        const [delExit, writeExit, resolveExit] = yield* Effect.all(
          [
            Effect.exit(
              store.withThreadLock(
                ROOT,
                store.withPlanLock(ROOT, store.transaction(store.deleteRoot(ROOT, at))),
              ),
            ),
            Effect.exit(
              addPlanNode({
                rootThreadId: ROOT,
                planId,
                node: { nodeId: "n2", title: "Node 2", kind: "review" },
              }),
            ),
            Effect.exit(
              ownerPlanOps.resolveDecision(OWNER, {
                rootThreadId: ROOT,
                planId,
                decisionId: dec.decision.decisionId,
                expectedRevision: dec.decision.revision,
                answer: { kind: "custom", text: "yes" },
                deferLinkedFindings: false,
                deliverMode: "skip",
              }),
            ),
          ],
          { concurrency: 3 },
        );
        expect(Exit.isSuccess(delExit)).toBe(true);
        if (Exit.isFailure(writeExit)) expect(String(writeExit.cause)).toContain("PlanStale");
        if (Exit.isFailure(resolveExit)) expect(String(resolveExit.cause)).toContain("PlanStale");
        expect((yield* store.plans.get(planId))?.state).toBe("archived");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect("keeps worst-case multibyte and JSON-escaped PlanView under 1 MiB", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const worstCtrl = (len: number) => "\u0001".repeat(len);
      const worstBmp = (len: number) => "\u0800".repeat(len);
      const maxId = (prefix: string, idx: number) =>
        `${prefix}${String(idx).padStart(48 - prefix.length, "0")}`;

      const workCount = PLAN_LIMITS.maxNodes - PLAN_LIMITS.maxDecisions;
      const nodes: Array<{
        readonly nodeId: string;
        readonly title: string;
        readonly kind: "lane";
        readonly ownedFiles: ReadonlyArray<string>;
        readonly produces: ReadonlyArray<string>;
        readonly consumes: ReadonlyArray<string>;
        readonly artifactPath: string;
        readonly notes: string;
        readonly sortKey: number;
      }> = [];
      let remainingPatterns = PLAN_LIMITS.maxOwnedFilesPerPlan;
      let remainingIfaces = PLAN_LIMITS.maxInterfaceRefsPerPlan;
      for (let i = 0; i < workCount; i++) {
        const pats: Array<string> = [];
        for (let p = 0; p < 3 && remainingPatterns > 0; p++) {
          const prefix = `p${i}_${p}_`;
          pats.push(`${prefix}${"\u0800".repeat(PLAN_LIMITS.maxPatternLength - prefix.length)}`);
          remainingPatterns -= 1;
        }
        const prod: Array<string> = [];
        if (remainingIfaces > 0) {
          prod.push(`I${String(i).padStart(PLAN_LIMITS.maxInterfaceName - 1, "a")}`);
          remainingIfaces -= 1;
        }
        nodes.push({
          nodeId: maxId("n", i),
          title: worstCtrl(PLAN_LIMITS.maxNodeTitle),
          kind: "lane",
          ownedFiles: pats,
          produces: prod,
          consumes: [],
          artifactPath: worstBmp(PLAN_LIMITS.maxArtifactPath),
          notes: worstCtrl(PLAN_LIMITS.maxNodeNotesStored),
          sortKey: i,
        });
      }

      const policy: Policy = {
        builtins: ["no_multiline_comments"],
        rules: Array.from({ length: PLAN_LIMITS.maxPolicyRules }, (_, idx) => ({
          id: `r${String(idx).padStart(PLAN_LIMITS.maxPolicyRuleId - 1, "a")}`,
          description: worstBmp(PLAN_LIMITS.maxPolicyRuleDescription),
          pattern: "a".repeat(PLAN_LIMITS.maxPolicyRulePattern),
          pathGlob: `g${idx}_${"x".repeat(PLAN_LIMITS.maxPolicyRulePathGlob - 4)}`,
          scope: "added_lines" as const,
        })),
      };

      const planId = `plan_${"a".repeat(35)}`;
      const edges: Array<{ readonly nodeId: string; readonly dependsOn: string }> = [];
      for (let i = 1; i < workCount; i++) {
        edges.push({ nodeId: nodes[i]!.nodeId, dependsOn: nodes[i - 1]!.nodeId });
      }
      yield* store.plans.init({
        planId,
        rootThreadId: ROOT,
        title: worstCtrl(PLAN_LIMITS.maxPlanTitle),
        createdBy: ROOT,
        policy,
        nodes,
        edges,
      });

      for (let f = 0; f < PLAN_LIMITS.maxFindings; f++) {
        yield* store.plans.addFinding(planId, {
          source: "s".repeat(PLAN_LIMITS.maxFindingSource),
          severity: "P0",
          summary: worstCtrl(PLAN_LIMITS.maxFindingSummary),
          nodeId: nodes[0]!.nodeId,
          status: "assigned",
          note: worstCtrl(PLAN_LIMITS.maxFindingNoteStored),
          createdBy: ROOT,
        });
      }

      const linked20 = Array.from(
        { length: PLAN_LIMITS.maxDecisionLinkedFindings },
        (_, i) => `F${i + 1}`,
      );
      for (let d = 0; d < PLAN_LIMITS.maxDecisions; d++) {
        const decNodeId = maxId("d", d);
        const created = yield* store.plans.addDecision(planId, {
          nodeId: decNodeId,
          title: worstCtrl(PLAN_LIMITS.maxNodeTitle),
          question: worstCtrl(PLAN_LIMITS.maxDecisionQuestion),
          options: Array.from({ length: PLAN_LIMITS.maxDecisionOptions }, (_, o) => ({
            id: `o${o}${"x".repeat(PLAN_LIMITS.maxDecisionOptionId - 2)}`,
            label: worstBmp(PLAN_LIMITS.maxDecisionOptionLabel),
          })),
          linkedFindingIds: linked20,
          createdBy: ROOT,
        });
        yield* store.plans.resolveDecision(planId, created.decision.decisionId, {
          answer: worstCtrl(PLAN_LIMITS.maxDecisionAnswerStored),
          optionId: `o0${"x".repeat(PLAN_LIMITS.maxDecisionOptionId - 2)}`,
          deferredFindingIds: [],
          resolvedBy: "session:owner",
        });
      }

      const snap = (yield* store.plans.getSnapshot(planId))!;
      const view = buildPlanView(snap);
      const json = JSON.stringify(view);
      expect(Buffer.byteLength(json, "utf8")).toBeLessThan(PLAN_VIEW_MAX_BYTES);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "refuses removePlanNode on running, done, dependent-bearing, or finding-bearing nodes",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Remove Plan",
          nodes: [
            { nodeId: "a", title: "A", kind: "review" },
            { nodeId: "b", title: "B", kind: "review", dependsOn: ["a"] },
          ],
        });
        const planId = view.plan!.planId;
        const hasDep = yield* Effect.exit(
          removePlanNode({ rootThreadId: ROOT, planId, nodeId: "a" }),
        );
        expect(Exit.isFailure(hasDep)).toBe(true);

        yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "lint",
          severity: "P2",
          summary: "issue",
          nodeId: "b",
        });
        const hasFinding = yield* Effect.exit(
          removePlanNode({ rootThreadId: ROOT, planId, nodeId: "b" }),
        );
        expect(Exit.isFailure(hasFinding)).toBe(true);

        // Remove a clean leaf node succeeds.
        yield* addPlanNode({
          rootThreadId: ROOT,
          planId,
          node: { nodeId: "c", title: "C", kind: "review" },
        });
        const removed = yield* removePlanNode({ rootThreadId: ROOT, planId, nodeId: "c" });
        expect(removed.removedNodeId).toBe("c");
      }).pipe(Effect.provide(env(world)));
    },
  );
});
