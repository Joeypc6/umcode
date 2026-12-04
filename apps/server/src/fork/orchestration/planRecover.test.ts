import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  NonNegativeInt,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import { delegateRequestKey, reserveSlot, whileDispatching } from "./admission.ts";
import {
  bootPlanRecover,
  handlePlanMetadataUpdate,
  initPlan,
  launchPlanNode,
  planDelegateNamespace,
  probeReceipt,
  recoverPlanClaim,
  resetPlanRuntimeForTests,
} from "./plan.ts";
import { Phase3World, member } from "./phase3.testkit.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:rec-root";
const CHILD1 = "thread:rec-child-1";
const CHILD2 = "thread:rec-child-2";

class FakeReceiptStore {
  readonly receipts = new Map<string, CommandReceiptStore.CommandReceiptV2>();
  failReads = false;

  put(commandId: string, status: "accepted" | "rejected", threadId = ROOT) {
    this.receipts.set(commandId, {
      commandId: CommandId.make(commandId),
      threadId: ThreadId.make(threadId),
      commandType: "delegated_task.create",
      acceptedAt: DateTime.makeUnsafe("2026-12-04T00:00:00.000Z"),
      resultSequence: NonNegativeInt.make(1),
      status,
      error: status === "rejected" ? "rejected" : null,
    });
  }

  get layer() {
    const self = this;
    return Layer.mock(CommandReceiptStore.CommandReceiptStoreV2)({
      getByCommandId: (commandId) =>
        self.failReads
          ? Effect.fail(new CommandReceiptStore.CommandReceiptStoreReadError({ commandId }))
          : Effect.succeed(Option.fromNullishOr(self.receipts.get(commandId))),
      getProjectByCommandId: () => Effect.succeedNone,
      insertIfAbsent: () => Effect.succeed(true),
      upsert: () => Effect.void,
    });
  }
}

const makeScope = (namespace: string): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment:test"),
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

const env = (world: Phase3World, receipts?: FakeReceiptStore) =>
  Layer.mergeAll(
    layerWithRoots([ROOT]),
    world.layer,
    NodeServices.layer,
    ...(receipts === undefined ? [] : [receipts.layer]),
  );

describe("plan claim recovery and server-owned dispatch", () => {
  it.effect("classifies (a) live while reserved or dispatching and keeps claim", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Live Plan",
        nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
      });
      const planId = view.plan!.planId;
      const cmdId = delegateRequestKey(planDelegateNamespace(planId, "n1"), "req-1", false);
      yield* store.plans.claimNode(planId, "n1", {
        launchAttemptId: "la_live1",
        dispatchCommandId: cmdId,
        clientRequestAlias: "caller-1",
        claimRootHead: null,
      });
      const slot = yield* reserveSlot({
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        kind: "local_delegate",
        requestKey: cmdId,
        requestNamespace: planDelegateNamespace(planId, "n1"),
        clientRequestId: "req-1",
      });
      expect(slot._tag).toBe("Reserved");

      // Reserved after restart -> (a) live.
      const res1 = yield* recoverPlanClaim(ROOT, planId, "n1", "la_live1");
      expect(res1.outcome).toBe("live");
      expect((yield* store.plans.getNode(planId, "n1"))?.status).toBe("running");

      // In-process whileDispatching -> (a) live.
      if (slot._tag === "Reserved") {
        const res2 = yield* whileDispatching(
          slot.row,
          recoverPlanClaim(ROOT, planId, "n1", "la_live1"),
        );
        expect(Option.isSome(res2) && res2.value.outcome).toBe("live");
      }
    }).pipe(Effect.provide(env(world, receipts)));
  });

  it.effect(
    "classifies (b) committed on accepted receipt, including failover activeCommandId and null worktree pin",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD2, { worktreePath: null } as never);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Failover Plan",
          nodes: [{ nodeId: "n1", title: "Lane 1", kind: "lane", ownedFiles: ["src/a.ts"] }],
        });
        const planId = view.plan!.planId;
        const originCmd = delegateRequestKey(
          planDelegateNamespace(planId, "n1"),
          "req-origin",
          false,
        );
        const failoverCmd = delegateRequestKey(
          planDelegateNamespace(planId, "n1"),
          "req-attempt2",
          false,
        );
        const task2 = derive.delegatedTaskNode({ commandId: CommandId.make(failoverCmd) });

        yield* store.plans.claimNode(planId, "n1", {
          launchAttemptId: "la_failover",
          dispatchCommandId: originCmd,
          clientRequestAlias: "caller-f",
          claimRootHead: null,
        });
        // Route points activeCommandId to attempt 2 (failover).
        yield* store.claimRoute(
          {
            originCommandId: originCmd,
            rootThreadId: ROOT,
            activeAttempt: 1,
            activeClientRequestId: "req-attempt2",
            activeCommandId: failoverCmd,
            activeReservationId: "res-2",
            targetJson: "{}",
            routeJson: "{}",
          },
          null,
        );
        receipts.put(failoverCmd, "accepted");
        yield* member(CHILD2, ROOT, ROOT, { taskId: task2 });

        const recovered = yield* recoverPlanClaim(ROOT, planId, "n1", "la_failover");
        expect(recovered).toEqual({ outcome: "bound", threadId: CHILD2, taskId: task2 });

        // Child worktreePath was null -> node stays running with worktreePath=null and baseSource=null.
        const boundNode = (yield* store.plans.getNode(planId, "n1"))!;
        expect(boundNode.status).toBe("running");
        expect(boundNode.threadId).toBe(CHILD2);
        expect(boundNode.worktreePath).toBeNull();
        expect(boundNode.baseSource).toBeNull();

        // Deferred thread.metadata-updated pins worktreePath and records honest base_source='unknown'.
        yield* handlePlanMetadataUpdate({
          rootThreadId: ROOT,
          planId,
          nodeId: "n1",
          threadId: CHILD2,
          worktreePath: "/tmp/wt-lane-1",
        });
        const pinned = (yield* store.plans.getNode(planId, "n1"))!;
        expect(pinned.worktreePath).toBe("/tmp/wt-lane-1");
        expect(pinned.baseSource).toBe("unknown");
        expect(pinned.baseCommitSha).toBeNull();
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "classifies (c) confirmed pre-dispatch failures including stranded dispatching route with released reservation",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Release Plan",
          nodes: [
            { nodeId: "rejected", title: "Rejected", kind: "review" },
            { nodeId: "refused", title: "Refused", kind: "review" },
            { nodeId: "empty", title: "Empty", kind: "review" },
            { nodeId: "stranded", title: "Stranded", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;

        // 1. Rejected receipt.
        const cmdRej = delegateRequestKey(planDelegateNamespace(planId, "rejected"), "r1", false);
        yield* store.plans.claimNode(planId, "rejected", {
          launchAttemptId: "la_rej",
          dispatchCommandId: cmdRej,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        receipts.put(cmdRej, "rejected");
        expect((yield* recoverPlanClaim(ROOT, planId, "rejected", "la_rej")).outcome).toBe(
          "released",
        );

        // 2. Refused route.
        const cmdRef = delegateRequestKey(planDelegateNamespace(planId, "refused"), "r2", false);
        yield* store.plans.claimNode(planId, "refused", {
          launchAttemptId: "la_ref",
          dispatchCommandId: cmdRef,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        yield* store.claimRoute(
          {
            originCommandId: cmdRef,
            rootThreadId: ROOT,
            activeAttempt: 0,
            activeClientRequestId: "r2",
            activeCommandId: cmdRef,
            activeReservationId: "res-ref",
            targetJson: "{}",
            routeJson: "{}",
          },
          null,
        );
        yield* store.refuseRoute(cmdRef, 0, "[]");
        expect((yield* recoverPlanClaim(ROOT, planId, "refused", "la_ref")).outcome).toBe(
          "released",
        );

        // 3. Crash before reserveSlot (no route, no reservation).
        const cmdEmpty = delegateRequestKey(planDelegateNamespace(planId, "empty"), "r3", false);
        yield* store.plans.claimNode(planId, "empty", {
          launchAttemptId: "la_empty",
          dispatchCommandId: cmdEmpty,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        expect((yield* recoverPlanClaim(ROOT, planId, "empty", "la_empty")).outcome).toBe(
          "released",
        );

        // 4. Stranded dispatching route + abandoned/released reservation + absent receipt -> (c) released!
        const cmdStranded = delegateRequestKey(
          planDelegateNamespace(planId, "stranded"),
          "r4",
          false,
        );
        yield* store.plans.claimNode(planId, "stranded", {
          launchAttemptId: "la_stranded",
          dispatchCommandId: cmdStranded,
          clientRequestAlias: "alias-s",
          claimRootHead: null,
        });
        const slot = yield* reserveSlot({
          rootThreadId: ROOT,
          parentThreadId: ROOT,
          kind: "local_delegate",
          requestKey: cmdStranded,
          requestNamespace: planDelegateNamespace(planId, "stranded"),
          clientRequestId: "r4",
        });
        if (slot._tag !== "Reserved") throw new Error("expected reservation");
        yield* store.claimRoute(
          {
            originCommandId: cmdStranded,
            rootThreadId: ROOT,
            activeAttempt: 0,
            activeClientRequestId: "r4",
            activeCommandId: cmdStranded,
            activeReservationId: slot.row.id,
            targetJson: "{}",
            routeJson: "{}",
          },
          null,
        );
        yield* store.abandonReservation(slot.row.id, slot.row.createdAt);
        expect((yield* store.getRoute(cmdStranded))?.state).toBe("dispatching");
        expect((yield* store.getReservation(slot.row.id))?.state).toBe("released");

        const resStranded = yield* recoverPlanClaim(ROOT, planId, "stranded", "la_stranded");
        expect(resStranded.outcome).toBe("released");
        const afterStranded = (yield* store.plans.getNode(planId, "stranded"))!;
        expect(afterStranded.status).toBe("pending");
        expect(afterStranded.launchAttemptId).toBeNull();
        expect(afterStranded.dispatchCommandId).toBeNull();
        expect(afterStranded.clientRequestAlias).toBeNull();
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "never releases a claim on store_error or missing receipt store, then releases once readable",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Store Error Plan",
          nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
        });
        const planId = view.plan!.planId;
        const cmdId = delegateRequestKey(planDelegateNamespace(planId, "n1"), "r-err", false);
        yield* store.plans.claimNode(planId, "n1", {
          launchAttemptId: "la_err",
          dispatchCommandId: cmdId,
          clientRequestAlias: null,
          claimRootHead: null,
        });

        // Missing receipt store fails closed to store_error.
        expect(yield* probeReceipt(cmdId)).toBe("store_error");

        // Explicit failing receipt store keeps claim.
        receipts.failReads = true;
        const unknown = yield* recoverPlanClaim(ROOT, planId, "n1", "la_err").pipe(
          Effect.provide(receipts.layer),
        );
        expect(unknown).toEqual({ outcome: "unknown", reason: "store_error" });
        expect((yield* store.plans.getNode(planId, "n1"))?.status).toBe("running");

        // Once reads recover and return absent, bootPlanRecover releases cleanly.
        receipts.failReads = false;
        yield* bootPlanRecover().pipe(Effect.provide(receipts.layer));
        expect((yield* store.plans.getNode(planId, "n1"))?.status).toBe("pending");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "isolates caller keys across nodes and keeps stable planNamespace across provider session reconnect",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1).idle(CHILD2);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Namespace Plan",
          nodes: [
            { nodeId: "a", title: "Review A", kind: "review" },
            { nodeId: "b", title: "Review B", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;
        const calls: Array<{ readonly ns: string; readonly key: string; readonly task: string }> =
          [];

        // Same caller clientRequestId on two different nodes produces distinct server-owned namespaces & commandIds.
        yield* launchPlanNode({
          scope: makeScope("session-1"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "a",
          task: "Do A",
          clientRequestId: "shared-caller-key",
          dispatch: ({ planScope, clientRequestId, task }) =>
            Effect.sync(() => {
              calls.push({ ns: planScope.requestNamespace, key: clientRequestId, task });
              return { childThreadId: CHILD1, taskId: "task-a", raw: { ok: "a" } };
            }),
        });
        yield* launchPlanNode({
          scope: makeScope("session-1"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "b",
          task: "Do B",
          clientRequestId: "shared-caller-key",
          dispatch: ({ planScope, clientRequestId, task }) =>
            Effect.sync(() => {
              calls.push({ ns: planScope.requestNamespace, key: clientRequestId, task });
              return { childThreadId: CHILD2, taskId: "task-b", raw: { ok: "b" } };
            }),
        });

        expect(calls).toHaveLength(2);
        expect(calls[0]!.ns).toBe(`fork-plan:${planId}:a`);
        expect(calls[1]!.ns).toBe(`fork-plan:${planId}:b`);
        expect(calls[0]!.key).not.toBe(calls[1]!.key);
        expect(calls[0]!.task).toContain("## Plan Scope: a (Review A)");
        expect(calls[0]!.task).toContain("Do A");

        // Replaying node A after a provider-session reconnect (new scope.requestNamespace) reuses the exact same namespace and key!
        const replayCalls: Array<{ readonly ns: string; readonly key: string }> = [];
        yield* launchPlanNode({
          scope: makeScope("session-reconnected-999"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "a",
          task: "Do A",
          clientRequestId: "shared-caller-key",
          dispatch: ({ planScope, clientRequestId }) =>
            Effect.sync(() => {
              replayCalls.push({ ns: planScope.requestNamespace, key: clientRequestId });
              return { childThreadId: CHILD1, taskId: "task-a", raw: { ok: "a-replay" } };
            }),
        });
        expect(replayCalls).toEqual([{ ns: calls[0]!.ns, key: calls[0]!.key }]);
        expect((yield* store.plans.getNode(planId, "a"))?.clientRequestAlias).toBe(
          "shared-caller-key",
        );
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "serializes replay against stale Recover probes via dispatch_epoch and inFlightLaunches",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Race Plan",
          nodes: [{ nodeId: "a", title: "Review A", kind: "review" }],
        });
        const planId = view.plan!.planId;
        const cmdId = delegateRequestKey(planDelegateNamespace(planId, "a"), "plan:race", false);
        yield* store.plans.claimNode(planId, "a", {
          launchAttemptId: "la_race",
          dispatchCommandId: cmdId,
          clientRequestAlias: "caller-race",
          claimRootHead: null,
        });

        const probeStarted = yield* Deferred.make<void>();
        const allowProbeFinish = yield* Deferred.make<void>();
        const racingReceiptLayer = Layer.mock(CommandReceiptStore.CommandReceiptStoreV2)({
          getByCommandId: () =>
            Deferred.succeed(probeStarted, undefined).pipe(
              Effect.andThen(Deferred.await(allowProbeFinish)),
              Effect.as(Option.none()),
            ),
          getProjectByCommandId: () => Effect.succeedNone,
          insertIfAbsent: () => Effect.succeed(true),
          upsert: () => Effect.void,
        });

        // Recover takes snapshot at epoch 1 and pauses inside probeReceipt.
        const recoverFiber = yield* recoverPlanClaim(ROOT, planId, "a", "la_race").pipe(
          Effect.provide(racingReceiptLayer),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(probeStarted);

        // Replay starts (bumping epoch to 2) and binds CHILD1.
        yield* launchPlanNode({
          scope: makeScope("session-2"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "a",
          task: "Do A",
          clientRequestId: "caller-race",
          dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "task-a", raw: "ok" }),
        });

        // Let stale Recover resume and see absent -> its commit MUST be a no-op!
        yield* Deferred.succeed(allowProbeFinish, undefined);
        const recoverOutcome = yield* Fiber.join(recoverFiber);
        expect(recoverOutcome.outcome).toBe("noop");
        const node = (yield* store.plans.getNode(planId, "a"))!;
        expect(node.status).toBe("running");
        expect(node.threadId).toBe(CHILD1);
        expect(node.dispatchEpoch).toBe(2);
      }).pipe(Effect.provide(env(world)));
    },
  );
});
