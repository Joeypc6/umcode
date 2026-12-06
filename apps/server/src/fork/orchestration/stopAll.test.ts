import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { Workflows } from "../../workflows/Workflows.ts";
import { layerMemory as workflowsLayer, WorkflowsJobStore } from "../workflows/store.ts";
import { barrierOver } from "./barrier.ts";
import { putMember } from "./membershipCache.ts";
import { OrchStore } from "./store.ts";
import { stopAllUnderRoot } from "./stopAll.ts";
import { FakeWorld, layerWithRoots, withProjection } from "./testkit.ts";

const member = (
  store: OrchStore["Service"],
  threadId: string,
  parentThreadId: string,
  depth: number,
) =>
  Effect.gen(function* () {
    yield* store.upsertMember({
      threadId,
      rootThreadId: "root",
      parentThreadId,
      depth,
      kind: "subagent",
      taskId: `task-${threadId}`,
      source: "delegate",
    });
    putMember(threadId, {
      rootThreadId: "root",
      depth,
      kind: "subagent",
      parentThreadId,
      roleSlug: null,
    });
  });

const tree = () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.child("lead", "leaf", "task-leaf");
  return fake;
};

const seed = Effect.gen(function* () {
  const store = yield* OrchStore;
  yield* member(store, "lead", "root", 1);
  yield* member(store, "leaf", "lead", 2);
});

const wakeOf = (runId: string, threadId: string) => ({
  commandId: `fork-wf:${runId}:end`,
  messageId: `message:${runId}`,
  threadId,
  projectId: "project",
  text: `done ${runId}`,
});

const script = (callerThreadId: string, runId: string | null) =>
  Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: `key-${callerThreadId}`,
      hostVersion: 1,
      callerThreadId,
      projectId: "project",
      payloadJson: JSON.stringify({ runtimeMode: "full-access", interactionMode: "default" }),
    });
    if (runId !== null) yield* jobs.started(`key-${callerThreadId}`, runId);
  });

const env = (fake: FakeWorld, stopped: Array<string>) =>
  Layer.mergeAll(
    layerWithRoots(["root"]),
    fake.layer,
    workflowsLayer,
    Layer.mock(Workflows)({
      cancel: (runId: string) => Effect.sync(() => void stopped.push(runId)),
    }),
  );

it.effect("stops the root under a raised barrier and lowers it after", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  const during: Array<unknown> = [];
  fake.onDispatch = () => void during.push(barrierOver("leaf"));
  return Effect.gen(function* () {
    yield* seed;
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result).toMatchObject({ replay: false, overflow: false, scriptsCancelled: 0 });
    expect(during).toHaveLength(1);
    expect(during[0]).toBeDefined();
    expect(barrierOver("leaf")).toBeUndefined();
    expect(fake.dispatched).toEqual([
      expect.objectContaining({ type: "thread.stop", threadId: "root", stopDelegatedTasks: false }),
    ]);
    expect(fake.stoppedTasks).toEqual(["root"]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("cancels every script in the tree and keeps the ended wake from waking anyone", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("root", "run-root");
    yield* script("leaf", "run-leaf");
    const jobs = yield* WorkflowsJobStore;
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result).toMatchObject({ scriptsCancelled: 2, scriptsLeft: 0 });
    expect(stopped.toSorted()).toEqual(["run-leaf", "run-root"]);
    yield* jobs.ended("run-leaf", "cancelled", null, wakeOf("run-leaf", "leaf"));
    expect(yield* jobs.wake("fork-wf:run-leaf:end")).toMatchObject({ state: "abandoned" });
    expect(yield* jobs.pendingWakes("9999-01-01T00:00:00.000Z")).toHaveLength(0);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("abandons a wake that was already pending for a thread of the tree", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("lead", "run-lead");
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.ended("run-lead", "completed", null, wakeOf("run-lead", "lead"));
    expect(yield* jobs.pendingWakes("9999-01-01T00:00:00.000Z")).toHaveLength(1);
    yield* stopAllUnderRoot("root", "r1");
    expect(yield* jobs.wake("fork-wf:run-lead:end")).toMatchObject({ state: "abandoned" });
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("withdraws a script that was admitted but never started", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("lead", null);
    const jobs = yield* WorkflowsJobStore;
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result.scriptsCancelled).toBe(1);
    expect(yield* jobs.job("key-lead")).toBeNull();
    expect(stopped).toEqual([]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("leaves another root's scripts alone", () => {
  const fake = tree();
  fake.add("other-root");
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("other-root", "run-other");
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result.scriptsCancelled).toBe(0);
    expect(stopped).toEqual([]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect(
  "keeps the barrier down and the record open when a stop fails, so a retry runs again",
  () => {
    const fake = tree();
    fake.dispatchFailures = 1;
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      yield* seed;
      const failed = yield* stopAllUnderRoot("root", "r1").pipe(Effect.flip);
      expect(failed._tag).toBe("StopAllFailed");
      expect(barrierOver("leaf")).toBeUndefined();
      const retried = yield* stopAllUnderRoot("root", "r1");
      expect(retried.replay).toBe(false);
      const replayed = yield* stopAllUnderRoot("root", "r1");
      expect(replayed.replay).toBe(true);
    }).pipe(Effect.provide(env(fake, stopped)));
  },
);

it.effect("stops script workers in the tree and the tasks they own", () => {
  const fake = tree();
  fake.add("sw", { parent: "leaf", relationship: null, workflowRunId: "child-run" });
  fake.child("sw", "nested", "task-nested");
  const stopped: Array<string> = [];
  return withProjection([{ id: "sw", payload: { workflowRun: { runId: "child-run" } } }], () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seed;
      yield* script("leaf", "run-leaf");
      const jobs = yield* WorkflowsJobStore;
      yield* jobs.appendCall("run-leaf", "a", { callHash: "h", call: {} });
      yield* jobs.setChild("run-leaf", "a", "child-run");
      yield* store.upsertMember({
        threadId: "sw",
        rootThreadId: "root",
        parentThreadId: "leaf",
        depth: 4,
        kind: "script_worker",
        scriptRunId: "run-leaf",
        callName: "a",
        attempt: 0,
        childRunId: "child-run",
        source: "delegate",
      });
      putMember("sw", {
        rootThreadId: "root",
        depth: 4,
        kind: "script_worker",
        roleSlug: null,
        parentThreadId: "leaf",
      });
      yield* stopAllUnderRoot("root", "r1");
      expect(fake.stoppedTasks.toSorted()).toEqual(["root", "sw"]);
      expect(fake.dispatched.map((command) => command.threadId).toSorted()).toEqual(["root", "sw"]);
      expect(stopped).toEqual(["run-leaf"]);
    }).pipe(Effect.provide(env(fake, stopped))),
  );
});
