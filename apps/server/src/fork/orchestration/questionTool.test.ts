import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";

import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { applyMode } from "./membership.ts";
import { putMember } from "./membershipCache.ts";
import { member, Phase3World, scopeFor } from "./phase3.testkit.ts";
import { QuestionToolkit, questionHandlersLayer } from "./questionTool.ts";
import { resetWaitersForTests } from "./questionWaiters.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";
import { QUESTION_INLINE_WAIT_MS } from "./wire.ts";

const ROOT = "thread:qt-root";
const LEAD = "thread:qt-lead";
const WORKER = "thread:qt-worker";
const LEAF = "thread:qt-leaf";
const STRANGER = "thread:qt-stranger";

type Params = Record<string, unknown>;

const lineage = (parent: string) =>
  ({
    lineage: {
      rootThreadId: ThreadId.make(ROOT),
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: "subagent",
    },
  }) as never;

const invoke = (
  threadId: string,
  params: Params,
  tool: "t3_orch_question" | "t3_orch_ask_parent" = "t3_orch_question",
) =>
  Effect.gen(function* () {
    const toolkit = yield* QuestionToolkit;
    const parts = yield* toolkit
      .handle(tool, params as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    const last = parts.at(-1)!;
    return { isFailure: last.isFailure, result: last.result as Record<string, any> };
  }).pipe(Effect.provide(scopeFor(threadId)));

const setup = Effect.gen(function* () {
  resetWaitersForTests();
  const store = yield* OrchStore;
  const current = (yield* store.getMode(ROOT))!;
  applyMode(
    yield* store.putMode(
      ROOT,
      { enabled: true, unassignedCanDelegate: true, source: "owner" },
      current.revision,
    ),
  );
  yield* member(LEAD, ROOT, ROOT, { depth: 1, taskId: "task-lead" });
  yield* member(WORKER, LEAD, ROOT, { depth: 2, taskId: "task-worker" });
  putMember(LEAD, {
    rootThreadId: ROOT,
    depth: 1,
    kind: "subagent",
    parentThreadId: ROOT,
    roleSlug: null,
  });
  putMember(WORKER, {
    rootThreadId: ROOT,
    depth: 2,
    kind: "subagent",
    parentThreadId: LEAD,
    roleSlug: null,
  });
});

const world = () =>
  new Phase3World()
    .working(ROOT)
    .working(LEAD, lineage(ROOT))
    .working(WORKER, lineage(LEAD))
    .working(STRANGER);

const provide = (fake: Phase3World) =>
  Effect.provide(
    McpToolAccess.HandlersLayer.layer(questionHandlersLayer).pipe(
      Layer.provideMerge(Layer.mergeAll(fake.layer, layerWithRoots([ROOT]))),
    ),
  );

const settle = Effect.gen(function* () {
  for (let turn = 0; turn < 25; turn++) yield* Effect.yieldNow;
});

it.effect("a depth-2 worker asks its lead, the lead answers, and the worker gets it inline", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* setup;
    const asking = yield* Effect.forkChild(
      invoke(WORKER, { question: "Use the old API?" }, "t3_orch_ask_parent"),
    );
    yield* settle;
    const listed = yield* invoke(LEAD, { action: "list" });
    expect(listed.result.toAnswer).toHaveLength(1);
    const questionId = listed.result.toAnswer[0].questionId as string;
    const answered = yield* invoke(LEAD, {
      action: "answer",
      questionId,
      answer: "No, the new one.",
    });
    expect(answered.result).toMatchObject({ status: "answered", delivered: "inline" });
    const reply = yield* Fiber.join(asking);
    expect(reply.isFailure).toBe(false);
    expect(reply.result).toMatchObject({ status: "answered", answer: "No, the new one." });
  }).pipe(provide(fake));
});

it.effect(
  "returns pending after the wait and refuses the root, strangers and wrong answerers",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* setup;
      expect((yield* invoke(ROOT, { question: "Me?" }, "t3_orch_ask_parent")).isFailure).toBe(true);
      expect((yield* invoke(STRANGER, { question: "Who?" }, "t3_orch_ask_parent")).isFailure).toBe(
        true,
      );
      const asking = yield* Effect.forkChild(
        invoke(WORKER, { question: "Slow?", blocking: false }, "t3_orch_ask_parent"),
      );
      yield* settle;
      yield* TestClock.adjust(QUESTION_INLINE_WAIT_MS + 1_000);
      const pending = yield* Fiber.join(asking);
      expect(pending.result.status).toBe("pending");
      const store = yield* OrchStore;
      const [row] = yield* store.questions.openFor(LEAD);
      const wrong = yield* invoke(WORKER, {
        action: "answer",
        questionId: row!.questionId,
        answer: "self-answer",
      });
      expect(wrong.isFailure).toBe(true);
      const missing = yield* invoke(LEAD, { action: "answer", questionId: "q-none", answer: "x" });
      expect(missing.isFailure).toBe(true);
      const noText = yield* invoke(LEAD, { action: "answer", questionId: row!.questionId });
      expect(noText.isFailure).toBe(true);
    }).pipe(provide(fake));
  },
);

it.effect("escalates a worker's question from the lead to the root", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* setup;
    const asking = yield* Effect.forkChild(
      invoke(WORKER, { question: "Needs the owner?" }, "t3_orch_ask_parent"),
    );
    yield* settle;
    const store = yield* OrchStore;
    const [atLead] = yield* store.questions.openFor(LEAD);
    const escalated = yield* invoke(LEAD, {
      action: "escalate",
      questionId: atLead!.questionId,
      context: "lead has no budget call",
    });
    expect(escalated.result).toMatchObject({ questionId: atLead!.questionId });
    const [atRoot] = yield* store.questions.openFor(ROOT);
    expect(atRoot).toMatchObject({ askerThreadId: LEAD, escalatedFrom: atLead!.questionId });
    const answered = yield* invoke(ROOT, {
      action: "answer",
      questionId: atRoot!.questionId,
      answer: "Approved.",
    });
    expect(answered.result).toMatchObject({ status: "answered", cascaded: 1 });
    expect((yield* Fiber.join(asking)).result).toMatchObject({ answer: "Approved." });
  }).pipe(provide(fake));
});

it.effect(
  "a depth-1 member reaches the root, and a retry with the same key is one row and one note",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* setup;
      const ask = { question: "Which branch?", clientRequestId: "ask-1" };
      const first = yield* Effect.forkChild(invoke(LEAD, ask, "t3_orch_ask_parent"));
      yield* settle;
      const retry = yield* Effect.forkChild(invoke(LEAD, ask, "t3_orch_ask_parent"));
      yield* settle;
      const store = yield* OrchStore;
      const open = yield* store.questions.openFor(ROOT);
      expect(open).toHaveLength(1);
      expect(fake.sent.filter((note) => note.threadId === ROOT)).toHaveLength(1);
      const answered = yield* invoke(ROOT, {
        action: "answer",
        questionId: open[0]!.questionId,
        answer: "main",
      });
      expect(answered.result).toMatchObject({ status: "answered" });
      for (const fiber of [first, retry]) {
        expect((yield* Fiber.join(fiber)).result).toMatchObject({
          status: "answered",
          answer: "main",
        });
      }
    }).pipe(provide(fake));
  },
);

it.effect("t3_orch_question no longer accepts ask_parent", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* setup;
    const rejected = yield* invoke(WORKER, { action: "ask_parent", question: "Still there?" }).pipe(
      Effect.exit,
    );
    const store = yield* OrchStore;
    expect(rejected._tag === "Failure" || rejected.value.isFailure).toBe(true);
    expect(yield* store.questions.openFor(LEAD)).toEqual([]);
  }).pipe(provide(fake));
});

it.effect("escalating the same question twice says it already went up", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* setup;
    const asking = yield* Effect.forkChild(
      invoke(WORKER, { question: "Needs the owner?" }, "t3_orch_ask_parent"),
    );
    yield* settle;
    const store = yield* OrchStore;
    const [atLead] = yield* store.questions.openFor(LEAD);
    const first = yield* invoke(LEAD, { action: "escalate", questionId: atLead!.questionId });
    expect(first.isFailure).toBe(false);
    const again = yield* invoke(LEAD, { action: "escalate", questionId: atLead!.questionId });
    expect(again.isFailure).toBe(true);
    expect(JSON.stringify(again.result)).toContain("already went up");
    yield* Fiber.interrupt(asking);
  }).pipe(provide(fake));
});

it.effect(
  "t3_orch_question refuses a caller that cannot delegate, while ask_parent stays open to it",
  () => {
    const fake = world().working(LEAF, lineage(WORKER));
    return Effect.gen(function* () {
      yield* setup;
      yield* member(LEAF, WORKER, ROOT, { depth: 3, taskId: "task-leaf" });
      putMember(LEAF, {
        rootThreadId: ROOT,
        depth: 3,
        kind: "subagent",
        parentThreadId: WORKER,
        roleSlug: null,
      });
      const listed = yield* invoke(LEAF, { action: "list" });
      expect(listed.isFailure).toBe(true);
      expect(JSON.stringify(listed.result)).toContain("do this work yourself");
      const asking = yield* Effect.forkChild(
        invoke(LEAF, { question: "Which one?" }, "t3_orch_ask_parent"),
      );
      yield* settle;
      const store = yield* OrchStore;
      expect(yield* store.questions.openFor(WORKER)).toHaveLength(1);
      yield* Fiber.interrupt(asking);
    }).pipe(provide(fake));
  },
);

it.effect(
  "t3_orch_ask_parent refuses a deeper caller when the mode turns off after requireMember",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* setup;
      const store = yield* OrchStore;
      let rootReads = 0;
      const flipping = {
        ...store,
        getMode: (threadId: string) =>
          Effect.gen(function* () {
            const row = yield* store.getMode(threadId);
            if (threadId !== ROOT) return row;
            rootReads++;
            return rootReads === 1 ? row : row === null ? null : { ...row, enabled: false };
          }),
      };
      const refused = yield* invoke(
        WORKER,
        { question: "Still active?", blocking: false },
        "t3_orch_ask_parent",
      ).pipe(Effect.provideService(OrchStore, flipping));
      expect(rootReads).toBeGreaterThanOrEqual(2);
      expect(refused.isFailure).toBe(true);
      expect(JSON.stringify(refused.result)).toContain("t3_orch_ask_parent works only");
      expect(yield* store.questions.openFor(LEAD)).toEqual([]);
    }).pipe(provide(fake));
  },
);
