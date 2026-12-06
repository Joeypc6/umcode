import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";

import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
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

const invoke = (threadId: string, params: Params) =>
  Effect.gen(function* () {
    const toolkit = yield* QuestionToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_question", params as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    const last = parts.at(-1)!;
    return { isFailure: last.isFailure, result: last.result as Record<string, any> };
  }).pipe(Effect.provide(scopeFor(threadId)));

const setup = Effect.gen(function* () {
  resetWaitersForTests();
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
      invoke(WORKER, { action: "ask_parent", question: "Use the old API?" }),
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
      expect((yield* invoke(ROOT, { action: "ask_parent", question: "Me?" })).isFailure).toBe(true);
      expect((yield* invoke(STRANGER, { action: "ask_parent", question: "Who?" })).isFailure).toBe(
        true,
      );
      const asking = yield* Effect.forkChild(
        invoke(WORKER, { action: "ask_parent", question: "Slow?", blocking: false }),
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
      invoke(WORKER, { action: "ask_parent", question: "Needs the owner?" }),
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
