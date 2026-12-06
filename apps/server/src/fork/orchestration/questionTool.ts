import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { delegationRefusal, liveDelegation } from "./agentPolicy.ts";
import { requireMember } from "./gate.ts";
import { askParent, answerQuestion, escalateQuestion, listQuestions } from "./questions.ts";
import { OrchStore } from "./store.ts";
import { orchestrationMembersOnly, refusalText } from "./visibility.ts";
import { AskParentInput, QuestionToolInput, QuestionToolResult } from "./wire.ts";

const QuestionTool = Tool.make("t3_orch_question", {
  description:
    "Questions from your children in this orchestration tree. `answer`: answer a question one of your children asked (by `questionId`). `escalate`: pass a child's question you cannot answer to your own parent; the answer reaches the child automatically. `list`: open questions you asked or must answer.",
  parameters: QuestionToolInput,
  success: QuestionToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Ask or answer a question in the tree")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

const AskParentTool = Tool.make("t3_orch_ask_parent", {
  description:
    "Ask the agent that delegated to you about anything your brief or your parent may already have decided. It may answer at once; otherwise continue with independent work or end your turn, and the answer arrives as a message. Never ask the user directly. Retry with the same `clientRequestId`.",
  parameters: AskParentInput,
  success: QuestionToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Ask your parent a question")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const QuestionToolkit = Toolkit.make(QuestionTool, AskParentTool);

const isFailure = Schema.is(OrchestratorMcpFailure);

const toFailure = (error: { readonly message: unknown }) =>
  isFailure(error)
    ? error
    : new OrchestratorMcpFailure({ code: "orchestration_error", message: String(error.message) });

const handle = Effect.fn("orchestration.question")(function* (input: QuestionToolInput) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const member = yield* requireMember(scope, "t3_orch_question");
  const store = yield* OrchStore;
  const live = yield* liveDelegation(store, member.membership);
  if (live === null) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: refusalText("t3_orch_question"),
    });
  }
  if (!live.canDelegate) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: delegationRefusal(member.membership),
    });
  }
  const caller = {
    threadId: member.thread.threadId,
    requestNamespace: member.requestNamespace,
    kind: member.membership.kind,
  };
  switch (input.action) {
    case "answer":
      return yield* answerQuestion(caller, input);
    case "escalate":
      return yield* escalateQuestion(caller, input);
    case "list":
      return yield* listQuestions(caller);
  }
}, Effect.mapError(toFailure));

const handleAskParent = Effect.fn("orchestration.askParent")(function* (input: AskParentInput) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const member = yield* requireMember(scope, "t3_orch_ask_parent");
  const store = yield* OrchStore;
  const live = yield* liveDelegation(store, member.membership);
  if (live === null) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: refusalText("t3_orch_ask_parent"),
    });
  }
  return yield* askParent(
    {
      threadId: member.thread.threadId,
      requestNamespace: member.requestNamespace,
      kind: member.membership.kind,
    },
    input,
  );
}, Effect.mapError(toFailure));

export const questionHandlersLayer = McpToolAccess.toLayer(QuestionToolkit, {
  t3_orch_question: McpToolAccess.either(
    (input: QuestionToolInput) => input.action === "list",
    McpToolAccess.readsAsCaller(handle),
    McpToolAccess.actsAsCaller(handle),
  ),
  t3_orch_ask_parent: McpToolAccess.actsAsCaller(handleAskParent),
});
