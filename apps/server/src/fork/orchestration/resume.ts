import { CommandId, MessageId, ThreadId, type RunId } from "@t3tools/contracts";
import {
  MANUAL_CONTINUATION_FALLBACK_TEXT,
  deriveResumableRunId,
} from "@t3tools/shared/orchestrationV2ManualContinuation";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { CommandReceiptStoreV2 } from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Bus from "./bus.ts";
import { OrchStore } from "./store.ts";

export type ResumeConflictReason = "already_running" | "pending_request" | "not_resumable";

export class ResumeNotFound extends Schema.TaggedError<ResumeNotFound>()("ResumeNotFound", {}) {}

export class ResumeConflict extends Schema.TaggedError<ResumeConflict>()("ResumeConflict", {
  reason: Schema.Literals(["already_running", "pending_request", "not_resumable"]),
  message: Schema.String,
}) {}

const NOT_RESUMABLE = "This agent can't resume where it stopped. Open it and send a message.";
const LIVE_RUN = new Set(["preparing", "starting", "running", "waiting"]);

const isResumeConflict = Schema.is(ResumeConflict);

const conflictOf = (reason: ResumeConflictReason, message: string) =>
  new ResumeConflict({ reason, message });

/** Runs T3's manual Resume on one thread of the tree, exactly as its own chat would. */
export const resumeTreeMember = Effect.fn("OrchResume.resumeTreeMember")(function* (input: {
  readonly rootThreadId: string;
  readonly threadId: string;
  readonly clientRequestId: string;
}) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const receipts = Option.getOrUndefined(yield* Effect.serviceOption(CommandReceiptStoreV2));
  const { rootThreadId, threadId, clientRequestId } = input;
  if (threadId !== rootThreadId) {
    const member = yield* store.getMember(threadId);
    if (
      member === null ||
      member.deletedAt !== null ||
      member.rootThreadId !== rootThreadId ||
      member.kind === "script_worker"
    ) {
      return yield* new ResumeNotFound();
    }
  }
  const id = ThreadId.make(threadId);
  const keyPart = `${encodeURIComponent(threadId)}:${encodeURIComponent(clientRequestId)}`;
  const primaryId = CommandId.make(`command:umcode-orch:resume:msg:${keyPart}`);
  const queueId = CommandId.make(`command:umcode-orch:resume:queue:${keyPart}`);
  const queueResume = (commandId: CommandId) =>
    threads.dispatch({ type: "queue.resume", commandId, threadId: id, requireIdle: true });

  if (receipts !== undefined) {
    const primary = yield* receipts.getByCommandId(primaryId);
    const queue = yield* receipts.getByCommandId(queueId);
    if (
      (Option.isSome(primary) && primary.value.status === "rejected") ||
      (Option.isSome(queue) && queue.value.status === "rejected")
    ) {
      return yield* conflictOf("not_resumable", NOT_RESUMABLE);
    }
    if (Option.isSome(primary)) return;
    if (Option.isSome(queue)) {
      yield* queueResume(queueId);
      return;
    }
  }

  const classify = Effect.gen(function* () {
    const records = yield* threads.getThreadRecords(
      id,
      [
        "runs",
        "turnItems",
        "attempts",
        "providerTurns",
        "providerThreads",
        "providerSessions",
        "runtimeRequests",
      ],
      { turnItemTypes: ["error"] },
    );
    const shell = yield* threads.getThreadShell(id);
    const resumableRunId: RunId | null = deriveResumableRunId(records, {
      lastErrorClass: shell?.lastErrorClass ?? null,
    });
    const held = records.runs.some((run) => run.status === "queued" && run.queueHeld === true);
    const refusal = records.runs.some((run) => LIVE_RUN.has(run.status))
      ? conflictOf("already_running", "This agent is already running.")
      : records.runtimeRequests.some((request) => request.status === "pending")
        ? conflictOf("pending_request", "This agent is waiting for an answer. Open it to respond.")
        : resumableRunId === null && !held
          ? conflictOf("not_resumable", NOT_RESUMABLE)
          : undefined;
    return { resumableRunId, refusal };
  });

  const preflight = yield* classify;
  if (preflight.refusal !== undefined) return yield* preflight.refusal;

  const resumableRunId = preflight.resumableRunId;
  const send =
    resumableRunId === null
      ? queueResume(queueId)
      : threads.dispatch({
          type: "message.dispatch",
          commandId: primaryId,
          createdBy: "user",
          creationSource: "web",
          threadId: id,
          messageId: MessageId.make(`message:umcode-orch:resume:${keyPart}`),
          manualContinuationOfRunId: resumableRunId,
          text: MANUAL_CONTINUATION_FALLBACK_TEXT,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
        });
  const dispatched: ResumeConflict | void = yield* send.pipe(
    Effect.asVoid,
    Effect.catchTags({
      OrchestratorCommandPreviouslyRejectedError: () =>
        Effect.succeed<ResumeConflict | void>(conflictOf("not_resumable", NOT_RESUMABLE)),
      OrchestratorDispatchError: () =>
        classify.pipe(
          Effect.map((after) => after.refusal ?? conflictOf("not_resumable", NOT_RESUMABLE)),
        ),
    }),
  );
  if (isResumeConflict(dispatched)) return yield* dispatched;
  Bus.publish({ type: "ops", rootThreadId, sections: ["tree", "holds", "todos"] });
  Bus.publish({ type: "summary", rootThreadId });
});
