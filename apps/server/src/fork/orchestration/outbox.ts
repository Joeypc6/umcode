import { CommandId, MessageId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { OrchStore, type OrchStoreError, type OutboxRow } from "./store.ts";

const GONE = "thread is gone";
const SEND_FAILED = "Could not send the note to the thread.";
const POLL_EVERY = Duration.seconds(5);
const BACKOFF_BASE_MS = 5_000;
const BACKOFF_CAP_MS = 5 * 60_000;
const BATCH = 50;

export const backoffMs = (attempts: number): number =>
  Math.min(BACKOFF_CAP_MS, BACKOFF_BASE_MS * 2 ** Math.max(0, attempts));

const messageOf = (error: unknown) =>
  typeof error === "object" && error !== null && "message" in error
    ? String((error as { readonly message: unknown }).message)
    : String(error);

const inflight = new Set<string>();

/** Sends one stored note; ids are stable, so a retry after a crash is a receipt replay, not a second note. */
export const deliver = Effect.fn("OrchOutbox.deliver")(function* (row: OutboxRow) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  if (inflight.has(row.commandId)) return row;
  inflight.add(row.commandId);
  return yield* Effect.gen(function* () {
    const current = yield* store.getOutbox(row.commandId);
    if (current === null || current.state !== "pending") return current;
    const threadId = ThreadId.make(row.threadId);
    const shell = yield* threads.getThreadShell(threadId).pipe(Effect.result);
    if (shell._tag === "Failure") {
      yield* Effect.logWarning("An orchestration note was not delivered.", {
        commandId: row.commandId,
        message: messageOf(shell.failure),
      });
      return yield* store.markOutbox(row.commandId, {
        _tag: "Failed",
        error: SEND_FAILED,
        nextAt: yield* nextAt(row.attempts),
      });
    }
    if (shell.success === null || shell.success.deletedAt !== null) {
      return yield* store.markOutbox(row.commandId, { _tag: "Abandoned", reason: GONE });
    }
    const sent = yield* threads
      .sendToThread({
        projectId: shell.success.projectId,
        threadId,
        commandId: CommandId.make(row.commandId),
        messageId: MessageId.make(row.messageId),
        text: row.text,
        attachments: [],
        mode: "queue",
        createdBy: row.createdBy,
        creationSource: "server",
      })
      .pipe(Effect.result);
    if (sent._tag === "Success") {
      return yield* store.markOutbox(row.commandId, {
        _tag: "Sent",
        delivery: sent.success.delivery,
      });
    }
    const gone =
      typeof sent.failure === "object" &&
      sent.failure !== null &&
      "_tag" in sent.failure &&
      sent.failure._tag === "ThreadManagementThreadNotFoundError";
    if (gone) return yield* store.markOutbox(row.commandId, { _tag: "Abandoned", reason: GONE });
    yield* Effect.logWarning("An orchestration note was not delivered.", {
      commandId: row.commandId,
      message: messageOf(sent.failure),
    });
    return yield* store.markOutbox(row.commandId, {
      _tag: "Failed",
      error: SEND_FAILED,
      nextAt: yield* nextAt(row.attempts),
    });
  }).pipe(Effect.ensuring(Effect.sync(() => void inflight.delete(row.commandId))));
});

const nextAt = (attempts: number) =>
  Effect.map(DateTime.now, (now) =>
    DateTime.formatIso(DateTime.add(now, { milliseconds: backoffMs(attempts) })),
  );

export const enqueueAncestorCancel = Effect.fn("OrchOutbox.enqueueAncestorCancel")(
  function* (input: {
    readonly ownerThreadId: string;
    readonly taskId: string;
    readonly title: string | null;
    readonly callerLink: string;
    readonly reason: string;
  }) {
    const store = yield* OrchStore;
    const stable = encodeURIComponent(input.taskId);
    const label = input.title === null || input.title === "" ? "" : ` (${input.title})`;
    const row = yield* store.enqueueOutbox({
      commandId: `command:umcode-orch:ancestor-cancel:${stable}`,
      messageId: `message:umcode-orch:ancestor-cancel:${stable}`,
      threadId: input.ownerThreadId,
      kind: "ancestor_cancel",
      dedupeKey: `ancestor_cancel:${input.taskId}`,
      text: `[Umcode] Your delegated task ${input.taskId}${label} was cancelled by ancestor ${input.callerLink}: ${input.reason}. Do not wait for it.`,
      createdBy: "agent",
    });
    yield* deliver(row).pipe(Effect.ignore);
    return row;
  },
);

export const drain = Effect.fn("OrchOutbox.drain")(function* () {
  const store = yield* OrchStore;
  const at = DateTime.formatIso(yield* DateTime.now);
  const due: ReadonlyArray<OutboxRow> = yield* store.pendingOutbox(at, BATCH);
  for (const row of due) {
    yield* deliver(row).pipe(
      Effect.catch((error: OrchStoreError) =>
        Effect.logWarning("Orchestration outbox update failed; the note stays pending.", {
          commandId: row.commandId,
          message: error.message,
        }),
      ),
    );
  }
  return due.length;
});

export const outboxLayer = Layer.effectDiscard(
  forkParked(
    Effect.forever(
      drain().pipe(
        Effect.catch((error) =>
          Effect.logWarning("The orchestration outbox pass failed.", { message: messageOf(error) }),
        ),
        Effect.andThen(Effect.sleep(POLL_EVERY)),
      ),
    ),
  ),
);
