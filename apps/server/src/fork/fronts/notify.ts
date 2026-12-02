import { CommandId, MessageId, ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { FrontsStore, type NotifyOutcome, type NotifyRow } from "./store.ts";

const LOOKUP_FAILED = "Could not read the thread.";
const SEND_FAILED = "Could not send the note to the thread.";
const GONE = "thread is gone";

/** The only error texts a client ever sees; raw failures stay in the server log. */
const PUBLIC_NOTIFY_ERRORS: ReadonlySet<string> = new Set([
  LOOKUP_FAILED,
  SEND_FAILED,
  GONE,
  "revived by the agent",
]);

export const publicNotifyError = (error: string | null): string | null =>
  error === null || PUBLIC_NOTIFY_ERRORS.has(error) ? error : SEND_FAILED;

const messageOf = (error: unknown) =>
  typeof error === "object" && error !== null && "message" in error
    ? String((error as { readonly message: unknown }).message)
    : String(error);

export class FrontsNotifier extends Context.Service<
  FrontsNotifier,
  {
    /** Sends the stored unpark note; concurrent callers for one row share one send. */
    readonly deliver: (row: NotifyRow) => Effect.Effect<NotifyRow | null>;
  }
>()("t3/fork/fronts/notify/FrontsNotifier") {}

const makeNotifier = Effect.gen(function* () {
  const store = yield* FrontsStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const inflight = new Map<string, Deferred.Deferred<Exit.Exit<NotifyRow | null>>>();

  const record = (row: NotifyRow, outcome: NotifyOutcome) =>
    store.markNotify(row.commandId, outcome).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Fronts outbox update failed; the note stays pending.", {
          commandId: row.commandId,
          message: error.message,
        }).pipe(Effect.as(null)),
      ),
    );

  const read = (row: NotifyRow) =>
    store.getNotify(row.commandId).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Fronts outbox read failed; the note stays pending.", {
          commandId: row.commandId,
          message: error.message,
        }).pipe(Effect.as(null)),
      ),
    );

  const failed = (row: NotifyRow, error: unknown, publicError: string) =>
    Effect.logWarning("Fronts unpark note was not delivered.", {
      commandId: row.commandId,
      message: messageOf(error),
    }).pipe(Effect.andThen(record(row, { _tag: "Failed", error: publicError })));

  const send = Effect.fn("fronts.notify.send")(function* (row: NotifyRow) {
    const first = yield* read(row);
    if (first === null || first.state !== "pending") return first;
    const threadId = ThreadId.make(row.threadId);
    const shell = yield* threads
      .getThreadShell(threadId)
      .pipe(Effect.catch((error) => Effect.succeed({ failure: error } as const)));
    if (shell !== null && "failure" in shell)
      return yield* failed(row, shell.failure, LOOKUP_FAILED);
    if (shell === null || shell.deletedAt !== null) {
      return yield* record(row, { _tag: "Abandoned", reason: GONE });
    }
    // A revival abandons the note under this lock, so the check and the send cannot straddle one.
    return yield* store.withFrontLock(
      row.threadId,
      row.frontId,
      Effect.gen(function* () {
        const current = yield* read(row);
        if (current === null || current.state !== "pending") return current;
        return yield* threads
          .sendToThread({
            projectId: shell.projectId,
            threadId,
            commandId: CommandId.make(row.commandId),
            messageId: MessageId.make(row.messageId),
            text: row.text,
            attachments: [],
            mode: "queue",
            createdBy: "user",
            creationSource: "web",
          })
          .pipe(
            Effect.flatMap((sent) => record(row, { _tag: "Sent", delivery: sent.delivery })),
            Effect.catch((error) =>
              "_tag" in error && error._tag === "ThreadManagementThreadNotFoundError"
                ? record(row, { _tag: "Abandoned", reason: GONE })
                : failed(row, error, SEND_FAILED),
            ),
          );
      }),
    );
  });

  const deliver = (row: NotifyRow): Effect.Effect<NotifyRow | null> =>
    Effect.uninterruptibleMask((restore) =>
      Effect.suspend(() => {
        const existing = inflight.get(row.commandId);
        if (existing !== undefined) {
          // A leader that was interrupted settled with its interruption; take over its send.
          return restore(
            Deferred.await(existing).pipe(
              Effect.flatMap((exit) => (Exit.hasInterrupts(exit) ? deliver(row) : exit)),
            ),
          );
        }
        const pending = Deferred.makeUnsafe<Exit.Exit<NotifyRow | null>>();
        inflight.set(row.commandId, pending);
        return restore(send(row)).pipe(
          Effect.onExit((exit) =>
            Effect.sync(() => inflight.delete(row.commandId)).pipe(
              Effect.andThen(Deferred.succeed(pending, exit)),
            ),
          ),
        );
      }),
    );

  return FrontsNotifier.of({ deliver });
});

export const notifierLayer = Layer.effect(FrontsNotifier, makeNotifier);
