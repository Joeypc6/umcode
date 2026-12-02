import { CommandId, MessageId, ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { FrontsStore, type NotifyRow } from "./store.ts";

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
>()("umcode/fork/fronts/FrontsNotifier") {}

const makeNotifier = Effect.gen(function* () {
  const store = yield* FrontsStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const inflight = new Map<string, Deferred.Deferred<NotifyRow | null>>();

  const record = (row: NotifyRow, outcome: Parameters<typeof store.markNotify>[1]) =>
    store.markNotify(row.commandId, outcome).pipe(Effect.orDie);

  const send = Effect.fn("fronts.notify.send")(function* (row: NotifyRow) {
    const fresh = yield* store.getNotify(row.commandId).pipe(Effect.orDie);
    if (fresh === null || fresh.state !== "pending") return fresh;
    const threadId = ThreadId.make(row.threadId);
    const shell = yield* threads
      .getThreadShell(threadId)
      .pipe(Effect.catch((error) => Effect.succeed({ failure: messageOf(error) } as const)));
    if (shell !== null && "failure" in shell) {
      return yield* record(row, { _tag: "Failed", error: shell.failure });
    }
    if (shell === null || shell.deletedAt !== null) {
      return yield* record(row, { _tag: "Abandoned", reason: "thread is gone" });
    }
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
            ? record(row, { _tag: "Abandoned", reason: "thread is gone" })
            : record(row, { _tag: "Failed", error: messageOf(error) }),
        ),
      );
  });

  const deliver = (row: NotifyRow) =>
    Effect.suspend(() => {
      const existing = inflight.get(row.commandId);
      if (existing !== undefined) return Deferred.await(existing);
      const pending = Deferred.makeUnsafe<NotifyRow | null>();
      inflight.set(row.commandId, pending);
      return send(row).pipe(
        Effect.exit,
        Effect.tap((exit) => Deferred.done(pending, exit)),
        Effect.ensuring(Effect.sync(() => inflight.delete(row.commandId))),
        Effect.flatten,
      );
    });

  return FrontsNotifier.of({ deliver });
});

export const notifierLayer = Layer.effect(FrontsNotifier, makeNotifier);
