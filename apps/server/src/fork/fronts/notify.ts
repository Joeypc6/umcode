import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { unparkOnly } from "../orchestration/frontsFacade.ts";
import { deliver } from "../orchestration/outbox.ts";
import { OrchStore } from "../orchestration/store.ts";
import { SUPERSEDED } from "../orchestration/todos.ts";
import type { NotifyRow } from "./store.ts";

const LOOKUP_FAILED = "Could not read the thread.";
const SEND_FAILED = "Could not send the note to the thread.";
const GONE = "thread is gone";

/** The only error texts a client ever sees; raw failures stay in the server log. */
const PUBLIC_NOTIFY_ERRORS: ReadonlySet<string> = new Set([
  LOOKUP_FAILED,
  SEND_FAILED,
  GONE,
  "revived by the agent",
  SUPERSEDED,
]);

export const publicNotifyError = (error: string | null): string | null =>
  error === null || PUBLIC_NOTIFY_ERRORS.has(error) ? error : SEND_FAILED;

export class FrontsNotifier extends Context.Service<
  FrontsNotifier,
  {
    /** Sends the stored unpark note through the orchestration outbox deliverer. */
    readonly deliver: (row: NotifyRow) => Effect.Effect<NotifyRow | null>;
  }
>()("t3/fork/fronts/notify/FrontsNotifier") {}

const makeNotifier = Effect.gen(function* () {
  const services = yield* Effect.context<
    OrchStore | ThreadManagementService.ThreadManagementService
  >();
  const store = Context.get(services, OrchStore);
  return FrontsNotifier.of({
    deliver: Effect.fn("FrontsNotifier.deliver")((row: NotifyRow) =>
      store.getOutbox(row.commandId).pipe(
        Effect.flatMap((current) => (current === null ? Effect.succeed(null) : deliver(current))),
        Effect.map(unparkOnly),
        Effect.catch((error) =>
          Effect.logWarning("Fronts outbox update failed; the note stays pending.", {
            commandId: row.commandId,
            message: error.message,
          }).pipe(Effect.as(null)),
        ),
        Effect.provideContext(services),
      ),
    ),
  });
});

export const notifierLayer = Layer.effect(FrontsNotifier, makeNotifier);
