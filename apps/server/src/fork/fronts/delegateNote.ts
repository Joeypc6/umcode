import type { OrchestratorMcpDelegateTaskResult } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { readLive } from "./liveItems.ts";
import { FrontsStore } from "./store.ts";
import { formatNote } from "./summary.ts";
import { countOpen } from "./wire.ts";

const messageOf = (error: unknown) =>
  typeof error === "object" && error !== null && "message" in error
    ? String((error as { readonly message: unknown }).message)
    : String(error);

export const withOpenFronts = Effect.fn("withOpenFronts")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  result: OrchestratorMcpDelegateTaskResult,
) {
  const store = yield* Effect.serviceOption(FrontsStore);
  if (Option.isNone(store) || scope.thread === undefined) return result;
  const threadId = scope.thread.threadId;
  const note = yield* Effect.gen(function* () {
    const snapshot = yield* store.value.list(threadId);
    const live = yield* readLive(threadId);
    return formatNote(countOpen(snapshot.items, live), snapshot.items);
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed(`Open fronts: could not be read (${messageOf(error)}).`),
    ),
  );
  if (note === "") return result;
  return { ...result, next: result.next === undefined ? note : `${result.next} ${note}` };
});
