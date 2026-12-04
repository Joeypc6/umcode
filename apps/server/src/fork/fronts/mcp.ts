import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import type * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { requireMember } from "../orchestration/gate.ts";
import { OrchStore, storeLayer as orchStoreLayer } from "../orchestration/store.ts";
import { orchestrationMembersOnly } from "../orchestration/visibility.ts";
import { readLive } from "./liveItems.ts";
import { FRONTS_OPEN_LIMIT, FrontsStore, storeLayer } from "./store.ts";
import { countOpen, FrontsToolInput, FrontsToolResult, type FrontItem } from "./wire.ts";

export const FrontsTool = Tool.make("t3_fronts", {
  description:
    "This thread's parked and needs_owner work, each with `why` and `unparkCondition`. Running delegates, watched PRs and linked issues are tracked already; never add them. `upsert` by `id` (default: slug of `title`), `retire` when done or dropped, `list` for the open count.",
  parameters: FrontsToolInput,
  success: FrontsToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    FrontsStore,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Track parked and needs-owner work")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const FrontsToolkit = Toolkit.make(FrontsTool);

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const failed = (error: { readonly message: string }) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });

export const slugFromTitle = (title: string): string => {
  const slug = title
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48)
    .replace(/-+$/g, "");
  return slug === "" ? "front" : slug;
};

const handle = Effect.fn("fronts.handle")(function* (input: FrontsToolInput) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_fronts");
  const threadId = caller.thread.threadId;
  const store = yield* FrontsStore;
  let changed: FrontItem | undefined;
  if (input.action === "upsert") {
    const { title, state, why, unparkCondition } = input;
    if (
      title === undefined ||
      state === undefined ||
      why === undefined ||
      unparkCondition === undefined
    ) {
      return yield* invalid("upsert needs title, state, why and unparkCondition.");
    }
    changed = yield* store
      .upsert(threadId, {
        id: input.id ?? slugFromTitle(title),
        title,
        state,
        why,
        unparkCondition,
        ref: input.ref,
      })
      .pipe(
        Effect.catchTags({
          FrontsLimitError: (error) =>
            Effect.fail(
              invalid(
                error.limit === FRONTS_OPEN_LIMIT
                  ? `This thread already has ${FRONTS_OPEN_LIMIT} open fronts; retire one first.`
                  : `This thread already has ${error.limit} open todos; close one first.`,
              ),
            ),
          FrontsStoreError: (error) => Effect.fail(failed(error)),
        }),
      );
  } else if (input.action === "retire" || input.action === "remove") {
    if (input.id === undefined) return yield* invalid(`${input.action} needs id.`);
    const retired = yield* store
      .retireByAgent(threadId, input.id, input.reason ?? null)
      .pipe(Effect.mapError(failed));
    if (retired === null) return yield* invalid(`No open front "${input.id}".`);
    changed = retired;
  }
  const snapshot = yield* store.list(threadId).pipe(Effect.mapError(failed));
  const live = yield* readLive(threadId).pipe(Effect.mapError(failed));
  return {
    items: snapshot.items,
    open: countOpen(snapshot.items, live),
    ...(changed === undefined ? {} : { changed }),
  };
});

export const handlersLayer = McpToolAccess.toLayer(FrontsToolkit, {
  t3_fronts: McpToolAccess.either(
    (input: FrontsToolInput) => input.action === "list",
    McpToolAccess.readsAsCaller(handle),
    McpToolAccess.actsAsCaller(handle),
  ),
});

export const withForkTools =
  (register: typeof McpHttpServer.toolkitRegistration) =>
  <A, E, R>(upstream: Layer.Layer<A, E, R>) =>
    Layer.merge(upstream, register(FrontsToolkit, handlersLayer)).pipe(
      Layer.provide(Layer.mergeAll(storeLayer, orchStoreLayer)),
    );
