import { ThreadId, type OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { linkOf } from "./context.ts";
import { deliver } from "./outbox.ts";
import { OrchStore, type MemberRow, type ModeRow, type RoleRow } from "./store.ts";
import { publishTodoChange } from "./todos.ts";
import { workerOf } from "./watchdog.ts";

export const BLOAT_TOKENS = 250_000;
export const BLOAT_ITEMS = 150;
const CTX_PREFIX = "bloat_ctx:";

export const num = (value: unknown): number | undefined =>
  typeof value === "number" && Number.isFinite(value) ? value : undefined;

export const isLeafWorker = (
  member: MemberRow,
  mode: ModeRow,
  rolesBySlug: ReadonlyMap<string, RoleRow>,
): boolean => {
  if (member.kind === "script_worker") return true;
  if (member.depth >= mode.maxDepth) return true;
  const role = member.roleSlug === null ? undefined : rolesBySlug.get(member.roleSlug);
  return role === undefined ? !mode.unassignedCanDelegate : !role.canDelegate;
};

export const parseBloatSeq = (episode: string): number =>
  /^b\d+$/.test(episode) ? Number(episode.slice(1)) : 0;

export const bloatMetricText = (input: {
  readonly tokens: number | null;
  readonly items: number;
}): string =>
  [
    input.tokens === null ? null : `${Math.round(input.tokens / 1000)}k tokens`,
    `${input.items} items`,
  ]
    .filter((part) => part !== null)
    .join(" · ");

export const bloatNoteText = (input: {
  readonly link: string;
  readonly metric: string;
  readonly taskId: string | null;
  readonly worker: { readonly label: string; readonly scriptRunId: string } | null;
}): string => {
  if (input.worker !== null) {
    return `[Umcode watchdog] ${input.link} (worker ${input.worker.label} of script ${input.worker.scriptRunId}) is running heavy (${input.metric}). Inspect with t3_thread_read; stop the script with t3_workflow_script action=stop runId=${input.worker.scriptRunId} if it should not continue (this stops the whole script). No action is needed if this is expected.`;
  }
  const stop = input.taskId === null ? "" : ` with task_cancel ${input.taskId}`;
  return `[Umcode watchdog] ${input.link} is running heavy (${input.metric}) and is still working. Consider steering it to wrap up, splitting the remaining work into a new task, or stopping it${stop}. No action is needed if this is expected.`;
};

const BaselineSchema = Schema.Struct({
  context: Schema.String,
  runId: Schema.NullOr(Schema.String),
  baseItemCount: Schema.Number,
  baseTokens: Schema.Number,
});
type Baseline = typeof BaselineSchema.Type;
const encodeBaseline = Schema.encodeSync(Schema.fromJsonString(BaselineSchema));

interface ParsedBaseline extends Baseline {
  readonly legacy?: boolean;
}

const parseCtx = (value: string | null): ParsedBaseline | null => {
  if (value === null) return null;
  try {
    const parsed: unknown = JSON.parse(value);
    if (typeof parsed !== "object" || parsed === null) return null;
    const { context, runId, baseItemCount, baseTokens } = parsed as Record<string, unknown>;
    const items = num(baseItemCount);
    const tokens = baseTokens === undefined ? 0 : num(baseTokens);
    const legacy = runId === undefined;
    const run = legacy || runId === null ? null : typeof runId === "string" ? runId : undefined;
    return typeof context === "string" &&
      run !== undefined &&
      items !== undefined &&
      items >= 0 &&
      tokens !== undefined &&
      tokens >= 0
      ? {
          context,
          runId: run,
          baseItemCount: items,
          baseTokens: tokens,
          ...(legacy ? { legacy: true } : {}),
        }
      : null;
  } catch {
    return null;
  }
};

const sameBaseline = (a: ParsedBaseline, b: Baseline): boolean =>
  a.legacy !== true &&
  a.context === b.context &&
  a.runId === b.runId &&
  a.baseItemCount === b.baseItemCount &&
  a.baseTokens === b.baseTokens;

const nextBaseline = (
  prev: ParsedBaseline | null,
  context: string,
  runId: string | null,
  itemCount: number,
  currentTokens: number | null,
): { readonly next: Baseline; readonly runChanged: boolean } => {
  if (prev === null) {
    // First tick: idle snapshots resting state; running starts at 0 so a fresh runaway is caught.
    return {
      next: {
        context,
        runId,
        baseItemCount: runId === null ? itemCount : 0,
        baseTokens: runId === null ? (currentTokens ?? 0) : 0,
      },
      runChanged: false,
    };
  }
  if (prev.context !== context) {
    return {
      next: { context, runId, baseItemCount: itemCount, baseTokens: currentTokens ?? 0 },
      runChanged: true,
    };
  }
  if (runId === null) {
    return {
      next: { context, runId: null, baseItemCount: itemCount, baseTokens: currentTokens ?? 0 },
      runChanged: false,
    };
  }
  if (prev.runId === null) {
    return {
      next: {
        context,
        runId,
        baseItemCount: Math.min(prev.baseItemCount, itemCount),
        baseTokens:
          currentTokens === null ? prev.baseTokens : Math.min(prev.baseTokens, currentTokens),
      },
      runChanged: prev.legacy !== true,
    };
  }
  if (prev.runId !== runId) {
    return {
      next: { context, runId, baseItemCount: itemCount, baseTokens: currentTokens ?? 0 },
      runChanged: true,
    };
  }
  return {
    next: {
      context,
      runId,
      baseItemCount: Math.min(prev.baseItemCount, itemCount),
      baseTokens:
        currentTokens === null ? prev.baseTokens : Math.min(prev.baseTokens, currentTokens),
    },
    runChanged: false,
  };
};

const syncBaseline = Effect.fn("OrchBloat.syncBaseline")(function* (
  threadId: string,
  shell: OrchestrationV2ThreadShell,
  currentTokens: number | null,
) {
  const store = yield* OrchStore;
  const context = shell.activeProviderThreadId ?? "none";
  const key = `${CTX_PREFIX}${threadId}`;
  const prev = parseCtx(yield* store.getMeta(key));
  const { next, runChanged } = nextBaseline(
    prev,
    context,
    shell.activeRunId,
    Math.max(0, shell.itemCount),
    currentTokens,
  );
  if (prev === null || !sameBaseline(prev, next)) {
    yield* store.setMeta(key, encodeBaseline(next));
  }
  return { ...next, runChanged };
});

export interface BloatResult {
  readonly raised: boolean;
  readonly keepContext: string | null;
  readonly deleted: boolean;
}

export const evaluateBloat = Effect.fn("OrchBloat.evaluate")(function* (member: MemberRow) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const id = member.threadId;
  const shell = yield* threads.getThreadShell(ThreadId.make(id));
  if (shell === null || shell.deletedAt !== null) {
    return { raised: false, keepContext: null, deleted: true } satisfies BloatResult;
  }
  const currentTokens =
    shell.activeProviderThreadId === null
      ? null
      : ((yield* threads.getThreadRecords(ThreadId.make(id), ["providerTurns"], {
          providerTurnThreadIds: [shell.activeProviderThreadId],
          latestProviderTurnUsageOnly: true,
        })).providerTurns[0]?.tokenUsage?.usedTokens ?? null);
  const { context, baseItemCount, baseTokens, runChanged } = yield* syncBaseline(
    id,
    shell,
    currentTokens,
  );
  if (shell.activeRunId === null) {
    return { raised: false, keepContext: context, deleted: false } satisfies BloatResult;
  }
  const tokens = currentTokens === null ? null : Math.max(0, currentTokens - baseTokens);
  const items = Math.max(0, shell.itemCount - baseItemCount);
  const over = (tokens !== null && tokens >= BLOAT_TOKENS) || items >= BLOAT_ITEMS;
  const metric = bloatMetricText({ tokens, items });
  const outcome = yield* store.transaction(
    Effect.gen(function* () {
      const found = yield* store.todos.latestFlag(id, "worker_bloat");
      const same = found !== null && found.detail.context === context ? found : null;
      const armed = same === null || same.detail.recovered === true || runChanged;
      if (over) {
        if (!armed) return { row: null, changed: false };
        const episode = `b${(found === null ? 0 : parseBloatSeq(found.episode)) + 1}`;
        const cleared = yield* store.todos.clearFlags({ threadId: id, kind: "worker_bloat" });
        const raised = yield* store.todos.raiseFlag({
          threadId: id,
          kind: "worker_bloat",
          episode,
          detail: {
            ...(tokens === null ? {} : { tokens: Math.round(tokens) }),
            items,
            context,
            message: metric,
          },
        });
        if (!raised) return { row: null, changed: cleared.length > 0 };
        const row = yield* store.enqueueOutbox({
          commandId: `command:umcode-orch:worker_bloat:${id}:${episode}`,
          messageId: `message:umcode-orch:worker_bloat:${id}:${episode}`,
          threadId: member.parentThreadId,
          kind: "worker_bloat",
          dedupeKey: `worker_bloat:${id}:${episode}`,
          text: bloatNoteText({
            link: linkOf(id),
            metric,
            taskId: member.taskId,
            worker: workerOf(member),
          }),
          createdBy: "agent",
        });
        yield* store.todos.markFlagNotified({ threadId: id, kind: "worker_bloat", episode });
        return { row, changed: true };
      }
      if (same === null || same.detail.recovered === true) return { row: null, changed: false };
      yield* store.todos.setFlagDetail(same, { ...same.detail, recovered: true });
      const cleared =
        same.clearedAt === null
          ? yield* store.todos.clearFlags({
              threadId: id,
              kind: "worker_bloat",
              episode: same.episode,
            })
          : [];
      return { row: null, changed: cleared.length > 0 };
    }),
  );
  if (outcome.changed) yield* publishTodoChange(store, id).pipe(Effect.ignore);
  if (outcome.row !== null) yield* deliver(outcome.row).pipe(Effect.ignore);
  return {
    raised: outcome.row !== null,
    keepContext: context,
    deleted: false,
  } satisfies BloatResult;
});

export const sweepBloat = Effect.fn("OrchBloat.sweep")(function* (
  keep: ReadonlyMap<string, string | null>,
  liveIds: ReadonlySet<string>,
) {
  const store = yield* OrchStore;
  for (const flag of yield* store.todos.openFlags(null)) {
    if (flag.kind !== "worker_bloat") continue;
    const kept = keep.get(flag.threadId);
    const stale =
      !keep.has(flag.threadId) || (typeof kept === "string" && kept !== flag.detail.context);
    if (!stale) continue;
    yield* store.transaction(
      Effect.gen(function* () {
        yield* store.todos.setFlagDetail(flag, { ...flag.detail, recovered: true });
        yield* store.todos.clearFlags({
          threadId: flag.threadId,
          kind: "worker_bloat",
          episode: flag.episode,
        });
      }),
    );
    yield* publishTodoChange(store, flag.threadId).pipe(Effect.ignore);
  }
  for (const { key } of yield* store.metaWithPrefix(CTX_PREFIX)) {
    if (!liveIds.has(key.slice(CTX_PREFIX.length))) yield* store.deleteMeta(key);
  }
});
