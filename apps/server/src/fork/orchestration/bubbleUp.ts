import { NodeId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { attemptKeyOf } from "../workflows/names.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { linkOf } from "./context.ts";
import { deliver } from "./outbox.ts";
import { OrchStore, type MemberRow, type OutboxRow } from "./store.ts";
import { isOpenTodo, type MovedTodo, type TodoRow } from "./todoStore.ts";
import { publishTodoChange, slugFromTitle, withJournal } from "./todos.ts";
import { TODO_OPEN_LIMIT } from "./wire.ts";

const TERMINAL: ReadonlySet<string> = new Set(["completed", "failed", "cancelled", "interrupted"]);
const LIVE_RUN: ReadonlySet<string> = new Set(["preparing", "starting", "running", "waiting"]);
const WAKE_PENDING: ReadonlySet<string> = new Set(["pending", "claimed"]);
const TICK = Duration.seconds(60);
const RECENT_MS = 24 * 60 * 60_000;
const ID_MAX = 48;

export const bubbledKey = (episode: string) => `bubbled:${episode}`;

const queued = new Set<string>();
let wake: (() => void) | undefined;

/** Asks the bubble daemon to reconcile this parent soon; safe to call from anywhere, never blocks. */
export const requestBubble = (parentThreadId: string): void => {
  queued.add(parentThreadId);
  wake?.();
};

interface Episode {
  readonly key: string;
  readonly status: string;
  readonly summary: string | null;
  readonly wakePending: boolean;
}

/** The child's canonical terminal episode, or null while it has none. */
const episodeOf = Effect.fn("OrchBubble.episode")(function* (child: MemberRow) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  if (child.kind === "script_worker") {
    if (child.endedAt === null || child.scriptRunId === null || child.callName === null)
      return null;
    return {
      key: `${child.scriptRunId}:${attemptKeyOf(child.callName, child.attempt ?? 0)}`,
      status: "ended",
      summary: null,
      wakePending: false,
    } satisfies Episode;
  }
  if (child.taskId === null) return null;
  const { subagents } = yield* threads.getThreadRecords(
    ThreadId.make(child.parentThreadId),
    ["subagents"],
    {
      subagentIds: [NodeId.make(child.taskId)],
    },
  );
  const record = subagents.find((task) => task.id === child.taskId);
  if (record === undefined || record.origin !== "app_owned" || !TERMINAL.has(record.status))
    return null;
  return {
    key: `${child.threadId}:${record.id}`,
    status: record.status,
    summary: record.result,
    wakePending: WAKE_PENDING.has(record.completionDelivery?.state ?? ""),
  } satisfies Episode;
});

/** No active or queued run, no live child and no running script: only then does the episode move. */
const quiescent = Effect.fn("OrchBubble.quiescent")(function* (childThreadId: string) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const shell = yield* threads.getThreadShell(ThreadId.make(childThreadId));
  if (shell === null) return { quiet: true, shell: null };
  const running =
    shell.activeRunId !== null ||
    LIVE_RUN.has(shell.activityRunStatus ?? "") ||
    (shell.status !== "idle" && !TERMINAL.has(shell.status));
  if (running) return { quiet: false, shell };
  const liveChildren = (yield* store.membersByParent(childThreadId)).some(
    (row) => row.endedAt === null && row.deletedAt === null,
  );
  if (liveChildren) return { quiet: false, shell };
  if (Option.isSome(jobs)) {
    const open = yield* jobs.value
      .openJobsByCallerThread(childThreadId)
      .pipe(Effect.orElseSucceed(() => []));
    if (open.length > 0) return { quiet: false, shell };
  }
  return { quiet: true, shell };
});

const fitId = (base: string, suffix = "") => {
  const head = base.slice(0, ID_MAX - suffix.length).replace(/-+$/g, "");
  return `${head === "" ? "todo" : head}${suffix}`;
};

/** `<child-slug>-<id>`, then `-2`, `-3`, … until the id is free on the parent's list. */
const freeId = Effect.fn("OrchBubble.freeId")(function* (
  parentThreadId: string,
  id: string,
  childSlug: string,
) {
  const store = yield* OrchStore;
  if ((yield* store.todos.get(parentThreadId, id)) === null) return id;
  const base = fitId(`${childSlug}-${id}`);
  if ((yield* store.todos.get(parentThreadId, base)) === null) return base;
  for (let n = 2; ; n++) {
    const candidate = fitId(base, `-${n}`);
    if ((yield* store.todos.get(parentThreadId, candidate)) === null) return candidate;
  }
});

const newTodo = (
  threadId: string,
  id: string,
  title: string,
  ref: string | null,
  at: string,
  sortKey: number,
  origin: string,
  journal: string,
): TodoRow => ({
  threadId,
  id,
  title,
  status: "pending",
  frontState: null,
  why: null,
  unparkCondition: null,
  doneCondition: null,
  ref,
  ownerThreadId: null,
  originThreadId: origin,
  checklist: [],
  journal: withJournal([], at, "system", journal),
  sortKey,
  revision: 1,
  createdAt: at,
  updatedAt: at,
  closedAt: null,
  closedBy: null,
  closeReason: null,
  lastFrontState: null,
  handedUpFrom: null,
});

export interface BubbleResult {
  readonly episode: string;
  readonly moved: number;
  readonly stayed: number;
  readonly silentExit: boolean;
  readonly note: OutboxRow | null;
}

/** Moves one ended child's open work to its parent in one transaction under the parent lock. */
const processChild = Effect.fn("OrchBubble.child")(function* (
  parentThreadId: string,
  child: MemberRow,
) {
  const store = yield* OrchStore;
  const episode = yield* episodeOf(child);
  if (episode === null) return null;
  if ((yield* store.getMeta(bubbledKey(episode.key))) !== null) return null;
  const { quiet, shell } = yield* quiescent(child.threadId);
  if (!quiet) return null;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const parentShell = yield* threads.getThreadShell(ThreadId.make(parentThreadId));
  const parentIdle =
    parentShell !== null &&
    parentShell.activeRunId === null &&
    !LIVE_RUN.has(parentShell.activityRunStatus ?? "");
  const childLink = linkOf(child.threadId);
  const childSlug = slugFromTitle(shell?.title ?? "", "child")
    .slice(0, 20)
    .replace(/-+$/g, "");
  const summary = (episode.summary ?? shell?.latestVisibleMessage?.text ?? "").trim();
  const watched = (shell?.pullRequests ?? []).filter((pr) => pr.watch !== undefined);

  const result = yield* store.withThreadLock(
    parentThreadId,
    store.transaction(
      Effect.gen(function* () {
        if ((yield* store.getMeta(bubbledKey(episode.key))) !== null) return null;
        const at = DateTime.formatIso(yield* DateTime.now);
        const open = (yield* store.todos.list(child.threadId)).filter(isOpenTodo);
        const n = open.length;
        const p = (yield* store.todos.openCounts(parentThreadId)).open;
        const overflowId = fitId(`handed-up-${childSlug}`);
        const overflow = yield* store.todos.get(parentThreadId, overflowId);
        const overflowOpen = overflow !== null && isOpenTodo(overflow);
        const m =
          p + n <= TODO_OPEN_LIMIT
            ? n
            : overflowOpen
              ? Math.max(0, TODO_OPEN_LIMIT - p)
              : p < TODO_OPEN_LIMIT - 1
                ? TODO_OPEN_LIMIT - 1 - p
                : 0;
        const line = `handed up from ${childLink}: child ended ${episode.status}`;
        const moved: Array<MovedTodo> = [];
        for (const row of open.slice(0, m)) {
          yield* store.todos.abandonUnpark(child.threadId, row.id, "handed up to the parent");
          const id = yield* freeId(parentThreadId, row.id, childSlug);
          yield* store.todos.remove(child.threadId, row.id);
          const next: TodoRow = {
            ...row,
            threadId: parentThreadId,
            id,
            ownerThreadId: null,
            sortKey: yield* store.todos.nextSortKey(parentThreadId),
            revision: row.revision + 1,
            updatedAt: at,
            journal: withJournal(row.journal, at, "system", line),
            handedUpFrom: null,
          };
          yield* store.todos.write(next);
          moved.push({ threadId: parentThreadId, id, revision: next.revision });
        }
        const stayed = open.slice(m);
        for (const row of stayed) {
          yield* store.todos.write({
            ...row,
            handedUpFrom: parentThreadId,
            revision: row.revision + 1,
            updatedAt: at,
          });
        }
        if (stayed.length > 0 && (overflowOpen || m > 0)) {
          const existing = overflow;
          const title = `${stayed.length} more open todos from ${childLink}`;
          yield* store.todos.write(
            existing === null
              ? newTodo(
                  parentThreadId,
                  overflowId,
                  title,
                  childLink,
                  at,
                  yield* store.todos.nextSortKey(parentThreadId),
                  child.threadId,
                  line,
                )
              : {
                  ...existing,
                  title,
                  status: "pending",
                  closedAt: null,
                  closedBy: null,
                  closeReason: null,
                  revision: existing.revision + 1,
                  updatedAt: at,
                  journal: withJournal(existing.journal, at, "system", line),
                },
          );
        }
        for (const row of yield* store.todos.openOwnedBy([child.threadId])) {
          if (row.threadId !== parentThreadId) continue;
          yield* store.todos.write({
            ...row,
            ownerThreadId: null,
            revision: row.revision + 1,
            updatedAt: at,
            journal: withJournal(
              row.journal,
              at,
              "system",
              `owner ${childLink} ended ${episode.status}`,
            ),
          });
        }
        const prTitles: Array<string> = [];
        for (const pr of watched) {
          const dedupe = `bubble:pr:${parentThreadId}:${pr.url}`;
          if ((yield* store.getMeta(dedupe)) !== null) continue;
          if ((yield* store.todos.openCounts(parentThreadId)).open >= TODO_OPEN_LIMIT) break;
          const id = yield* freeId(parentThreadId, `watch-pr-${pr.number}`, childSlug);
          const title = `Watch PR #${pr.number} (was watched by ${childLink})`;
          yield* store.todos.write(
            newTodo(
              parentThreadId,
              id,
              title,
              pr.url,
              at,
              yield* store.todos.nextSortKey(parentThreadId),
              child.threadId,
              line,
            ),
          );
          yield* store.setMeta(dedupe, at);
          prTitles.push(`PR #${pr.number}`);
        }
        const silentExit = summary === "" && n > 0;
        if (silentExit) {
          yield* store.todos.raiseFlag({
            threadId: child.threadId,
            kind: "silent_exit",
            episode: episode.key,
            detail: { count: n, parentThreadId, moved },
          });
        }
        let note: OutboxRow | null = null;
        if (parentIdle && !episode.wakePending && (n > 0 || prTitles.length > 0 || silentExit)) {
          note = yield* store.enqueueOutbox({
            commandId: `command:umcode-orch:bubble:${encodeURIComponent(episode.key)}`,
            messageId: `message:umcode-orch:bubble:${encodeURIComponent(episode.key)}`,
            threadId: parentThreadId,
            kind: "bubble_up",
            dedupeKey: `bubble:${episode.key}`,
            text: bubbleText({
              childLink,
              status: episode.status,
              moved: m,
              stayed: stayed.length,
              total: n,
              prs: prTitles,
              silentExit,
            }),
            createdBy: "agent",
          });
          if (silentExit)
            yield* store.todos.markFlagNotified({
              threadId: child.threadId,
              kind: "silent_exit",
              episode: episode.key,
            });
        }
        yield* store.setMeta(bubbledKey(episode.key), at);
        if (moved.length > 0 || prTitles.length > 0 || m > 0)
          yield* store.todos.bump(parentThreadId);
        if (n > 0) yield* store.todos.bump(child.threadId);
        return {
          episode: episode.key,
          moved: m,
          stayed: stayed.length,
          silentExit,
          note,
        } satisfies BubbleResult;
      }).pipe(Effect.provideService(OrchStore, store)),
    ),
  );
  if (result === null) return null;
  yield* publishTodoChange(store, parentThreadId).pipe(Effect.ignore);
  if (result.note !== null) yield* deliver(result.note).pipe(Effect.ignore);
  return result;
});

const bubbleText = (input: {
  readonly childLink: string;
  readonly status: string;
  readonly moved: number;
  readonly stayed: number;
  readonly total: number;
  readonly prs: ReadonlyArray<string>;
  readonly silentExit: boolean;
}): string =>
  [
    `[Umcode] ${input.childLink} ended ${input.status}.`,
    input.moved > 0 ? `${input.moved} open todos were handed up to your list (t3_todos list).` : "",
    input.stayed > 0
      ? `${input.stayed} more stay on its list because yours is full; close some and read them with t3_todos list threadId.`
      : "",
    input.prs.length > 0 ? `Watched PRs became todos: ${input.prs.join(", ")}.` : "",
    input.silentExit
      ? `Silent exit: ${input.childLink} ended without a summary while owning ${input.total} open todos (handed up to you).`
      : "",
  ]
    .filter((part) => part !== "")
    .join(" ");

/** Processes every ended child of this parent whose episode has not bubbled yet. */
export const reconcile = Effect.fn("OrchBubble.reconcile")(function* (parentThreadId: string) {
  const store = yield* OrchStore;
  const results: Array<BubbleResult> = [];
  for (const child of yield* store.membersByParent(parentThreadId)) {
    if (child.endedAt === null || child.deletedAt !== null) continue;
    const result = yield* processChild(parentThreadId, child).pipe(
      Effect.catch((error: { readonly message?: string }) =>
        Effect.logWarning("Orchestration bubble-up deferred.", {
          childThreadId: child.threadId,
          message: String(error.message ?? error),
        }).pipe(Effect.as(null)),
      ),
    );
    if (result !== null) results.push(result);
  }
  return results;
});

/** Parents with a recently ended child: the ticker's catch-all for episodes that were not quiet yet. */
const parentsToRecheck = Effect.fn("OrchBubble.parentsToRecheck")(function* () {
  const store = yield* OrchStore;
  const since = DateTime.toEpochMillis(yield* DateTime.now) - RECENT_MS;
  const parents = new Set<string>();
  for (const mode of yield* store.listModes()) {
    if (!mode.enabled || mode.deletedAt !== null) continue;
    for (const row of yield* store.membersOfRoot(mode.threadId)) {
      if (row.endedAt !== null && Date.parse(row.endedAt) >= since) parents.add(row.parentThreadId);
    }
  }
  return [...parents];
});

const drainQueued = Effect.gen(function* () {
  const parents = [...queued];
  queued.clear();
  for (const parent of parents) yield* reconcile(parent);
});

/** Reconciles queued parents as they arrive and every ended child on a 60-second ticker. */
export const bubbleLayer = Layer.effectDiscard(
  forkParked(
    Effect.gen(function* () {
      const tick = Effect.gen(function* () {
        for (const parent of yield* parentsToRecheck()) requestBubble(parent);
      });
      yield* Effect.forkScoped(
        Effect.forever(Effect.sleep(TICK).pipe(Effect.andThen(tick), Effect.ignore)),
      );
      yield* tick.pipe(Effect.ignore);
      return yield* Effect.forever(
        Effect.gen(function* () {
          if (queued.size === 0) {
            yield* Effect.callback<void>((resume) => {
              wake = () => {
                wake = undefined;
                resume(Effect.void);
              };
              if (queued.size > 0) wake();
            });
          }
          yield* drainQueued.pipe(
            Effect.catch((error: { readonly message?: string }) =>
              Effect.logWarning("Orchestration bubble-up pass failed.", {
                message: String(error.message ?? error),
              }),
            ),
          );
        }),
      );
    }),
  ),
);
