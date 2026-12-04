import { NodeId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { linkOf } from "./context.ts";
import { deliver } from "./outbox.ts";
import { providerSnapshot } from "./roles/cache.ts";
import { OrchStore, type MemberRow } from "./store.ts";
import { isOpenTodo, type TodoRow } from "./todoStore.ts";
import { publishTodoChange } from "./todos.ts";

const TICK = Duration.seconds(60);
const ANTIGRAVITY_FLOOR_MS = 30 * 60_000;
const BACKGROUND_KINDS: ReadonlySet<string> = new Set(["command", "monitor", "background_task"]);
const LIVE_TASK: ReadonlySet<string> = new Set(["pending", "running", "waiting"]);
const TERMINAL: ReadonlySet<string> = new Set(["completed", "failed", "cancelled", "interrupted"]);
const RECHECK_TODO_LIMIT = 2_000;

const lastActivity = new Map<string, number>();
const quietThreads = new Set<string>();
const clears = new Set<string>();
let wakeClears: (() => void) | undefined;

/** The follower reports every member activity event here; cheap and synchronous. */
export const noteActivity = (threadId: string, atMs: number): void => {
  if (atMs > (lastActivity.get(threadId) ?? 0)) lastActivity.set(threadId, atMs);
  if (quietThreads.has(threadId)) {
    quietThreads.delete(threadId);
    clears.add(threadId);
    wakeClears?.();
  }
};

export const resetWatchdogForTests = (): void => {
  lastActivity.clear();
  quietThreads.clear();
  clears.clear();
};

export interface QuietNoteInput {
  readonly childLink: string;
  readonly minutes: number;
  readonly bgUnknown: boolean;
  readonly taskId: string | null;
  readonly worker: { readonly label: string; readonly scriptRunId: string } | null;
}

/** The §3.9 texts; a script worker has no taskId, so its note names the script stop instead. */
export const quietNoteText = (input: QuietNoteInput): string => {
  const head =
    input.worker === null
      ? `[Umcode watchdog] ${input.childLink} has shown no activity for ${input.minutes} min`
      : `[Umcode watchdog] ${input.childLink} (worker ${input.worker.label} of script ${input.worker.scriptRunId}) has shown no activity for ${input.minutes} min`;
  const middle = input.bgUnknown
    ? ". Its provider does not report background commands, so a long build may still be running."
    : " and has no running background command, open question or child.";
  if (input.worker !== null) {
    return `${head}${middle} Inspect with t3_thread_read; stop the script with t3_workflow_script action=stop runId=${input.worker.scriptRunId} if it is stuck (this stops the whole script; there is no per-worker stop).`;
  }
  const stop = `task_cancel ${input.taskId ?? ""}`.trimEnd();
  return input.bgUnknown
    ? `${head}${middle} Inspect with t3_thread_read before you stop it with ${stop}.`
    : `${head}${middle} Inspect with t3_thread_read; stop with ${stop} if it is stuck.`;
};

const isAntigravity = (instanceId: string) =>
  providerSnapshot(instanceId)?.driver === "antigravity";

const workerOf = (member: MemberRow) =>
  member.kind === "script_worker" && member.scriptRunId !== null
    ? {
        label: `${member.callName ?? "call"}${(member.attempt ?? 0) > 0 ? ` (attempt ${member.attempt})` : ""}`,
        scriptRunId: member.scriptRunId,
      }
    : null;

/** Evaluates one live member; raises the quiet flag and queues one note per episode. */
export const evaluateQuiet = Effect.fn("OrchWatchdog.evaluate")(function* (
  member: MemberRow,
  quietAfterMs: number,
  nowMs: number,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const known = lastActivity.get(member.threadId);
  if (known !== undefined && nowMs - known < quietAfterMs) return false;
  const shell = yield* threads.getThreadShell(ThreadId.make(member.threadId));
  if (shell === null || shell.deletedAt !== null || shell.activeRunId === null) return false;
  const last = known ?? DateTime.toEpochMillis(shell.updatedAt);
  if (known === undefined) lastActivity.set(member.threadId, last);
  const bgUnknown = isAntigravity(shell.providerInstanceId);
  const threshold = bgUnknown ? Math.max(quietAfterMs, ANTIGRAVITY_FLOOR_MS) : quietAfterMs;
  if (nowMs - last < threshold) return false;
  if ((shell.pendingBackgroundTasks ?? []).some((task) => BACKGROUND_KINDS.has(task.kind)))
    return false;
  if (shell.pendingRuntimeRequest !== null || shell.blockedOnThreadWait === true) return false;
  const records = yield* threads.getThreadRecords(
    ThreadId.make(member.threadId),
    ["runtimeRequests", "turnItems", "subagents"],
    {
      runtimeRequestStatuses: ["pending"],
      turnItemRunId: shell.activeRunId,
      omitSettledSubagents: true,
    },
  );
  if (records.runtimeRequests.length > 0) return false;
  const commandRunning = records.turnItems.some(
    (item) =>
      item.type === "command_execution" &&
      (item as { readonly status?: string }).status === "in_progress",
  );
  if (commandRunning) return false;
  if (records.subagents.some((task) => task.origin === "app_owned" && !TERMINAL.has(task.status)))
    return false;
  const episode = String(Math.floor(last));
  const minutes = Math.floor((nowMs - last) / 60_000);
  const raised = yield* store.todos.raiseFlag({
    threadId: member.threadId,
    kind: "quiet",
    episode,
    detail: { minutes, ...(bgUnknown ? { bgUnknown: true } : {}) },
  });
  quietThreads.add(member.threadId);
  if (!raised) return false;
  const note = yield* store.enqueueOutbox({
    commandId: `command:umcode-orch:quiet:${member.threadId}:${episode}`,
    messageId: `message:umcode-orch:quiet:${member.threadId}:${episode}`,
    threadId: member.parentThreadId,
    kind: "quiet",
    dedupeKey: `quiet:${member.threadId}:${episode}`,
    text: quietNoteText({
      childLink: linkOf(member.threadId),
      minutes,
      bgUnknown,
      taskId: member.taskId,
      worker: workerOf(member),
    }),
    createdBy: "agent",
  });
  yield* store.todos.markFlagNotified({ threadId: member.threadId, kind: "quiet", episode });
  yield* publishTodoChange(store, member.threadId).pipe(Effect.ignore);
  yield* deliver(note).pipe(Effect.ignore);
  return true;
});

const quietPass = Effect.fn("OrchWatchdog.pass")(function* () {
  const store = yield* OrchStore;
  const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
  const quietAfter = new Map<string, number>();
  for (const member of yield* store.liveMembersOfEnabledRoots()) {
    if (member.deletedAt !== null) continue;
    let after = quietAfter.get(member.rootThreadId);
    if (after === undefined) {
      after = (yield* store.getMode(member.rootThreadId))?.quietAfterMs ?? 9 * 60_000;
      quietAfter.set(member.rootThreadId, after);
    }
    yield* evaluateQuiet(member, after, nowMs).pipe(
      Effect.catch((error: { readonly message?: string }) =>
        Effect.logWarning("Orchestration watchdog skipped a member.", {
          threadId: member.threadId,
          message: String(error.message ?? error),
        }),
      ),
    );
  }
});

export const clearQuietFlags = Effect.fn("OrchWatchdog.clear")(function* (
  threadIds: ReadonlyArray<string>,
) {
  const store = yield* OrchStore;
  for (const threadId of threadIds) {
    const cleared = yield* store.todos.clearFlags({ threadId, kind: "quiet" });
    if (cleared.length > 0) yield* publishTodoChange(store, threadId).pipe(Effect.ignore);
  }
});

const PR_URL = /\/pull\/\d+/;

/** Once per boot: open todos whose running owner or PR watch did not survive the restart get a needs_recheck flag. */
export const recheckScan = Effect.fn("OrchWatchdog.recheckScan")(function* (bootId: string) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  let raised = 0;
  for (const mode of yield* store.listModes()) {
    if (!mode.enabled || mode.deletedAt !== null) continue;
    const members = yield* store.membersOfRoot(mode.threadId);
    const byThread = new Map(members.map((row) => [row.threadId, row] as const));
    const listIds = [mode.threadId, ...members.map((row) => row.threadId)];
    const watched = new Set<string>();
    const running = new Map<string, boolean>();
    for (const threadId of listIds) {
      const shell = yield* threads
        .getThreadShell(ThreadId.make(threadId))
        .pipe(Effect.orElseSucceed(() => null));
      if (shell === null || shell.deletedAt !== null) continue;
      for (const pr of shell.pullRequests ?? []) if (pr.watch !== undefined) watched.add(pr.url);
      running.set(
        threadId,
        shell.activeRunId !== null || (shell.pendingBackgroundTasks?.length ?? 0) > 0,
      );
    }
    const open = new Set(
      (yield* store.todos.openFlags(listIds)).flatMap((flag) =>
        flag.kind === "needs_recheck" && flag.detail.todoId !== undefined
          ? [`${flag.threadId}\u0000${flag.detail.todoId}`]
          : [],
      ),
    );
    const taskStatus = new Map<string, string>();
    const reasonOf = Effect.fn("OrchWatchdog.recheckReason")(function* (row: TodoRow) {
      if (row.ownerThreadId !== null) {
        const owner = byThread.get(row.ownerThreadId);
        if (owner === undefined || !running.has(row.ownerThreadId)) {
          return `its owner ${linkOf(row.ownerThreadId)} is gone`;
        }
        if (owner.taskId !== null && running.get(row.ownerThreadId) === false) {
          if (!taskStatus.has(owner.taskId)) {
            const { subagents } = yield* threads
              .getThreadRecords(ThreadId.make(owner.parentThreadId), ["subagents"], {
                subagentIds: [NodeId.make(owner.taskId)],
              })
              .pipe(Effect.orElseSucceed(() => ({ subagents: [] })));
            taskStatus.set(owner.taskId, subagents[0]?.status ?? "");
          }
          if (LIVE_TASK.has(taskStatus.get(owner.taskId) ?? "")) {
            return `its owner ${linkOf(row.ownerThreadId)} was running before the restart and is not running now`;
          }
        }
      }
      if (
        row.ref !== null &&
        PR_URL.test(row.ref) &&
        row.title.startsWith("Watch PR #") &&
        !watched.has(row.ref)
      ) {
        return "its PR watch did not survive the restart";
      }
      return null;
    });
    for (const row of yield* store.todos.listForThreads(listIds, null, RECHECK_TODO_LIMIT)) {
      if (!isOpenTodo(row) || open.has(`${row.threadId}\u0000${row.id}`)) continue;
      const reason = yield* reasonOf(row);
      if (reason === null) continue;
      const created = yield* store.todos.raiseFlag({
        threadId: row.threadId,
        kind: "needs_recheck",
        episode: `boot:${bootId}:${row.id}`,
        detail: { todoId: row.id, message: `Recheck "${row.title}": ${reason}.` },
      });
      if (created) {
        raised += 1;
        yield* publishTodoChange(store, row.threadId).pipe(Effect.ignore);
      }
    }
  }
  return raised;
});

/** The restart scan once, the quiet ticker every minute, and activity-driven clears as they come. */
export const watchdogLayer = Layer.effectDiscard(
  forkParked(
    Effect.gen(function* () {
      const bootId = String(DateTime.toEpochMillis(yield* DateTime.now));
      yield* recheckScan(bootId).pipe(
        Effect.catch((error: { readonly message?: string }) =>
          Effect.logWarning("The needs-recheck scan failed.", {
            message: String(error.message ?? error),
          }),
        ),
      );
      yield* Effect.forkScoped(
        Effect.forever(Effect.sleep(TICK).pipe(Effect.andThen(quietPass()), Effect.ignore)),
      );
      return yield* Effect.forever(
        Effect.gen(function* () {
          if (clears.size === 0) {
            yield* Effect.callback<void>((resume) => {
              wakeClears = () => {
                wakeClears = undefined;
                resume(Effect.void);
              };
              if (clears.size > 0) wakeClears();
            });
          }
          const threadIds = [...clears];
          clears.clear();
          yield* clearQuietFlags(threadIds).pipe(Effect.ignore);
        }),
      );
    }),
  ),
);
