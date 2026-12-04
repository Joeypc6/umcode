import {
  CommandId,
  MessageId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { assertTargetWithinLimits, type CallerLimits } from "../../mcp/threadAccess.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { userFacingDispatchErrorMessage } from "../../orchestration-v2/UserFacingErrors.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import type { CallBody } from "./driver.ts";
import {
  WorkflowsJobStore,
  type AttemptRow,
  type PausedBy,
  type SteerRow,
  type SteerState,
  type SteerUpdate,
} from "./store.ts";

export class SteerError extends Schema.TaggedError<SteerError>()("SteerError", {
  code: Schema.Literals([
    "not_found",
    "not_running",
    "ambiguous",
    "between_turns",
    "denied",
    "invalid",
    "internal",
  ]),
  message: Schema.String,
}) {}

export interface SteerInput {
  readonly runId: string;
  readonly label: string;
  readonly text: string;
  readonly by: PausedBy;
  readonly callerLink: string;
  readonly senderThreadId?: ThreadId | undefined;
  readonly agentLimits?: CallerLimits | undefined;
  readonly seq?: number | undefined;
  readonly callName?: string | undefined;
  readonly attemptIndex?: number | undefined;
}

export interface SteerOutcome {
  readonly runId: string;
  readonly seq: number;
  readonly callName: string;
  readonly attemptIndex: number;
  readonly childThreadId: string;
  readonly targetRunId: string;
  readonly state: SteerState;
  readonly landedRunId: string | null;
  readonly message: string;
  readonly error: string | null;
}

export const steerMessageFor = (state: SteerState, error?: string | null): string => {
  switch (state) {
    case "steered":
      return "steered the active turn";
    case "queued":
      return "queued to steer or follow up when the worker accepts input";
    case "started_followup":
      return "the worker's turn had just ended; your text started a follow-up turn";
    case "rejected":
      return error && error.length > 0 ? error : "steer rejected";
    case "pending":
      return "steer pending";
  }
};

const TERMINAL: ReadonlySet<SteerState> = new Set(["steered", "started_followup", "rejected"]);
const NOT_SENT = "not sent before restart";
const THREAD_GONE = "the worker thread was deleted";
const NEVER_ARRIVED = "the steer never reached the worker";
const DROPPED = "the queued steer was dropped before the worker took it";

// Worker threads holding a queued or accepted-but-unresolved steer, so the follower skips SQLite for every other thread.
const trackedThreads = new Set<string>();
// Individual accepted steers needing retry (`runId:seq -> { childThreadId, gen }`), so receipt-less rows never poll.
const acceptedPending = new Map<string, { readonly childThreadId: string; readonly gen: number }>();
// Active `reconcileAccepted` ownership count per steer key, so a concurrent follower never drops its retry entry.
const acceptedOwners = new Map<string, number>();
const wakeSubscribers = new Set<Queue.Queue<void>>();
// A fresh, never-reused token per track, so a reconcile that read before it never drops the thread from the index.
const trackedGen = new Map<string, number>();
let nextTrackedGen = 0;

const steerKey = (row: Pick<SteerRow, "runId" | "seq">) => `${row.runId}:${row.seq}`;

const track = (childThreadId: string) => {
  const gen = ++nextTrackedGen;
  trackedThreads.add(childThreadId);
  trackedGen.set(childThreadId, gen);
  return gen;
};

const signalWake = () => {
  for (const queue of wakeSubscribers) Queue.offerUnsafe(queue, undefined);
};

const trackPending = (row: Pick<SteerRow, "runId" | "seq" | "childThreadId">, wake: boolean) => {
  const gen = track(row.childThreadId);
  acceptedPending.set(steerKey(row), { childThreadId: row.childThreadId, gen });
  if (wake) signalWake();
  return gen;
};

export const hasQueuedSteer = (childThreadId: string): boolean => trackedThreads.has(childThreadId);

// Steers this process is sending, so the boot scan never rejects one between its insert and its dispatch.
const liveSteers = new Set<string>();
const bootBoundaryLock = Semaphore.makeUnsafe(1);

const outcomeOf = (row: SteerRow): SteerOutcome => ({
  runId: row.runId,
  seq: row.seq,
  callName: row.callName,
  attemptIndex: row.attemptIndex,
  childThreadId: row.childThreadId,
  targetRunId: row.targetRunId,
  state: row.state,
  landedRunId: row.landedRunId,
  message: steerMessageFor(row.state, row.error),
  error: row.error,
});

const internal = (error: { readonly message: string }) =>
  new SteerError({ code: "internal", message: error.message });

const betweenTurns = (label: string) =>
  new SteerError({
    code: "between_turns",
    message: `${label} is between turns; send again when it is working`,
  });

const shellOf = (threads: ThreadManagementService.ThreadManagementServiceShape, id: string) =>
  threads.getThreadShell(ThreadId.make(id));

const update = (patch: SteerUpdate): SteerUpdate => patch;

interface LandingRecords {
  readonly messages: ReadonlyArray<{ readonly id: string; readonly runId: string | null }>;
  readonly runs: ReadonlyArray<{ readonly id: string; readonly status: string }>;
}

/** Classifies one projection snapshot; a string is a run the snapshot did not include. */
const classify = (
  row: SteerRow,
  { messages, runs }: LandingRecords,
  asked: ReadonlyArray<string>,
): SteerUpdate | string => {
  const message = messages.find((candidate) => candidate.id === row.messageId);
  if (message === undefined) return update({ state: "rejected", error: NEVER_ARRIVED });
  if (message.runId === null) return update({ state: "queued" });
  if (message.runId === row.targetRunId) {
    return update({ state: "steered", landedRunId: row.targetRunId });
  }
  const run = runs.find((candidate) => candidate.id === message.runId);
  if (run === undefined) {
    return asked.includes(message.runId)
      ? update({ state: "rejected", error: DROPPED })
      : message.runId;
  }
  if (run.status === "queued") return update({ state: "queued", landedRunId: null });
  if (run.status === "cancelled" || run.status === "rolled_back") {
    return update({ state: "rejected", error: DROPPED });
  }
  return update({ state: "started_followup", landedRunId: run.id });
};

/** Reads the message and the run it points at in one projection read, widening the read when the pointer moved. */
const readLanding = Effect.fn("forkWorkflows.steerReadLanding")(function* (row: SteerRow) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  let asked: ReadonlyArray<string> = [row.targetRunId];
  for (let round = 0; round < 3; round += 1) {
    const records = yield* threads.getThreadRecords(
      ThreadId.make(row.childThreadId),
      ["messages", "runs"],
      { messageIds: [MessageId.make(row.messageId)], runIds: asked.map((id) => RunId.make(id)) },
    );
    const verdict = classify(row, records, asked);
    if (typeof verdict !== "string") return verdict;
    asked = [row.targetRunId, verdict];
  }
  return null;
});

/** What upstream did with the steer's message, read from the worker thread's projection; null when it cannot be read. */
const landing = Effect.fn("forkWorkflows.steerLanding")(function* (row: SteerRow) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  return yield* Effect.gen(function* () {
    const shell = yield* shellOf(threads, row.childThreadId);
    if (shell === null || shell.deletedAt !== null) {
      return update({ state: "rejected", error: THREAD_GONE });
    }
    const first = yield* readLanding(row);
    if (first?.state !== "rejected") return first;
    // Promotion cancels the placeholder as it moves the message, so a rejection is confirmed once.
    return yield* readLanding(row);
  }).pipe(
    Effect.catch((error) =>
      Effect.logWarning("Could not read a workflow steer's landing.", {
        runId: row.runId,
        seq: row.seq,
        message: error.message,
      }).pipe(Effect.as(null)),
    ),
  );
});

/** Records `patch` unless it leaves the row where it is; a sent row left open stays in the follower's index. */
const persist = Effect.fn("forkWorkflows.steerPersist")(function* (
  row: SteerRow,
  patch: SteerUpdate | null,
  wakeOnPending = true,
  keepPending = false,
  expectedGen?: number,
) {
  const store = yield* WorkflowsJobStore;
  let next = row;
  if (patch !== null && patch.state !== row.state) {
    if (patch.state === "queued") track(row.childThreadId);
    next = (yield* store.updateSteer(row.runId, row.seq, patch)) ?? row;
  }
  if (next.state === "pending") {
    trackPending(next, wakeOnPending);
  } else {
    const key = steerKey(next);
    const currentGen = acceptedPending.get(key)?.gen;
    const sameGen = expectedGen === undefined || currentGen === expectedGen;
    if (
      patch !== null &&
      !keepPending &&
      (TERMINAL.has(next.state) || (sameGen && (acceptedOwners.get(key) ?? 0) === 0))
    ) {
      acceptedPending.delete(key);
    }
    if (!TERMINAL.has(next.state)) track(next.childThreadId);
  }
  return next;
});

/** Reconciles one sent steer from the projection; a fresh `queued` is read once more so a landing in between is not missed. */
const reconcileSent = Effect.fn("forkWorkflows.steerReconcileSent")(function* (row: SteerRow) {
  const firstPatch = yield* landing(row);
  const first = yield* persist(row, firstPatch, true, true);
  if (first.state !== "queued" || row.state === "queued") {
    return { row: first, resolved: firstPatch !== null };
  }
  const secondPatch = yield* landing(first);
  const second = yield* persist(first, secondPatch, true, true);
  return { row: second, resolved: secondPatch !== null };
});

/** Keeps an accepted steer in the retry map under generation-checked ownership until reconciliation finishes. */
const reconcileAccepted = (row: SteerRow) => {
  const key = steerKey(row);
  let ownGen = 0;
  return Effect.sync(() => {
    acceptedOwners.set(key, (acceptedOwners.get(key) ?? 0) + 1);
    ownGen = trackPending(row, false);
  }).pipe(
    Effect.andThen(reconcileSent(row)),
    Effect.onExit((exit) =>
      Effect.sync(() => {
        const remaining = (acceptedOwners.get(key) ?? 1) - 1;
        if (remaining <= 0) acceptedOwners.delete(key);
        else acceptedOwners.set(key, remaining);
        if (Exit.isFailure(exit)) {
          trackPending(row, true);
          return;
        }
        const { row: settled, resolved } = exit.value;
        if (TERMINAL.has(settled.state)) {
          acceptedPending.delete(key);
        } else if (
          resolved &&
          settled.state !== "pending" &&
          remaining <= 0 &&
          acceptedPending.get(key)?.gen === ownGen
        ) {
          acceptedPending.delete(key);
        } else if (!resolved) {
          trackPending(settled, true);
        }
      }),
    ),
    Effect.map(({ row: settled }) => settled),
  );
};

interface LiveCall {
  readonly callName: string;
  readonly label: string | null;
  readonly attemptIndex: number;
  readonly childRunId: string;
}

const liveCalls = Effect.fn("forkWorkflows.steerLiveCalls")(function* (runId: string) {
  const store = yield* WorkflowsJobStore;
  const settled = new Set((yield* store.settleSummaries(runId)).map((row) => row.callName));
  const latest = new Map<string, AttemptRow>();
  for (const attempt of yield* store.allAttemptsOfRun(runId)) {
    const known = latest.get(attempt.callName);
    if (known === undefined || attempt.attemptIndex > known.attemptIndex) {
      latest.set(attempt.callName, attempt);
    }
  }
  const live: Array<LiveCall> = [];
  for (const event of yield* store.calls(runId)) {
    const name = event.callName;
    if (name === null || settled.has(name)) continue;
    const attempt = latest.get(name);
    if (attempt === undefined || attempt.status !== "admitted" || attempt.childRunId === null) {
      continue;
    }
    live.push({
      callName: name,
      label: (event.body as CallBody).label ?? null,
      attemptIndex: attempt.attemptIndex,
      childRunId: attempt.childRunId,
    });
  }
  return live;
});

const resolveCall = Effect.fn("forkWorkflows.steerResolveCall")(function* (
  calls: ReadonlyArray<LiveCall>,
  label: string,
) {
  const exact = calls.filter((call) => call.label === label);
  const lower = label.toLowerCase();
  const matches =
    exact.length > 0
      ? exact
      : calls.filter(
          (call) =>
            (call.label !== null && call.label.toLowerCase().startsWith(lower)) ||
            call.callName.toLowerCase().startsWith(lower),
        );
  if (matches.length === 0) {
    return yield* new SteerError({ code: "not_running", message: `${label} is not running` });
  }
  if (matches.length > 1) {
    const candidates = matches.map((call) => call.label ?? call.callName).join(", ");
    return yield* new SteerError({
      code: "ambiguous",
      message: `${label} matches more than one running call: ${candidates}`,
    });
  }
  return matches[0]!;
});

/** A call pinned by name answers only for that call and, when given, that attempt. */
const pinnedCall = (calls: ReadonlyArray<LiveCall>, label: string, input: SteerInput) => {
  const call = calls.find((candidate) => candidate.callName === input.callName);
  if (call === undefined) {
    return Effect.fail(new SteerError({ code: "not_running", message: `${label} is not running` }));
  }
  if (input.attemptIndex !== undefined && call.attemptIndex !== input.attemptIndex) {
    return Effect.fail(
      new SteerError({
        code: "not_running",
        message: `${label} attempt ${input.attemptIndex + 1} is no longer running`,
      }),
    );
  }
  return Effect.succeed(call);
};

const dispatchSteer = Effect.fn("forkWorkflows.steerDispatch")(function* (
  row: SteerRow,
  input: SteerInput,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  return yield* threads
    .dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(row.commandId),
      messageId: MessageId.make(row.messageId),
      threadId: ThreadId.make(row.childThreadId),
      text: `[steer from ${input.callerLink}] ${input.text}`,
      attachments: [],
      dispatchMode: { type: "steer_active", targetRunId: RunId.make(row.targetRunId) },
      deliveryIntent: "steer",
      createdBy: input.by === "owner" ? "user" : "agent",
      creationSource: input.by === "owner" ? "web" : "mcp",
      ...(input.senderThreadId === undefined ? {} : { senderThreadId: input.senderThreadId }),
    })
    .pipe(
      Effect.as(null),
      Effect.catch((error) =>
        Effect.succeed(userFacingDispatchErrorMessage(error) ?? error.message),
      ),
    );
});

const steerWorker = Effect.fn("forkWorkflows.steerScriptWorker")(function* (input: SteerInput) {
  const store = yield* WorkflowsJobStore;
  const workflows = yield* Workflows.Workflows;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const label = input.label.trim();
  if (label.length === 0) {
    return yield* new SteerError({ code: "invalid", message: "label is required." });
  }
  const job = yield* store.jobByRun(input.runId).pipe(Effect.mapError(internal));
  if (job === null) {
    return yield* new SteerError({
      code: "not_found",
      message: `Workflow script ${input.runId} was not found.`,
    });
  }
  if (input.seq !== undefined) {
    const known = yield* store.getSteer(input.runId, input.seq).pipe(Effect.mapError(internal));
    if (known !== null) return yield* settleExisting(known);
  }
  const calls = yield* liveCalls(input.runId).pipe(Effect.mapError(internal));
  const call =
    input.callName === undefined
      ? yield* resolveCall(calls, label)
      : yield* pinnedCall(calls, label, input);
  const worker = yield* workflows.get(call.childRunId).pipe(Effect.option);
  const childThreadId = Option.match(worker, {
    onNone: () => null,
    onSome: (run) => run.steps.find((step) => step.threadId !== null)?.threadId ?? null,
  });
  if (childThreadId === null) return yield* betweenTurns(label);
  const shell = yield* shellOf(threads, childThreadId).pipe(Effect.mapError(internal));
  if (shell === null || shell.deletedAt !== null || shell.activeRunId === null) {
    return yield* betweenTurns(label);
  }
  const insert = store
    .insertSteer({
      runId: input.runId,
      callName: call.callName,
      attemptIndex: call.attemptIndex,
      childRunId: call.childRunId,
      childThreadId,
      targetRunId: shell.activeRunId,
      text: input.text,
      by: input.by,
      ...(input.seq === undefined ? {} : { seq: input.seq }),
    })
    .pipe(
      Effect.tap(({ row, existing }) =>
        Effect.sync(() => {
          if (!existing) liveSteers.add(row.commandId);
        }),
      ),
    );
  return yield* Effect.acquireUseRelease(
    bootBoundaryLock.withPermits(1)(insert).pipe(Effect.mapError(internal)),
    ({ row, existing }) => (existing ? settleExisting(row) : send(row, input, shell)),
    ({ row, existing }) =>
      Effect.sync(() => {
        if (!existing) liveSteers.delete(row.commandId);
      }),
  );
});

const send = Effect.fn("forkWorkflows.steerSend")(function* (
  row: SteerRow,
  input: SteerInput,
  shell: OrchestrationV2ThreadShell,
) {
  if (input.by === "agent" && input.agentLimits !== undefined) {
    const refused = yield* assertTargetWithinLimits(input.agentLimits, shell).pipe(
      Effect.flip,
      Effect.option,
    );
    if (Option.isSome(refused)) {
      return yield* finish(row, { state: "rejected", error: refused.value.message });
    }
  }
  const failure = yield* dispatchSteer(row, input);
  if (failure !== null) return yield* finish(row, { state: "rejected", error: failure });
  const settled = yield* reconcileAccepted(row).pipe(Effect.mapError(internal));
  if (TERMINAL.has(settled.state)) {
    yield* forgetSettledThreads([row.childThreadId]).pipe(Effect.ignore);
  }
  return outcomeOf(settled);
});

export const steerScriptWorker = (
  input: SteerInput,
): Effect.Effect<
  SteerOutcome,
  SteerError,
  WorkflowsJobStore | Workflows.Workflows | ThreadManagementService.ThreadManagementService
> => steerWorker(input);

const finish = (row: SteerRow, patch: SteerUpdate) =>
  persist(row, patch).pipe(Effect.map(outcomeOf), Effect.mapError(internal));

/** A repeated `(runId, seq)` never sends again: a settled row answers as is, an open one is read from the projection once. */
const settleExisting = Effect.fn("forkWorkflows.steerExisting")(function* (row: SteerRow) {
  if (TERMINAL.has(row.state)) return outcomeOf(row);
  const threads = yield* ThreadManagementService.ThreadManagementService;
  if (row.state === "pending" && !(yield* threads.hasReceipt(CommandId.make(row.commandId)))) {
    return outcomeOf(row);
  }
  return outcomeOf(yield* reconcileAccepted(row).pipe(Effect.mapError(internal)));
});

const reconcileRow = Effect.fn("forkWorkflows.steerReconcileRow")(function* (
  row: SteerRow,
  hasReceipt: (commandId: string) => Effect.Effect<boolean>,
) {
  if (row.state === "pending" && !(yield* hasReceipt(row.commandId))) {
    return yield* persist(row, { state: "rejected", error: NOT_SENT });
  }
  return yield* reconcileAccepted(row);
});

/** Drops threads with no open row left, unless one was tracked again since `gens` was taken. */
const forgetSettledThreads = Effect.fn("forkWorkflows.steerForgetSettled")(function* (
  threadIds: Iterable<string>,
) {
  const store = yield* WorkflowsJobStore;
  const ids = new Set(threadIds);
  const gens = new Map([...ids].map((id) => [id, trackedGen.get(id)]));
  const open = yield* store.pendingOrQueuedSteers();
  const openThreads = new Set(open.map((row) => row.childThreadId));
  const openKeys = new Set(open.map(steerKey));
  for (const [key, entry] of acceptedPending) {
    if (
      !openKeys.has(key) &&
      (acceptedOwners.get(key) ?? 0) === 0 &&
      ids.has(entry.childThreadId) &&
      trackedGen.get(entry.childThreadId) === gens.get(entry.childThreadId)
    ) {
      acceptedPending.delete(key);
    }
  }
  for (const id of ids) {
    if (trackedGen.get(id) !== gens.get(id)) continue;
    if (!openThreads.has(id)) {
      trackedThreads.delete(id);
      trackedGen.delete(id);
    }
  }
});

const warnStore = (message: string) =>
  Effect.catch((error: { readonly message: string }) =>
    Effect.logWarning(message, { message: error.message }),
  );

const reconcileBoot = Effect.fn("forkWorkflows.steerReconcileBoot")(function* (
  hasReceipt: (commandId: string) => Effect.Effect<boolean>,
) {
  const store = yield* WorkflowsJobStore;
  const open = yield* bootBoundaryLock.withPermits(1)(
    store
      .pendingOrQueuedSteers()
      .pipe(Effect.map((rows) => rows.filter((row) => !liveSteers.has(row.commandId)))),
  );
  yield* Effect.forEach(open, (row) => reconcileRow(row, hasReceipt));
  yield* forgetSettledThreads(open.map((row) => row.childThreadId));
}, warnStore("Could not reconcile workflow steers at startup."));

const reconcileThread = Effect.fn("forkWorkflows.steerReconcileThread")(function* (
  childThreadId: string,
) {
  const store = yield* WorkflowsJobStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const open = (yield* store.pendingOrQueuedSteers()).filter(
    (row) => row.childThreadId === childThreadId,
  );
  yield* Effect.forEach(open, (row) =>
    Effect.gen(function* () {
      // A pending row without a receipt may still be dispatching, so only an accepted one is read.
      if (row.state === "pending" && !(yield* threads.hasReceipt(CommandId.make(row.commandId)))) {
        return;
      }
      const entryGen = acceptedPending.get(steerKey(row))?.gen;
      yield* persist(row, yield* landing(row), false, false, entryGen);
    }),
  );
  yield* forgetSettledThreads([childThreadId]);
}, warnStore("Could not reconcile a worker's queued workflow steers."));

export const reconcileSteersOnBoot = (
  hasReceipt: (commandId: string) => Effect.Effect<boolean>,
): Effect.Effect<
  void,
  never,
  WorkflowsJobStore | ThreadManagementService.ThreadManagementService
> => reconcileBoot(hasReceipt);

const UNRESOLVED_RETRY = Duration.seconds(1);

/** Reconciles accepted pending steers independently of future worker events; parks idle when none are pending. */
export const watchUnresolvedSteers = Effect.fn("forkWorkflows.watchUnresolvedSteers")(function* (
  retryEvery: Duration.Duration = UNRESOLVED_RETRY,
) {
  const wake = yield* Effect.acquireRelease(
    Effect.map(Queue.sliding<void>(1), (created) => {
      wakeSubscribers.add(created);
      return created;
    }),
    (created) => Effect.sync(() => void wakeSubscribers.delete(created)),
  );
  if (acceptedPending.size > 0) Queue.offerUnsafe(wake, undefined);
  for (;;) {
    if (acceptedPending.size === 0) {
      yield* Queue.take(wake);
    } else {
      yield* Queue.take(wake).pipe(
        Effect.timeoutOrElse({ duration: retryEvery, orElse: () => Effect.void }),
      );
    }
    for (const threadId of new Set([...acceptedPending.values()].map((e) => e.childThreadId))) {
      yield* reconcileThread(threadId);
    }
  }
});

export const reconcileQueuedSteersForThread = (
  childThreadId: string,
): Effect.Effect<
  void,
  never,
  WorkflowsJobStore | ThreadManagementService.ThreadManagementService
> => reconcileThread(childThreadId);
