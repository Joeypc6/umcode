import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { onJobChange } from "../workflows/changes.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import {
  expectScriptHooks,
  installScriptHooks,
  type ScriptHooks,
} from "../workflows/scriptHooks.ts";
import * as Bus from "./bus.ts";
import { cachedMembership, registerAdmittedWorker, rootModeOf } from "./membershipCache.ts";
import { OrchStore, type ReservationKind, type ReservationRow } from "./store.ts";
import { CommandId } from "@t3tools/contracts";

const LEASE_MS = 2 * 60 * 60 * 1000;
const ABANDON_AFTER_MS = 2 * 60 * 1000;
const PRUNE_AFTER_MS = 24 * 60 * 60 * 1000;
const SWEEP_EVERY = Duration.minutes(1);
const MAX_ANCESTORS = 64;

export const delegateRequestKey = (
  namespace: string,
  clientRequestId: string,
  remote: boolean,
): string =>
  `command:mcp:${encodeURIComponent(namespace)}:${remote ? "remote-delegate" : "delegate-task"}:${encodeURIComponent(clientRequestId)}`;

export const scriptRequestKey = (scriptRunId: string, attemptKey: string): string =>
  `${scriptRunId}/${attemptKey}`;

const cancelling = new Map<string, string>();

export const raiseBarrier = (threadIds: Iterable<string>, token: string): void => {
  for (const id of threadIds) cancelling.set(id, token);
};

export const lowerBarrier = (threadIds: Iterable<string>, token: string): void => {
  for (const id of threadIds) if (cancelling.get(id) === token) cancelling.delete(id);
};

/** The first thread on the caller's own chain (itself included) whose subtree is being cancelled. */
export const barrierOver = (threadId: string): string | undefined => {
  let current: string | null = threadId;
  for (let hops = 0; current !== null && hops <= MAX_ANCESTORS; hops++) {
    if (cancelling.has(current)) return current;
    current = cachedMembership(current)?.parentThreadId ?? null;
  }
  return undefined;
};

export const resetBarriers = (): void => cancelling.clear();

export type Slot =
  | { readonly _tag: "Reserved"; readonly row: ReservationRow; readonly replay: boolean }
  | { readonly _tag: "Full"; readonly active: number; readonly limit: number };

export interface SlotRequest {
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly kind: ReservationKind;
  readonly requestKey: string;
  readonly requestNamespace?: string | undefined;
  readonly clientRequestId?: string | undefined;
  readonly environmentId?: string | undefined;
  readonly roleSlug?: string | null | undefined;
  readonly roleSource?: string | null | undefined;
  readonly routeJson?: string | null | undefined;
}

export const newId = Effect.sync(() => SecureRandom.uuidV4Unsafe());

const publishSummary = (rootThreadId: string) => {
  Bus.publish({ type: "summary", rootThreadId });
  Bus.publish({ type: "ops", rootThreadId, sections: ["summary"] });
};

/** Takes the root lock only for the count and one insert; the launch runs after it is released. */
export const reserveSlot = Effect.fn("OrchAdmission.reserve")(function* (input: SlotRequest) {
  const store = yield* OrchStore;
  const limit = rootModeOf(input.rootThreadId)?.maxActive ?? 24;
  const leaseUntil =
    input.kind === "remote_delegate"
      ? DateTime.formatIso(DateTime.add(yield* DateTime.now, { milliseconds: LEASE_MS }))
      : undefined;
  const id = yield* newId;
  const slot = yield* store.withRootLock(
    input.rootThreadId,
    Effect.gen(function* () {
      const reserved = yield* store.reserve({ ...input, id, leaseUntil }, limit);
      if (reserved === "full") {
        return {
          _tag: "Full",
          active: yield* store.activeCount(input.rootThreadId),
          limit,
        } as Slot;
      }
      if (reserved.row.state !== "released") {
        return { _tag: "Reserved", row: reserved.row, replay: !reserved.created } as Slot;
      }
      const revived = yield* store.reviveReservation(reserved.row.id, leaseUntil ?? null, limit);
      if (revived === "full" || revived === null) {
        return {
          _tag: "Full",
          active: yield* store.activeCount(input.rootThreadId),
          limit,
        } as Slot;
      }
      return { _tag: "Reserved", row: revived, replay: false } as Slot;
    }),
  );
  if (slot._tag === "Reserved" && !slot.replay) publishSummary(input.rootThreadId);
  return slot;
});

export const bindSlot = Effect.fn("OrchAdmission.bind")(function* (
  row: ReservationRow,
  fields: { readonly taskId?: string | null; readonly childThreadId?: string | null },
) {
  const store = yield* OrchStore;
  yield* store.bindReservation(row.id, fields);
  publishSummary(row.rootThreadId);
});

export const releaseSlot = Effect.fn("OrchAdmission.release")(function* (
  row: ReservationRow,
  reason: Parameters<OrchStore["Service"]["releaseReservation"]>[1],
) {
  const store = yield* OrchStore;
  if (yield* store.releaseReservation(row.id, reason)) publishSummary(row.rootThreadId);
});

const ageMs = (iso: string, now: number) => now - Date.parse(iso);

/** Stamps the worker thread of a finished script attempt as ended, so it stops counting against the tree. */
const endWorkerOf = Effect.fn("OrchAdmission.endWorker")(function* (childRunId: string | null) {
  if (childRunId === null) return;
  const store = yield* OrchStore;
  const member = yield* store.memberByChildRun(childRunId);
  if (member === null || member.endedAt !== null) return;
  const at = DateTime.formatIso(yield* DateTime.now);
  if (yield* store.markEnded(member.threadId, at)) {
    publishSummary(member.rootThreadId);
    Bus.publish({ type: "ops", rootThreadId: member.rootThreadId, sections: ["tree"] });
  }
});

const releaseScriptRow = Effect.fn("OrchAdmission.releaseScriptRow")(function* (
  row: ReservationRow,
  childRunId: string | null,
  reason: Parameters<OrchStore["Service"]["releaseReservation"]>[1],
) {
  const store = yield* OrchStore;
  if (yield* store.releaseReservation(row.id, reason)) publishSummary(row.rootThreadId);
  yield* endWorkerOf(childRunId ?? row.childRunId);
});

const reconcileScriptAttempt = Effect.fn("OrchAdmission.reconcileScript")(function* (
  row: ReservationRow,
) {
  const store = yield* OrchStore;
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const separator = row.requestKey.indexOf("/");
  if (Option.isNone(jobs) || separator < 0) return;
  const runId = row.requestKey.slice(0, separator);
  const name = row.requestKey.slice(separator + 1);
  const events = yield* jobs.value.events(runId);
  const attempt = yield* jobs.value.attempt(runId, name);
  const mine = events.filter((event) => event.callName === name);
  const child =
    attempt?.childRunId ?? mine.find((event) => event.childRunId !== null)?.childRunId ?? null;
  const closed =
    attempt !== null &&
    (attempt.status === "settled" || attempt.status === "refused" || attempt.status === "stopped");
  if (closed || mine.some((event) => event.kind === "settle")) {
    return yield* releaseScriptRow(row, child, "terminal");
  }
  if (child !== null) {
    const workflows = yield* Effect.serviceOption(Workflows.Workflows);
    const detail = Option.isNone(workflows)
      ? undefined
      : yield* workflows.value.get(child).pipe(Effect.option);
    if (detail !== undefined && Option.isSome(detail) && detail.value.run.endedAt !== null) {
      return yield* releaseScriptRow(row, child, "terminal");
    }
    yield* store.bindReservation(row.id, { childRunId: child });
    return;
  }
  if (attempt === null && !mine.some((event) => event.kind === "call")) {
    yield* store.releaseReservation(row.id, "interrupted");
  }
});

const reconcileOne = Effect.fn("OrchAdmission.reconcileOne")(function* (row: ReservationRow) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const now = (yield* DateTime.now).epochMilliseconds;
  if (row.kind === "script_attempt") return yield* reconcileScriptAttempt(row);
  const receipt = yield* threads.hasReceipt(CommandId.make(row.requestKey));
  if (row.state !== "reserved") return;
  if (receipt) {
    yield* store.bindReservation(row.id, {});
  } else if (row.kind === "local_delegate" && ageMs(row.createdAt, now) > ABANDON_AFTER_MS) {
    yield* store.releaseReservation(row.id, "abandoned");
  }
});

/** The boot reconciler: each kind's probe decides whether a stranded reservation is a child or a hole. */
export const reconcile = Effect.fn("OrchAdmission.reconcile")(function* () {
  const store = yield* OrchStore;
  for (const row of yield* store.liveReservations()) {
    yield* reconcileOne(row).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Could not reconcile an orchestration reservation.", {
          requestKey: row.requestKey,
          message: String(error),
        }),
      ),
    );
  }
});

/** A local reservation younger than two minutes at boot is judged on a later pass, not never. */
const abandonStaleLocal = Effect.fn("OrchAdmission.abandonStale")(function* () {
  const store = yield* OrchStore;
  for (const row of yield* store.liveReservations()) {
    if (row.kind !== "local_delegate" || row.state !== "reserved") continue;
    yield* reconcileOne(row).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Could not judge a local orchestration reservation.", {
          requestKey: row.requestKey,
          message: String(error),
        }),
      ),
    );
  }
});

export const sweep = Effect.fn("OrchAdmission.sweep")(function* () {
  const store = yield* OrchStore;
  const at = yield* DateTime.now;
  yield* store.expireLeases(DateTime.formatIso(at));
  yield* abandonStaleLocal();
  yield* store.pruneReleased(
    DateTime.formatIso(DateTime.subtract(at, { milliseconds: PRUNE_AFTER_MS })),
  );
});

const rootOfCaller = (callerThreadId: string) => {
  const membership = cachedMembership(callerThreadId);
  return membership === undefined ? undefined : membership.rootThreadId;
};

const CANCELLING_REASON = "this subtree is being cancelled; the agent was not started.";

const makeScriptHooks = Effect.gen(function* () {
  const store = yield* OrchStore;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const admit = Effect.fn("OrchAdmission.admit")(
    function* (attempt: Parameters<ScriptHooks["admit"]>[0]) {
      const root = rootOfCaller(attempt.callerThreadId);
      if (root === undefined) return { ok: true } as const;
      if (barrierOver(attempt.callerThreadId) !== undefined) {
        return { ok: false, reason: CANCELLING_REASON } as const;
      }
      const slot = yield* reserveSlot({
        rootThreadId: root,
        parentThreadId: attempt.callerThreadId,
        kind: "script_attempt",
        requestKey: scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
      });
      if (slot._tag === "Full") {
        return {
          ok: false,
          reason: `This orchestration tree already runs ${slot.active} agents (limit ${slot.limit}); wait for one to finish or cancel one.`,
        } as const;
      }
      if (barrierOver(attempt.callerThreadId) !== undefined) {
        if (yield* store.releaseReservation(slot.row.id, "cancelling")) publishSummary(root);
        return { ok: false, reason: CANCELLING_REASON } as const;
      }
      return { ok: true, reservationId: slot.row.id } as const;
    },
    Effect.catch((error) =>
      Effect.logWarning("Script admission failed open.", { message: String(error) }).pipe(
        Effect.as({ ok: true } as const),
      ),
    ),
    Effect.provideService(OrchStore, store),
  );
  const fence: ScriptHooks["fence"] = Effect.fn("OrchAdmission.fence")(
    function* (attempt: Parameters<ScriptHooks["fence"]>[0]) {
      if (barrierOver(attempt.callerThreadId) === undefined) return { ok: true } as const;
      const row = yield* store.reservationByKey(
        "script_attempt",
        scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
      );
      if (row !== null && (yield* store.releaseReservation(row.id, "cancelling"))) {
        publishSummary(row.rootThreadId);
      }
      return { ok: false, reason: CANCELLING_REASON } as const;
    },
    Effect.orElseSucceed(() => ({ ok: false, reason: CANCELLING_REASON }) as const),
  );
  const bind: ScriptHooks["bind"] = (attempt, childRunId) =>
    Effect.sync(() =>
      registerAdmittedWorker(childRunId, {
        callerThreadId: attempt.callerThreadId,
        scriptRunId: attempt.scriptRunId,
        callName: attempt.attemptKey,
        attempt: 0,
      }),
    ).pipe(
      Effect.andThen(
        store
          .reservationByKey(
            "script_attempt",
            scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
          )
          .pipe(
            Effect.flatMap((row) =>
              row === null || row.state === "released"
                ? Effect.void
                : store.bindReservation(row.id, { childRunId }).pipe(Effect.asVoid),
            ),
            Effect.ignore,
          ),
      ),
    );
  const release: ScriptHooks["release"] = Effect.fn("OrchAdmission.releaseHook")(
    function* (
      attempt: Parameters<ScriptHooks["release"]>[0],
      reason: Parameters<ScriptHooks["release"]>[1],
    ) {
      const row = yield* store.reservationByKey(
        "script_attempt",
        scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
      );
      const recorded =
        jobs === undefined
          ? null
          : ((yield* jobs.attempt(attempt.scriptRunId, attempt.attemptKey))?.childRunId ??
            (yield* jobs.call(attempt.scriptRunId, attempt.attemptKey))?.childRunId ??
            null);
      if (row === null) return yield* endWorkerOf(recorded);
      yield* releaseScriptRow(row, row.childRunId ?? recorded, reason);
    },
    Effect.provideService(OrchStore, store),
    Effect.orElseSucceed(() => undefined),
  );
  return { admit, fence, bind, release } satisfies ScriptHooks;
});

const onJobChanged = (callerThreadId: string) => {
  const root = cachedMembership(callerThreadId)?.rootThreadId;
  if (root === undefined) return;
  publishSummary(root);
  Bus.publish({ type: "ops", rootThreadId: root, sections: ["tree"] });
};

expectScriptHooks();

/** Installs script admission for the driver and runs the reconciler and the lease sweep. */
export const admissionLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    const hooks = yield* makeScriptHooks;
    installScriptHooks(hooks);
    const stopListening = onJobChange(onJobChanged);
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        stopListening();
        installScriptHooks(undefined);
      }),
    );
    yield* forkParked(
      reconcile().pipe(
        Effect.andThen(
          Effect.forever(
            Effect.sleep(SWEEP_EVERY).pipe(
              Effect.andThen(sweep()),
              Effect.catch((error) =>
                Effect.logWarning("The orchestration sweep failed.", { message: String(error) }),
              ),
            ),
          ),
        ),
        Effect.catch((error) =>
          Effect.logWarning("The orchestration reconciler failed.", { message: String(error) }),
        ),
      ),
    );
  }),
);
