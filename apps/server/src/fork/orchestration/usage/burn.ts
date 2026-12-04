import { ThreadId, type OrchestrationV2ProviderTurn } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { turnUsage } from "../../workflows/driver.ts";
import * as Bus from "../bus.ts";
import { canonicalModel } from "../roles/modelMatch.ts";
import { providerSnapshot } from "../roles/cache.ts";
import { OrchStore, type MemberRow } from "../store.ts";
import type { TreeBurn } from "../wire.ts";

const PUBLISH_EVERY = Duration.seconds(5);

interface ModelShare {
  readonly providerInstanceId: string | null;
  readonly model: string | null;
  tokens: number;
  unknown: boolean;
}

export interface ThreadBurn {
  readonly tokens: number;
  readonly unknown: boolean;
  readonly byModel: ReadonlyArray<ModelShare>;
}

type BurnTurn = Pick<
  OrchestrationV2ProviderTurn,
  "id" | "runAttemptId" | "model" | "status" | "promptDropped" | "tokenUsage" | "turnTokenUsage"
>;

interface BurnRecords {
  readonly providerTurns: ReadonlyArray<BurnTurn>;
  readonly attempts: ReadonlyArray<{ readonly id: string; readonly runId: string }>;
  readonly runs: ReadonlyArray<{
    readonly id: string;
    readonly modelSelection: { readonly instanceId: string; readonly model: string };
  }>;
}

const shareKey = (instance: string | null, model: string | null) =>
  `${instance ?? ""}\u0000${model ?? ""}`;

const canonical = (instance: string | null, model: string | null): string | null => {
  if (instance === null || model === null) return model;
  const provider = providerSnapshot(instance);
  return provider === undefined ? model : canonicalModel(provider, model);
};

/** One thread's turns attributed turn → attempt → run, falling back to the thread's own selection. */
export const threadBurnOf = (
  records: BurnRecords,
  fallback: { readonly instanceId: string; readonly model: string } | null,
): ThreadBurn => {
  const attempts = new Map(records.attempts.map((attempt) => [attempt.id, attempt.runId] as const));
  const runs = new Map(records.runs.map((run) => [run.id, run.modelSelection] as const));
  const shares = new Map<string, ModelShare>();
  const add = (instance: string | null, model: string | null, tokens: number, unknown: boolean) => {
    const resolved = canonical(instance, model);
    const key = shareKey(instance, resolved);
    const share = shares.get(key) ?? {
      providerInstanceId: instance,
      model: resolved,
      tokens: 0,
      unknown: false,
    };
    share.tokens += tokens;
    share.unknown ||= unknown;
    shares.set(key, share);
  };
  let tokens = 0;
  let unknown = records.providerTurns.length === 0;
  const seen = new Set<string>();
  for (const turn of records.providerTurns) {
    if (seen.has(turn.id)) continue;
    seen.add(turn.id);
    const usage = turnUsage(turn);
    tokens += usage.tokens;
    unknown ||= usage.unknown;
    const runId = turn.runAttemptId === null ? undefined : attempts.get(turn.runAttemptId);
    const selection = (runId === undefined ? undefined : runs.get(runId)) ?? fallback;
    add(
      selection?.instanceId ?? null,
      turn.model ?? selection?.model ?? null,
      usage.tokens,
      usage.unknown,
    );
  }
  if (records.providerTurns.length === 0) {
    add(fallback?.instanceId ?? null, fallback?.model ?? null, 0, true);
  }
  for (const share of shares.values()) share.unknown ||= unknown;
  return { tokens, unknown, byModel: [...shares.values()] };
};

// Per-thread aggregates, dropped on that thread's provider-turn.updated; the tree reads the same entries.
const cache = new Map<string, ThreadBurn>();
const dirtyRoots = new Set<string>();
// Only reads in flight are tracked, so an invalidation marks them stale and idle threads retain nothing.
const inFlight = new Map<string, Set<{ invalidated: boolean }>>();

/** The follower's hook for `provider-turn.updated`: the thread recounts, its root's burn republishes within 5 s. */
export const invalidateThreadBurn = (threadId: string, rootThreadId: string | undefined): void => {
  cache.delete(threadId);
  for (const read of inFlight.get(threadId) ?? []) read.invalidated = true;
  if (rootThreadId !== undefined) dirtyRoots.add(rootThreadId);
};

export const resetBurnForTests = (): void => {
  cache.clear();
  dirtyRoots.clear();
  inFlight.clear();
};

export const burnRetainedForTests = () => ({ cache: cache.size, inFlight: inFlight.size });

const UNREADABLE: ThreadBurn = { tokens: 0, unknown: true, byModel: [] };

const beginRead = (threadId: string) =>
  Effect.sync(() => {
    const read = { invalidated: false };
    const reads = inFlight.get(threadId) ?? new Set();
    reads.add(read);
    inFlight.set(threadId, reads);
    return read;
  });

const endRead = (threadId: string, read: { invalidated: boolean }) =>
  Effect.sync(() => {
    const reads = inFlight.get(threadId);
    if (reads === undefined) return;
    reads.delete(read);
    if (reads.size === 0) inFlight.delete(threadId);
  });

const readThreadBurn = Effect.fn("OrchBurn.read")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const id = ThreadId.make(threadId);
  const shell = yield* threads.getThreadShell(id).pipe(Effect.orElseSucceed(() => null));
  const records = yield* threads
    .getThreadRecords(id, ["providerTurns", "attempts", "runs"])
    .pipe(Effect.orElseSucceed(() => undefined));
  if (records === undefined) return undefined;
  return threadBurnOf(
    {
      providerTurns: records.providerTurns ?? [],
      attempts: records.attempts ?? [],
      runs: records.runs ?? [],
    },
    shell === null || shell === undefined
      ? null
      : { instanceId: shell.modelSelection.instanceId, model: shell.modelSelection.model },
  );
});

export const threadBurn = Effect.fn("OrchBurn.thread")(function* (threadId: string) {
  const cached = cache.get(threadId);
  if (cached !== undefined) return cached;
  return yield* Effect.acquireUseRelease(
    beginRead(threadId),
    (read) =>
      readThreadBurn(threadId).pipe(
        Effect.map((burn) => {
          if (burn === undefined) return UNREADABLE;
          if (!read.invalidated) cache.set(threadId, burn);
          return burn;
        }),
      ),
    (read) => endRead(threadId, read),
  );
});

interface RoleShare {
  readonly roleSlug: string | null;
  readonly isRoot: boolean;
  tokens: number;
  threads: number;
  unknown: boolean;
}

/** Every member of the root, ended and deleted ones too, counted once per thread. */
export const treeBurn = Effect.fn("OrchBurn.tree")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const members = yield* store.membersOfRoot(rootThreadId, { includeDeleted: true });
  const byThread = new Map<string, MemberRow | null>([[rootThreadId, null]]);
  for (const row of members) if (!byThread.has(row.threadId)) byThread.set(row.threadId, row);
  const burns = yield* Effect.forEach(
    [...byThread.keys()],
    (threadId) => Effect.map(threadBurn(threadId), (burn) => [threadId, burn] as const),
    { concurrency: 8 },
  );
  const models = new Map<string, ModelShare & { threads: Set<string> }>();
  const roles = new Map<string, RoleShare>();
  const scripts = { tokens: 0, unknown: false, threads: 0 };
  let tokens = 0;
  let unknownThreads = 0;
  for (const [threadId, burn] of burns) {
    const row = byThread.get(threadId) ?? null;
    tokens += burn.tokens;
    if (burn.unknown) unknownThreads += 1;
    for (const share of burn.byModel) {
      const key = shareKey(share.providerInstanceId, share.model);
      const entry = models.get(key) ?? { ...share, tokens: 0, unknown: false, threads: new Set() };
      entry.tokens += share.tokens;
      entry.unknown ||= share.unknown;
      entry.threads.add(threadId);
      models.set(key, entry);
    }
    const isRoot = row === null;
    const roleSlug = row?.roleSlug ?? null;
    const roleKey = `${isRoot ? "root" : "member"}\u0000${roleSlug ?? ""}`;
    const role = roles.get(roleKey) ?? { roleSlug, isRoot, tokens: 0, threads: 0, unknown: false };
    role.tokens += burn.tokens;
    role.threads += 1;
    role.unknown ||= burn.unknown;
    roles.set(roleKey, role);
    if (row?.kind === "script_worker") {
      scripts.tokens += burn.tokens;
      scripts.threads += 1;
      scripts.unknown ||= burn.unknown;
    }
  }
  return {
    version: 1,
    computedAt: DateTime.formatIso(yield* DateTime.now),
    total: { tokens, unknownThreads, threads: burns.length },
    byModel: [...models.values()]
      .map((entry) => ({
        providerInstanceId: entry.providerInstanceId,
        driver:
          entry.providerInstanceId === null
            ? null
            : (providerSnapshot(entry.providerInstanceId)?.driver ?? null),
        model: entry.model,
        tokens: entry.tokens,
        threads: entry.threads.size,
        unknown: entry.unknown,
      }))
      .toSorted((a, b) => b.tokens - a.tokens),
    byRole: [...roles.values()].toSorted((a, b) => b.tokens - a.tokens),
    scripts,
  } satisfies TreeBurn;
});

/** Publishes `burn` for roots whose threads moved, at most every five seconds. */
export const burnLayer = Layer.effectDiscard(
  Effect.forkScoped(
    Effect.sync(() => {
      for (const rootThreadId of dirtyRoots) {
        Bus.publish({ type: "ops", rootThreadId, sections: ["burn"] });
      }
      dirtyRoots.clear();
    }).pipe(Effect.repeat(Schedule.spaced(PUBLISH_EVERY))),
  ),
);
