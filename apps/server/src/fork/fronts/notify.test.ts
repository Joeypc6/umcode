import { expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { OrchStore, OrchStoreError } from "../orchestration/store.ts";
import { FrontsNotifier, notifierLayer } from "./notify.ts";
import * as Store from "./store.ts";

const THREAD = "thread-notify";

const front = (id: string, over: Partial<Store.FrontUpsert> = {}): Store.FrontUpsert => ({
  id,
  title: `Title ${id}`,
  state: "parked",
  why: "because",
  unparkCondition: "when ready",
  ref: undefined,
  ...over,
});

interface Hooks {
  readonly getThreadShell?: (call: number) => Effect.Effect<void>;
  readonly sendFailure?: string;
}

const harness = (
  hooks: Hooks,
  wrapOrch?: (store: OrchStore["Service"]) => OrchStore["Service"],
) => {
  const sent: Array<ThreadManagement.ThreadManagementSendInput> = [];
  let lookups = 0;
  const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadShell: (id) =>
      Effect.suspend(() => hooks.getThreadShell?.(++lookups) ?? Effect.void).pipe(
        Effect.as(liveThreadShell(id as never)),
      ),
    sendToThread: (input) =>
      Effect.suspend(() => {
        sent.push(input);
        return hooks.sendFailure === undefined
          ? Effect.succeed({ delivery: "queued" } as never)
          : Effect.fail(new Error(hooks.sendFailure) as never);
      }),
  });
  const store =
    wrapOrch === undefined
      ? Store.layerMemory
      : Layer.effect(
          OrchStore,
          Effect.map(OrchStore, (inner) => OrchStore.of(wrapOrch(inner))),
        ).pipe(Layer.provideMerge(Store.layerMemory));
  return {
    sent,
    layer: notifierLayer.pipe(Layer.provideMerge(threads), Layer.provideMerge(store)),
  };
};

const pendingNote = (store: Store.FrontsStore["Service"], id: string) =>
  Effect.gen(function* () {
    yield* store.upsert(THREAD, front(id));
    const done = yield* store.ownerAction(THREAD, id, 1, { _tag: "Unpark", notify: true });
    return done.notify!;
  });

it.live("a follower takes over when the leading delivery is interrupted", () => {
  const entered = Deferred.makeUnsafe<void>();
  const { sent, layer } = harness({
    getThreadShell: (call) =>
      call === 1
        ? Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never))
        : Effect.void,
  });
  return Effect.gen(function* () {
    const store = yield* Store.FrontsStore;
    const notifier = yield* FrontsNotifier;
    const row = yield* pendingNote(store, "a");
    const leader = yield* notifier.deliver(row).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(entered);
    const follower = yield* notifier
      .deliver(row)
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* Effect.yieldNow;
    yield* Fiber.interrupt(leader);
    const result = yield* Fiber.join(follower).pipe(Effect.timeout("5 seconds"));
    expect(result?.state).toBe("sent");
    expect(sent).toHaveLength(1);
    // A later caller leads a fresh send instead of waiting on the dead one.
    expect((yield* notifier.deliver(row))?.state).toBe("sent");
    expect(sent).toHaveLength(1);
  }).pipe(Effect.provide(layer));
});

it.live("a revival while the thread lookup is blocked sends no stale unpark note", () => {
  const entered = Deferred.makeUnsafe<void>();
  const gate = Deferred.makeUnsafe<void>();
  const { sent, layer } = harness({
    getThreadShell: () =>
      Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(gate))),
  });
  return Effect.gen(function* () {
    const store = yield* Store.FrontsStore;
    const notifier = yield* FrontsNotifier;
    const row = yield* pendingNote(store, "a");
    const delivery = yield* notifier
      .deliver(row)
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(entered);
    yield* store.upsert(THREAD, front("a", { why: "back again" }));
    yield* Deferred.succeed(gate, undefined);
    const result = yield* Fiber.join(delivery).pipe(Effect.timeout("5 seconds"));
    expect(sent).toEqual([]);
    expect(result?.state).toBe("abandoned");
    expect((yield* store.list(THREAD)).items.map((item) => item.id)).toEqual(["a"]);
  }).pipe(Effect.provide(layer));
});

it.live("a revival after the send leaves the sent note alone", () => {
  const { sent, layer } = harness({});
  return Effect.gen(function* () {
    const store = yield* Store.FrontsStore;
    const notifier = yield* FrontsNotifier;
    const row = yield* pendingNote(store, "a");
    expect((yield* notifier.deliver(row))?.state).toBe("sent");
    yield* store.upsert(THREAD, front("a"));
    expect(sent).toHaveLength(1);
    expect((yield* store.getNotify(row.commandId))?.state).toBe("sent");
  }).pipe(Effect.provide(layer));
});

it.live("keeps raw failure text out of the stored note", () => {
  const { layer } = harness({ sendFailure: "ENOENT /srv/worktrees/secret-branch" });
  return Effect.gen(function* () {
    const store = yield* Store.FrontsStore;
    const notifier = yield* FrontsNotifier;
    const row = yield* pendingNote(store, "a");
    const result = yield* notifier.deliver(row);
    expect(result).toMatchObject({
      state: "pending",
      lastError: "Could not send the note to the thread.",
    });
  }).pipe(Effect.provide(layer));
});

it.live("a failed outbox update leaves the note pending and the sweep goes on", () => {
  const failing = `fork-fronts-unpark:${THREAD}:a:1`;
  const { sent, layer } = harness({}, (inner) => ({
    ...inner,
    markOutbox: (commandId, outcome) =>
      commandId === failing
        ? Effect.fail(
            new OrchStoreError({ message: "disk full at /srv/state/orchestration.sqlite" }),
          )
        : inner.markOutbox(commandId, outcome),
  }));
  return Effect.gen(function* () {
    const store = yield* Store.FrontsStore;
    const notifier = yield* FrontsNotifier;
    yield* pendingNote(store, "a");
    yield* pendingNote(store, "b");
    const rows = yield* store.pendingNotifies();
    expect(rows).toHaveLength(2);
    yield* Effect.forEach(rows, (row) => notifier.deliver(row), { discard: true });
    expect(sent).toHaveLength(2);
    expect((yield* store.getNotify(failing))?.state).toBe("pending");
    expect((yield* store.getNotify(`fork-fronts-unpark:${THREAD}:b:1`))?.state).toBe("sent");
  }).pipe(Effect.provide(layer));
});
