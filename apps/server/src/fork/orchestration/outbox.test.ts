import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { backoffMs, deliver, drain, enqueueAncestorCancel } from "./outbox.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";

const env = (fake: FakeWorld) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

const queued = (threadId: string, taskId = "task-1") =>
  enqueueAncestorCancel({
    ownerThreadId: threadId,
    taskId,
    title: null,
    callerLink: "caller",
    reason: "because",
  });

it("backs off from 5 seconds up to 5 minutes", () => {
  expect([0, 1, 2, 3, 4, 5, 6, 10].map(backoffMs)).toEqual([
    5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
  ]);
});

it.effect("sends once under stable ids and not again", () => {
  const fake = new FakeWorld();
  fake.add("owner");
  return Effect.gen(function* () {
    const row = yield* queued("owner");
    yield* deliver(row);
    yield* drain();
    expect(fake.sent).toHaveLength(1);
    expect(fake.sent[0]).toMatchObject({
      threadId: "owner",
      commandId: "command:umcode-orch:ancestor-cancel:task-1",
    });
    expect(fake.sent[0]!.text).toContain("Do not wait for it.");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a failed note pending with a backoff, then sends it", () => {
  const fake = new FakeWorld();
  fake.add("owner");
  fake.sendFailures = 1;
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = yield* queued("owner");
    const failed = yield* store.getOutbox(row.commandId);
    expect(failed).toMatchObject({
      state: "pending",
      lastError: "Could not send the note to the thread.",
    });
    expect(failed?.attempts).toBe(1);
    expect(Date.parse(failed!.nextAt)).toBeGreaterThan((yield* DateTime.now).epochMilliseconds);
    expect(fake.sent).toHaveLength(0);
    expect(yield* drain()).toBe(0);
    const later = DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 10 }));
    const due = yield* store.pendingOutbox(later, 10);
    expect(due).toHaveLength(1);
    yield* deliver(due[0]!);
    expect(fake.sent).toHaveLength(1);
    expect((yield* store.getOutbox(row.commandId))?.state).toBe("sent");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("abandons a note for a deleted or missing thread", () => {
  const fake = new FakeWorld();
  fake.add("gone", { deleted: true });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const deleted = yield* queued("gone", "task-a");
    const missing = yield* queued("nobody", "task-b");
    expect((yield* store.getOutbox(deleted.commandId))?.state).toBe("abandoned");
    expect((yield* store.getOutbox(missing.commandId))?.state).toBe("abandoned");
    expect(fake.sent).toHaveLength(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("dedupes the same cancel into one stored note", () => {
  const fake = new FakeWorld();
  fake.add("owner");
  return Effect.gen(function* () {
    const first = yield* queued("owner");
    const second = yield* queued("owner");
    expect(second.commandId).toBe(first.commandId);
    expect(fake.sent).toHaveLength(1);
  }).pipe(Effect.provide(env(fake)));
});
