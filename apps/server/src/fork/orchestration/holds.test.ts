import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { WorkflowsJobStore } from "../workflows/store.ts";
import { forkOrchestrationNotes } from "./context.ts";
import { computeHolds } from "./holds.ts";
import { STATUS_NOTE_KEY, STATUS_NOTE_MAX_BYTES, statusNote } from "./instructions.ts";
import { putMember } from "./membershipCache.ts";
import { endMember, member, Phase3World, seedTodos } from "./phase3.testkit.ts";
import { statusLayer, statusNoteFor } from "./status.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";
import { upsertTodo } from "./todos.ts";

const ROOT = "thread:hold-root";
const LEAD = "thread:hold-lead";
const LEAF = "thread:hold-leaf";
const PR = "https://github.test/o/r/pull/3";

const jobsLayer = Layer.mock(WorkflowsJobStore)({
  openJobs: () =>
    Effect.succeed([
      { runId: "run-open", callerThreadId: LEAD, state: "running", pausedAt: null },
      {
        runId: "run-paused",
        callerThreadId: ROOT,
        state: "admitted",
        pausedAt: "2026-12-04T00:00:00.000Z",
      },
      {
        runId: "run-elsewhere",
        callerThreadId: "thread:stranger",
        state: "running",
        pausedAt: null,
      },
    ] as never),
  heldAttempts: (runId) =>
    Effect.succeed(
      (runId === "run-open"
        ? [{ runId, callName: "review", attemptKey: "review#0", holdReason: "capacity" }]
        : []) as never,
    ),
  openJobsByCallerThread: (threadId) =>
    Effect.succeed(
      (threadId === ROOT
        ? [{ runId: "run-paused", pausedAt: "2026-12-04T00:00:00.000Z" }]
        : []) as never,
    ),
});

const world = () =>
  new Phase3World()
    .idle(ROOT, { pullRequests: [{ url: PR, number: 3, watch: {} }] as never })
    .working(LEAD, {
      pendingBackgroundTasks: [
        { kind: "command", taskId: "bg-1", command: "vp build" },
        { kind: "subagent", taskId: "native" },
      ] as never,
    })
    .idle(LEAF, { pendingRuntimeRequest: { id: "req-1", kind: "approval" } as never });

const provide = (phase3: Phase3World) =>
  Effect.provide(Layer.mergeAll(layerWithRoots([ROOT]), phase3.layer, jobsLayer));

const tree = Effect.gen(function* () {
  yield* member(LEAD, ROOT, ROOT, { taskId: "task-lead" });
  yield* member(LEAF, LEAD, ROOT, { taskId: "task-leaf" });
  putMember(LEAD, { rootThreadId: ROOT, depth: 1, kind: "subagent", parentThreadId: ROOT });
  putMember(LEAF, { rootThreadId: ROOT, depth: 2, kind: "subagent", parentThreadId: LEAD });
});

it.effect("holds list every running and waiting source of the tree", () => {
  const phase3 = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* tree;
    yield* store.reserve(
      {
        id: "res-bound",
        rootThreadId: ROOT,
        parentThreadId: LEAD,
        kind: "remote_delegate",
        requestKey: "k1",
        requestNamespace: "ns",
        clientRequestId: "k1",
        environmentId: "env-vps",
      },
      24,
    );
    yield* store.bindReservation("res-bound", {
      taskId: "task-remote",
      childThreadId: "thread:remote",
    });
    yield* store.reserve(
      {
        id: "res-leased",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        kind: "remote_delegate",
        requestKey: "k2",
        requestNamespace: "ns",
        clientRequestId: "k2",
        environmentId: "env-lan",
        leaseUntil: "2026-12-04T01:00:00.000Z",
      },
      24,
    );
    yield* store.reserve(
      {
        id: "res-local",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        kind: "local_delegate",
        requestKey: "k3",
        requestNamespace: "ns",
        clientRequestId: "k3",
      },
      24,
    );
    yield* upsertTodo(store, ROOT, { id: "plain", title: "Plain" });
    yield* upsertTodo(store, LEAF, {
      id: "parked",
      title: "Parked",
      front: { state: "parked", why: "w", unparkCondition: "u" },
    });
    yield* upsertTodo(store, ROOT, { id: "gone", title: "Gone" });
    yield* store.todos.write({
      ...(yield* store.todos.get(ROOT, "gone"))!,
      status: "done",
      closedAt: "x",
      closedBy: "agent",
    });
    yield* store.todos.raiseFlag({
      threadId: LEAD,
      kind: "quiet",
      episode: "1",
      detail: { minutes: 12 },
    });
    yield* store.todos.raiseFlag({
      threadId: ROOT,
      kind: "needs_recheck",
      episode: "boot:b:plain",
      detail: { todoId: "plain", message: "Recheck" },
    });
    const holds = yield* computeHolds(ROOT);
    const ids = (items: ReadonlyArray<{ readonly id: string }>) =>
      items.map((item) => item.id).sort();
    expect(ids(holds.running)).toEqual(
      [
        `working:${LEAD}`,
        `bg:${LEAD}:bg-1`,
        "script:run-open",
        "script:run-paused",
        "remote:res-bound",
        "remote:res-leased",
      ].sort(),
    );
    expect(ids(holds.waiting)).toEqual(
      [
        `request:${LEAF}:req-1`,
        `pr:${ROOT}:${PR}`,
        "paused:run-paused",
        "held:run-open:review#0",
        `todo:${ROOT}:plain`,
        `front:${LEAF}:parked`,
        `flag:${LEAD}:quiet:1`,
        `flag:${ROOT}:needs_recheck:boot:b:plain`,
      ].sort(),
    );
    expect(holds.total).toBe(holds.running.length + holds.waiting.length);
    const byId = new Map(
      [...holds.running, ...holds.waiting].map((item) => [item.id, item] as const),
    );
    expect(byId.get("remote:res-leased")?.detail).toBe(
      "linked launch unconfirmed until 2026-12-04T01:00:00.000Z",
    );
    expect(byId.get("remote:res-bound")).toMatchObject({ title: "Task on env-vps", detail: null });
    expect(byId.get("held:run-open:review#0")?.detail).toBe("capacity");
    expect(byId.get(`todo:${ROOT}:plain`)?.needsRecheck).toBe(true);
    expect(byId.get(`flag:${ROOT}:needs_recheck:boot:b:plain`)).toMatchObject({
      flagKind: "needs_recheck",
      todoId: "plain",
    });
  }).pipe(provide(phase3));
});

it.effect(
  "the status note goes to the root and to leads only, and stays under the byte cap",
  () => {
    const phase3 = world();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* tree;
      expect(yield* statusNoteFor(LEAF)).toBeNull();
      yield* store.todos.raiseFlag({
        threadId: LEAF,
        kind: "quiet",
        episode: "1",
        detail: { minutes: 12 },
      });
      yield* upsertTodo(store, LEAD, { id: "own", title: "Own" });
      const lead = yield* statusNoteFor(LEAD);
      expect(lead?.key).toBe(STATUS_NOTE_KEY);
      expect(lead?.text).toContain(`Quiet `);
      expect(lead?.text).toContain(`thread ${LEAF}`);
      yield* store.todos.raiseFlag({
        threadId: LEAF,
        kind: "needs_recheck",
        episode: "boot:b:x",
        detail: { todoId: "x", message: "Recheck x." },
      });
      yield* seedTodos(ROOT, 3);
      const root = (yield* statusNoteFor(ROOT))!;
      expect(root.text.split("\n")[0]).toMatch(
        /^Open todos here: 3 \(0 in progress, 3 pending, 0 parked, 0 needs owner\)\. Tree holds: \d+ running, \d+ waiting\.$/,
      );
      expect(root.text).toContain("Needs recheck after the server restart: 1 todos (Recheck x.)");
      expect(root.text).toContain("Paused scripts: run-paused.");
      for (let n = 0; n < 60; n++) {
        yield* store.todos.raiseFlag({
          threadId: `thread:hold-gone-${n}`,
          kind: "silent_exit",
          episode: `e${n}`,
          detail: { count: 2, parentThreadId: ROOT },
        });
      }
      const full = (yield* statusNoteFor(ROOT))!;
      expect(new TextEncoder().encode(full.text).length).toBeLessThanOrEqual(STATUS_NOTE_MAX_BYTES);
      expect(full.text).toMatch(/\+\d+ more; see the Ops dock\.$/);
    }).pipe(provide(phase3));
  },
);

it.effect(
  "an ended child's surviving PR watch still holds the tree; a deleted one does not",
  () => {
    const childPr = "https://github.test/o/r/pull/8";
    const phase3 = world().idle(LEAF, {
      pendingRuntimeRequest: null,
      pullRequests: [{ url: childPr, number: 8, watch: {} }] as never,
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* tree;
      yield* endMember(LEAF);
      expect((yield* store.getMember(LEAF))?.endedAt).not.toBeNull();
      const holds = yield* computeHolds(ROOT);
      const watch = holds.waiting.find((item) => item.id === `pr:${LEAF}:${childPr}`);
      expect(watch).toMatchObject({ kind: "watched_pr", url: childPr });
      expect(holds.total).toBe(holds.running.length + holds.waiting.length);
      yield* store.softDeleteMember(LEAF, "2026-12-04T00:00:00.000Z");
      const after = yield* computeHolds(ROOT);
      expect(after.waiting.some((item) => item.id === `pr:${LEAF}:${childPr}`)).toBe(false);
      expect(after.total).toBe(holds.total - 1);
    }).pipe(provide(phase3));
  },
);

it.effect("holds count every open todo of a large tree without a row cap", () => {
  const phase3 = world();
  return Effect.gen(function* () {
    yield* tree;
    const lists = [ROOT, LEAD, LEAF];
    for (let n = 0; n < 3; n++) {
      yield* member(`thread:hold-extra-${n}`, ROOT, ROOT);
      lists.push(`thread:hold-extra-${n}`);
    }
    for (const list of lists) yield* seedTodos(list, 200);
    const holds = yield* computeHolds(ROOT);
    expect(holds.waiting.filter((item) => item.kind === "todo")).toHaveLength(1_200);
  }).pipe(provide(phase3));
});

it("statusNote keeps whole lines and never cuts one", () => {
  const lines = Array.from({ length: 40 }, (_, n) => `line ${n} ${"é".repeat(40)}`);
  const text = statusNote(lines);
  expect(new TextEncoder().encode(text).length).toBeLessThanOrEqual(STATUS_NOTE_MAX_BYTES);
  for (const line of text.split("\n").slice(0, -1)) expect(lines).toContain(line);
  expect(statusNote(["a", "b"])).toBe("a\nb");
});

it.effect(
  "the status layer appends the note to the turn's orchestration notes and removes it on release",
  () => {
    const phase3 = world();
    return Effect.gen(function* () {
      yield* tree;
      yield* seedTodos(ROOT, 1);
      const keys = (notes: ReadonlyArray<{ readonly key: string }>) =>
        notes.map((note) => note.key);
      expect(keys(yield* forkOrchestrationNotes(ROOT))).not.toContain(STATUS_NOTE_KEY);
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* Layer.build(statusLayer);
          expect(keys(yield* forkOrchestrationNotes(ROOT))).toContain(STATUS_NOTE_KEY);
          expect(keys(yield* forkOrchestrationNotes(LEAF))).not.toContain(STATUS_NOTE_KEY);
        }),
      );
      expect(keys(yield* forkOrchestrationNotes(ROOT))).not.toContain(STATUS_NOTE_KEY);
    }).pipe(provide(phase3));
  },
);
