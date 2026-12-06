// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../../config.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { onJobChange } from "./changes.ts";
import { attemptKeyOf } from "./names.ts";
import { scriptStatus } from "./status.ts";
import * as Store from "./store.ts";

const job = (key: string, over: Partial<Store.JobInput> = {}): Store.JobInput => ({
  startKey: key,
  hostVersion: 1,
  callerThreadId: "thread-a",
  projectId: "project-a",
  payloadJson: "{}",
  ...over,
});

const wake = (runId: string): Store.WakeInput => ({
  commandId: `fork-wf:${runId}:end`,
  messageId: `fork-wf-msg:${runId}:end`,
  threadId: "thread-a",
  projectId: "project-a",
  text: `done ${runId}`,
});

const withStore = <A, E>(
  body: (store: Store.WorkflowsJobStore["Service"]) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const store = yield* Store.WorkflowsJobStore;
    return yield* body(store);
  }).pipe(Effect.provide(Store.layerMemory));

const running = (store: Store.WorkflowsJobStore["Service"], key: string, runId: string) =>
  store.admit(job(key)).pipe(Effect.andThen(store.started(key, runId)));

it.effect("migrates a fresh file and a second open of it", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-wf-store-" });
    const filename = path.join(directory, "workflows.sqlite");
    yield* Effect.gen(function* () {
      const store = yield* Store.WorkflowsJobStore;
      yield* store.admit(job("a"));
    }).pipe(Effect.provide(Store.layerFile(filename)));
    const after = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const [version] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
      const store = yield* Store.WorkflowsJobStore;
      const indexes = yield* sql.unsafe<{ readonly name: string }>(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'fork_wf_jobs_caller'",
      );
      return { version: version?.user_version, job: yield* store.job("a"), indexes };
    }).pipe(
      Effect.provide(
        Layer.mergeAll(Store.layerFile(filename), NodeSqliteClient.layer({ filename })),
      ),
    );
    expect(after.version).toBe(6);
    expect(after.indexes).toHaveLength(1);
    expect(after.job?.state).toBe("admitted");
    expect(after.job?.doneToken).toMatch(/^[0-9a-f]{64}$/);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("gives a row written before the done token a token of its own on migration", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-wf-store-" });
    const filename = path.join(directory, "workflows.sqlite");
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe(`CREATE TABLE fork_wf_jobs (
        start_key TEXT PRIMARY KEY, run_id TEXT UNIQUE, host_version INTEGER NOT NULL,
        caller_thread_id TEXT NOT NULL, project_id TEXT NOT NULL, payload_json TEXT NOT NULL,
        state TEXT NOT NULL, drain_reason TEXT, result_json TEXT, outcome TEXT,
        outcome_detail TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`);
      yield* sql.unsafe(`CREATE TABLE fork_wf_events (
        run_id TEXT NOT NULL, seq INTEGER NOT NULL, kind TEXT NOT NULL, call_name TEXT,
        child_run_id TEXT, body_json TEXT NOT NULL, at TEXT NOT NULL, PRIMARY KEY (run_id, seq))`);
      yield* sql.unsafe(`CREATE TABLE fork_wf_wakes (
        command_id TEXT PRIMARY KEY, message_id TEXT NOT NULL, run_id TEXT NOT NULL UNIQUE,
        thread_id TEXT NOT NULL, project_id TEXT NOT NULL, text TEXT NOT NULL, state TEXT NOT NULL,
        delivery TEXT, last_error TEXT, attempts INTEGER NOT NULL DEFAULT 0, next_at TEXT NOT NULL,
        created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`);
      yield* sql.unsafe(`INSERT INTO fork_wf_jobs VALUES ('old', NULL, 1, 't', 'p', '{}',
        'admitted', NULL, NULL, NULL, NULL, 'x', 'x')`);
      yield* sql.unsafe("PRAGMA user_version = 1");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const migrated = yield* Effect.gen(function* () {
      const store = yield* Store.WorkflowsJobStore;
      return yield* store.job("old");
    }).pipe(Effect.provide(Store.layerFile(filename)));
    expect(migrated?.doneToken).toMatch(/^[0-9a-f]{64}$/);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("gives every job its own done token", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* store.admit(job("a"));
      yield* store.admit(job("b"));
      const [a, b] = [yield* store.job("a"), yield* store.job("b")];
      expect(a?.doneToken).not.toBe(b?.doneToken);
      expect(a?.doneToken).toHaveLength(64);
    }),
  ),
);

it.effect("keeps a started job when a late refusal arrives", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* store.admit(job("a"));
      yield* store.started("a", "run-a");
      expect(yield* store.refused("a")).toBe(false);
      expect(yield* store.job("a")).toMatchObject({ state: "running", runId: "run-a" });
    }),
  ),
);

it.effect("merges fields into a recorded call without touching the rest", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* store.appendCall("run-a", "c", { callHash: "h", call: { brief: "x" } });
      yield* store.patchCall("run-a", "c", { startRefused: { reason: "no" } });
      expect((yield* store.call("run-a", "c"))?.body).toEqual({
        callHash: "h",
        call: { brief: "x" },
        startRefused: { reason: "no" },
      });
    }),
  ),
);

it.effect("refuses a file written by a newer build", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-wf-store-" });
    const filename = path.join(directory, "workflows.sqlite");
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe("PRAGMA user_version = 99");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const failure = yield* Effect.flip(
      Effect.service(Store.WorkflowsJobStore).pipe(Effect.provide(Store.layerFile(filename))),
    );
    expect(String((failure as { message?: string }).message ?? failure)).toContain("newer build");
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("returns every open job, with no cap", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* Effect.forEach(
        Array.from({ length: 1200 }, (_, index) => `k${index}`),
        (key) => store.admit(job(key)),
        { discard: true },
      );
      yield* running(store, "done", "run-done");
      yield* store.stopping("run-done", ["running"], "completed", '{"ok":true,"result":1}');
      yield* store.ended("run-done", "completed", null, wake("run-done"));
      const open = yield* store.openJobs();
      expect(open).toHaveLength(1200);
      expect(open.some((row) => row.startKey === "done")).toBe(false);
    }),
  ),
);

it.effect("deletes only an admitted job that never got a run", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* store.admit(job("a"));
      yield* running(store, "b", "run-b");
      expect(yield* store.refused("a")).toBe(true);
      expect(yield* store.job("a")).toBeNull();
      expect(yield* store.refused("b")).toBe(false);
      expect((yield* store.job("b"))?.state).toBe("running");
      expect(yield* store.refused("missing")).toBe(false);
    }),
  ),
);

it.effect("moves a job through its states and keeps the first stop", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      expect(yield* store.transition("run-a", ["finishing"], "ended")).toBe(false);
      const first = yield* Effect.all(
        [
          store.stopping("run-a", ["running"], "completed", '{"ok":true,"result":"first"}'),
          store.stopping("run-a", ["running"], "cancelled", null),
        ],
        { concurrency: 2 },
      );
      expect(first[0]).toEqual({ reason: "completed", resultJson: '{"ok":true,"result":"first"}' });
      expect(first[1]).toEqual(first[0]);
      const row = yield* store.job("a");
      expect(row).toMatchObject({
        state: "stopping",
        drainReason: "completed",
        resultJson: '{"ok":true,"result":"first"}',
      });
      expect(yield* store.stopping("run-a", ["running"], "failed", null)).toEqual(first[0]);
      expect(yield* store.finish("run-a")).toBe(true);
      expect((yield* store.job("a"))?.state).toBe("finishing");
    }),
  ),
);

it.effect("inserts one wake however many callers end the job at once", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      yield* store.stopping("run-a", ["running"], "completed", '{"ok":true,"result":1}');
      yield* store.finish("run-a");
      const wins = yield* Effect.all(
        Array.from({ length: 8 }, () => store.ended("run-a", "completed", null, wake("run-a"))),
        { concurrency: 8 },
      );
      expect(wins.filter(Boolean)).toHaveLength(1);
      const stored = yield* store.wake("fork-wf:run-a:end");
      expect(stored).toMatchObject({ state: "pending", runId: "run-a", text: "done run-a" });
      expect(yield* store.pendingWakes("9999-01-01T00:00:00.000Z")).toHaveLength(1);
      expect((yield* store.job("a"))?.outcome).toBe("completed");
    }),
  ),
);

it.effect("keeps events in one order, with one call and one settle per name", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      const first = yield* store.appendCall("run-a", "x", { n: 1 });
      const again = yield* store.appendCall("run-a", "x", { n: 2 });
      expect(again.seq).toBe(first.seq);
      yield* store.appendCall("run-a", "y", { n: 3 });
      yield* store.setChild("run-a", "x", "child-x");
      yield* store.appendSettle("run-a", "y", { outcome: 1 });
      yield* store.appendSettle("run-a", "y", { outcome: 2 });
      yield* store.appendLog("run-a", { text: "hi" });
      const events = yield* store.events("run-a");
      expect(events.map((event) => [event.seq, event.kind, event.callName])).toEqual([
        [1, "call", "x"],
        [2, "call", "y"],
        [3, "settle", "y"],
        [4, "log", null],
      ]);
      expect((yield* store.call("run-a", "x"))?.childRunId).toBe("child-x");
      expect(events[2]?.body).toEqual({ outcome: 1 });
    }),
  ),
);

it.effect("backs a failed wake off, then records it as sent", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      yield* store.ended("run-a", "stopped", "boom", wake("run-a"));
      const failed = yield* store.markWake("fork-wf:run-a:end", {
        _tag: "Failed",
        error: "down",
        nextAt: "2999-01-01T00:00:00.000Z",
      });
      expect(failed).toMatchObject({ state: "pending", attempts: 1, lastError: "down" });
      expect(yield* store.pendingWakes("2000-01-01T00:00:00.000Z")).toHaveLength(0);
      const sent = yield* store.markWake("fork-wf:run-a:end", {
        _tag: "Sent",
        delivery: "receipt",
      });
      expect(sent).toMatchObject({ state: "sent", delivery: "receipt" });
      const abandoned = yield* store.markWake("fork-wf:run-a:end", {
        _tag: "Abandoned",
        reason: "late",
      });
      expect(abandoned?.state).toBe("sent");
    }),
  ),
);

it.effect("records a log line once per ordinal, however often the replay offers it", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      yield* store.appendLog("run-a", { n: 1, text: "one", phase: null });
      yield* store.appendLog("run-a", { n: 1, text: "one", phase: null });
      yield* store.appendLog("run-a", { n: 2, text: "two", phase: "P" });
      yield* store.appendLog("run-b", { n: 1, text: "other run", phase: null });
      const logs = yield* store.recentLogs("run-a", 50);
      expect(logs.map((event) => (event.body as { text: string }).text)).toEqual(["one", "two"]);
      expect(logs[0]?.at).toMatch(/^\d{4}-/);
    }),
  ),
);

it.effect("returns the last N log lines in order", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      for (let n = 1; n <= 60; n++) yield* store.appendLog("run-a", { n, text: `line ${n}` });
      yield* store.appendSettle("run-a", "x", { outcome: 1 });
      const logs = yield* store.recentLogs("run-a", 50);
      expect(logs).toHaveLength(50);
      expect(logs.map((event) => (event.body as { n: number }).n)).toEqual(
        Array.from({ length: 50 }, (_, index) => index + 11),
      );
    }),
  ),
);

it.effect("records one budget event per call and keeps the first", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      const first = yield* store.appendBudget("run-a", "x", { delta: 5, usageUnknown: false });
      const again = yield* store.appendBudget("run-a", "x", { delta: 99, usageUnknown: true });
      expect(again.seq).toBe(first.seq);
      expect(again.body).toEqual({ spent: 5, delta: 5, usageUnknown: false });
      yield* store.appendBudget("run-a", "y", { delta: 4, usageUnknown: false });
      expect((yield* store.budgets("run-a")).map((event) => event.callName)).toEqual(["x", "y"]);
    }),
  ),
);

it.effect("commits a charge and its settle together, or neither", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-wf-store-" });
    const filename = path.join(directory, "workflows.sqlite");
    const both = Layer.mergeAll(Store.layerFile(filename), NodeSqliteClient.layer({ filename }));
    yield* Effect.gen(function* () {
      const store = yield* Store.WorkflowsJobStore;
      const sql = yield* SqlClient.SqlClient;
      yield* running(store, "a", "run-a");
      yield* sql.unsafe(`CREATE TRIGGER fork_wf_no_settle BEFORE INSERT ON fork_wf_events
          WHEN NEW.kind = 'settle' AND NEW.call_name = 'broken'
          BEGIN SELECT RAISE(ABORT, 'injected settle failure'); END`);
      const failed = yield* store
        .settleCharged("run-a", "broken", { outcome: 1 }, { delta: 7, usageUnknown: false })
        .pipe(Effect.result);
      expect(failed._tag).toBe("Failure");
      expect(yield* store.budgets("run-a")).toEqual([]);
      expect(yield* store.settleOf("run-a", "broken")).toBeNull();
      const kept = yield* store.settleCharged(
        "run-a",
        "fine",
        { outcome: 2 },
        { delta: 7, usageUnknown: false },
      );
      expect(kept.budget.body).toMatchObject({ spent: 7, delta: 7 });
      expect(kept.settle.callName).toBe("fine");
    }).pipe(Effect.provide(both));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("keeps the cumulative total growing across concurrent and repeated settles", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      yield* Effect.forEach(
        [10, 20, 30, 40],
        (delta) =>
          store.settleCharged(
            "run-a",
            `c${delta}`,
            { outcome: delta },
            { delta, usageUnknown: false },
          ),
        { concurrency: "unbounded", discard: true },
      );
      const spent = (yield* store.budgets("run-a")).map(
        (event) => (event.body as { spent: number }).spent,
      );
      expect(spent).toHaveLength(4);
      expect(spent.toSorted((left, right) => left - right)).toEqual([10, 30, 60, 100]);
      expect(spent).toEqual(spent.toSorted((left, right) => left - right));
      const again = yield* store.settleCharged(
        "run-a",
        "c10",
        { outcome: 0 },
        { delta: 500, usageUnknown: true },
      );
      expect(again.budget.body).toMatchObject({ delta: 10 });
      expect((yield* store.budgets("run-a")).at(-1)?.body).toMatchObject({ spent: 100 });
      expect(yield* store.settleOf("run-a", "c10")).toMatchObject({ body: { outcome: 10 } });
    }),
  ),
);

it.effect("reads calls, one settle and the settle summaries", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      yield* store.appendCall("run-a", "x", { n: 1 });
      yield* store.appendCall("run-a", "y", { n: 2 });
      yield* store.appendCall("run-a", "z", { n: 3 });
      yield* store.appendSettle("run-a", "x", { outcome: { ok: true, value: 1 } });
      yield* store.appendSettle("run-a", "y", { outcome: { ok: false, reason: "no" } });
      yield* store.appendSettle("run-a", "z", { error: { name: "LimitError", message: "cap" } });
      expect((yield* store.calls("run-a")).map((event) => event.callName)).toEqual(["x", "y", "z"]);
      expect((yield* store.settleOf("run-a", "x"))?.body).toEqual({
        outcome: { ok: true, value: 1 },
      });
      expect(yield* store.settleOf("run-a", "none")).toBeNull();
      expect(yield* store.settleSummaries("run-a")).toEqual([
        { callName: "x", ok: true, message: null },
        { callName: "y", ok: false, message: "no" },
        { callName: "z", ok: null, message: "cap" },
      ]);
    }),
  ),
);

it.effect("reads a run's snapshot whole, and only for its own thread", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      yield* store.appendCall("run-a", "x", { n: 1 });
      yield* store.appendLog("run-a", { n: 1, text: "one", phase: null });
      yield* store.appendLog("run-a", { n: 2, text: "two", phase: null });
      yield* store.settleCharged(
        "run-a",
        "x",
        { outcome: { ok: true, value: 1 } },
        { delta: 7, usageUnknown: false },
      );
      const snapshot = yield* store.readSnapshot("run-a", 1);
      expect(snapshot?.job.runId).toBe("run-a");
      expect(snapshot?.calls.map((event) => event.callName)).toEqual(["x"]);
      expect(snapshot?.settles).toEqual([{ callName: "x", ok: true, message: null }]);
      expect(snapshot?.budgets).toHaveLength(1);
      expect(snapshot?.logs.map((event) => (event.body as { text: string }).text)).toEqual(["two"]);
      expect((yield* store.readSnapshotForThread("run-a", "thread-a", 5))?.job.runId).toBe("run-a");
      expect(yield* store.readSnapshotForThread("run-a", "thread-b", 5)).toBeNull();
      expect(yield* store.readSnapshot("nope", 5)).toBeNull();
    }),
  ),
);

it.effect("never reads a settle without the budget charge written with it", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      const names = Array.from({ length: 40 }, (_, n) => `c${n}`);
      const writer = Effect.forEach(
        names,
        (name) =>
          store.settleCharged("run-a", name, { outcome: 1 }, { delta: 1, usageUnknown: false }),
        { discard: true },
      );
      const reader = Effect.forEach(
        names,
        () =>
          store
            .readSnapshot("run-a", 5)
            .pipe(
              Effect.map(
                (snapshot) => [snapshot!.settles.length, snapshot!.budgets.length] as const,
              ),
            ),
        { concurrency: 1 },
      );
      const [, seen] = yield* Effect.all([writer, reader], { concurrency: "unbounded" });
      for (const [settles, budgets] of seen) expect(settles).toBe(budgets);
    }),
  ),
);

it.effect("lists a thread's runs newest first, skipping runs without an id", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      yield* running(store, "b", "run-b");
      yield* store.admit(job("pending"));
      yield* store.admit(job("other", { callerThreadId: "thread-b" }));
      yield* store.started("other", "run-other");
      const listed = yield* store.jobsByCallerThread("thread-a");
      expect(listed.map((row) => row.runId)).toEqual(["run-b", "run-a"]);
      expect(listed[0]?.createdAt).toEqual(expect.any(String));
      // Open runs are never capped by the ended-history limit.
      expect((yield* store.jobsByCallerThread("thread-a", 1)).map((row) => row.runId)).toEqual([
        "run-b",
        "run-a",
      ]);
      yield* store.ended("run-a", "completed", null, wake("run-a"));
      yield* store.ended("run-b", "completed", null, wake("run-b"));
      expect((yield* store.jobsByCallerThread("thread-a", 1)).map((row) => row.runId)).toEqual([
        "run-b",
      ]);
    }),
  ),
);

it.effect("keeps one notice per command id and lets one script hold several", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "a", "run-a");
      const notice = (pauses: number) => ({
        commandId: `fork-wf:child:pause:${pauses}`,
        messageId: `fork-wf-msg:child:pause:${pauses}`,
        runId: "run-a",
        threadId: "thread-a",
        projectId: "project-a",
        text: `paused ${pauses}`,
      });
      expect(yield* store.notice(notice(1))).toBe(true);
      expect(yield* store.notice(notice(1))).toBe(false);
      expect(yield* store.notice(notice(2))).toBe(true);
      yield* store.ended("run-a", "completed", null, wake("run-a"));
      expect(yield* store.pendingWakes("9999-01-01T00:00:00.000Z")).toHaveLength(3);
      expect((yield* store.wake("fork-wf:child:pause:1"))?.text).toBe("paused 1");
    }),
  ),
);

it.effect("migrates wakes written under the one-wake-per-run table, keeping them", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-wf-store-" });
    const filename = path.join(directory, "workflows.sqlite");
    yield* Effect.gen(function* () {
      const store = yield* Store.WorkflowsJobStore;
      yield* store.admit(job("a"));
    }).pipe(Effect.provide(Store.layerFile(filename)));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe("DROP TABLE fork_wf_wakes");
      yield* sql.unsafe(`CREATE TABLE fork_wf_wakes (
        command_id TEXT PRIMARY KEY, message_id TEXT NOT NULL, run_id TEXT NOT NULL UNIQUE,
        thread_id TEXT NOT NULL, project_id TEXT NOT NULL, text TEXT NOT NULL, state TEXT NOT NULL,
        delivery TEXT, last_error TEXT, attempts INTEGER NOT NULL DEFAULT 0, next_at TEXT NOT NULL,
        created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`);
      yield* sql.unsafe(`INSERT INTO fork_wf_wakes VALUES ('c', 'm', 'run-a', 't', 'p', 'text',
        'sent', 'started', NULL, 1, 'x', 'x', 'x')`);
      yield* sql.unsafe("PRAGMA user_version = 2");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const migrated = yield* Effect.gen(function* () {
      const store = yield* Store.WorkflowsJobStore;
      const kept = yield* store.wake("c");
      const second = yield* store.notice({
        commandId: "c2",
        messageId: "m2",
        runId: "run-a",
        threadId: "t",
        projectId: "p",
        text: "again",
      });
      return { kept, second };
    }).pipe(Effect.provide(Store.layerFile(filename)));
    expect(migrated.kept).toMatchObject({ state: "sent", delivery: "started", attempts: 1 });
    expect(migrated.second).toBe(true);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("never drops an older open script behind newer ended scripts", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "old-open", "run-open");
      for (let i = 0; i < 4; i += 1) {
        yield* running(store, `ended-${i}`, `run-ended-${i}`);
        yield* store.ended(`run-ended-${i}`, "completed", null, wake(`run-ended-${i}`));
      }
      const listed = yield* store.jobsByCallerThread("thread-a", 2);
      const open = yield* store.openJobsByCallerThread("thread-a");
      expect(open.map((row) => row.runId)).toEqual(["run-open"]);
      expect(listed.map((row) => row.runId)).toContain("run-open");
      expect(listed).toHaveLength(3);
    }),
  ),
);

const attemptInput = (over: Partial<Store.AttemptInput> = {}): Store.AttemptInput => ({
  runId: "run-1",
  callName: "call~a",
  payloadJson: "{}",
  payloadHash: "hash-a",
  reservationId: "res-a",
  ...over,
});

it.effect("journals an attempt as admitted with a reservation and journaled without one", () =>
  withStore((store) =>
    Effect.gen(function* () {
      expect(yield* store.journalAttempt(attemptInput())).toMatchObject({
        status: "admitted",
        reservationId: "res-a",
        childRunId: null,
      });
      expect(
        yield* store.journalAttempt(
          attemptInput({ callName: "call~b", reservationId: null, payloadHash: "hash-b" }),
        ),
      ).toMatchObject({ status: "journaled", reservationId: null });
      const again = yield* store.journalAttempt(
        attemptInput({ callName: "call~b", reservationId: "res-b" }),
      );
      expect(again).toMatchObject({ status: "admitted", reservationId: "res-b" });
      expect(yield* store.attempt("run-1", "missing")).toBeNull();
    }),
  ),
);

it.effect("binds an attempt child once and closes an attempt only while it is open", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* store.journalAttempt(attemptInput());
      expect(yield* store.bindAttemptChild("run-1", "call~a", "child-1")).toBe(true);
      expect(yield* store.bindAttemptChild("run-1", "call~a", "child-1")).toBe(true);
      expect(yield* store.bindAttemptChild("run-1", "call~a", "child-2")).toBe(false);
      yield* store.closeAttempt("run-1", "call~a", "settled");
      yield* store.closeAttempt("run-1", "call~a", "stopped");
      expect((yield* store.attempt("run-1", "call~a"))?.status).toBe("settled");
      expect(yield* store.bindAttemptChild("run-1", "call~a", "child-1")).toBe(false);
    }),
  ),
);

it.effect("lists only the live workers of a script, never settled or closed ones", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "key", "run-1");
      for (const name of ["a", "b", "c"]) {
        yield* store.appendCall("run-1", name, { callHash: name, call: {} });
        yield* store.setChild("run-1", name, `child-${name}`);
      }
      yield* store.appendSettle("run-1", "a", { outcome: { ok: true, value: 1 } });
      yield* store.journalAttempt(attemptInput({ callName: "b" }));
      yield* store.journalAttempt(attemptInput({ callName: "c", payloadHash: "c" }));
      yield* store.closeAttempt("run-1", "c", "stopped");
      const live = yield* store.liveWorkersOfRun("run-1");
      expect(live.map((worker) => worker.childRunId)).toEqual(["child-b"]);
      expect(live[0]).toMatchObject({ callerThreadId: "thread-a", scriptRunId: "run-1" });
      expect(yield* store.liveWorkersOfRun("no-such-run")).toEqual([]);
    }),
  ),
);

it.effect("announces job changes when a script is admitted, started, refused and ended", () =>
  withStore((store) =>
    Effect.gen(function* () {
      const seen: Array<string> = [];
      const stop = onJobChange((thread) => void seen.push(thread));
      yield* store.admit(job("k1"));
      yield* store.started("k1", "run-1");
      yield* store.admit(job("k2", { callerThreadId: "thread-b" }));
      yield* store.refused("k2");
      yield* store.ended("run-1", "completed", null, wake("run-1"));
      stop();
      expect(seen).toEqual(["thread-a", "thread-a", "thread-b", "thread-b", "thread-a"]);
    }),
  ),
);

it.effect("hands every layer graph one shared handle on the production file", () =>
  Effect.gen(function* () {
    const first = yield* Layer.build(Store.storeLayer);
    const second = yield* Layer.build(Store.storeLayer);
    expect(Context.get(first, Store.WorkflowsJobStore)).toBe(
      Context.get(second, Store.WorkflowsJobStore),
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(
      Layer.mergeAll(
        ServerConfig.layerTest(process.cwd(), { prefix: "fork-wf-shared-" }).pipe(
          Layer.provide(NodeServices.layer),
        ),
        NodeServices.layer,
      ),
    ),
  ),
);

const decision = (
  callName: string,
  capacity: Store.AttemptCapacity,
  over: Partial<Store.AttemptDecisionInput> = {},
): Store.AttemptDecisionInput => ({
  runId: "run-1",
  callName,
  payloadJson: "{}",
  payloadHash: `hash-${callName}`,
  capacity,
  ...over,
});

const reserved = (reservationId: string): Store.AttemptCapacity => ({
  _tag: "Reserved",
  reservationId,
});

it.effect("pauses and resumes an open job idempotently, bumping the sequence per toggle", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "key", "run-1");
      const seen: Array<string> = [];
      const stop = onJobChange((thread) => void seen.push(thread));
      expect(yield* store.jobByRun("run-1")).toMatchObject({
        pausedAt: null,
        pausedBy: null,
        pauseSeq: 0,
      });
      expect(yield* store.pauseJob("run-1", "agent")).toEqual({
        paused: true,
        pausedBy: "agent",
        pauseSeq: 1,
      });
      expect(yield* store.pauseJob("run-1", "owner")).toEqual({
        paused: true,
        pausedBy: "agent",
        pauseSeq: 1,
      });
      expect((yield* store.jobByRun("run-1"))?.pausedAt).not.toBeNull();
      expect(yield* store.resumeJob("run-1")).toEqual({
        paused: false,
        pausedBy: null,
        pauseSeq: 2,
      });
      expect(yield* store.resumeJob("run-1")).toEqual({
        paused: false,
        pausedBy: null,
        pauseSeq: 2,
      });
      stop();
      expect(seen.length).toBeGreaterThanOrEqual(2);
      expect(yield* store.pauseJob("no-such-run", "agent")).toBeNull();
      yield* store.ended("run-1", "completed", null, wake("run-1"));
      expect(yield* store.pauseJob("run-1", "agent")).toBeNull();
      expect(yield* store.resumeJob("run-1")).toBeNull();
    }),
  ),
);

it.effect("decides an attempt in one write: admitted, journaled, held for pause or capacity", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "key", "run-1");
      const admitted = yield* store.decideAttempt(decision("a", reserved("res-a")));
      expect(admitted).toMatchObject({
        _tag: "Admitted",
        row: { status: "admitted", reservationId: "res-a", holdReason: null },
      });
      expect(yield* store.decideAttempt(decision("b", { _tag: "Untracked" }))).toMatchObject({
        _tag: "Admitted",
        row: { status: "journaled", reservationId: null },
      });
      expect(yield* store.decideAttempt(decision("c", { _tag: "Full" }))).toMatchObject({
        _tag: "Held",
        reason: "capacity",
        row: { status: "held", holdReason: "capacity", reservationId: null },
      });
      yield* store.pauseJob("run-1", "owner");
      expect(yield* store.decideAttempt(decision("d", reserved("res-d")))).toMatchObject({
        _tag: "Held",
        reason: "paused",
        row: { status: "held", holdReason: "paused", reservationId: null },
      });
      expect(yield* store.decideAttempt(decision("c", reserved("res-c")))).toMatchObject({
        _tag: "Held",
        reason: "paused",
      });
      expect(yield* store.decideAttempt(decision("a", { _tag: "Full" }))).toMatchObject({
        _tag: "Admitted",
        row: { status: "admitted", reservationId: "res-a" },
      });
      yield* store.resumeJob("run-1");
      expect(yield* store.decideAttempt(decision("d", reserved("res-d2")))).toMatchObject({
        _tag: "Admitted",
        row: { status: "admitted", holdReason: null, reservationId: "res-d2" },
      });
      yield* store.closeAttempt("run-1", "b", "settled");
      expect(yield* store.decideAttempt(decision("b", reserved("res-b")))).toMatchObject({
        _tag: "Closed",
        row: { status: "settled" },
      });
      yield* store.stopping("run-1", ["running"], "cancelled", null);
      expect(yield* store.decideAttempt(decision("e", reserved("res-e")))).toEqual({
        _tag: "Stopping",
      });
      expect(yield* store.attempt("run-1", "e")).toBeNull();
    }),
  ),
);

it.effect("orders a pause and a decision by commit: before holds, after admits", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "key", "run-1");
      const first = yield* store.decideAttempt(decision("before-pause", reserved("res-1")));
      yield* store.pauseJob("run-1", "agent");
      const second = yield* store.decideAttempt(decision("after-pause", reserved("res-2")));
      expect(first._tag).toBe("Admitted");
      expect(second).toMatchObject({ _tag: "Held", reason: "paused" });
      expect((yield* store.attempt("run-1", "before-pause"))?.status).toBe("admitted");
      yield* store.resumeJob("run-1");
      const raced = yield* Effect.all(
        [
          store.pauseJob("run-1", "owner"),
          store.decideAttempt(decision("racing", reserved("res-3"))),
        ],
        { concurrency: "unbounded" },
      );
      const row = yield* store.attempt("run-1", "racing");
      expect(raced[0]?.paused).toBe(true);
      expect(
        (row?.status === "admitted" && row.reservationId === "res-3") ||
          (row?.status === "held" && row.holdReason === "paused" && row.reservationId === null),
      ).toBe(true);
    }),
  ),
);

it.effect("reads attempts and held attempts in call order, with counts and open held runs", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* running(store, "k1", "run-1");
      yield* running(store, "k2", "run-2");
      yield* store.admit(job("k3", { callerThreadId: "thread-b" }));
      yield* store.started("k3", "run-3");
      for (const name of ["zeta", "alpha", "mid"]) {
        yield* store.decideAttempt(decision(name, { _tag: "Full" }));
      }
      yield* store.decideAttempt(decision("run", reserved("res-run")));
      yield* store.decideAttempt(decision("x", { _tag: "Full" }, { runId: "run-2" }));
      yield* store.decideAttempt(decision("y", { _tag: "Full" }, { runId: "run-3" }));
      yield* store.pauseJob("run-2", "agent");
      yield* store.decideAttempt(decision("p", { _tag: "Full" }, { runId: "run-2" }));
      const all = yield* store.allAttemptsOfRun("run-1");
      expect(all.map((row) => row.callName)).toEqual(["zeta", "alpha", "mid", "run"]);
      expect(all[0]).toMatchObject({ modelJson: null });
      expect(typeof all[0]?.createdAt).toBe("string");
      expect((yield* store.heldAttempts("run-1")).map((row) => row.callName)).toEqual([
        "zeta",
        "alpha",
        "mid",
      ]);
      expect(yield* store.heldCountsOfRun("run-1")).toEqual({ paused: 0, capacity: 3 });
      expect(yield* store.heldCountsOfRun("run-2")).toEqual({ paused: 1, capacity: 1 });
      expect(yield* store.heldCountsOfRun("none")).toEqual({ paused: 0, capacity: 0 });
      expect(yield* store.openRunsWithHeldAttempts()).toEqual(["run-1", "run-3"]);
      expect(yield* store.openRunsWithHeldAttempts(["thread-b"])).toEqual(["run-3"]);
      expect(yield* store.openRunsWithHeldAttempts([])).toEqual([]);
    }),
  ),
);

const retryHeldBehind = (store: Store.WorkflowsJobStore["Service"]) =>
  Effect.gen(function* () {
    yield* store.admit(job("key", { payloadJson: JSON.stringify({ meta: { name: "probe" } }) }));
    yield* store.started("key", "run-1");
    yield* store.appendCall("run-1", "a", { callHash: "a", label: "a", call: {} });
    yield* store.appendCall("run-1", "b", { callHash: "b", label: "b", call: {} });
    yield* store.decideAttempt(decision("a", reserved("res-a")));
    yield* store.setChild("run-1", "a", "child-a0");
    yield* store.decideAttempt(decision("b", { _tag: "Full" }));
    const retry = attemptKeyOf("a", 1);
    const model = { instanceId: "next", model: "model-2" };
    yield* store.appendAttempt({
      runId: "run-1",
      callName: "a",
      attemptIndex: 1,
      attemptKey: retry,
      payloadJson: "{}",
      payloadHash: "hash-a1",
      modelJson: JSON.stringify(model),
      routeJson: null,
      decisionJson: "{}",
      failed: { attemptKey: "a", tokenDelta: 0, tokenUnknown: false },
    });
    yield* store.pauseJob("run-1", "owner");
    yield* store.decideAttempt(
      decision("a", reserved("res-a1"), { attemptKey: retry, attemptIndex: 1 }),
    );
    return retry;
  });

it.effect("resumes a retry held after a later call in its call's place", () =>
  withStore((store) =>
    Effect.gen(function* () {
      const retry = yield* retryHeldBehind(store);
      expect((yield* store.heldAttempts("run-1")).map((row) => row.attemptKey)).toEqual([
        retry,
        "b",
      ]);
    }),
  ),
);

it.effect("reports a held retry without attempt 0's child, with its own model", () =>
  withStore((store) =>
    Effect.gen(function* () {
      yield* retryHeldBehind(store);
      const snapshot = (yield* store.readSnapshot("run-1", 10))!;
      const status = yield* scriptStatus(snapshot).pipe(
        Effect.provideService(Workflows.Workflows, {
          get: (runId: string) => Effect.fail(new Workflows.WorkflowRunNotFoundError({ runId })),
        } as never),
        Effect.provideService(Store.WorkflowsJobStore, store),
      );
      const children = status.phases.flatMap((phase) => phase.children);
      expect(children.find((child) => child.callName === "a")).toEqual({
        callName: "a",
        label: "a",
        childRunId: null,
        threadId: null,
        status: "held",
        holdReason: "paused",
        model: "model-2",
      });
    }),
  ),
);

const steer = (over: Partial<Store.SteerInsert> = {}): Store.SteerInsert => ({
  runId: "run-1",
  callName: "review",
  attemptIndex: 0,
  childRunId: "child-1",
  childThreadId: "thread-worker",
  targetRunId: "turn-1",
  text: "focus on tests",
  by: "agent",
  ...over,
});

it.effect(
  "records steer intents with stable ids and moves them only out of pending or queued",
  () =>
    withStore((store) =>
      Effect.gen(function* () {
        const first = yield* store.insertSteer(steer());
        expect(first).toMatchObject({
          existing: false,
          row: {
            seq: 1,
            state: "pending",
            clientRequestId: "fork-wf-steer:run-1:1",
            commandId: "command:fork:wf-steer:run-1:1",
            messageId: "message:fork:wf-steer:run-1:1",
            landedRunId: null,
            error: null,
          },
        });
        const second = yield* store.insertSteer(steer({ text: "second", by: "owner" }));
        expect(second.row).toMatchObject({ seq: 2, by: "owner", text: "second" });
        const repeat = yield* store.insertSteer(steer({ seq: 1, text: "ignored" }));
        expect(repeat).toMatchObject({ existing: true, row: { seq: 1, text: "focus on tests" } });
        const pinned = yield* store.insertSteer(steer({ seq: 7 }));
        expect(pinned).toMatchObject({ existing: false, row: { seq: 7 } });
        expect(yield* store.getSteer("run-1", 3)).toBeNull();
        expect((yield* store.listSteers("run-1")).map((row) => row.seq)).toEqual([1, 2, 7]);
        expect(yield* store.updateSteer("run-1", 1, { state: "queued" })).toMatchObject({
          state: "queued",
        });
        expect(
          yield* store.updateSteer("run-1", 1, {
            state: "started_followup",
            landedRunId: "turn-2",
          }),
        ).toMatchObject({ state: "started_followup", landedRunId: "turn-2" });
        expect(
          yield* store.updateSteer("run-1", 1, { state: "rejected", error: "late" }),
        ).toMatchObject({ state: "started_followup", error: null });
        expect(
          yield* store.updateSteer("run-1", 2, { state: "rejected", error: "stopped run" }),
        ).toMatchObject({ state: "rejected", error: "stopped run" });
        expect(yield* store.updateSteer("run-1", 99, { state: "steered" })).toBeNull();
        expect((yield* store.pendingOrQueuedSteers()).map((row) => row.seq)).toEqual([7]);
      }),
    ),
);
