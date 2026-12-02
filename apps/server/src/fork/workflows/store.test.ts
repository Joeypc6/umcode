// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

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
      return { version: version?.user_version, job: yield* store.job("a") };
    }).pipe(
      Effect.provide(
        Layer.mergeAll(Store.layerFile(filename), NodeSqliteClient.layer({ filename })),
      ),
    );
    expect(after.version).toBe(1);
    expect(after.job?.state).toBe("admitted");
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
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
