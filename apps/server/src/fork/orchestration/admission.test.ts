import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import {
  delegateRequestKey,
  lowerBarrier,
  barrierOver,
  raiseBarrier,
  reconcile,
  reserveSlot,
  scriptRequestKey,
} from "./admission.ts";
import { putMember } from "./membershipCache.ts";
import { layerFile, OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";
import { installScriptHooks, scriptHooks } from "../workflows/scriptHooks.ts";
import { admissionLayer } from "./admission.ts";

const request = (key: string) => ({
  rootThreadId: "root",
  parentThreadId: "root",
  kind: "local_delegate" as const,
  requestKey: key,
  requestNamespace: "ns",
  clientRequestId: key,
});

const world = () => {
  const fake = new FakeWorld();
  fake.add("root");
  return fake;
};

const env = (fake = world()) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

it("encodes every part of the command ids the way upstream does", () => {
  expect(delegateRequestKey("a b", "x/y:z", false)).toBe(
    "command:mcp:a%20b:delegate-task:x%2Fy%3Az",
  );
  expect(delegateRequestKey("a b", "x/y:z", true)).toBe(
    "command:mcp:a%20b:remote-delegate:x%2Fy%3Az",
  );
  expect(scriptRequestKey("run-1", "call~a1")).toBe("run-1/call~a1");
});

it.effect("never lets concurrent reservations exceed the limit", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const first = yield* store.putMode("root", { enabled: true, maxActive: 5, source: "owner" }, 1);
    expect(first.maxActive).toBe(5);
    const { applyMode } = yield* Effect.promise(() => import("./membership.ts"));
    applyMode(first);
    const slots = yield* Effect.forEach(
      Array.from({ length: 40 }, (_, index) => `key-${index}`),
      (key) => reserveSlot(request(key)),
      { concurrency: 40 },
    );
    expect(slots.filter((slot) => slot._tag === "Reserved")).toHaveLength(5);
    expect(slots.filter((slot) => slot._tag === "Full")).toHaveLength(35);
    expect(yield* store.activeCount("root")).toBe(5);
  }).pipe(Effect.provide(env())),
);

it.effect("answers a replayed key with the same reservation, and counts it once", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const a = yield* reserveSlot(request("same"));
    const b = yield* reserveSlot(request("same"));
    expect(a._tag === "Reserved" && b._tag === "Reserved" && a.row.id === b.row.id).toBe(true);
    expect(b._tag === "Reserved" && b.replay).toBe(true);
    expect(yield* store.activeCount("root")).toBe(1);
  }).pipe(Effect.provide(env())),
);

it.effect("holds a linked reservation under a two hour lease", () =>
  Effect.gen(function* () {
    const slot = yield* reserveSlot({
      ...request("remote"),
      kind: "remote_delegate",
      environmentId: "environment:peer",
    });
    if (slot._tag !== "Reserved") throw new Error("expected a reservation");
    const lease = Date.parse(slot.row.leaseUntil!) - Date.parse(slot.row.createdAt);
    expect(lease).toBe(2 * 60 * 60 * 1000);
  }).pipe(Effect.provide(env())),
);

it.effect(
  "binds a stranded reservation that has a receipt and releases an unconfirmed one by its kind",
  () => {
    const fake = world();
    fake.receipts.add("command:mcp:ns:delegate-task:has-receipt");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* reserveSlot(request("command:mcp:ns:delegate-task:has-receipt"));
      yield* reserveSlot({
        ...request("command:mcp:ns:remote-delegate:peer"),
        kind: "remote_delegate",
        environmentId: "environment:peer",
      });
      yield* reserveSlot(request("command:mcp:ns:delegate-task:fresh"));
      yield* reconcile();
      const state = (kind: "local_delegate" | "remote_delegate", key: string) =>
        store.reservationByKey(kind, key).pipe(Effect.map((row) => row?.state));
      expect(yield* state("local_delegate", "command:mcp:ns:delegate-task:has-receipt")).toBe(
        "bound",
      );
      expect(yield* state("remote_delegate", "command:mcp:ns:remote-delegate:peer")).toBe(
        "reserved",
      );
      expect(yield* state("local_delegate", "command:mcp:ns:delegate-task:fresh")).toBe("reserved");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.live("abandons a local reservation without a receipt after two minutes", () => {
  const fake = world();
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-adm-" });
    const filename = path.join(directory, "orchestration.sqlite");
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* reserveSlot(request("command:mcp:ns:delegate-task:old"));
    }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe(
        "UPDATE fork_orch_reservations SET created_at = '2020-01-01T00:00:00.000Z'",
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* reconcile();
      expect(
        (yield* store.reservationByKey("local_delegate", "command:mcp:ns:delegate-task:old"))
          ?.releaseReason,
      ).toBe("abandoned");
    }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped);
});

it.effect("raises and lowers the cancel barrier by token, over a thread and its descendants", () =>
  Effect.sync(() => {
    putMember("kid", { rootThreadId: "root", depth: 1, kind: "subagent", parentThreadId: "lead" });
    putMember("lead", { rootThreadId: "root", depth: 1, kind: "subagent", parentThreadId: "root" });
    raiseBarrier(["lead"], "one");
    expect(barrierOver("kid")).toBe("lead");
    expect(barrierOver("root")).toBeUndefined();
    lowerBarrier(["lead"], "other");
    expect(barrierOver("kid")).toBe("lead");
    lowerBarrier(["lead"], "one");
    expect(barrierOver("kid")).toBeUndefined();
  }),
);

it.effect("admits script attempts of a member against the same ledger and releases them", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const { applyMode } = yield* Effect.promise(() => import("./membership.ts"));
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
    yield* Layer.build(admissionLayer);
    const attempt = (name: string) => ({
      callerThreadId: "root",
      scriptRunId: "run",
      attemptKey: name,
    });
    expect(yield* scriptHooks.admit(attempt("a"))).toEqual({ ok: true });
    const refused = yield* scriptHooks.admit(attempt("b"));
    expect(refused.ok).toBe(false);
    yield* scriptHooks.bind(attempt("a"), "child-run");
    expect((yield* store.reservationByKey("script_attempt", "run/a"))?.childRunId).toBe(
      "child-run",
    );
    yield* scriptHooks.release(attempt("a"), "terminal");
    expect(yield* scriptHooks.admit(attempt("b"))).toEqual({ ok: true });
    expect(
      yield* scriptHooks.admit({ callerThreadId: "stranger", scriptRunId: "run", attemptKey: "z" }),
    ).toEqual({ ok: true });
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("refuses a script attempt while its subtree is being cancelled", () =>
  Effect.gen(function* () {
    yield* Layer.build(admissionLayer);
    raiseBarrier(["root"], "t");
    const verdict = yield* scriptHooks.admit({
      callerThreadId: "root",
      scriptRunId: "run",
      attemptKey: "a",
    });
    lowerBarrier(["root"], "t");
    expect(verdict).toMatchObject({ ok: false });
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);
