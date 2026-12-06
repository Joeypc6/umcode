import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId } from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { delegateRequestKey } from "./admission.ts";
import { planDelegateNamespace } from "./plan.ts";
import { PLAN_LIMITS, PlanView, PlanViewId } from "./planWire.ts";
import {
  KNOWN_VERSION,
  layerFile,
  layerFromSql,
  layerMemory,
  OrchStore,
  OrchStoreError,
} from "./store.ts";

const SHA_A = "a".repeat(40);
const SHA_B = "b".repeat(40);
const SHA_C = "c".repeat(40);
const HASH_A = "1".repeat(64);
const HASH_B = "2".repeat(64);
const decodePlanView = Schema.decodeEffect(PlanView);

const tempFile = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-plan-store-" });
  return path.join(directory, "orchestration.sqlite");
});

const withRawFile = <A, E>(
  body: (
    filename: string,
    store: OrchStore["Service"],
    db: NodeSqlite.DatabaseSync,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    return yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const db = yield* Effect.acquireRelease(
        Effect.sync(() => {
          const handle = new NodeSqlite.DatabaseSync(filename);
          handle.exec("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON;");
          return handle;
        }),
        (handle) => Effect.sync(() => handle.close()),
      );
      return yield* body(filename, store, db);
    }).pipe(Effect.provide(layerFile(filename)));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped);

const expectSqlFailure = (db: NodeSqlite.DatabaseSync, statement: string, fragment: string) => {
  let caught: unknown;
  try {
    db.exec(statement);
  } catch (error) {
    caught = error;
  }
  expect(caught).toBeDefined();
  expect(String(caught)).toContain(fragment);
};

const downgradeFileToV4 = (filename: string) => {
  const db = new NodeSqlite.DatabaseSync(filename);
  try {
    db.exec("PRAGMA foreign_keys = OFF;");
    for (const statement of [
      "ALTER TABLE fork_orch_roles DROP COLUMN can_delegate",
      "ALTER TABLE fork_orch_modes DROP COLUMN unassigned_can_delegate",
      "DROP TABLE fork_orch_promotions",
      "ALTER TABLE fork_orch_members DROP COLUMN review_subject",
      "ALTER TABLE fork_orch_reservations DROP COLUMN review_subject",
      "DROP TABLE fork_orch_role_guidelines",
      "DROP TABLE fork_orch_questions",
      "DROP TABLE fork_orch_plan_findings",
      "DROP TABLE fork_orch_plan_decisions",
      "DROP TABLE fork_orch_plan_edges",
      "DROP TABLE fork_orch_plan_nodes",
      "DROP TABLE fork_orch_plan_stamps",
      "DROP TABLE fork_orch_plans",
      "DROP TABLE fork_orch_outbox",
      `CREATE TABLE fork_orch_outbox (
        command_id    TEXT PRIMARY KEY,
        message_id    TEXT NOT NULL,
        thread_id     TEXT NOT NULL,
        kind          TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat')),
        dedupe_key    TEXT NOT NULL UNIQUE,
        subject_id    TEXT,
        from_revision INTEGER,
        title         TEXT,
        text          TEXT NOT NULL,
        created_by    TEXT NOT NULL CHECK (created_by IN ('user','agent')),
        state         TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
        delivery      TEXT CHECK (delivery IN ('started','queued','steered','restarted')),
        last_error    TEXT,
        attempts      INTEGER NOT NULL DEFAULT 0,
        next_at       TEXT NOT NULL,
        created_at    TEXT NOT NULL,
        updated_at    TEXT NOT NULL,
        binding_revision INTEGER,
        CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
      `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
      `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
      "PRAGMA user_version = 4",
    ]) {
      db.exec(statement);
    }
  } finally {
    db.close();
  }
};

it.effect(
  "migrates v4 to v5 preserving all 7 outbox kinds, 18 columns, 3 verbatim indexes, CHECKs, and FK integrity",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
      downgradeFileToV4(filename);

      const v4Db = new NodeSqlite.DatabaseSync(filename);
      const v4IndexSql = new Map<string, string>();
      const v4Rows = [
        [
          "cmd-unpark",
          "msg-unpark",
          "root",
          "unpark",
          "unpark:root:todo-1:2",
          "todo-1",
          2,
          "Unpark title",
          "unpark body",
          "user",
          "pending",
          null,
          null,
          0,
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:00:00.000Z",
          null,
        ],
        [
          "cmd-bubble",
          "msg-bubble",
          "root",
          "bubble_up",
          "bubble:1",
          null,
          null,
          null,
          "bubble body",
          "agent",
          "sent",
          "queued",
          null,
          1,
          "2026-01-01T00:01:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:01:00.000Z",
          null,
        ],
        [
          "cmd-quiet",
          "msg-quiet",
          "root",
          "quiet",
          "quiet:1",
          "child-1",
          null,
          null,
          "quiet body",
          "agent",
          "abandoned",
          null,
          "thread gone",
          2,
          "2026-01-01T00:02:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:02:00.000Z",
          null,
        ],
        [
          "cmd-silent",
          "msg-silent",
          "root",
          "silent_exit",
          "silent:1",
          "child-2",
          1,
          "Silent",
          "silent body",
          "agent",
          "sent",
          "started",
          null,
          1,
          "2026-01-01T00:03:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:03:00.000Z",
          null,
        ],
        [
          "cmd-cancel",
          "msg-cancel",
          "root",
          "ancestor_cancel",
          "cancel:1",
          null,
          null,
          null,
          "cancel body",
          "agent",
          "sent",
          "steered",
          null,
          1,
          "2026-01-01T00:04:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:04:00.000Z",
          null,
        ],
        [
          "cmd-failover",
          "msg-failover",
          "root",
          "failover",
          "failover:1",
          "task-1",
          null,
          null,
          "failover body",
          "agent",
          "sent",
          "restarted",
          "retry ok",
          3,
          "2026-01-01T00:05:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:05:00.000Z",
          null,
        ],
        [
          "cmd-achat",
          "msg-achat",
          "root",
          "achat",
          "achat:@umcode/main:b1",
          "reply_affinity",
          null,
          null,
          "achat body",
          "agent",
          "pending",
          null,
          null,
          0,
          "2026-01-01T00:06:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:06:00.000Z",
          4,
        ],
      ] as const;

      const insert = v4Db.prepare(`INSERT INTO fork_orch_outbox (
        command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
        created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
      for (const row of v4Rows) insert.run(...row);

      const expectedBefore = v4Db
        .prepare("SELECT * FROM fork_orch_outbox ORDER BY command_id")
        .all();
      for (const idx of v4Db
        .prepare(
          `SELECT name, sql FROM sqlite_schema WHERE type = 'index' AND name IN (
            'fork_orch_outbox_pending', 'fork_orch_outbox_unpark', 'fork_orch_outbox_achat_pending'
          )`,
        )
        .all() as Array<{ name: string; sql: string }>) {
        v4IndexSql.set(idx.name, idx.sql);
      }
      v4Db.close();

      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));

      const v5Db = new NodeSqlite.DatabaseSync(filename);
      try {
        expect(
          (v5Db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
        ).toBe(KNOWN_VERSION);

        const actualAfter = v5Db
          .prepare("SELECT * FROM fork_orch_outbox ORDER BY command_id")
          .all();
        expect(actualAfter).toEqual(expectedBefore);
        expect(Object.keys(actualAfter[0] as Record<string, unknown>)).toHaveLength(18);

        for (const [name, expectedSql] of v4IndexSql) {
          const actual = v5Db
            .prepare("SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = ?")
            .get(name) as { sql: string } | undefined;
          expect(actual?.sql).toBe(expectedSql);
        }

        const planIndex = v5Db
          .prepare(
            "SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = 'fork_orch_outbox_plan_pending'",
          )
          .get() as { sql: string } | undefined;
        expect(planIndex?.sql).toContain("kind = 'plan_decision'");

        expectSqlFailure(
          v5Db,
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('bad-unpark', 'm', 'root', 'unpark', 'd-bad-unpark', 'todo-2', 1, 'body', 'user', 'pending', 'x', 'x', 'x')`,
          "CHECK constraint failed",
        );

        expectSqlFailure(
          v5Db,
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('dup-key', 'm', 'root', 'quiet', 'quiet:1', 'body', 'agent', 'pending', 'x', 'x', 'x')`,
          "UNIQUE constraint failed",
        );

        expectSqlFailure(
          v5Db,
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('bad-pd', 'm', 'root', 'plan_decision', 'pd:bad', 'body', 'user', 'pending', 'x', 'x', 'x')`,
          "CHECK constraint failed",
        );

        v5Db.exec(
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('ok-pd', 'm', 'root', 'plan_decision', 'plan_decision:plan_1:D1:2:root', 'plan_1/D1', 2, 'answered', 'user', 'pending', 'x', 'x', 'x')`,
        );

        expect(v5Db.prepare("PRAGMA foreign_key_check").all()).toEqual([]);
      } finally {
        v5Db.close();
      }
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("rolls back v4 to v5 migration cleanly on failure and refuses a newer database", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    downgradeFileToV4(filename);

    const db = new NodeSqlite.DatabaseSync(filename);
    db.exec(
      `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
        VALUES ('keep-me', 'm', 'root', 'quiet', 'quiet:keep', 'body', 'agent', 'pending', 'x', 'x', 'x')`,
    );
    db.exec("CREATE TABLE fork_orch_plans (dummy TEXT)");
    db.close();

    const failed = yield* Effect.asVoid(OrchStore).pipe(
      Effect.provide(layerFile(filename)),
      Effect.result,
    );
    expect(failed._tag).toBe("Failure");

    const check = new NodeSqlite.DatabaseSync(filename);
    try {
      expect(
        (check.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
      ).toBe(4);
      const row = check
        .prepare("SELECT command_id FROM fork_orch_outbox WHERE command_id = 'keep-me'")
        .get() as { command_id: string } | undefined;
      expect(row?.command_id).toBe("keep-me");
      check.exec(`PRAGMA user_version = ${KNOWN_VERSION + 1}`);
    } finally {
      check.close();
    }

    const v6Err = yield* Effect.asVoid(OrchStore).pipe(
      Effect.provide(layerFile(filename)),
      Effect.flip,
    );
    expect(v6Err).toBeInstanceOf(OrchStoreError);
    expect(v6Err.message).toContain("newer build");
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "enforces open-time foreign_keys and recursive_triggers pragmas and single-connection layerFile",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const [fk] = yield* sql.unsafe<{ readonly foreign_keys: number }>("PRAGMA foreign_keys");
        const [rt] = yield* sql.unsafe<{ readonly recursive_triggers: number }>(
          "PRAGMA recursive_triggers",
        );
        expect(fk?.foreign_keys).toBe(1);
        expect(rt?.recursive_triggers).toBe(1);
      }).pipe(
        Effect.provide(Layer.provideMerge(layerFromSql(), NodeSqliteClient.layer({ filename }))),
      );

      const makeFakeSql = (fkValue: number, rtValue: number) =>
        Layer.succeed(SqlClient.SqlClient, {
          unsafe: (query: string) => {
            if (query === "PRAGMA foreign_keys") return Effect.succeed([{ foreign_keys: fkValue }]);
            if (query === "PRAGMA recursive_triggers") {
              return Effect.succeed([{ recursive_triggers: rtValue }]);
            }
            return Effect.succeed([]);
          },
          withTransaction: <A, E, R>(eff: Effect.Effect<A, E, R>) => eff,
        } as unknown as SqlClient.SqlClient);

      const fkOff = yield* Effect.asVoid(OrchStore).pipe(
        Effect.provide(layerFromSql().pipe(Layer.provide(makeFakeSql(0, 1)))),
        Effect.flip,
      );
      expect(fkOff).toBeInstanceOf(OrchStoreError);
      expect(fkOff.message).toContain("without foreign_keys/recursive_triggers");

      const rtOff = yield* Effect.asVoid(OrchStore).pipe(
        Effect.provide(layerFromSql().pipe(Layer.provide(makeFakeSql(1, 0)))),
        Effect.flip,
      );
      expect(rtOff).toBeInstanceOf(OrchStoreError);
      expect(rtOff.message).toContain("without foreign_keys/recursive_triggers");

      const fileSystem = yield* FileSystem.FileSystem;
      const storeSource = yield* fileSystem.readFileString(
        new URL("./store.ts", import.meta.url).pathname,
      );
      expect(storeSource).toContain("NodeSqliteClient.layer({ filename })");
      expect(storeSource).not.toContain("readerWorker");
      expect(storeSource).not.toContain("writerWorker");
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "enforces plan triggers T-P1 through T-P5 and archived child triggers T-C1 through T-C4",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root-dead", { enabled: true, source: "owner" }, null);
        yield* store.transaction(store.deleteRoot("root-dead", "2026-01-01T00:00:00.000Z"));
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at)
          VALUES ('plan_dead', 'root-dead', 'Dead', 'active', 1, 'root-dead', 'x', 'x')`,
          "T-P1",
        );

        yield* store.putMode("root-live", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_1",
          rootThreadId: "root-live",
          title: "Plan 1",
          createdBy: "root-live",
          nodes: [
            { nodeId: "n1", title: "Node 1", kind: "lane", ownedFiles: ["src/a.ts"] },
            { nodeId: "n2", title: "Node 2", kind: "lane", ownedFiles: ["src/b.ts"] },
          ],
          edges: [{ nodeId: "n2", dependsOn: "n1" }],
        });

        expectSqlFailure(db, `DELETE FROM fork_orch_plans WHERE plan_id = 'plan_1'`, "T-P2");

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET plan_id = 'plan_renamed' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET root_thread_id = 'other' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET created_by = 'someone' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET created_at = '2099-01-01T00:00:00.000Z' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        db.exec(`UPDATE fork_orch_plans SET title = 'Plan 1 Renamed' WHERE plan_id = 'plan_1'`);

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'root_deleted', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );

        yield* store.plans.claimNode("plan_1", "n1", {
          launchAttemptId: "la_1",
          dispatchCommandId: "cmd-1",
          clientRequestAlias: null,
          claimRootHead: SHA_A,
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'agent_replace', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'owner_archive', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );
        yield* store.plans.transitionNodeToPending("plan_1", "n1");

        const finding = yield* store.plans.addFinding("plan_1", {
          source: "review",
          severity: "P1",
          summary: "Open finding",
          nodeId: "n1",
          createdBy: "root-live",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'agent_replace', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );

        const { decision } = yield* store.plans.addDecision("plan_1", {
          nodeId: "d-gate",
          title: "Decision",
          question: "Proceed?",
          createdBy: "root-live",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'agent_replace', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );

        const archived = yield* store.plans.archive("plan_1", "owner_archive");
        expect(archived?.state).toBe("archived");

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'active', archive_reason = NULL, archived_at = NULL WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET archive_reason = 'agent_replace' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET archived_at = '2099-01-01T00:00:00.000Z' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET updated_at = '2099-01-01T00:00:00.000Z' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET title = 'Mutated' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
          VALUES ('plan_1', 'n3', 'N3', 'lane', 'pending', 3, 1, 'x', 'x')`,
          "T-C1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_nodes SET title = 'Edited' WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C1",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C1",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_1', 'n1', 'n2')`,
          "T-C2",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_edges SET depends_on = 'n1' WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C2",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C2",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_1', 'F9', 'review', 'P2', 'Late', 'open', 'root-live', 1, 'x', 'x')`,
          "T-C3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET note = 'edited' WHERE plan_id = 'plan_1' AND finding_id = '${finding.findingId}'`,
          "T-C3",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_findings WHERE plan_id = 'plan_1' AND finding_id = '${finding.findingId}'`,
          "T-C3",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_1', 'D9', 'n2', 'Q', 'pending', 'root-live', 1, 'x', 'x')`,
          "T-C4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET updated_at = 'y' WHERE plan_id = 'plan_1' AND decision_id = '${decision.decisionId}'`,
          "T-C4",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_decisions WHERE plan_id = 'plan_1' AND decision_id = '${decision.decisionId}'`,
          "T-C4",
        );

        yield* store.plans.init({
          planId: "plan_2",
          rootThreadId: "root-live",
          title: "Clean Plan",
          createdBy: "root-live",
          nodes: [{ nodeId: "a", title: "A", kind: "review" }],
        });
        const replaced = yield* store.plans.replace({
          planId: "plan_3",
          rootThreadId: "root-live",
          title: "Replacement",
          createdBy: "root-live",
        });
        expect(replaced.archivedPlanId).toBe("plan_2");
        expect((yield* store.plans.get("plan_2"))?.archiveReason).toBe("agent_replace");
      }),
    ),
);

it.effect("enforces node triggers T-N1 through T-N11 including all 5 T-N7 binding fields", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_n",
        rootThreadId: "root",
        title: "Nodes",
        createdBy: "root",
        nodes: [
          { nodeId: "file-node", title: "File Node", kind: "lane", ownedFiles: ["src/a.ts"] },
          { nodeId: "rev-node", title: "Review Node", kind: "review" },
          { nodeId: "done-node", title: "Done Node", kind: "review" },
          { nodeId: "del-node", title: "Delete Node", kind: "lane", ownedFiles: ["src/d.ts"] },
        ],
      });

      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET kind = 'build' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N1",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET node_id = 'renamed' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N1",
      );

      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'bad-done', 'Bad', 'review', 'done', 9, 1, 'x', 'x')`,
        "T-N2",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, dispatch_epoch, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'bad-ep', 'Bad', 'review', 'pending', 1, 9, 1, 'x', 'x')`,
        "T-N2",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, thread_id, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'bad-th', 'Bad', 'review', 'pending', 't1', 9, 1, 'x', 'x')`,
        "T-N2",
      );

      const f1 = yield* store.plans.addFinding("plan_n", {
        source: "review",
        severity: "P0",
        summary: "Blocking finding",
        nodeId: "rev-node",
        createdBy: "root",
      });
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'rev-node'`,
        "T-N3",
      );

      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'rev-node'`,
        "T-N10",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'rev-node', 'Convert', 'decision', 'pending', 1, 1, 'x', 'x')`,
        "T-N11",
      );

      yield* store.plans.updateFinding("plan_n", f1.findingId, {
        status: "verified_closed",
        note: "fixed",
        closedBy: "root",
      });
      yield* store.plans.transitionNodeStatus("plan_n", "rev-node", { status: "done" });
      expect((yield* store.plans.getNode("plan_n", "rev-node"))?.status).toBe("done");

      yield* store.plans.transitionNodeStatus("plan_n", "done-node", { status: "done" });
      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'done-node'`,
        "T-N6",
      );

      const { decision } = yield* store.plans.addDecision("plan_n", {
        nodeId: "dec-1",
        title: "Dec 1",
        question: "Approve?",
        createdBy: "root",
      });
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'dec-1'`,
        "T-N4",
      );
      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'dec-1'`,
        "T-N5",
      );
      yield* store.plans.resolveDecision("plan_n", decision.decisionId, {
        answer: "Yes",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      expect((yield* store.plans.getNode("plan_n", "dec-1"))?.status).toBe("done");

      yield* store.plans.claimNode("plan_n", "file-node", {
        launchAttemptId: "la_1",
        dispatchCommandId: "cmd-1",
        clientRequestAlias: "alias-1",
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution("plan_n", "file-node", {
        launchAttemptId: "la_1",
        threadId: "t-file",
        taskId: "task-file",
        worktreePath: "/wt/lane-1",
        baseCommitSha: SHA_A,
        baseSource: "manual",
      });

      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N6",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'blocked' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N9",
      );

      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );

      const { stamp: stamp1 } = yield* store.plans.appendStamp("plan_n", "file-node", {
        launchAttemptId: "la_1",
        worktreePath: "/wt/lane-1",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });

      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_C}', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', worktree_path = '/wt/other', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', base_commit_sha = '${SHA_C}', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', launch_attempt_id = 'la_other', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );

      yield* store.plans.updatePolicy("plan_n", { rules: [], builtins: ["no_multiline_comments"] });
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );

      const { stamp: stamp2 } = yield* store.plans.appendStamp("plan_n", "file-node", {
        launchAttemptId: "la_1",
        worktreePath: "/wt/lane-1",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_B,
        policyRevision: 2,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });
      const doneNode = yield* store.plans.attachStampToNode(
        "plan_n",
        "file-node",
        stamp2.stampId,
        SHA_B,
        true,
      );
      expect(doneNode?.status).toBe("done");

      for (const colUpdate of [
        `stamp_id = ${stamp1.stampId}`,
        `verified_head_sha = '${SHA_C}'`,
        `base_commit_sha = '${SHA_C}'`,
        `base_source = 'prepared'`,
        `launch_attempt_id = 'la_2'`,
        `thread_id = 't-other'`,
        `worktree_path = '/wt/other'`,
        `owned_json = '["src/x.ts"]'`,
        `produces_json = '["IfaceA"]'`,
        `consumes_json = '["IfaceB"]'`,
      ]) {
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_nodes SET ${colUpdate} WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
          "T-N8",
        );
      }
      db.exec(
        `UPDATE fork_orch_plan_nodes SET notes = 'note allowed on done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
      );

      expect(yield* store.plans.removeNode("plan_n", "del-node")).toBe(true);
    }),
  ),
);

it.effect(
  "enforces edge, finding, decision, and stamp triggers (T-E1..4, T-F1..8, T-D1..6, T-S1..2)",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_e",
          rootThreadId: "root",
          title: "All Triggers",
          createdBy: "root",
          nodes: [
            { nodeId: "pre", title: "Prereq", kind: "review" },
            { nodeId: "extra", title: "Extra", kind: "review" },
            { nodeId: "work", title: "Work", kind: "lane", ownedFiles: ["src/w.ts"] },
            { nodeId: "gated", title: "Gated", kind: "lane", ownedFiles: ["src/g.ts"] },
          ],
        });

        const { decision } = yield* store.plans.addDecision("plan_e", {
          nodeId: "dec",
          title: "Decision",
          question: "Defer?",
          dependsOn: ["pre"],
          gates: ["gated"],
          createdBy: "root",
        });

        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_e' AND node_id = 'gated' AND depends_on = 'dec'`,
          "T-E1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_edges SET depends_on = 'pre' WHERE plan_id = 'plan_e' AND node_id = 'gated'`,
          "T-E2",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_e', 'dec', 'extra')`,
          "T-E4",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_e' AND node_id = 'dec' AND depends_on = 'pre'`,
          "T-E4",
        );

        yield* store.plans.claimNode("plan_e", "work", {
          launchAttemptId: "la_w1",
          dispatchCommandId: "cmd-w1",
          clientRequestAlias: null,
          claimRootHead: SHA_A,
        });
        yield* store.plans.bindNodeExecution("plan_e", "work", {
          launchAttemptId: "la_w1",
          threadId: "t-w1",
          taskId: "task-w1",
          worktreePath: "/wt/w1",
          baseCommitSha: SHA_A,
          baseSource: "manual",
        });
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_e', 'work', 'pre')`,
          "T-E3",
        );
        yield* store.plans.addEdge("plan_e", "extra", "pre");
        yield* store.plans.transitionNodeStatus("plan_e", "extra", { status: "done" });
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_e' AND node_id = 'extra' AND depends_on = 'pre'`,
          "T-E3",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'F99', 'review', 'P1', 'On dec', 'dec', 'assigned', 'root', 1, 'x', 'x')`,
          "T-F8",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, note, created_by, closed_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'F98', 'review', 'P1', 'Closed init', NULL, 'verified_closed', 'n', 'root', 'root', 1, 'x', 'x')`,
          "T-F2",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'F97', 'review', 'P1', 'On done', 'extra', 'assigned', 'root', 1, 'x', 'x')`,
          "T-F3",
        );

        const finding = yield* store.plans.addFinding("plan_e", {
          source: "review",
          severity: "P1",
          summary: "Real finding",
          nodeId: "work",
          createdBy: "root",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET created_by = 'hacker' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET node_id = 'dec' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F8",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET node_id = 'extra' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET node_id = NULL, status = 'open' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET status = 'owner_deferred', deferred_by = '${decision.decisionId}' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F5",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_findings WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F7",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'D99', 'work', 'Bad', 'pending', 'root', 1, 'x', 'x')`,
          "T-D4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET question = 'Altered' WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D1",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_decisions WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET status = 'resolved', answer = 'Yes', resolved_by = 'owner', resolved_at = 'x'
          WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D6",
        );

        yield* store.plans.transitionNodeStatus("plan_e", "pre", { status: "done" });
        yield* store.plans.resolveDecision("plan_e", decision.decisionId, {
          answer: "Defer F1",
          optionId: null,
          deferredFindingIds: [finding.findingId],
          resolvedBy: "owner",
        });

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET answer = 'Changed' WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D2",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET summary = 'Mutated' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F6",
        );
        db.exec(
          `UPDATE fork_orch_plan_findings SET note = 'context ok' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET status = 'pending', answer = NULL, option_id = NULL, deferred_json = '[]', resolved_by = NULL, resolved_at = NULL
          WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D3",
        );

        const reopened = yield* store.plans.reopenDecision("plan_e", decision.decisionId);
        expect(reopened?.decision.status).toBe("pending");
        expect(reopened?.reopenedFindingIds).toEqual([finding.findingId]);
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_e', 'dec', 'extra')`,
          "T-E4",
        );

        const { stamp } = yield* store.plans.appendStamp("plan_e", "work", {
          launchAttemptId: "la_w1",
          worktreePath: "/wt/w1",
          baseCommitSha: SHA_A,
          verifiedHeadSha: SHA_B,
          diffHash: HASH_A,
          policyRevision: 1,
          changedCount: 1,
          statsJson: "{}",
          verifiedBy: "root",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_stamps SET changed_count = 2 WHERE plan_id = 'plan_e' AND node_id = 'work' AND stamp_id = ${stamp.stampId}`,
          "T-S1",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_stamps WHERE plan_id = 'plan_e' AND node_id = 'work' AND stamp_id = ${stamp.stampId}`,
          "T-S1",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_stamps (plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha, verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at)
          VALUES ('plan_e', 'work', 2, 'la_wrong', '/wt/w1', '${SHA_A}', '${SHA_C}', '${HASH_B}', 1, 1, '{}', 'root', 'x')`,
          "T-S2",
        );

        yield* store.transaction(store.deleteRoot("root", "2026-01-02T00:00:00.000Z"));
        expect((yield* store.plans.get("plan_e"))?.state).toBe("archived");
        expect((yield* store.plans.getNode("plan_e", "work"))?.status).toBe("running");
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_stamps (plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha, verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at)
          VALUES ('plan_e', 'work', 3, 'la_w1', '/wt/w1', '${SHA_A}', '${SHA_C}', '${HASH_B}', 1, 1, '{}', 'root', 'x')`,
          "T-S2",
        );
      }),
    ),
);

it.effect(
  "blocks INSERT OR REPLACE on all 6 protected tables via delete triggers (recursive_triggers=ON), with OFF control proving bypass and T-N11 BEFORE INSERT guard",
  () =>
    withRawFile((filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.putMode("root2", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_empty",
          rootThreadId: "root2",
          title: "Unreferenced Plan",
          createdBy: "root2",
        });
        yield* store.plans.init({
          planId: "plan_r",
          rootThreadId: "root",
          title: "Replace Guard",
          createdBy: "root",
          nodes: [
            {
              nodeId: "work-p",
              title: "Pending With Finding",
              kind: "lane",
              ownedFiles: ["src/p.ts"],
            },
            { nodeId: "work-run", title: "Running Node", kind: "lane", ownedFiles: ["src/r.ts"] },
            { nodeId: "gated-n", title: "Gated Node", kind: "lane", ownedFiles: ["src/g.ts"] },
          ],
        });
        const finding = yield* store.plans.addFinding("plan_r", {
          source: "review",
          severity: "P1",
          summary: "Pinned finding",
          nodeId: "work-p",
          createdBy: "root",
        });
        const { decision } = yield* store.plans.addDecision("plan_r", {
          nodeId: "dec-r",
          title: "Decision R",
          question: "Gate?",
          gates: ["gated-n"],
          createdBy: "root",
        });
        yield* store.plans.claimNode("plan_r", "work-run", {
          launchAttemptId: "la_r1",
          dispatchCommandId: "cmd-r1",
          clientRequestAlias: null,
          claimRootHead: SHA_A,
        });
        yield* store.plans.bindNodeExecution("plan_r", "work-run", {
          launchAttemptId: "la_r1",
          threadId: "t-r1",
          taskId: "task-r1",
          worktreePath: "/wt/r1",
          baseCommitSha: SHA_A,
          baseSource: "manual",
        });
        const { stamp } = yield* store.plans.appendStamp("plan_r", "work-run", {
          launchAttemptId: "la_r1",
          worktreePath: "/wt/r1",
          baseCommitSha: SHA_A,
          verifiedHeadSha: SHA_B,
          diffHash: HASH_A,
          policyRevision: 1,
          changedCount: 1,
          statsJson: "{}",
          verifiedBy: "root",
        });

        const replacePlanSql = `INSERT OR REPLACE INTO fork_orch_plans (
          plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at
        ) VALUES ('plan_empty', 'root2', 'Replaced Plan', 'active', 2, 'root2', 'x', 'x')`;
        const replaceSameKindNodeSql = `INSERT OR REPLACE INTO fork_orch_plan_nodes (
          plan_id, node_id, title, kind, status, owned_json, sort_key, revision, created_at, updated_at
        ) VALUES ('plan_r', 'work-p', 'Replaced Work', 'lane', 'pending', '["src/p.ts"]', 0, 2, 'x', 'x')`;
        const replaceDecisionKindNodeSql = `INSERT OR REPLACE INTO fork_orch_plan_nodes (
          plan_id, node_id, title, kind, status, owned_json, sort_key, revision, created_at, updated_at
        ) VALUES ('plan_r', 'work-p', 'Converted To Decision', 'decision', 'pending', '[]', 0, 2, 'x', 'x')`;
        const replaceEdgeSql = `INSERT OR REPLACE INTO fork_orch_plan_edges (plan_id, node_id, depends_on)
          VALUES ('plan_r', 'gated-n', 'dec-r')`;
        const replaceFindingSql = `INSERT OR REPLACE INTO fork_orch_plan_findings (
          plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at
        ) VALUES ('plan_r', '${finding.findingId}', 'review', 'info', 'Downgraded', 'work-p', 'open', 'root', 2, 'x', 'x')`;
        const replaceDecisionSql = `INSERT OR REPLACE INTO fork_orch_plan_decisions (
          plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at
        ) VALUES ('plan_r', '${decision.decisionId}', 'dec-r', 'Replaced Q', 'pending', 'root', 2, 'x', 'x')`;
        const replaceStampSql = `INSERT OR REPLACE INTO fork_orch_plan_stamps (
          plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha,
          verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at
        ) VALUES ('plan_r', 'work-run', ${stamp.stampId}, 'la_r1', '/wt/r1', '${SHA_A}', '${SHA_B}', '${HASH_B}', 1, 99, '{}', 'root', 'x')`;

        expectSqlFailure(db, replacePlanSql, "T-P2");
        expectSqlFailure(db, replaceSameKindNodeSql, "T-N10");
        expectSqlFailure(db, replaceDecisionKindNodeSql, "T-N11");
        expectSqlFailure(db, replaceEdgeSql, "T-E1");
        expectSqlFailure(db, replaceFindingSql, "T-F7");
        expectSqlFailure(db, replaceDecisionSql, "T-D5");
        expectSqlFailure(db, replaceStampSql, "T-S1");

        const rawOff = new NodeSqlite.DatabaseSync(filename);
        try {
          rawOff.exec("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = OFF;");
          expectSqlFailure(rawOff, replaceDecisionKindNodeSql, "T-N11");

          rawOff.exec("BEGIN");
          rawOff.exec(replacePlanSql);
          rawOff.exec(replaceSameKindNodeSql);
          rawOff.exec(replaceEdgeSql);
          rawOff.exec(replaceFindingSql);
          rawOff.exec(replaceDecisionSql);
          rawOff.exec(replaceStampSql);
          expect(
            (
              rawOff
                .prepare(
                  "SELECT title FROM fork_orch_plan_nodes WHERE plan_id = 'plan_r' AND node_id = 'work-p'",
                )
                .get() as { title: string }
            ).title,
          ).toBe("Replaced Work");
          rawOff.exec("ROLLBACK");
        } finally {
          rawOff.close();
        }
      }),
    ),
);

it.effect("enforces composite cross-plan FKs and at most one active plan per root", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root-a", { enabled: true, source: "owner" }, null);
      yield* store.putMode("root-b", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_a",
        rootThreadId: "root-a",
        title: "Plan A",
        createdBy: "root-a",
        nodes: [{ nodeId: "a1", title: "A1", kind: "lane" }],
      });
      yield* store.plans.init({
        planId: "plan_b",
        rootThreadId: "root-b",
        title: "Plan B",
        createdBy: "root-b",
        nodes: [{ nodeId: "b1", title: "B1", kind: "lane" }],
      });

      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at)
          VALUES ('plan_a2', 'root-a', 'Second Active', 'active', 1, 'root-a', 'x', 'x')`,
        "UNIQUE constraint failed",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_a', 'a1', 'b1')`,
        "FOREIGN KEY constraint failed",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_a', 'F1', 'review', 'P1', 'Cross plan', 'b1', 'assigned', 'root-a', 1, 'x', 'x')`,
        "FOREIGN KEY constraint failed",
      );
    }),
  ),
);

it.effect(
  "applies full pending reset across running/failed/blocked/done transitions and projects bounded PlanView with truncation flags",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.upsertMember({
        threadId: "t-ended",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      yield* store.markEnded("t-ended", "2026-01-01T00:05:00.000Z");

      yield* store.plans.init({
        planId: "plan_full",
        rootThreadId: "root",
        title: "Full Lifecycle",
        createdBy: "root",
        nodes: [
          { nodeId: "n-cycle", title: "Cycle Node", kind: "lane", ownedFiles: ["src/c.ts"] },
          {
            nodeId: "n-view",
            title: "View Node",
            kind: "lane",
            ownedFiles: ["src/v.ts"],
            notes: `${"a".repeat(PLAN_LIMITS.maxNodeNotesView - 1)}😀tail`,
          },
        ],
      });

      yield* store.plans.claimNode("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        dispatchCommandId: "cmd-1",
        clientRequestAlias: "alias-1",
        claimRootHead: SHA_A,
      });
      const epochBumped = yield* store.plans.bumpNodeDispatchEpoch("plan_full", "n-cycle", "la_1");
      expect(epochBumped?.dispatchEpoch).toBe(2);

      yield* store.plans.bindNodeExecution("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        expectedEpoch: 2,
        threadId: "t-ended",
        taskId: "task-1",
      });
      const unknownPin = yield* store.plans.pinNodeBase("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        worktreePath: "/wt/cycle",
        baseCommitSha: null,
        baseSource: "unknown",
      });
      expect(unknownPin?.baseSource).toBe("unknown");
      const manualPin = yield* store.plans.pinNodeBase("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        baseCommitSha: SHA_A,
        baseSource: "manual",
        allowOverwriteUnknown: true,
      });
      expect(manualPin?.baseSource).toBe("manual");
      expect(
        yield* store.plans.pinNodeBase("plan_full", "n-cycle", {
          launchAttemptId: "la_1",
          baseCommitSha: SHA_B,
          baseSource: "manual",
          allowOverwriteUnknown: true,
        }),
      ).toBeNull();

      yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "failed",
        notes: "timed out",
      });
      yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "blocked",
        notes: "waiting on fix",
      });
      const afterBlockedReset = yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "pending",
      });
      expect(afterBlockedReset).toMatchObject({
        status: "pending",
        launchAttemptId: null,
        claimedAt: null,
        dispatchCommandId: null,
        clientRequestAlias: null,
        claimRootHead: null,
        threadId: null,
        taskId: null,
        worktreePath: null,
        baseCommitSha: null,
        baseSource: null,
        stampId: null,
        verifiedHeadSha: null,
        startedAt: null,
        finishedAt: null,
        launchCount: 1,
        dispatchEpoch: 2,
      });

      yield* store.plans.claimNode("plan_full", "n-cycle", {
        launchAttemptId: "la_2",
        dispatchCommandId: "cmd-2",
        clientRequestAlias: "alias-2",
        claimRootHead: SHA_A,
        threadId: "t-ended",
        taskId: "task-2",
        worktreePath: "/wt/cycle2",
        baseCommitSha: SHA_A,
        baseSource: "manual",
      });
      const { stamp, inserted } = yield* store.plans.appendStamp("plan_full", "n-cycle", {
        launchAttemptId: "la_2",
        worktreePath: "/wt/cycle2",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });
      expect(inserted).toBe(true);
      const idempotent = yield* store.plans.appendStamp("plan_full", "n-cycle", {
        launchAttemptId: "la_2",
        worktreePath: "/wt/cycle2",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });
      expect(idempotent.inserted).toBe(false);
      expect(idempotent.stamp.stampId).toBe(stamp.stampId);

      yield* store.plans.attachStampToNode("plan_full", "n-cycle", stamp.stampId, SHA_B, true);
      const afterDoneReset = yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "pending",
      });
      expect(afterDoneReset).toMatchObject({
        status: "pending",
        stampId: null,
        verifiedHeadSha: null,
        launchAttemptId: null,
        worktreePath: null,
        baseCommitSha: null,
        baseSource: null,
        launchCount: 2,
        dispatchEpoch: 3,
      });

      yield* store.plans.claimNode("plan_full", "n-view", {
        launchAttemptId: "la_v1",
        dispatchCommandId: "cmd-v1",
        clientRequestAlias: null,
        claimRootHead: SHA_A,
        threadId: "t-ended",
        taskId: "task-v1",
      });

      yield* store.plans.addFinding("plan_full", {
        source: "review",
        severity: "P0",
        summary: "Truncated note finding",
        nodeId: "n-cycle",
        note: "n".repeat(PLAN_LIMITS.maxFindingNoteView + 25),
        createdBy: "root",
      });
      yield* store.plans.addDecision("plan_full", {
        nodeId: "dec-pending",
        title: "Pending Decision",
        question: "Waiting on n-cycle?",
        dependsOn: ["n-cycle"],
        createdBy: "root",
      });
      const { decision: d2 } = yield* store.plans.addDecision("plan_full", {
        nodeId: "dec-resolved",
        title: "Resolved Decision",
        question: "Ship?",
        createdBy: "root",
      });
      yield* store.plans.resolveDecision("plan_full", d2.decisionId, {
        answer: "x".repeat(PLAN_LIMITS.maxDecisionAnswerView + 50),
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });

      const holds = yield* store.plans.listPendingDecisionHolds("root");
      expect(holds).toHaveLength(1);
      expect(holds[0]).toMatchObject({
        decisionId: "D1",
        prerequisitesPending: 1,
      });

      const view = yield* store.plans.getPlanView("root");
      yield* decodePlanView(view);

      const viewNode = view.nodes.find((n) => n.nodeId === "n-view");
      expect(viewNode?.notesTruncated).toBe(true);
      expect(viewNode?.notes?.length).toBeLessThanOrEqual(PLAN_LIMITS.maxNodeNotesView);
      expect(viewNode?.threadEnded).toBe(true);

      expect(view.findings[0]?.noteTruncated).toBe(true);
      expect(view.findings[0]?.note?.length).toBe(PLAN_LIMITS.maxFindingNoteView);

      const resolvedDec = view.decisions.find((d) => d.decisionId === d2.decisionId);
      expect(resolvedDec?.answerTruncated).toBe(true);
      expect(resolvedDec?.answer?.length).toBe(PLAN_LIMITS.maxDecisionAnswerView);

      expect(view.counts).toMatchObject({
        running: 1,
        pendingDecisions: 1,
        decisionsAwaitingPrerequisites: 1,
        openFindings: { total: 1, p0: 1, unassigned: 0 },
        complete: false,
      });

      const empty = yield* store.plans.getPlanView("no-plan-root");
      expect(empty.plan).toBeNull();
      yield* decodePlanView(empty);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "preserves verbatim ~705-char Unicode delegated thread IDs while compacting >64-char task and actor IDs in PlanView",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const planId = `plan_${"a".repeat(35)}`;
      const nodeId = "n".repeat(48);
      const attemptId = `la_${"b".repeat(37)}`;
      const commandId = CommandId.make(
        delegateRequestKey("thread:019a0000-eb4d-75a5-5784-4d1f9cb59b408", "あ".repeat(40), false),
      );
      const longThreadId = derive.delegatedTaskThread({ commandId });
      const longTaskId = derive.delegatedTaskNode({ commandId });
      expect(longThreadId.length).toBe(705);
      expect(longTaskId.length).toBe(703);

      const quotedActor = 'actor"with\\escapes';
      yield* store.putMode(longThreadId, { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId,
        rootThreadId: longThreadId,
        title: "Long IDs",
        createdBy: longThreadId,
        nodes: [{ nodeId, title: "Worker", kind: "lane", ownedFiles: ["src/a.ts"] }],
      });
      yield* store.plans.claimNode(planId, nodeId, {
        launchAttemptId: attemptId,
        dispatchCommandId: delegateRequestKey(
          planDelegateNamespace(planId, nodeId),
          `plan:${planId}:${nodeId}:${attemptId}`,
          false,
        ),
        clientRequestAlias: null,
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution(planId, nodeId, {
        launchAttemptId: attemptId,
        threadId: longThreadId,
        taskId: longTaskId,
        worktreePath: "/wt/long",
        baseCommitSha: SHA_A,
        baseSource: "manual",
      });
      const { stamp } = yield* store.plans.appendStamp(planId, nodeId, {
        launchAttemptId: attemptId,
        worktreePath: "/wt/long",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: longThreadId,
      });
      yield* store.plans.attachStampToNode(planId, nodeId, stamp.stampId, SHA_B, false);

      const f1 = yield* store.plans.addFinding(planId, {
        source: "review",
        severity: "P1",
        summary: "Worker finding",
        nodeId,
        createdBy: longThreadId,
      });
      yield* store.plans.updateFinding(planId, f1.findingId, {
        status: "verified_closed",
        note: "fixed",
        closedBy: quotedActor,
      });
      const { decision } = yield* store.plans.addDecision(planId, {
        nodeId: "dec-long",
        title: "Approve",
        question: "Proceed?",
        createdBy: longThreadId,
      });
      yield* store.plans.resolveDecision(planId, decision.decisionId, {
        answer: "Yes",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: quotedActor,
      });

      const view = yield* store.plans.getPlanView(longThreadId);
      const decoded = yield* decodePlanView(view);
      const isViewId = Schema.is(PlanViewId);

      expect(decoded.plan?.rootThreadId).toBe(longThreadId);
      const viewNode = decoded.nodes.find((n) => n.nodeId === nodeId);
      expect(viewNode?.threadId).toBe(longThreadId);
      expect(viewNode?.taskId).toMatch(/^task:[0-9a-f]{16}$/);
      expect(isViewId(viewNode?.taskId)).toBe(true);
      expect((yield* store.plans.getNode(planId, nodeId))?.taskId).toBe(longTaskId);

      const expectedCompacted = decoded.plan!.createdBy;
      expect(expectedCompacted).toMatch(/^actor:[0-9a-f]{16}$/);
      expect(isViewId(expectedCompacted)).toBe(true);
      expect(viewNode?.stamp?.verifiedBy).toBe(expectedCompacted);
      expect(decoded.findings[0]?.createdBy).toBe(expectedCompacted);
      expect(decoded.findings[0]?.closedBy).toMatch(/^actor:[0-9a-f]{16}$/);
      expect(decoded.decisions[0]?.createdBy).toBe(expectedCompacted);
      expect(decoded.decisions[0]?.resolvedBy).toBe(decoded.findings[0]?.closedBy);

      // SQLite retains full verbatim actor IDs so decision resolution still wakes the real thread.
      expect((yield* store.plans.getDecision(planId, decision.decisionId))?.createdBy).toBe(
        longThreadId,
      );
      expect((yield* store.plans.getFinding(planId, f1.findingId))?.createdBy).toBe(longThreadId);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "persists and decodes worst-case JSON-escaped decision options exceeding 2500 chars",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-opts", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_opts",
        rootThreadId: "root-opts",
        title: "Escaped Options",
        createdBy: "root-opts",
      });
      const options = Array.from({ length: PLAN_LIMITS.maxDecisionOptions }, (_, idx) => ({
        id: `opt-${idx}-${"a".repeat(PLAN_LIMITS.maxDecisionOptionId - 6)}`,
        label: "\u001f".repeat(PLAN_LIMITS.maxDecisionOptionLabel),
      }));
      expect(JSON.stringify(options).length).toBeGreaterThan(2500);

      yield* store.plans.addDecision("plan_opts", {
        nodeId: "dec-opts",
        title: "Big Options",
        question: "Choose one?",
        options,
        createdBy: "root-opts",
      });

      const view = yield* store.plans.getPlanView("root-opts");
      const decoded = yield* decodePlanView(view);
      expect(decoded.decisions[0]?.options).toEqual(options);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "keeps bindNodeExecution idempotent on replay without erasing manual/prepared base, worktree, or stamp",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-bind", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_bind",
        rootThreadId: "root-bind",
        title: "Bind Idempotency",
        createdBy: "root-bind",
        nodes: [
          { nodeId: "lane-manual", title: "Manual Base", kind: "lane", ownedFiles: ["src/a.ts"] },
          {
            nodeId: "lane-prepared",
            title: "Prepared Base",
            kind: "lane",
            ownedFiles: ["src/b.ts"],
          },
        ],
      });

      yield* store.plans.claimNode("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        dispatchCommandId: "cmd-m1",
        clientRequestAlias: "req-m1",
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        threadId: "t-m1",
        taskId: "task-m1",
        worktreePath: "/wt/manual",
        baseCommitSha: null,
        baseSource: "unknown",
      });
      yield* store.plans.pinNodeBase("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        baseCommitSha: SHA_A,
        baseSource: "manual",
        allowOverwriteUnknown: true,
      });
      const { stamp } = yield* store.plans.appendStamp("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        worktreePath: "/wt/manual",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root-bind",
      });
      yield* store.plans.attachStampToNode("plan_bind", "lane-manual", stamp.stampId, SHA_B, false);

      const replayedManual = yield* store.plans.bindNodeExecution("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        threadId: "t-m1",
        taskId: "task-m1",
        worktreePath: "/wt/replay-different",
        baseCommitSha: null,
        baseSource: "unknown",
      });
      expect(replayedManual).toMatchObject({
        worktreePath: "/wt/manual",
        baseCommitSha: SHA_A,
        baseSource: "manual",
        stampId: stamp.stampId,
        verifiedHeadSha: SHA_B,
      });

      yield* store.plans.claimNode("plan_bind", "lane-prepared", {
        launchAttemptId: "la_p1",
        dispatchCommandId: "cmd-p1",
        clientRequestAlias: "req-p1",
        claimRootHead: SHA_A,
        worktreePath: "/wt/prepared",
        baseCommitSha: SHA_A,
        baseSource: "prepared",
      });
      const replayedPrepared = yield* store.plans.bindNodeExecution("plan_bind", "lane-prepared", {
        launchAttemptId: "la_p1",
        threadId: "t-p1",
        taskId: "task-p1",
        worktreePath: null,
        baseCommitSha: null,
        baseSource: "unknown",
      });
      expect(replayedPrepared).toMatchObject({
        worktreePath: "/wt/prepared",
        baseCommitSha: SHA_A,
        baseSource: "prepared",
      });
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "enforces optimistic expectedStatus, expectedAttemptId, and expectedEpoch guards on node updates and transitions",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-guard", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_guard",
        rootThreadId: "root-guard",
        title: "Optimistic Guards",
        createdBy: "root-guard",
        nodes: [{ nodeId: "n1", title: "Initial", kind: "review" }],
      });

      expect(
        yield* store.plans.updateNode("plan_guard", "n1", {
          title: "Wrong Status",
          expectedStatus: "running",
        }),
      ).toBeNull();
      expect(
        yield* store.plans.updateNode("plan_guard", "n1", {
          title: "Wrong Attempt",
          expectedAttemptId: "la_1",
        }),
      ).toBeNull();
      expect(
        yield* store.plans.updateNode("plan_guard", "n1", {
          title: "Wrong Epoch",
          expectedEpoch: 1,
        }),
      ).toBeNull();
      const updatedPending = yield* store.plans.updateNode("plan_guard", "n1", {
        title: "Guarded Title",
        expectedStatus: "pending",
        expectedAttemptId: null,
        expectedEpoch: 0,
      });
      expect(updatedPending?.title).toBe("Guarded Title");

      yield* store.plans.claimNode("plan_guard", "n1", {
        launchAttemptId: "la_g1",
        dispatchCommandId: "cmd-g1",
        clientRequestAlias: null,
        claimRootHead: null,
      });
      expect(
        yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
          status: "failed",
          notes: "stale",
          expectedStatus: "pending",
        }),
      ).toBeNull();
      expect(
        yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
          status: "failed",
          notes: "stale",
          expectedAttemptId: null,
        }),
      ).toBeNull();
      expect(
        yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
          status: "failed",
          notes: "stale",
          expectedEpoch: 99,
        }),
      ).toBeNull();

      const failed = yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
        status: "failed",
        notes: "real fail",
        expectedStatus: "running",
        expectedAttemptId: "la_g1",
        expectedEpoch: 1,
      });
      expect(failed?.status).toBe("failed");

      expect(
        yield* store.plans.transitionNodeToPending("plan_guard", "n1", {
          expectedStatus: "running",
        }),
      ).toBeNull();
      const reset = yield* store.plans.transitionNodeToPending("plan_guard", "n1", {
        expectedStatus: "failed",
        expectedAttemptId: "la_g1",
        expectedEpoch: 1,
      });
      expect(reset?.status).toBe("pending");
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "round-trips schema-valid quote-heavy ownedFiles, 256-char clientRequestAlias, and 20-rule escaped Policy through SQLite CHECKs",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-checks", { enabled: true, source: "owner" }, null);

      const ownedFiles = Array.from(
        { length: PLAN_LIMITS.maxOwnedFilesPerNode },
        (_, idx) =>
          `src/${String(idx).padStart(2, "0")}/${'"'.repeat(PLAN_LIMITS.maxPatternLength - 7)}`,
      );
      expect(JSON.stringify(ownedFiles).length).toBeGreaterThan(7_500);

      const policy = {
        rules: Array.from({ length: PLAN_LIMITS.maxPolicyRules }, (_, idx) => ({
          id: `rule-${String(idx).padStart(2, "0")}-${"a".repeat(PLAN_LIMITS.maxPolicyRuleId - 8)}`,
          description: "\u001f".repeat(PLAN_LIMITS.maxPolicyRuleDescription),
          pattern: "\u001f".repeat(PLAN_LIMITS.maxPolicyRulePattern),
          flags: "i" as const,
          pathGlob: "\u001f".repeat(PLAN_LIMITS.maxPolicyRulePathGlob),
          scope: "added_lines" as const,
        })),
        builtins: ["no_multiline_comments" as const],
      };
      expect(JSON.stringify(policy).length).toBeGreaterThan(50_000);

      yield* store.plans.init({
        planId: "plan_checks",
        rootThreadId: "root-checks",
        title: "SQLite Check Bounds",
        createdBy: "root-checks",
        policy,
        nodes: [{ nodeId: "lane-big", title: "Big Lane", kind: "lane", ownedFiles }],
      });

      const alias256 = "c".repeat(256);
      const claimed = yield* store.plans.claimNode("plan_checks", "lane-big", {
        launchAttemptId: "la_chk1",
        dispatchCommandId: "cmd-chk1",
        clientRequestAlias: alias256,
        claimRootHead: SHA_A,
      });
      expect(claimed?.clientRequestAlias).toBe(alias256);

      const storedPlan = yield* store.plans.get("plan_checks");
      expect(storedPlan?.policy).toEqual(policy);
      const storedNode = yield* store.plans.getNode("plan_checks", "lane-big");
      expect(storedNode?.ownedFiles).toEqual(ownedFiles);
      expect(storedNode?.clientRequestAlias).toBe(alias256);

      const view = yield* store.plans.getPlanView("root-checks");
      const decoded = yield* decodePlanView(view);
      expect(decoded.plan?.policy).toEqual(policy);
      expect(decoded.nodes[0]?.ownedFiles).toEqual(ownedFiles);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect("remembers the thread and head a review node last ran on across resets", () =>
  withRawFile((_filename, store) =>
    Effect.gen(function* () {
      yield* store.putMode("root-live", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_r",
        rootThreadId: "root-live",
        title: "Plan R",
        createdBy: "root-live",
        nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
        edges: [],
      });
      expect(yield* store.plans.getNode("plan_r", "rv")).toMatchObject({
        lastThreadId: null,
        lastHead: null,
      });
      yield* store.plans.claimNode("plan_r", "rv", {
        launchAttemptId: "la_1",
        dispatchCommandId: "cmd-1",
        clientRequestAlias: null,
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution("plan_r", "rv", {
        launchAttemptId: "la_1",
        threadId: "rev-thread",
        taskId: "task-1",
      });
      const reset = yield* store.plans.transitionNodeToPending("plan_r", "rv");
      expect(reset).toMatchObject({
        status: "pending",
        threadId: null,
        lastThreadId: "rev-thread",
        lastHead: SHA_A,
      });
      yield* store.plans.claimNode("plan_r", "rv", {
        launchAttemptId: "la_2",
        dispatchCommandId: "cmd-2",
        clientRequestAlias: null,
        claimRootHead: SHA_B,
      });
      const unbound = yield* store.plans.transitionNodeToPending("plan_r", "rv");
      expect(unbound).toMatchObject({
        lastThreadId: "rev-thread",
        lastHead: SHA_A,
        launchCount: 2,
      });
    }),
  ),
);
