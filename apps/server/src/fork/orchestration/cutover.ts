import * as NodeSqlite from "node:sqlite";

import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as SqlClient from "effect/sql/SqlClient";

import { OrchStoreError } from "./store.ts";

export const FRONTS_IMPORTED_KEY = "fronts_imported_at";

export interface LegacyFronts {
  readonly path: string;
  readonly fileSystem: FileSystem.FileSystem;
}

interface LegacyFront {
  readonly thread_id: string;
  readonly front_id: string;
  readonly title: string;
  readonly state: "parked" | "needs_owner";
  readonly why: string;
  readonly unpark_condition: string;
  readonly ref: string | null;
  readonly revision: number;
  readonly created_at: string;
  readonly updated_at: string;
  readonly retired_at: string | null;
  readonly retired_by: "agent" | "owner" | null;
  readonly retire_reason: string | null;
}

interface LegacyNotify {
  readonly command_id: string;
  readonly message_id: string;
  readonly thread_id: string;
  readonly front_id: string;
  readonly from_revision: number;
  readonly title: string;
  readonly text: string;
  readonly state: "pending" | "sent" | "abandoned";
  readonly delivery: string | null;
  readonly last_error: string | null;
  readonly attempts: number;
  readonly created_at: string;
  readonly updated_at: string;
}

interface LegacySnapshot {
  readonly fronts: ReadonlyArray<LegacyFront>;
  readonly notifies: ReadonlyArray<LegacyNotify>;
  readonly threads: ReadonlyArray<{ readonly thread_id: string; readonly revision: number }>;
}

const readLegacy = (filename: string): LegacySnapshot => {
  const db = new NodeSqlite.DatabaseSync(filename, { readOnly: true });
  try {
    const tables = new Set(
      db
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .all()
        .map((row) => String(row["name"])),
    );
    if (!tables.has("fork_fronts")) return { fronts: [], notifies: [], threads: [] };
    db.exec("BEGIN");
    try {
      return {
        fronts: db
          .prepare("SELECT * FROM fork_fronts ORDER BY thread_id, created_at, front_id")
          .all() as unknown as ReadonlyArray<LegacyFront>,
        notifies: tables.has("fork_fronts_notify")
          ? (db
              .prepare("SELECT * FROM fork_fronts_notify ORDER BY created_at, command_id")
              .all() as unknown as ReadonlyArray<LegacyNotify>)
          : [],
        threads: tables.has("fork_fronts_threads")
          ? (db
              .prepare("SELECT * FROM fork_fronts_threads")
              .all() as unknown as LegacySnapshot["threads"])
          : [],
      };
    } finally {
      db.exec("COMMIT");
    }
  } finally {
    db.close();
  }
};

const exists = (legacy: LegacyFronts, path: string) =>
  legacy.fileSystem.exists(path).pipe(Effect.orElseSucceed(() => false));

/** Copies every legacy front, notification and thread revision; runs inside the v3 migration transaction. */
export const importFronts = Effect.fn("importFronts")(function* (
  sql: SqlClient.SqlClient,
  legacy: LegacyFronts | undefined,
  at: string,
) {
  const snapshot =
    legacy === undefined || !(yield* exists(legacy, legacy.path))
      ? null
      : yield* Effect.try({
          try: () => readLegacy(legacy.path),
          catch: (cause) =>
            new OrchStoreError({ message: "Could not read fronts.sqlite for the cutover.", cause }),
        });
  if (snapshot !== null) {
    const sortKeys = new Map<string, number>();
    for (const front of snapshot.fronts) {
      const sortKey = sortKeys.get(front.thread_id) ?? 0;
      sortKeys.set(front.thread_id, sortKey + 1);
      const closed = front.retired_at !== null;
      const closedBy = closed ? (front.retired_by ?? "agent") : null;
      const status = !closed ? "pending" : closedBy === "owner" ? "dropped" : "done";
      yield* sql`INSERT INTO fork_orch_todos (
            thread_id, id, title, status, front_state, why, unpark_condition, ref, origin_thread_id,
            sort_key, revision, created_at, updated_at, closed_at, closed_by, close_reason, last_front_state
          ) VALUES (
            ${front.thread_id}, ${front.front_id}, ${front.title}, ${status},
            ${closed ? null : front.state}, ${front.why}, ${front.unpark_condition}, ${front.ref},
            ${front.thread_id}, ${sortKey}, ${front.revision}, ${front.created_at}, ${front.updated_at},
            ${front.retired_at}, ${closedBy}, ${closed ? front.retire_reason : null},
            ${closed ? front.state : null}
          ) ON CONFLICT (thread_id, id) DO NOTHING`;
    }
    for (const note of snapshot.notifies) {
      yield* sql`INSERT INTO fork_orch_outbox (
            command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title,
            text, created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at
          ) VALUES (
            ${note.command_id}, ${note.message_id}, ${note.thread_id}, 'unpark',
            ${`unpark:${note.thread_id}:${note.front_id}:${note.from_revision}`}, ${note.front_id},
            ${note.from_revision}, ${note.title}, ${note.text}, 'user', ${note.state}, ${note.delivery},
            ${note.last_error}, ${note.attempts}, ${note.state === "pending" ? at : note.updated_at},
            ${note.created_at}, ${note.updated_at}
          ) ON CONFLICT DO NOTHING`;
    }
    for (const thread of snapshot.threads) {
      yield* sql`INSERT INTO fork_orch_threads (thread_id, revision) VALUES (${thread.thread_id}, ${thread.revision})
          ON CONFLICT (thread_id) DO UPDATE SET revision = max(revision, excluded.revision)`;
    }
  }
  yield* sql`INSERT INTO fork_orch_meta (key, value) VALUES (${FRONTS_IMPORTED_KEY}, ${at})
      ON CONFLICT (key) DO NOTHING`;
});

/** The archive name for the legacy file, derived from the import time the cutover committed. */
export const archivePath = (legacyPath: string, importedAt: string) =>
  `${legacyPath}.imported-${importedAt.replaceAll(":", "-")}`;

/** After the import committed, moves the legacy file and its WAL/SHM aside; each is retried alone on the next boot. */
export const retireImportedFronts = Effect.fn("retireImportedFronts")(
  function* (sql: SqlClient.SqlClient, legacy: LegacyFronts | undefined) {
    if (legacy === undefined) return;
    const marker = yield* sql<{ readonly value: string }>`SELECT value FROM fork_orch_meta
      WHERE key = ${FRONTS_IMPORTED_KEY}`;
    if (marker[0] === undefined) return;
    const archive = archivePath(legacy.path, marker[0].value);
    for (const extension of ["", "-wal", "-shm"]) {
      const from = `${legacy.path}${extension}`;
      if (!(yield* exists(legacy, from))) continue;
      yield* legacy.fileSystem.rename(from, `${archive}${extension}`).pipe(
        Effect.catch((cause) =>
          Effect.logWarning("fork orchestration: could not retire fronts.sqlite", {
            from,
            cause,
          }),
        ),
      );
    }
  },
  Effect.catch((cause) =>
    Effect.logWarning("fork orchestration: fronts cutover cleanup failed", { cause }),
  ),
);
