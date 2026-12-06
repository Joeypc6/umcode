export const DELEGATION_MIGRATION: ReadonlyArray<string> = [
  `ALTER TABLE fork_orch_roles ADD COLUMN can_delegate INTEGER NOT NULL DEFAULT 0 CHECK (can_delegate IN (0,1))`,
  `UPDATE fork_orch_roles SET can_delegate = 1 WHERE slug = 'lead'`,
  `ALTER TABLE fork_orch_modes ADD COLUMN unassigned_can_delegate INTEGER NOT NULL DEFAULT 0 CHECK (unassigned_can_delegate IN (0,1))`,
  `CREATE TABLE fork_orch_promotions (
    root_thread_id  TEXT PRIMARY KEY,
    mode_revision   INTEGER NOT NULL,
    state           TEXT NOT NULL CHECK (state IN ('stopping','notified','pending_passive','delivered','abandoned')),
    snapshot_json   TEXT,
    note_text       TEXT,
    stop_command_id TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
  )`,
  `CREATE TABLE fork_orch_outbox_v9 (
    command_id       TEXT PRIMARY KEY,
    message_id       TEXT NOT NULL,
    thread_id        TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat','plan_decision','parent_question','question_answer','mode_enabled')),
    dedupe_key       TEXT NOT NULL UNIQUE,
    subject_id       TEXT,
    from_revision    INTEGER,
    title            TEXT,
    text             TEXT NOT NULL,
    created_by       TEXT NOT NULL CHECK (created_by IN ('user','agent')),
    state            TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
    delivery         TEXT CHECK (delivery IN ('started','queued','steered','restarted','inline')),
    last_error       TEXT,
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_at          TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    binding_revision INTEGER,
    CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL)),
    CHECK (kind <> 'plan_decision' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL)),
    CHECK (kind NOT IN ('parent_question','question_answer') OR subject_id IS NOT NULL)
  )`,
  `INSERT INTO fork_orch_outbox_v9 (
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  ) SELECT
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  FROM fork_orch_outbox`,
  `DROP TABLE fork_orch_outbox`,
  `ALTER TABLE fork_orch_outbox_v9 RENAME TO fork_orch_outbox`,
  `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
  `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
  `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_plan_pending ON fork_orch_outbox (subject_id) WHERE kind = 'plan_decision' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_question_pending ON fork_orch_outbox (subject_id) WHERE kind IN ('parent_question','question_answer') AND state = 'pending'`,
];
