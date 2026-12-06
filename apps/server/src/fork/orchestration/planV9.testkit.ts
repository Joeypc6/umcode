import { PLAN_MIGRATION } from "./planStore.ts";

const V9_TRIGGERS = [
  "fork_orch_plan_nodes_tn7",
  "fork_orch_plan_nodes_tn8",
  "fork_orch_plan_stamps_ts2",
].map(
  (name) =>
    PLAN_MIGRATION.find((statement) => statement.startsWith(`CREATE TRIGGER ${name} `)) ??
    `missing ${name}`,
);

const V10_TRIGGERS = [
  "fork_orch_plan_nodes_tn7",
  "fork_orch_plan_nodes_tn8",
  "fork_orch_plan_nodes_tn12",
  "fork_orch_plan_nodes_tn13",
  "fork_orch_plan_nodes_tn14_ins",
  "fork_orch_plan_nodes_tn14_upd",
  "fork_orch_plan_nodes_tn15",
  "fork_orch_plan_nodes_tn16",
  "fork_orch_plan_nodes_tn17_ins",
  "fork_orch_plan_nodes_tn17_upd",
  "fork_orch_plan_stamps_ts2",
];

export const V10_DROP_STATEMENTS: ReadonlyArray<string> = [
  ...V10_TRIGGERS.map((name) => `DROP TRIGGER ${name}`),
  "DROP INDEX fork_orch_plan_nodes_running_slot",
  "DROP TABLE fork_orch_plan_attempts",
  ...["done_via", "attested_sha", "review_slot", "reuse_thread_id", "base_tree"].map(
    (column) => `ALTER TABLE fork_orch_plan_nodes DROP COLUMN ${column}`,
  ),
  ...["evidence_kind", "base_tree", "verified_commit_sha"].map(
    (column) => `ALTER TABLE fork_orch_plan_stamps DROP COLUMN ${column}`,
  ),
  ...["workspace_path", "workspace_common_dir", "ambient_json"].map(
    (column) => `ALTER TABLE fork_orch_plans DROP COLUMN ${column}`,
  ),
];

export const V9_RESTORE_STATEMENTS: ReadonlyArray<string> = [
  ...V9_TRIGGERS,
  "PRAGMA user_version = 9",
];

export const V10_TO_V9_STATEMENTS: ReadonlyArray<string> = [
  ...V10_DROP_STATEMENTS,
  ...V9_RESTORE_STATEMENTS,
];
