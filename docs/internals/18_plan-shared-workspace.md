# Plan shared workspace

A plan can run every lane in one existing checkout (`workspace.mode: "shared"`) instead of a worktree per lane. Without per-lane worktrees there is no git history per lane, so verify compares content snapshots and attributes paths by claim-time ownership. These limits follow from that and are easy to miss.

- **Ignored files are invisible.** `snapshotTree` (`planVerify.ts`) stages into a temporary index with `git add -A`, so gitignored paths (`target/`, `.local/`) are never hashed. An owned path that is gitignored is never verified.
- **Large untracked files fail fast.** An untracked file over 10 MiB fails the snapshot with `scan_incomplete` before anything is hashed, so build logs and profiling output never land in `.git/objects`.
- **Concurrent siblings are attributed from attempt windows, not node rows.** A path another lane touched counts as `foreign` only if it matches that lane's ownership as recorded at claim time (`fork_orch_plan_attempts`) and its window overlaps this lane's. Resetting, re-owning or removing a sibling cannot reclassify its earlier edits.
- **`foreign` is not attribution.** Edits to a running sibling's files are listed, never assigned to a lane. A path owned by an idle node is `foreign_idle` and fails like a stray.
- **Uncommitted work has no commit evidence.** Shared stamps carry the tree OID as their evidence, so the stamp key stays unique while HEAD does not move.
