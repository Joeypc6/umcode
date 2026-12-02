# Umcode Fork Rules

This repository (`UMCEKO/t3code`) is an unofficial fork of `pingdotgg/t3code` built and distributed as **Umcode** (`umcode`).
Upstream moves at ~2,000+ commits per week; every rule below exists to keep the merge conflict surface near zero.

## Branch model

- `upstream` is a pure mirror of `pingdotgg/t3code` `main`. Never commit to `upstream`.
- `main` is `upstream` plus fork commits.
- Upstream is **merged** into `main`, never rebased onto, so `main` history is never rewritten.

## Conflict-area rules

1. **Fork-owned paths only.** Fork code, tests, docs, scripts, assets, and CI workflows live only in:
   - `FORK.md`
   - `fork/**`
   - `apps/*/src/fork/**`
   - `packages/fork-*/**`
   - `.github/workflows/fork-*.yml`
2. **Seams, not edits.** Any edit to an upstream-owned file must be a minimal seam (typically one line) that calls into fork-owned code (register a tool, mount a component, read a constant). Put zero logic in an upstream-owned file.
3. **Every seam is registered.** Every modified upstream-owned file must be listed in [fork/SEAMS.md](fork/SEAMS.md) with its file path, `Max +/- lines` budget, owner feature, and purpose.
4. **Automated guard.** `node fork/check-seams.mjs` compares `main` against `upstream` and fails if any upstream-owned file differs outside the listed seams or exceeds its budget. It runs on every fork PR and in the nightly job.
5. **Never touch upstream structure or tests.** Do not reformat, rename, move, add, or delete upstream-owned files. Never edit upstream tests; place fork tests next to fork code.
6. **Isolated storage.** Fork state uses its own database table (with its own migration numbering) or its own file — never a new column on an upstream table.
7. **Isolated wire protocol.** Keep fork RPC methods and HTTP routes on fork-owned namespaces and do not alter upstream wire schemas, so official clients (including T3 Code Mobile) remain compatible.
8. **Conflict resolution.** When an upstream merge conflicts on a seam file, restore upstream's version (`git checkout --theirs <file>`) and re-apply the seam line cleanly — never hand-merge upstream logic.
9. **Agent pointer.** `AGENTS.md` carries a single appended line pointing at `FORK.md`. That line is itself a listed seam in [fork/SEAMS.md](fork/SEAMS.md).

## Build-time rebrand

Branding changes (product name, app id, icons, wordmark, CLI binary name, unofficial notice) are applied at build time from `fork/brand/` and never committed to upstream files.

## Running the guard locally

```sh
node fork/check-seams.mjs
node --test fork/check-seams.test.mjs
```
