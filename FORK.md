# Umcode Fork

This repository (`UMCEKO/umcode`) is an unofficial fork of `pingdotgg/t3code`, built and distributed as **Umcode** (`umcode`). It is maintained as a full fork: upstream is merged in regularly, and the engine is edited directly where that is cleaner than a workaround.

## Branch model

- `upstream` is a pure mirror of `pingdotgg/t3code` `main`. Never commit to `upstream`.
- `main` is `upstream` plus fork commits.
- Upstream is **merged** into `main`, never rebased onto, so `main` history is never rewritten.

## Fork layout

- Place new fork modules, tests, scripts, assets, and CI workflows under `fork/**`, `apps/*/src/fork/**`, `packages/fork-*/**`, and `.github/workflows/fork-*.yml` where that is clean.
- Edit engine and upstream files directly whenever that is cleaner than a workaround. No file-level edit budget or automated guard applies.
- Keep fork database tables, migrations, and wire endpoints isolated and backward-compatible where practical, so official clients (including T3 Code Mobile) keep working.
- Keep fork unit tests under `fork/*.test.mjs` and `fork/brand/*.test.mjs`.
- Plan DAG shared-workspace attribution limits: [18_plan-shared-workspace.md](docs/internals/18_plan-shared-workspace.md).

## Build-time rebrand

Branding (product name, app id, icons, wordmark, CLI binary name, unofficial notice) is applied at build time from `fork/brand/`.

## Running fork unit tests locally

```sh
node --test fork/*.test.mjs fork/brand/*.test.mjs
```
