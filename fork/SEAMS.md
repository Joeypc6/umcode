# Fork Seams

Every modification to an upstream-owned file must be listed in the table below.
Keep each seam as small as possible (typically 1 line calling into fork-owned code).
Verified by `node fork/check-seams.mjs`.

| File | Max +/- lines | Owner | Purpose |
| --- | --- | --- | --- |
| `AGENTS.md` | 1 | core | Point agents at `FORK.md` conflict-area rules |
