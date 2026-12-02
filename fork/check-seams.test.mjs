import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, renameSync, rmSync, unlinkSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import { checkSeams, isForkOwnedPath, isUpstreamTestPath, parseSeamsMarkdown } from "./check-seams.mjs";

function git(cwd, args) {
  return execFileSync("git", args, { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
}

function writeFile(root, relPath, content) {
  const fullPath = path.join(root, relPath);
  mkdirSync(path.dirname(fullPath), { recursive: true });
  writeFileSync(fullPath, content, "utf8");
}

function makeTempRepo(t) {
  const dir = mkdtempSync(path.join(os.tmpdir(), "umcode-seam-check-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  git(dir, ["init", "-b", "main"]);
  git(dir, ["config", "user.name", "Test"]);
  git(dir, ["config", "user.email", "test@example.com"]);

  writeFile(dir, "AGENTS.md", "# Agents\n- Rule 1\n");
  writeFile(dir, "apps/server/src/index.ts", "export const ok = true;\n");
  writeFile(dir, "apps/server/src/index.test.ts", "export const tested = true;\n");
  git(dir, ["add", "-A"]);
  git(dir, ["commit", "-m", "upstream base"]);
  git(dir, ["branch", "upstream"]);

  return dir;
}

function makeSeamsDoc(rows) {
  return [
    "# Fork Seams",
    "",
    "| File | Max +/- lines | Owner | Purpose |",
    "| --- | --- | --- | --- |",
    ...rows,
    "",
  ].join("\n");
}

test("path classifiers distinguish fork-owned paths and upstream tests", () => {
  assert.equal(isForkOwnedPath("FORK.md"), true);
  assert.equal(isForkOwnedPath("fork/SEAMS.md"), true);
  assert.equal(isForkOwnedPath("apps/server/src/fork/fronts.ts"), true);
  assert.equal(isForkOwnedPath("packages/fork-fronts/src/index.ts"), true);
  assert.equal(isForkOwnedPath(".github/workflows/fork-nightly.yml"), true);

  assert.equal(isForkOwnedPath("AGENTS.md"), false);
  assert.equal(isForkOwnedPath("apps/server/src/index.ts"), false);
  assert.equal(isForkOwnedPath(".github/workflows/ci.yml"), false);

  assert.equal(isUpstreamTestPath("apps/server/src/index.test.ts"), true);
  assert.equal(isUpstreamTestPath("apps/web/src/Foo.browser.test.tsx"), true);
  assert.equal(isUpstreamTestPath("scripts/scenarios/foo.e2e.ts"), true);
  assert.equal(isUpstreamTestPath("apps/server/src/index.ts"), false);
});

test("passes with fork-owned files and a listed seam within line budget", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "FORK.md", "# Fork\n");
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  writeFile(repo, "apps/server/src/fork/fronts.ts", "export const fronts = [];\n");
  writeFile(repo, "packages/fork-fronts/package.json", "{}\n");
  writeFile(repo, ".github/workflows/fork-seam-check.yml", "name: seam\n");
  writeFile(repo, "AGENTS.md", "# Agents\n- Rule 1\n- Read FORK.md\n");
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "add fork guard"]);

  const result = checkSeams({ repoRoot: repo, baseRef: "upstream", headRef: "HEAD" });
  assert.equal(result.ok, true, result.violations.join("\n"));
  assert.equal(result.forkFileCount, 5);
  assert.equal(result.checkedSeams.length, 1);
  assert.equal(result.checkedSeams[0].totalLines, 1);
});

test("fails when an unlisted upstream file is modified", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  writeFile(repo, "AGENTS.md", "# Agents\n- Rule 1\n- Read FORK.md\n");
  writeFile(repo, "apps/server/src/index.ts", "export const ok = false;\n");
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "unlisted edit"]);

  const result = checkSeams({ repoRoot: repo, baseRef: "upstream", headRef: "HEAD" });
  assert.equal(result.ok, false);
  assert.match(result.violations.join("\n"), /Unlisted upstream file modified: "apps\/server\/src\/index\.ts"/);
});

test("fails when a listed seam exceeds Max +/- lines", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  writeFile(repo, "AGENTS.md", "# Agents\n- Rule 1\n- Read FORK.md\n- Extra line\n");
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "too big seam"]);

  const result = checkSeams({ repoRoot: repo, baseRef: "upstream", headRef: "HEAD" });
  assert.equal(result.ok, false);
  assert.match(result.violations.join("\n"), /exceeding Max \+\/- lines=1/);
});

test("fails on upstream file add, delete, rename, or test edit", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  writeFile(repo, "AGENTS.md", "# Agents\n- Rule 1\n- Read FORK.md\n");
  writeFile(repo, "apps/server/src/extra.ts", "export const x = 1;\n");
  writeFile(repo, "apps/server/src/index.test.ts", "export const tested = false;\n");
  unlinkSync(path.join(repo, "apps/server/src/index.ts"));
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "bad upstream mutations"]);

  const result = checkSeams({ repoRoot: repo, baseRef: "upstream", headRef: "HEAD" });
  assert.equal(result.ok, false);
  const text = result.violations.join("\n");
  assert.match(text, /Upstream-owned file added: "apps\/server\/src\/extra\.ts"/);
  assert.match(text, /Upstream-owned file deleted: "apps\/server\/src\/index\.ts"/);
  assert.match(text, /Upstream test file modified: "apps\/server\/src\/index\.test\.ts"/);
});

test("fails when an upstream file is renamed into a fork path", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  writeFile(repo, "AGENTS.md", "# Agents\n- Rule 1\n- Read FORK.md\n");
  mkdirSync(path.join(repo, "apps/server/src/fork"), { recursive: true });
  renameSync(
    path.join(repo, "apps/server/src/index.ts"),
    path.join(repo, "apps/server/src/fork/index.ts"),
  );
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "rename upstream file"]);

  const result = checkSeams({ repoRoot: repo, baseRef: "upstream", headRef: "HEAD" });
  assert.equal(result.ok, false);
  assert.match(result.violations.join("\n"), /Upstream file moved\/renamed/);
});

test("fails on stale seam entries and validates SEAMS.md parsing", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "stale seam"]);

  const result = checkSeams({ repoRoot: repo, baseRef: "upstream", headRef: "HEAD" });
  assert.equal(result.ok, false);
  assert.match(result.violations.join("\n"), /Stale seam in fork\/SEAMS\.md: "AGENTS\.md"/);

  const bad = parseSeamsMarkdown(
    makeSeamsDoc([
      "| `fork/foo.ts` | 1 | core | Bad fork path |",
      "| `apps/server/src/a.test.ts` | 1 | core | Bad test path |",
      "| `AGENTS.md` | 0 | core | Bad max lines |",
      "| `AGENTS.md` | 1 | core | First |",
      "| `AGENTS.md` | 2 | core | Duplicate |",
    ]),
  );
  assert.equal(bad.errors.length, 4);
});

test("uses merge-base so advancing upstream without merging does not cause false failures", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  writeFile(repo, "AGENTS.md", "# Agents\n- Rule 1\n- Read FORK.md\n");
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "fork seam"]);

  git(repo, ["checkout", "upstream"]);
  writeFile(repo, "apps/server/src/index.ts", "export const ok = 2;\n");
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "upstream moved ahead"]);

  git(repo, ["checkout", "main"]);
  const result = checkSeams({ repoRoot: repo, baseRef: "upstream", headRef: "HEAD" });
  assert.equal(result.ok, true, result.violations.join("\n"));
});

test("catches uncommitted and untracked upstream files when checking worktree", (t) => {
  const repo = makeTempRepo(t);
  writeFile(repo, "fork/SEAMS.md", makeSeamsDoc(["| `AGENTS.md` | 1 | core | Point at FORK.md |"]));
  writeFile(repo, "AGENTS.md", "# Agents\n- Rule 1\n- Read FORK.md\n");
  git(repo, ["add", "-A"]);
  git(repo, ["commit", "-m", "clean base"]);

  writeFile(repo, "apps/server/src/untracked.ts", "export const stray = 1;\n");
  const result = checkSeams({ repoRoot: repo, baseRef: "upstream" });
  assert.equal(result.ok, false);
  assert.match(result.violations.join("\n"), /Upstream-owned file added: "apps\/server\/src\/untracked\.ts"/);
});
