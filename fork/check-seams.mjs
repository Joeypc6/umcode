#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const FORK_OWNED_PATTERNS = [
  /^FORK\.md$/,
  /^fork\//,
  /^apps\/[^/]+\/src\/fork\//,
  /^packages\/fork-[^/]+\//,
  /^\.github\/workflows\/fork-[^/]+\.ya?ml$/,
];

const UPSTREAM_TEST_PATTERNS = [
  /(^|\/)__tests__\//,
  /\.(test|spec|e2e)\.[cm]?[jt]sx?$/,
  /\.browser\.test\.[cm]?[jt]sx?$/,
];

const DEFAULT_BASE_CANDIDATES = [
  "upstream",
  "refs/remotes/fork/upstream",
  "refs/remotes/origin/upstream",
  "refs/remotes/origin/main",
];

export function isForkOwnedPath(filePath) {
  const normalized = filePath.replaceAll("\\", "/");
  return FORK_OWNED_PATTERNS.some((pattern) => pattern.test(normalized));
}

export function isUpstreamTestPath(filePath) {
  const normalized = filePath.replaceAll("\\", "/");
  return UPSTREAM_TEST_PATTERNS.some((pattern) => pattern.test(normalized));
}

export function parseSeamsMarkdown(markdown) {
  const errors = [];
  const seams = new Map();
  const lines = markdown.split(/\r?\n/);

  let headerIndex = -1;
  for (let i = 0; i < lines.length; i += 1) {
    const trimmed = lines[i].trim();
    if (/^\|\s*File\s*\|\s*Max \+\/- lines\s*\|\s*Owner\s*\|\s*Purpose\s*\|$/i.test(trimmed)) {
      headerIndex = i;
      break;
    }
  }

  if (headerIndex === -1) {
    errors.push("fork/SEAMS.md is missing the required seam table header: | File | Max +/- lines | Owner | Purpose |");
    return { seams, errors };
  }

  for (let i = headerIndex + 1; i < lines.length; i += 1) {
    const trimmed = lines[i].trim();
    if (trimmed === "") {
      if (i > headerIndex + 1) break;
      continue;
    }
    if (!trimmed.startsWith("|")) break;

    const cells = trimmed
      .replace(/^\|/, "")
      .replace(/\|$/, "")
      .split("|")
      .map((cell) => cell.trim());

    if (cells.every((cell) => /^:?-{3,}:?$/.test(cell))) continue;

    if (cells.length !== 4) {
      errors.push(`fork/SEAMS.md line ${i + 1}: expected 4 columns, got ${cells.length}`);
      continue;
    }

    const [rawFile, rawMaxLines, owner, purpose] = cells;
    const file = rawFile.replace(/^`(.*)`$/, "$1").trim();

    if (!file || file.startsWith("/") || file.includes("..")) {
      errors.push(`fork/SEAMS.md line ${i + 1}: invalid file path "${rawFile}"`);
      continue;
    }
    if (!/^[1-9]\d*$/.test(rawMaxLines)) {
      errors.push(`fork/SEAMS.md line ${i + 1} (${file}): Max +/- lines must be a positive integer, got "${rawMaxLines}"`);
      continue;
    }
    if (!owner) {
      errors.push(`fork/SEAMS.md line ${i + 1} (${file}): Owner must not be empty`);
      continue;
    }
    if (!purpose) {
      errors.push(`fork/SEAMS.md line ${i + 1} (${file}): Purpose must not be empty`);
      continue;
    }
    if (seams.has(file)) {
      errors.push(`fork/SEAMS.md line ${i + 1}: duplicate seam entry for "${file}"`);
      continue;
    }
    if (isForkOwnedPath(file)) {
      errors.push(`fork/SEAMS.md line ${i + 1}: "${file}" is a fork-owned path and does not belong in SEAMS.md`);
      continue;
    }
    if (isUpstreamTestPath(file)) {
      errors.push(`fork/SEAMS.md line ${i + 1}: "${file}" is an upstream test file (Rule 5 forbids editing upstream tests)`);
      continue;
    }

    seams.set(file, {
      file,
      maxLines: Number(rawMaxLines),
      owner,
      purpose,
      line: i + 1,
    });
  }

  return { seams, errors };
}

function runGit(repoRoot, args) {
  return execFileSync("git", args, {
    cwd: repoRoot,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
}

function refExists(repoRoot, ref) {
  try {
    runGit(repoRoot, ["rev-parse", "--verify", "--quiet", `${ref}^{commit}`]);
    return true;
  } catch {
    return false;
  }
}

export function resolveBaseRef(repoRoot, explicitBase) {
  if (explicitBase) {
    if (!refExists(repoRoot, explicitBase)) {
      throw new Error(`Base ref "${explicitBase}" does not exist in ${repoRoot}`);
    }
    return explicitBase;
  }
  for (const candidate of DEFAULT_BASE_CANDIDATES) {
    if (refExists(repoRoot, candidate)) return candidate;
  }
  throw new Error(
    `Could not find an upstream base ref (tried: ${DEFAULT_BASE_CANDIDATES.join(", ")}). Pass --base <ref>.`,
  );
}

function parseNameStatusZ(output) {
  const entries = [];
  const tokens = output.split("\0");
  let i = 0;
  while (i < tokens.length) {
    const status = tokens[i];
    if (!status) break;
    i += 1;
    if (status.startsWith("R") || status.startsWith("C")) {
      const oldPath = tokens[i];
      const newPath = tokens[i + 1];
      i += 2;
      entries.push({ status: status[0], oldPath, path: newPath });
    } else {
      const filePath = tokens[i];
      i += 1;
      entries.push({ status: status[0], path: filePath });
    }
  }
  return entries;
}

function parseNumstatZ(output) {
  const stats = new Map();
  const tokens = output.split("\0");
  let i = 0;
  while (i < tokens.length) {
    const record = tokens[i];
    if (!record) break;
    i += 1;
    const parts = record.split("\t");
    if (parts.length < 3) continue;
    const [addedRaw, deletedRaw, inlinePath] = parts;
    const isRename = inlinePath === "";
    const filePath = isRename ? tokens[i + 1] : inlinePath;
    if (isRename) i += 2;
    const binary = addedRaw === "-" || deletedRaw === "-";
    stats.set(filePath, {
      binary,
      added: binary ? 0 : Number(addedRaw),
      deleted: binary ? 0 : Number(deletedRaw),
    });
  }
  return stats;
}

function readSeamsText(repoRoot, headRef) {
  if (headRef) {
    try {
      return runGit(repoRoot, ["show", `${headRef}:fork/SEAMS.md`]);
    } catch {
      throw new Error(`fork/SEAMS.md was not found at ref "${headRef}"`);
    }
  }
  const seamsPath = path.join(repoRoot, "fork/SEAMS.md");
  if (!existsSync(seamsPath)) {
    throw new Error(`fork/SEAMS.md was not found at ${seamsPath}`);
  }
  return readFileSync(seamsPath, "utf8");
}

export function checkSeams({ repoRoot, baseRef, headRef } = {}) {
  const resolvedRoot = repoRoot ?? process.cwd();
  const resolvedBase = resolveBaseRef(resolvedRoot, baseRef);
  const mergeBaseTarget = headRef ?? "HEAD";
  const mergeBase = runGit(resolvedRoot, ["merge-base", resolvedBase, mergeBaseTarget]).trim();

  const seamsMarkdown = readSeamsText(resolvedRoot, headRef);
  const { seams, errors: parseErrors } = parseSeamsMarkdown(seamsMarkdown);
  const violations = [...parseErrors];

  const diffRange = headRef ? [mergeBase, headRef] : [mergeBase];
  const nameStatusOut = runGit(resolvedRoot, ["diff", "--name-status", "-z", "-M", ...diffRange]);
  const numstatOut = runGit(resolvedRoot, ["diff", "--numstat", "-z", "-M", ...diffRange]);

  const changes = parseNameStatusZ(nameStatusOut);
  const stats = parseNumstatZ(numstatOut);

  if (!headRef) {
    const untrackedOut = runGit(resolvedRoot, ["ls-files", "--others", "--exclude-standard", "-z"]);
    for (const filePath of untrackedOut.split("\0")) {
      if (!filePath) continue;
      changes.push({ status: "A", path: filePath });
    }
  }

  const seenSeams = new Set();
  const forkFiles = [];
  const checkedSeams = [];

  for (const change of changes) {
    if (isForkOwnedPath(change.path) && (!change.oldPath || isForkOwnedPath(change.oldPath))) {
      forkFiles.push(change.path);
      continue;
    }

    if (change.oldPath && !isForkOwnedPath(change.oldPath)) {
      violations.push(
        `Upstream file moved/renamed (${change.status}): "${change.oldPath}" -> "${change.path}" (Rule 5 forbids renaming/moving upstream files)`,
      );
      continue;
    }

    if (change.status !== "M") {
      violations.push(
        `Upstream-owned file ${change.status === "A" ? "added" : change.status === "D" ? "deleted" : `changed (${change.status})`}: "${change.path}" (Rule 1/5: put new files under fork-owned paths and never delete upstream files)`,
      );
      continue;
    }

    if (isUpstreamTestPath(change.path)) {
      violations.push(
        `Upstream test file modified: "${change.path}" (Rule 5 forbids editing upstream tests; place fork tests next to fork code)`,
      );
      continue;
    }

    const seam = seams.get(change.path);
    if (!seam) {
      violations.push(
        `Unlisted upstream file modified: "${change.path}" (add a minimal seam to fork/SEAMS.md or move the logic into a fork-owned path)`,
      );
      continue;
    }

    seenSeams.add(change.path);
    const fileStat = stats.get(change.path) ?? { binary: false, added: 0, deleted: 0 };
    if (fileStat.binary) {
      violations.push(`Binary diff in listed seam "${change.path}" is not allowed`);
      continue;
    }

    const totalLines = fileStat.added + fileStat.deleted;
    checkedSeams.push({
      file: change.path,
      added: fileStat.added,
      deleted: fileStat.deleted,
      totalLines,
      maxLines: seam.maxLines,
      owner: seam.owner,
    });

    if (totalLines > seam.maxLines) {
      violations.push(
        `Seam "${change.path}" changed ${totalLines} lines (+${fileStat.added}/-${fileStat.deleted}), exceeding Max +/- lines=${seam.maxLines} in fork/SEAMS.md`,
      );
    }
  }

  for (const [file] of seams) {
    if (!seenSeams.has(file)) {
      violations.push(
        `Stale seam in fork/SEAMS.md: "${file}" has no diff against ${resolvedBase} (${mergeBase.slice(0, 10)}); remove unused seams`,
      );
    }
  }

  return {
    ok: violations.length === 0,
    baseRef: resolvedBase,
    mergeBase,
    headRef: headRef ?? "WORKTREE",
    forkFileCount: forkFiles.length,
    checkedSeams,
    violations,
  };
}

function parseCliArgs(argv) {
  const options = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--base") {
      options.baseRef = argv[++i];
    } else if (arg === "--head") {
      options.headRef = argv[++i];
    } else if (arg === "--repo") {
      options.repoRoot = argv[++i];
    } else if (arg === "--help" || arg === "-h") {
      options.help = true;
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  return options;
}

function main() {
  const options = parseCliArgs(process.argv.slice(2));
  if (options.help) {
    console.log("Usage: node fork/check-seams.mjs [--base <ref>] [--head <ref>] [--repo <dir>]");
    process.exit(0);
  }

  const result = checkSeams(options);
  console.log(
    `Seam check: base=${result.baseRef} (merge-base ${result.mergeBase.slice(0, 10)}) target=${result.headRef}`,
  );
  console.log(`  Fork-owned files changed: ${result.forkFileCount}`);
  for (const seam of result.checkedSeams) {
    console.log(
      `  Seam OK: ${seam.file} (+${seam.added}/-${seam.deleted}, total ${seam.totalLines}/${seam.maxLines}, owner=${seam.owner})`,
    );
  }

  if (!result.ok) {
    console.error(`\nSeam check FAILED (${result.violations.length} violation${result.violations.length === 1 ? "" : "s"}):`);
    for (const violation of result.violations) {
      console.error(`  - ${violation}`);
    }
    process.exit(1);
  }

  console.log("Seam check PASSED.");
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    main();
  } catch (error) {
    console.error(`Seam check ERROR: ${error instanceof Error ? error.message : String(error)}`);
    process.exit(2);
  }
}
