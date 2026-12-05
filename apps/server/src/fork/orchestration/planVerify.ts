// @effect-diagnostics-next-line nodeBuiltinImport:off -- synchronous SHA-256 hashing over raw git bytes.
import * as NodeCrypto from "node:crypto";

import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import * as VcsProcess from "../../vcs/VcsProcess.ts";
import {
  compareUtf8,
  matchesOwnedPattern,
  parseOwnedPattern,
  parseRepoPath,
  type ParsedOwnedPattern,
} from "./planGate.ts";
import {
  isBuiltinApplicablePath,
  runPolicyScan,
  type PolicyScanFile,
  type PolicyScanOptions,
  type PolicyScanRule,
} from "./planPolicyWorker.ts";
import {
  PLAN_BASE_REF_PATTERN,
  PLAN_COMMIT_SHA_PATTERN,
  PLAN_LIMITS,
  type PlanBaseSource,
  type PlanCommitSha,
  type PlanDiffHash,
  type PlanLaunchAttemptId,
  type PlanNodeId,
  type PlanPolicyViolation,
  type PlanVerifyError,
  type PlanVerifyResult,
  type PlanVerifyStats,
  type Policy,
} from "./planWire.ts";

const VERIFY_GIT_TIMEOUT_MS = 30_000;
const VERIFY_SYMLINK_TARGET_MAX_BYTES = 4_096;
const VERIFY_BINARY_PROBE_BYTES = 8_000;

const SMALL_GIT_OUTPUT_BYTES = 64 * 1024;
const STATUS_GIT_OUTPUT_BYTES = 4 * 1024 * 1024;
const DIFF_TREE_GIT_OUTPUT_BYTES = 4 * 1024 * 1024;
const BATCH_CHECK_OUTPUT_BYTES = 1024 * 1024;
const BATCH_READ_OUTPUT_BYTES = PLAN_LIMITS.maxVerifyTotalBytes + 256 * 1024;
const SYMLINK_BATCH_READ_OUTPUT_BYTES =
  PLAN_LIMITS.maxVerifyChangedFiles * (VERIFY_SYMLINK_TARGET_MAX_BYTES + 128);
const PER_FILE_DIFF_OUTPUT_BYTES = 2 * 1024 * 1024;

const VERIFY_GIT_PREFIX_ARGS: ReadonlyArray<string> = [
  "-c",
  "core.quotepath=false",
  "-c",
  "diff.noprefix=false",
  "-c",
  "diff.mnemonicPrefix=false",
  "-c",
  "diff.relative=false",
  "-c",
  "diff.external=",
  "-c",
  "diff.renames=false",
  "-c",
  "diff.orderFile=/dev/null",
  "-c",
  "core.attributesfile=/dev/null",
  "-c",
  "color.ui=false",
  "-c",
  "core.fsmonitor=false",
];

const VERIFY_GIT_ENV: NodeJS.ProcessEnv = {
  GIT_OPTIONAL_LOCKS: "0",
  GIT_TERMINAL_PROMPT: "0",
  LC_ALL: "C",
};

const HUNK_HEADER_RE = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/;
const OCTAL_MODE_RE = /^[0-7]{6}$/;
const STATUS_CODE_RE = /^(?:[AMDTUXB]|[RC]\d+)$/;
const DRIVE_PREFIX_RE = /^[A-Za-z]:/;

const utf8Fatal = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const utf8Lossy = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

export interface RawGitOutput {
  readonly exitCode: number;
  readonly stdout: Buffer;
  readonly stderr: string;
}

export interface RawGitOptions {
  readonly operation: string;
  readonly cwd: string;
  readonly args: ReadonlyArray<string>;
  readonly stdin?: string | undefined;
  readonly maxOutputBytes: number;
  readonly timeoutMs?: number | undefined;
}

export interface RawDiffTreeRecord {
  readonly oldMode: string;
  readonly newMode: string;
  readonly oldOid: string;
  readonly newOid: string;
  readonly status: string;
  readonly pathBytes: Buffer;
  readonly secondaryPathBytes?: Buffer | undefined;
}

export interface BatchCheckEntry {
  readonly oid: string;
  readonly type: string;
  readonly size: number;
}

export interface ChildThreadState {
  readonly quiescent: boolean;
  readonly worktreePath: string | null;
  readonly threadLink?: string | undefined;
}

export interface VerifyCheckoutDiffHooks {
  readonly afterDiffTree?: (() => Effect.Effect<void>) | undefined;
  readonly duringPolicyScan?: (() => Effect.Effect<void>) | undefined;
  readonly afterFinalGitCheck?: (() => Effect.Effect<void>) | undefined;
}

export interface VerifyCheckoutDiffInput {
  readonly nodeId: PlanNodeId;
  readonly launchAttemptId: PlanLaunchAttemptId | null;
  readonly worktreePath: string;
  readonly expectedWorktreeRealpath?: string | undefined;
  readonly baseCommitSha: PlanCommitSha;
  readonly baseSource: PlanBaseSource | null;
  readonly ownedFiles: ReadonlyArray<string>;
  readonly allowEmpty: boolean;
  readonly policy: Policy;
  readonly excludedCheckouts?: ReadonlyArray<string> | undefined;
  readonly checkChildState?: (() => Effect.Effect<ChildThreadState>) | undefined;
  readonly hooks?: VerifyCheckoutDiffHooks | undefined;
  readonly policyWorkerOptions?: PolicyScanOptions | undefined;
}

export type ResolveBaseRefResult =
  | {
      readonly ok: true;
      readonly baseCommitSha: PlanCommitSha;
      readonly headCommitSha: PlanCommitSha;
    }
  | {
      readonly ok: false;
      readonly code:
        | "invalid_base_ref"
        | "not_a_repository"
        | "base_not_found"
        | "base_not_ancestor"
        | "git_error";
      readonly detail: string;
    };

export const runRawGit = Effect.fn("PlanVerify.runRawGit")(function* (input: RawGitOptions) {
  const vcs = yield* VcsProcess.VcsProcess;
  const chunks: Array<Buffer> = [];
  const output = yield* vcs.run({
    operation: input.operation,
    command: "git",
    args: [...VERIFY_GIT_PREFIX_ARGS, ...input.args],
    cwd: input.cwd,
    ...(input.stdin === undefined ? {} : { stdin: input.stdin }),
    env: VERIFY_GIT_ENV,
    allowNonZeroExit: true,
    timeoutMs: input.timeoutMs ?? VERIFY_GIT_TIMEOUT_MS,
    maxOutputBytes: input.maxOutputBytes,
    outputMode: "error",
    onStdoutChunk: (chunk) => {
      chunks.push(Buffer.from(chunk));
    },
  });
  return {
    exitCode: output.exitCode,
    stdout: Buffer.concat(chunks),
    stderr: output.stderr,
  } satisfies RawGitOutput;
});

const decodeUtf8Fatal = (bytes: Uint8Array): string | null => {
  try {
    return utf8Fatal.decode(bytes);
  } catch {
    return null;
  }
};

const safeRealpath = (
  fs: FileSystem.FileSystem,
  targetPath: string,
): Effect.Effect<string | null> => fs.realPath(targetPath).pipe(Effect.orElseSucceed(() => null));

const sha256Hex = (data: Uint8Array): PlanDiffHash =>
  NodeCrypto.createHash("sha256").update(data).digest("hex");

const isRegularMode = (mode: string): boolean => mode === "100644" || mode === "100755";

export const isBinaryBuffer = (buf: Uint8Array): boolean => {
  const limit = Math.min(buf.byteLength, VERIFY_BINARY_PROBE_BYTES);
  for (let i = 0; i < limit; i++) {
    if (buf[i] === 0) return true;
  }
  return false;
};

export const splitTextLines = (text: string): ReadonlyArray<string> => {
  if (text.length === 0) return [];
  const trimmed = text.endsWith("\n") ? text.slice(0, -1) : text;
  return trimmed.split("\n").map((line) => (line.endsWith("\r") ? line.slice(0, -1) : line));
};

const parseStatusPorcelainZ = (raw: Buffer): ReadonlyArray<string> => {
  if (raw.length === 0) return [];
  const paths: Array<string> = [];
  let offset = 0;
  while (offset < raw.length) {
    const nul = raw.indexOf(0, offset);
    if (nul === -1) {
      const rest = raw.subarray(offset);
      if (rest.length > 0) paths.push(utf8Lossy.decode(rest));
      break;
    }
    const entry = raw.subarray(offset, nul);
    offset = nul + 1;
    if (entry.length < 4) {
      paths.push(utf8Lossy.decode(entry));
      continue;
    }
    const x = entry[0]!;
    const y = entry[1]!;
    const pathBuf = entry.subarray(3);
    paths.push(utf8Lossy.decode(pathBuf));
    const isPaired = x === 0x52 || x === 0x43 || y === 0x52 || y === 0x43;
    if (isPaired && offset < raw.length) {
      const secondNul = raw.indexOf(0, offset);
      if (secondNul === -1) {
        paths.push(utf8Lossy.decode(raw.subarray(offset)));
        break;
      }
      paths.push(utf8Lossy.decode(raw.subarray(offset, secondNul)));
      offset = secondNul + 1;
    }
  }
  return paths;
};

export const parseDiffTreeRawZ = (
  raw: Buffer,
):
  | { readonly ok: true; readonly records: ReadonlyArray<RawDiffTreeRecord> }
  | { readonly ok: false; readonly detail: string } => {
  const records: Array<RawDiffTreeRecord> = [];
  let offset = 0;
  while (offset < raw.length) {
    const headerEnd = raw.indexOf(0, offset);
    if (headerEnd === -1) {
      return { ok: false, detail: "Unterminated diff-tree record header." };
    }
    const header = raw.subarray(offset, headerEnd).toString("ascii");
    offset = headerEnd + 1;
    if (!header.startsWith(":")) {
      return { ok: false, detail: "Malformed diff-tree record header prefix." };
    }
    const parts = header.slice(1).split(" ");
    if (parts.length !== 5) {
      return { ok: false, detail: "Malformed diff-tree record header field count." };
    }
    const [oldMode, newMode, oldOid, newOid, status] = parts as [
      string,
      string,
      string,
      string,
      string,
    ];
    if (
      !OCTAL_MODE_RE.test(oldMode) ||
      !OCTAL_MODE_RE.test(newMode) ||
      !PLAN_COMMIT_SHA_PATTERN.test(oldOid) ||
      !PLAN_COMMIT_SHA_PATTERN.test(newOid) ||
      !STATUS_CODE_RE.test(status)
    ) {
      return { ok: false, detail: "Malformed diff-tree record metadata fields." };
    }
    const pathEnd = raw.indexOf(0, offset);
    if (pathEnd === -1) {
      return { ok: false, detail: "Unterminated diff-tree record path." };
    }
    const pathBytes = raw.subarray(offset, pathEnd);
    offset = pathEnd + 1;
    if (status.startsWith("R") || status.startsWith("C")) {
      const secondEnd = raw.indexOf(0, offset);
      if (secondEnd === -1) {
        return { ok: false, detail: "Unterminated diff-tree secondary path." };
      }
      const secondaryPathBytes = raw.subarray(offset, secondEnd);
      offset = secondEnd + 1;
      records.push({ oldMode, newMode, oldOid, newOid, status, pathBytes, secondaryPathBytes });
    } else {
      records.push({ oldMode, newMode, oldOid, newOid, status, pathBytes });
    }
  }
  return { ok: true, records };
};

const parseCatFileBatchCheck = (
  raw: Buffer,
  expectedOids: ReadonlyArray<string>,
):
  | { readonly ok: true; readonly entries: ReadonlyMap<string, BatchCheckEntry> }
  | { readonly ok: false; readonly detail: string } => {
  const entries = new Map<string, BatchCheckEntry>();
  let offset = 0;
  for (const expectedOid of expectedOids) {
    const nl = raw.indexOf(0x0a, offset);
    if (nl === -1) {
      return { ok: false, detail: `Incomplete cat-file --batch-check output for ${expectedOid}.` };
    }
    const line = raw.subarray(offset, nl).toString("ascii");
    offset = nl + 1;
    const parts = line.split(" ");
    if (parts.length !== 3) {
      return { ok: false, detail: `Unexpected cat-file --batch-check line for ${expectedOid}.` };
    }
    const [oid, type, sizeStr] = parts as [string, string, string];
    if (oid !== expectedOid || type !== "blob" || !/^\d+$/.test(sizeStr)) {
      return { ok: false, detail: `Invalid blob metadata for ${expectedOid}.` };
    }
    const size = Number(sizeStr);
    if (!Number.isSafeInteger(size) || size < 0) {
      return { ok: false, detail: `Invalid blob size for ${expectedOid}.` };
    }
    entries.set(oid, { oid, type, size });
  }
  if (offset !== raw.length) {
    return { ok: false, detail: "Unexpected trailing bytes in cat-file --batch-check output." };
  }
  return { ok: true, entries };
};

export const parseCatFileBatch = (
  raw: Buffer,
  expectedOids: ReadonlyArray<string>,
):
  | { readonly ok: true; readonly blobs: ReadonlyMap<string, Buffer> }
  | { readonly ok: false; readonly detail: string } => {
  const blobs = new Map<string, Buffer>();
  let offset = 0;
  for (const expectedOid of expectedOids) {
    const nl = raw.indexOf(0x0a, offset);
    if (nl === -1) {
      return { ok: false, detail: `Incomplete cat-file --batch header for ${expectedOid}.` };
    }
    const line = raw.subarray(offset, nl).toString("ascii");
    offset = nl + 1;
    const parts = line.split(" ");
    if (parts.length !== 3) {
      return { ok: false, detail: `Unexpected cat-file --batch header for ${expectedOid}.` };
    }
    const [oid, type, sizeStr] = parts as [string, string, string];
    if (oid !== expectedOid || type !== "blob" || !/^\d+$/.test(sizeStr)) {
      return { ok: false, detail: `Invalid cat-file --batch object for ${expectedOid}.` };
    }
    const size = Number(sizeStr);
    if (!Number.isSafeInteger(size) || size < 0) {
      return { ok: false, detail: `Invalid cat-file --batch size for ${expectedOid}.` };
    }
    const bodyEnd = offset + size;
    if (bodyEnd >= raw.length || raw[bodyEnd] !== 0x0a) {
      return { ok: false, detail: `Truncated cat-file --batch body for ${expectedOid}.` };
    }
    blobs.set(oid, raw.subarray(offset, bodyEnd));
    offset = bodyEnd + 1;
  }
  if (offset !== raw.length) {
    return { ok: false, detail: "Unexpected trailing bytes in cat-file --batch output." };
  }
  return { ok: true, blobs };
};

export const validateSymlinkTarget = (
  linkPath: string,
  targetBytes: Buffer,
): { readonly ok: true } | { readonly ok: false; readonly detail: string } => {
  if (targetBytes.length === 0) {
    return { ok: false, detail: `Symlink ${linkPath} has an empty target.` };
  }
  if (targetBytes.length > VERIFY_SYMLINK_TARGET_MAX_BYTES) {
    return {
      ok: false,
      detail: `Symlink ${linkPath} target exceeds ${VERIFY_SYMLINK_TARGET_MAX_BYTES} bytes.`,
    };
  }
  if (targetBytes.includes(0)) {
    return { ok: false, detail: `Symlink ${linkPath} target contains a NUL byte.` };
  }
  const target = decodeUtf8Fatal(targetBytes);
  if (target === null) {
    return { ok: false, detail: `Symlink ${linkPath} target is not valid UTF-8.` };
  }
  if (target.startsWith("/") || target.startsWith("\\") || DRIVE_PREFIX_RE.test(target)) {
    return { ok: false, detail: `Symlink ${linkPath} points to an absolute target.` };
  }
  if (target.includes("\\")) {
    return { ok: false, detail: `Symlink ${linkPath} target contains backslashes.` };
  }
  const stack = linkPath.split("/").slice(0, -1);
  for (const segment of target.split("/")) {
    if (segment === "" || segment === ".") continue;
    if (segment === "..") {
      if (stack.length === 0) {
        return { ok: false, detail: `Symlink ${linkPath} target escapes the repository.` };
      }
      stack.pop();
      continue;
    }
    stack.push(segment);
  }
  return { ok: true };
};

export const parseUnifiedBlobDiffAddedLines = (
  rawDiff: Buffer,
  newLineCount: number,
):
  | { readonly ok: true; readonly addedLines: ReadonlyArray<number> }
  | { readonly ok: false; readonly detail: string } => {
  const addedLines: Array<number> = [];
  let inHunk = false;
  let seenHunk = false;
  let hunkStart = 0;
  let hunkExpectedPlus = 0;
  let hunkSeenPlus = 0;

  const finalizeHunk = (): string | null => {
    if (!inHunk) return null;
    if (hunkSeenPlus !== hunkExpectedPlus) {
      return `Hunk at +${hunkStart} expected ${hunkExpectedPlus} added lines, got ${hunkSeenPlus}.`;
    }
    return null;
  };

  let offset = 0;
  while (offset < rawDiff.length) {
    const nl = rawDiff.indexOf(0x0a, offset);
    const lineEnd = nl === -1 ? rawDiff.length : nl;
    const lineBuf = rawDiff.subarray(offset, lineEnd);
    offset = nl === -1 ? rawDiff.length : nl + 1;

    if (lineBuf.length >= 2 && lineBuf[0] === 0x40 && lineBuf[1] === 0x40) {
      const prevErr = finalizeHunk();
      if (prevErr !== null) return { ok: false, detail: prevErr };
      const headerText = lineBuf.toString("ascii");
      const match = HUNK_HEADER_RE.exec(headerText);
      if (match === null) {
        return { ok: false, detail: `Unparseable hunk header: ${headerText.slice(0, 80)}` };
      }
      const start = Number(match[1]);
      const count = match[2] === undefined ? 1 : Number(match[2]);
      if (!Number.isSafeInteger(start) || !Number.isSafeInteger(count) || count < 0) {
        return { ok: false, detail: `Invalid hunk range in header: ${headerText.slice(0, 80)}` };
      }
      if (count > 0 && (start < 1 || start + count - 1 > newLineCount)) {
        return {
          ok: false,
          detail: `Hunk range +${start},${count} exceeds blob line count ${newLineCount}.`,
        };
      }
      inHunk = true;
      seenHunk = true;
      hunkStart = start;
      hunkExpectedPlus = count;
      hunkSeenPlus = 0;
      continue;
    }

    if (!inHunk) continue;

    if (lineBuf.length === 0) {
      return { ok: false, detail: "Unexpected empty line inside diff hunk." };
    }
    const prefix = lineBuf[0]!;
    if (prefix === 0x2b) {
      hunkSeenPlus += 1;
      if (hunkSeenPlus > hunkExpectedPlus) {
        return {
          ok: false,
          detail: `Hunk at +${hunkStart} exceeded expected ${hunkExpectedPlus} added lines.`,
        };
      }
      addedLines.push(hunkStart + hunkSeenPlus - 1);
    } else if (prefix === 0x2d || prefix === 0x5c) {
      continue;
    } else {
      return {
        ok: false,
        detail: `Unexpected diff hunk line prefix 0x${prefix.toString(16)}.`,
      };
    }
  }

  const finalErr = finalizeHunk();
  if (finalErr !== null) return { ok: false, detail: finalErr };
  if (!seenHunk) {
    return { ok: false, detail: "Blob diff produced no hunks for differing OIDs." };
  }
  return { ok: true, addedLines };
};

export const resolveExplicitBaseRef = Effect.fn("PlanVerify.resolveExplicitBaseRef")(function* (
  worktreePath: string,
  baseRef: string,
): Effect.fn.Return<ResolveBaseRefResult, never, VcsProcess.VcsProcess | FileSystem.FileSystem> {
  if (!PLAN_BASE_REF_PATTERN.test(baseRef)) {
    return {
      ok: false,
      code: "invalid_base_ref",
      detail:
        "baseRef must match ^[A-Za-z0-9._/@^~][A-Za-z0-9._/@^~-]{0,199}$ and not start with '-'.",
    };
  }

  const fs = yield* FileSystem.FileSystem;
  const realWorktree = yield* safeRealpath(fs, worktreePath);
  if (realWorktree === null) {
    return {
      ok: false,
      code: "not_a_repository",
      detail: `Worktree path does not exist: ${worktreePath}`,
    };
  }

  const topLevelRes = yield* runRawGit({
    operation: "PlanVerify.resolveBaseRef.topLevel",
    cwd: realWorktree,
    args: ["rev-parse", "--show-toplevel"],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (topLevelRes === null || topLevelRes.exitCode !== 0) {
    return {
      ok: false,
      code: "not_a_repository",
      detail: `Path is not inside a git worktree: ${worktreePath}`,
    };
  }

  const headRes = yield* runRawGit({
    operation: "PlanVerify.resolveBaseRef.head",
    cwd: realWorktree,
    args: ["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (headRes === null || headRes.exitCode !== 0) {
    return {
      ok: false,
      code: "git_error",
      detail: "Unable to resolve HEAD commit in worktree.",
    };
  }

  const headCommitSha = headRes.stdout.toString("ascii").trim();
  if (!PLAN_COMMIT_SHA_PATTERN.test(headCommitSha)) {
    return {
      ok: false,
      code: "git_error",
      detail: "Resolved HEAD commit OID is invalid.",
    };
  }

  const baseRes = yield* runRawGit({
    operation: "PlanVerify.resolveBaseRef.base",
    cwd: realWorktree,
    args: ["rev-parse", "--verify", "--end-of-options", `${baseRef}^{commit}`],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (baseRes === null || baseRes.exitCode !== 0) {
    return {
      ok: false,
      code: "base_not_found",
      detail: `Base ref "${baseRef}" could not be resolved to a commit.`,
    };
  }

  const baseCommitSha = baseRes.stdout.toString("ascii").trim();
  if (!PLAN_COMMIT_SHA_PATTERN.test(baseCommitSha)) {
    return {
      ok: false,
      code: "base_not_found",
      detail: `Base ref "${baseRef}" resolved to an invalid commit OID.`,
    };
  }

  const ancestorRes = yield* runRawGit({
    operation: "PlanVerify.resolveBaseRef.isAncestor",
    cwd: realWorktree,
    args: ["merge-base", "--is-ancestor", "--end-of-options", baseCommitSha, headCommitSha],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (ancestorRes === null) {
    return {
      ok: false,
      code: "git_error",
      detail: "Failed to check base commit ancestry.",
    };
  }
  if (ancestorRes.exitCode === 1) {
    return {
      ok: false,
      code: "base_not_ancestor",
      detail: `Base commit ${baseCommitSha} is not an ancestor of HEAD ${headCommitSha}.`,
    };
  }
  if (ancestorRes.exitCode !== 0) {
    return {
      ok: false,
      code: "git_error",
      detail: `git merge-base --is-ancestor failed with exit code ${ancestorRes.exitCode}.`,
    };
  }

  return { ok: true, baseCommitSha, headCommitSha };
});

interface MutableVerifyState {
  head: PlanCommitSha | null;
  diffHash: PlanDiffHash | null;
  changed: Array<string>;
  changedCount: number;
  strays: Array<string>;
  dirty: Array<string>;
  violations: Array<PlanPolicyViolation>;
  violationsCount: number;
  violationsTruncated: boolean;
  policyErrors: Array<PlanVerifyError>;
  scannedFiles: number;
  totalBytes: number;
  unscanned: Array<string>;
  binary: Array<string>;
}

const buildVerifyResult = (
  input: VerifyCheckoutDiffInput,
  state: MutableVerifyState,
): PlanVerifyResult => {
  const cap = PLAN_LIMITS.maxVerifyListItems;
  const stats: PlanVerifyStats = {
    changedCount: state.changedCount,
    scannedFiles: state.scannedFiles,
    totalBytes: state.totalBytes,
    unscanned: state.unscanned.slice(0, cap),
    unscannedCount: state.unscanned.length,
    binary: state.binary.slice(0, cap),
    binaryCount: state.binary.length,
    ...(state.violationsTruncated ? { violationsTruncated: true } : {}),
  };
  const ok =
    state.strays.length === 0 &&
    state.dirty.length === 0 &&
    state.violationsCount === 0 &&
    state.policyErrors.length === 0;
  return {
    ok,
    nodeId: input.nodeId,
    launchAttemptId: input.launchAttemptId,
    base: input.baseCommitSha,
    baseSource: input.baseSource,
    head: state.head,
    diffHash: state.diffHash,
    changed: state.changed.slice(0, cap),
    changedCount: state.changedCount,
    strays: state.strays.slice(0, cap),
    straysCount: state.strays.length,
    dirty: state.dirty.slice(0, cap),
    dirtyCount: state.dirty.length,
    violations: state.violations.slice(0, cap),
    violationsCount: state.violationsCount,
    policyErrors: state.policyErrors,
    stats,
    stamped: false,
    done: false,
  };
};

interface TextCandidate {
  readonly path: string;
  readonly oldMode: string;
  readonly newMode: string;
  readonly oldOid: string;
  readonly newOid: string;
  readonly status: string;
  readonly isRegularToRegularModify: boolean;
  readonly ruleIds: ReadonlyArray<string>;
  readonly builtins: ReadonlyArray<Policy["builtins"][number]>;
  readonly needsAddedLines: boolean;
}

type WorktreeFreshnessResult =
  | { readonly ok: true }
  | { readonly ok: false; readonly detail: string; readonly dirty?: ReadonlyArray<string> };

export const verifyWorktreeFreshness = Effect.fn("PlanVerify.verifyWorktreeFreshness")(function* (
  worktreePath: string,
  expectedHead: string,
  expectedRealWorktree: string = worktreePath,
): Effect.fn.Return<WorktreeFreshnessResult, never, VcsProcess.VcsProcess | FileSystem.FileSystem> {
  const fs = yield* FileSystem.FileSystem;
  const currentReal = yield* safeRealpath(fs, worktreePath);
  if (currentReal === null || currentReal !== expectedRealWorktree) {
    return { ok: false, detail: "Worktree realpath changed during verification." };
  }

  const headCheck = yield* runRawGit({
    operation: "PlanVerify.finalCheck.head",
    cwd: expectedRealWorktree,
    args: ["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (headCheck === null || headCheck.exitCode !== 0) {
    return { ok: false, detail: "Failed to re-verify HEAD after verification." };
  }
  const currentHead = headCheck.stdout.toString("ascii").trim();
  if (currentHead !== expectedHead) {
    return {
      ok: false,
      detail: `HEAD moved during verification (${expectedHead} -> ${currentHead}).`,
    };
  }

  const statusCheck = yield* runRawGit({
    operation: "PlanVerify.finalCheck.status",
    cwd: expectedRealWorktree,
    args: [
      "status",
      "--porcelain=v1",
      "-z",
      "--untracked-files=all",
      "--ignore-submodules=none",
      "--no-renames",
    ],
    maxOutputBytes: STATUS_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (statusCheck === null || statusCheck.exitCode !== 0) {
    return { ok: false, detail: "Failed to re-verify clean working tree after verification." };
  }
  if (statusCheck.stdout.length > 0) {
    const dirtyPaths = parseStatusPorcelainZ(statusCheck.stdout);
    return {
      ok: false,
      detail: `Working tree became dirty during verification (${dirtyPaths.length} path(s)).`,
      dirty: dirtyPaths,
    };
  }

  return { ok: true };
});

const runFinalRecheck = Effect.fn("PlanVerify.runFinalRecheck")(function* (
  fs: FileSystem.FileSystem,
  input: VerifyCheckoutDiffInput,
  realWorktree: string,
  expectedHead: PlanCommitSha,
  state: MutableVerifyState,
) {
  const fresh = yield* verifyWorktreeFreshness(input.worktreePath, expectedHead, realWorktree);
  if (!fresh.ok) {
    if (fresh.dirty !== undefined) state.dirty.push(...fresh.dirty);
    state.policyErrors.push({
      code: "checkout_changed",
      detail: fresh.detail,
    });
    return;
  }

  if (input.hooks?.afterFinalGitCheck !== undefined) {
    yield* input.hooks.afterFinalGitCheck();
  }

  if (input.checkChildState !== undefined) {
    const child = yield* input.checkChildState();
    if (!child.quiescent) {
      state.policyErrors.push({
        code: "lane_active",
        detail: `${child.threadLink ?? "Child thread"} is still working; verify after it stops.`,
      });
      return;
    }
    if (child.worktreePath === null) {
      state.policyErrors.push({
        code: "checkout_changed",
        detail: "Child thread worktreePath was cleared during verification.",
      });
      return;
    }
    const childReal = yield* safeRealpath(fs, child.worktreePath);
    if (childReal === null || childReal !== realWorktree) {
      state.policyErrors.push({
        code: "checkout_changed",
        detail: "Child thread worktreePath changed during verification.",
      });
    }
  }
});

export const verifyCheckoutDiff = Effect.fn("PlanVerify.verifyCheckoutDiff")(function* (
  input: VerifyCheckoutDiffInput,
): Effect.fn.Return<PlanVerifyResult, never, VcsProcess.VcsProcess | FileSystem.FileSystem> {
  const fs = yield* FileSystem.FileSystem;
  const state: MutableVerifyState = {
    head: null,
    diffHash: null,
    changed: [],
    changedCount: 0,
    strays: [],
    dirty: [],
    violations: [],
    violationsCount: 0,
    violationsTruncated: false,
    policyErrors: [],
    scannedFiles: 0,
    totalBytes: 0,
    unscanned: [],
    binary: [],
  };

  if (input.checkChildState !== undefined) {
    const child = yield* input.checkChildState();
    if (!child.quiescent) {
      state.policyErrors.push({
        code: "lane_active",
        detail: `${child.threadLink ?? "Child thread"} is still working; verify after it stops.`,
      });
      return buildVerifyResult(input, state);
    }
  }

  const realWorktree = yield* safeRealpath(fs, input.worktreePath);
  const expectedReal = input.expectedWorktreeRealpath ?? input.worktreePath;
  if (realWorktree === null || realWorktree !== expectedReal) {
    state.policyErrors.push({
      code: "checkout_moved",
      detail: `Worktree realpath does not match bound path (${input.worktreePath}).`,
    });
    return buildVerifyResult(input, state);
  }

  if (input.excludedCheckouts !== undefined && input.excludedCheckouts.length > 0) {
    for (const excluded of input.excludedCheckouts) {
      const excludedReal = (yield* safeRealpath(fs, excluded)) ?? excluded;
      if (excludedReal === realWorktree) {
        state.policyErrors.push({
          code: "shared_checkout",
          detail: "File-owning nodes require an isolated worktree.",
        });
        return buildVerifyResult(input, state);
      }
    }
  }

  const topLevelRes = yield* runRawGit({
    operation: "PlanVerify.topLevel",
    cwd: realWorktree,
    args: ["rev-parse", "--show-toplevel"],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (topLevelRes === null || topLevelRes.exitCode !== 0) {
    state.policyErrors.push({
      code: "not_a_repository",
      detail: `Path is not a git worktree: ${realWorktree}`,
    });
    return buildVerifyResult(input, state);
  }

  const topLevelDecoded = decodeUtf8Fatal(topLevelRes.stdout);
  if (topLevelDecoded === null) {
    state.policyErrors.push({
      code: "not_a_repository",
      detail: "git rev-parse --show-toplevel returned non-UTF-8 output.",
    });
    return buildVerifyResult(input, state);
  }
  const topLevelPath = topLevelDecoded.replace(/\r?\n$/, "");
  const realTopLevel = yield* safeRealpath(fs, topLevelPath);
  if (realTopLevel === null || realTopLevel !== realWorktree) {
    state.policyErrors.push({
      code: "not_a_repository",
      detail: "Worktree path is not the git repository toplevel.",
    });
    return buildVerifyResult(input, state);
  }

  const headRes = yield* runRawGit({
    operation: "PlanVerify.head",
    cwd: realWorktree,
    args: ["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (headRes === null || headRes.exitCode !== 0) {
    state.policyErrors.push({
      code: "not_a_repository",
      detail: "Unable to resolve HEAD commit in worktree.",
    });
    return buildVerifyResult(input, state);
  }
  const head = headRes.stdout.toString("ascii").trim();
  if (!PLAN_COMMIT_SHA_PATTERN.test(head)) {
    state.policyErrors.push({
      code: "not_a_repository",
      detail: "Resolved HEAD is not a valid commit OID.",
    });
    return buildVerifyResult(input, state);
  }
  state.head = head;

  if (!PLAN_COMMIT_SHA_PATTERN.test(input.baseCommitSha)) {
    state.policyErrors.push({
      code: "base_not_ancestor",
      detail: "Base commit SHA is invalid.",
    });
    return buildVerifyResult(input, state);
  }

  const ancestorRes = yield* runRawGit({
    operation: "PlanVerify.isAncestor",
    cwd: realWorktree,
    args: ["merge-base", "--is-ancestor", "--end-of-options", input.baseCommitSha, head],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (ancestorRes === null || ancestorRes.exitCode !== 0) {
    state.policyErrors.push({
      code: "base_not_ancestor",
      detail: `Base commit ${input.baseCommitSha} is not an ancestor of HEAD ${head}.`,
    });
    return buildVerifyResult(input, state);
  }

  const statusRes = yield* runRawGit({
    operation: "PlanVerify.status",
    cwd: realWorktree,
    args: [
      "status",
      "--porcelain=v1",
      "-z",
      "--untracked-files=all",
      "--ignore-submodules=none",
      "--no-renames",
    ],
    maxOutputBytes: STATUS_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (statusRes === null || statusRes.exitCode !== 0) {
    state.policyErrors.push({
      code: "dirty",
      detail: "Failed to inspect working tree status.",
    });
    return buildVerifyResult(input, state);
  }
  if (statusRes.stdout.length > 0) {
    const dirtyPaths = parseStatusPorcelainZ(statusRes.stdout);
    state.dirty.push(...dirtyPaths);
    state.policyErrors.push({
      code: "dirty",
      detail: `Working tree has ${dirtyPaths.length} uncommitted or untracked path(s).`,
    });
    return buildVerifyResult(input, state);
  }

  const diffTreeRes = yield* runRawGit({
    operation: "PlanVerify.diffTree",
    cwd: realWorktree,
    args: [
      "diff-tree",
      "-r",
      "-z",
      "--raw",
      "--no-abbrev",
      "--full-index",
      "--no-renames",
      "--no-commit-id",
      "--end-of-options",
      input.baseCommitSha,
      head,
    ],
    maxOutputBytes: DIFF_TREE_GIT_OUTPUT_BYTES,
  }).pipe(Effect.orElseSucceed(() => null));

  if (diffTreeRes === null || diffTreeRes.exitCode !== 0) {
    state.policyErrors.push({
      code: "scan_incomplete",
      detail: "git diff-tree failed or exceeded output limit.",
    });
    return buildVerifyResult(input, state);
  }

  state.diffHash = sha256Hex(diffTreeRes.stdout);

  const parsedDiffTree = parseDiffTreeRawZ(diffTreeRes.stdout);
  if (!parsedDiffTree.ok) {
    state.policyErrors.push({
      code: "unparseable_patch",
      detail: parsedDiffTree.detail,
    });
    return buildVerifyResult(input, state);
  }

  const records = parsedDiffTree.records;
  state.changedCount = records.length;

  if (records.length === 0) {
    if (!input.allowEmpty) {
      state.policyErrors.push({
        code: "empty_diff",
        detail: "No committed changes found between base and HEAD.",
      });
      return buildVerifyResult(input, state);
    }
    if (input.hooks?.duringPolicyScan !== undefined) {
      yield* input.hooks.duringPolicyScan();
    }
    yield* runFinalRecheck(fs, input, realWorktree, head, state);
    return buildVerifyResult(input, state);
  }

  // Enforce 400-record cap immediately after parsing diff-tree, before any cat-file read.
  if (records.length > PLAN_LIMITS.maxVerifyChangedFiles) {
    state.policyErrors.push({
      code: "scan_incomplete",
      files: records.length,
      detail: `Changed file count (${records.length}) exceeds the ${PLAN_LIMITS.maxVerifyChangedFiles}-file verification cap.`,
    });
    return buildVerifyResult(input, state);
  }

  if (input.hooks?.afterDiffTree !== undefined) {
    yield* input.hooks.afterDiffTree();
  }

  const parsedOwned: Array<ParsedOwnedPattern> = [];
  for (const rawPattern of input.ownedFiles) {
    const parsed = parseOwnedPattern(rawPattern);
    if (parsed.ok) parsedOwned.push(parsed.pattern);
  }

  const parsedRuleGlobs = new Map<string, ParsedOwnedPattern | null>();
  for (const rule of input.policy.rules) {
    if (rule.pathGlob === undefined) {
      parsedRuleGlobs.set(rule.id, null);
    } else {
      const parsed = parseOwnedPattern(rule.pathGlob);
      parsedRuleGlobs.set(rule.id, parsed.ok ? parsed.pattern : null);
    }
  }

  const changedSet = new Set<string>();
  const straySet = new Set<string>();
  const symlinkRecords: Array<{ readonly path: string; readonly newOid: string }> = [];
  const textCandidates: Array<TextCandidate> = [];

  const checkOwnedPath = (pathBytes: Buffer): string | null => {
    const decoded = decodeUtf8Fatal(pathBytes);
    if (decoded === null) {
      const display = utf8Lossy.decode(pathBytes);
      state.policyErrors.push({
        code: "unsafe_path",
        path: display,
        detail: "Changed path is not valid UTF-8.",
      });
      return null;
    }
    const valid = parseRepoPath(decoded);
    if (!valid.ok) {
      state.policyErrors.push({
        code: "unsafe_path",
        path: decoded,
        detail: `Changed path failed safety validation: ${valid.reason}.`,
      });
      return null;
    }
    if (!changedSet.has(valid.path)) {
      changedSet.add(valid.path);
      state.changed.push(valid.path);
    }
    const isOwned = parsedOwned.some((pattern) => matchesOwnedPattern(pattern, valid.path));
    if (!isOwned && !straySet.has(valid.path)) {
      straySet.add(valid.path);
      state.strays.push(valid.path);
    }
    return valid.path;
  };

  for (const record of records) {
    const primaryPath = checkOwnedPath(record.pathBytes);
    const targetPath =
      record.secondaryPathBytes !== undefined
        ? checkOwnedPath(record.secondaryPathBytes)
        : primaryPath;
    if (targetPath === null) continue;

    if (record.status === "D" || record.newMode === "000000") continue;
    if (record.newMode === "160000") continue;
    if (record.newMode === "120000") {
      symlinkRecords.push({ path: targetPath, newOid: record.newOid });
      continue;
    }
    if (!isRegularMode(record.newMode)) {
      state.policyErrors.push({
        code: "unsafe_path",
        path: targetPath,
        detail: `Unsupported git file mode ${record.newMode}.`,
      });
      continue;
    }

    const matchingRuleIds: Array<string> = [];
    let needsAddedLines = false;
    for (const rule of input.policy.rules) {
      if (rule.pathGlob !== undefined) {
        const glob = parsedRuleGlobs.get(rule.id);
        if (glob === null || glob === undefined || !matchesOwnedPattern(glob, targetPath)) {
          continue;
        }
      }
      matchingRuleIds.push(rule.id);
      if (rule.scope === "added_lines") needsAddedLines = true;
    }
    const matchingBuiltins = input.policy.builtins.filter((builtin) =>
      isBuiltinApplicablePath(builtin, targetPath),
    );
    if (matchingBuiltins.length > 0) needsAddedLines = true;

    if (matchingRuleIds.length === 0 && matchingBuiltins.length === 0) {
      state.unscanned.push(targetPath);
      continue;
    }

    const isRegularToRegularModify =
      record.status !== "A" && isRegularMode(record.oldMode) && isRegularMode(record.newMode);

    textCandidates.push({
      path: targetPath,
      oldMode: record.oldMode,
      newMode: record.newMode,
      oldOid: record.oldOid,
      newOid: record.newOid,
      status: record.status,
      isRegularToRegularModify,
      ruleIds: matchingRuleIds,
      builtins: matchingBuiltins,
      needsAddedLines,
    });
  }

  state.changed.sort(compareUtf8);
  state.strays.sort(compareUtf8);
  state.unscanned.sort(compareUtf8);
  state.changedCount = Math.max(records.length, state.changed.length);

  if (symlinkRecords.length > 0) {
    const uniqueSymlinkOids = [...new Set(symlinkRecords.map((item) => item.newOid))];
    const symlinkCheckRes = yield* runRawGit({
      operation: "PlanVerify.symlinkBatchCheck",
      cwd: realWorktree,
      args: ["cat-file", "--batch-check"],
      stdin: `${uniqueSymlinkOids.join("\n")}\n`,
      maxOutputBytes: BATCH_CHECK_OUTPUT_BYTES,
    }).pipe(Effect.orElseSucceed(() => null));

    if (symlinkCheckRes === null || symlinkCheckRes.exitCode !== 0) {
      state.policyErrors.push({
        code: "symlink_escape",
        detail: "Failed to inspect symlink target sizes.",
      });
    } else {
      const parsedSizes = parseCatFileBatchCheck(symlinkCheckRes.stdout, uniqueSymlinkOids);
      if (!parsedSizes.ok) {
        state.policyErrors.push({
          code: "symlink_escape",
          detail: parsedSizes.detail,
        });
      } else {
        const readableOids: Array<string> = [];
        const oversizedOids = new Set<string>();
        for (const item of symlinkRecords) {
          const meta = parsedSizes.entries.get(item.newOid);
          if (meta === undefined || meta.size > VERIFY_SYMLINK_TARGET_MAX_BYTES) {
            oversizedOids.add(item.newOid);
            state.policyErrors.push({
              code: "symlink_escape",
              path: item.path,
              ...(meta === undefined ? {} : { size: meta.size }),
              detail: `Symlink ${item.path} target exceeds ${VERIFY_SYMLINK_TARGET_MAX_BYTES} bytes.`,
            });
          } else if (!readableOids.includes(item.newOid)) {
            readableOids.push(item.newOid);
          }
        }

        if (readableOids.length > 0) {
          const symlinkReadRes = yield* runRawGit({
            operation: "PlanVerify.symlinkBatchRead",
            cwd: realWorktree,
            args: ["cat-file", "--batch"],
            stdin: `${readableOids.join("\n")}\n`,
            maxOutputBytes: SYMLINK_BATCH_READ_OUTPUT_BYTES,
          }).pipe(Effect.orElseSucceed(() => null));

          if (symlinkReadRes === null || symlinkReadRes.exitCode !== 0) {
            state.policyErrors.push({
              code: "symlink_escape",
              detail: "Failed to read symlink target blobs.",
            });
          } else {
            const parsedBlobs = parseCatFileBatch(symlinkReadRes.stdout, readableOids);
            if (!parsedBlobs.ok) {
              state.policyErrors.push({
                code: "symlink_escape",
                detail: parsedBlobs.detail,
              });
            } else {
              for (const item of symlinkRecords) {
                if (oversizedOids.has(item.newOid)) continue;
                const blob = parsedBlobs.blobs.get(item.newOid);
                if (blob === undefined) {
                  state.policyErrors.push({
                    code: "symlink_escape",
                    path: item.path,
                    detail: `Missing symlink target blob for ${item.path}.`,
                  });
                  continue;
                }
                const checked = validateSymlinkTarget(item.path, blob);
                if (!checked.ok) {
                  state.policyErrors.push({
                    code: "symlink_escape",
                    path: item.path,
                    detail: checked.detail,
                  });
                }
              }
            }
          }
        }
      }
    }
  }

  let scanBlocked = false;
  const policyFiles: Array<PolicyScanFile> = [];

  if (textCandidates.length > 0) {
    const preflightOids: Array<string> = [];
    const preflightSet = new Set<string>();
    const addPreflightOid = (oid: string) => {
      if (!preflightSet.has(oid)) {
        preflightSet.add(oid);
        preflightOids.push(oid);
      }
    };
    for (const candidate of textCandidates) {
      addPreflightOid(candidate.newOid);
      if (candidate.isRegularToRegularModify && candidate.oldOid !== candidate.newOid) {
        addPreflightOid(candidate.oldOid);
      }
    }

    const batchCheckRes = yield* runRawGit({
      operation: "PlanVerify.blobBatchCheck",
      cwd: realWorktree,
      args: ["cat-file", "--batch-check"],
      stdin: `${preflightOids.join("\n")}\n`,
      maxOutputBytes: BATCH_CHECK_OUTPUT_BYTES,
    }).pipe(Effect.orElseSucceed(() => null));

    if (batchCheckRes === null || batchCheckRes.exitCode !== 0) {
      scanBlocked = true;
      state.policyErrors.push({
        code: "scan_incomplete",
        detail: "git cat-file --batch-check failed while preflighting blob sizes.",
      });
    } else {
      const parsedSizes = parseCatFileBatchCheck(batchCheckRes.stdout, preflightOids);
      if (!parsedSizes.ok) {
        scanBlocked = true;
        state.policyErrors.push({
          code: "scan_incomplete",
          detail: parsedSizes.detail,
        });
      } else {
        let totalBytes = 0;
        for (const candidate of textCandidates) {
          const newMeta = parsedSizes.entries.get(candidate.newOid);
          if (newMeta === undefined) {
            scanBlocked = true;
            state.policyErrors.push({
              code: "scan_incomplete",
              path: candidate.path,
              detail: `Missing new blob metadata for ${candidate.path}.`,
            });
            continue;
          }
          if (newMeta.size > PLAN_LIMITS.maxVerifyFileBytes) {
            scanBlocked = true;
            state.policyErrors.push({
              code: "scan_incomplete",
              path: candidate.path,
              size: newMeta.size,
              detail: `New blob for ${candidate.path} (${newMeta.size} B) exceeds ${PLAN_LIMITS.maxVerifyFileBytes} B limit.`,
            });
          }
          totalBytes += newMeta.size;

          if (candidate.isRegularToRegularModify && candidate.oldOid !== candidate.newOid) {
            const oldMeta = parsedSizes.entries.get(candidate.oldOid);
            if (oldMeta === undefined) {
              scanBlocked = true;
              state.policyErrors.push({
                code: "scan_incomplete",
                path: candidate.path,
                detail: `Missing old blob metadata for ${candidate.path}.`,
              });
              continue;
            }
            if (oldMeta.size > PLAN_LIMITS.maxVerifyFileBytes) {
              scanBlocked = true;
              state.policyErrors.push({
                code: "scan_incomplete",
                path: candidate.path,
                size: oldMeta.size,
                detail: `Old blob for ${candidate.path} (${oldMeta.size} B) exceeds ${PLAN_LIMITS.maxVerifyFileBytes} B limit.`,
              });
            }
            totalBytes += oldMeta.size;
          }
        }

        state.totalBytes = totalBytes;
        if (totalBytes > PLAN_LIMITS.maxVerifyTotalBytes) {
          scanBlocked = true;
          state.policyErrors.push({
            code: "scan_incomplete",
            totalBytes,
            detail: `Total in-scope old+new bytes (${totalBytes} B) exceed ${PLAN_LIMITS.maxVerifyTotalBytes} B limit.`,
          });
        }
      }
    }

    if (!scanBlocked) {
      const uniqueNewOids = [...new Set(textCandidates.map((item) => item.newOid))];
      const batchReadRes = yield* runRawGit({
        operation: "PlanVerify.blobBatchRead",
        cwd: realWorktree,
        args: ["cat-file", "--batch"],
        stdin: `${uniqueNewOids.join("\n")}\n`,
        maxOutputBytes: BATCH_READ_OUTPUT_BYTES,
      }).pipe(Effect.orElseSucceed(() => null));

      if (batchReadRes === null || batchReadRes.exitCode !== 0) {
        scanBlocked = true;
        state.policyErrors.push({
          code: "scan_incomplete",
          detail: "git cat-file --batch failed while reading in-scope blobs.",
        });
      } else {
        const parsedBlobs = parseCatFileBatch(batchReadRes.stdout, uniqueNewOids);
        if (!parsedBlobs.ok) {
          scanBlocked = true;
          state.policyErrors.push({
            code: "scan_incomplete",
            detail: parsedBlobs.detail,
          });
        } else {
          for (const candidate of textCandidates) {
            const rawBlob = parsedBlobs.blobs.get(candidate.newOid);
            if (rawBlob === undefined) {
              scanBlocked = true;
              state.policyErrors.push({
                code: "scan_incomplete",
                path: candidate.path,
                detail: `Missing blob content for ${candidate.path}.`,
              });
              continue;
            }
            if (isBinaryBuffer(rawBlob)) {
              state.binary.push(candidate.path);
              continue;
            }
            const text = decodeUtf8Fatal(rawBlob);
            if (text === null) {
              state.binary.push(candidate.path);
              continue;
            }
            const lines = splitTextLines(text);
            let addedLines: "all" | ReadonlyArray<number>;
            if (!candidate.isRegularToRegularModify) {
              addedLines = "all";
            } else if (candidate.oldOid === candidate.newOid || !candidate.needsAddedLines) {
              addedLines = [];
            } else {
              const perFileDiffRes = yield* runRawGit({
                operation: "PlanVerify.blobDiff",
                cwd: realWorktree,
                args: [
                  "diff",
                  "--inter-hunk-context=0",
                  "-U0",
                  "--no-renames",
                  "--no-color",
                  "--no-ext-diff",
                  "--no-textconv",
                  "--text",
                  "--diff-algorithm=myers",
                  "--no-indent-heuristic",
                  "--full-index",
                  "--end-of-options",
                  candidate.oldOid,
                  candidate.newOid,
                ],
                maxOutputBytes: PER_FILE_DIFF_OUTPUT_BYTES,
              }).pipe(Effect.orElseSucceed(() => null));

              if (perFileDiffRes === null || perFileDiffRes.exitCode !== 0) {
                scanBlocked = true;
                state.policyErrors.push({
                  code: "unparseable_patch",
                  path: candidate.path,
                  detail: `Per-file blob diff failed for ${candidate.path}.`,
                });
                continue;
              }
              const parsedAdded = parseUnifiedBlobDiffAddedLines(
                perFileDiffRes.stdout,
                lines.length,
              );
              if (!parsedAdded.ok) {
                scanBlocked = true;
                state.policyErrors.push({
                  code: "unparseable_patch",
                  path: candidate.path,
                  detail: parsedAdded.detail,
                });
                continue;
              }
              addedLines = parsedAdded.addedLines;
            }

            policyFiles.push({
              path: candidate.path,
              lines,
              addedLines,
              ruleIds: candidate.ruleIds,
              builtins: candidate.builtins,
            });
          }
        }
      }
    }
  }

  state.binary.sort(compareUtf8);
  state.scannedFiles = policyFiles.length;

  if (input.hooks?.duringPolicyScan !== undefined) {
    yield* input.hooks.duringPolicyScan();
  }

  if (!scanBlocked && policyFiles.length > 0) {
    const scanRules: ReadonlyArray<PolicyScanRule> = input.policy.rules.map((rule) => ({
      id: rule.id,
      description: rule.description,
      pattern: rule.pattern,
      ...(rule.flags === undefined ? {} : { flags: rule.flags }),
      scope: rule.scope,
    }));

    const scanOutcome = yield* runPolicyScan(
      {
        rules: scanRules,
        builtins: input.policy.builtins,
        files: policyFiles,
      },
      input.policyWorkerOptions,
    ).pipe(
      Effect.map((result) => ({ ok: true as const, result })),
      Effect.catch((err) => Effect.succeed({ ok: false as const, error: err })),
    );

    if (!scanOutcome.ok) {
      const err = scanOutcome.error;
      if (err.code === "policy_timeout") {
        state.policyErrors.push({ code: "policy_timeout", detail: err.message });
      } else if (err.code === "input_too_large") {
        state.policyErrors.push({
          code: "scan_incomplete",
          ...(err.bytes === undefined ? {} : { totalBytes: err.bytes }),
          detail: err.message,
        });
      } else {
        state.policyErrors.push({ code: "policy_crash", detail: err.message });
      }
    } else {
      const { violations, truncated } = scanOutcome.result;
      state.violationsCount = violations.length;
      state.violationsTruncated = truncated || violations.length > PLAN_LIMITS.maxVerifyListItems;
      for (const v of violations.slice(0, PLAN_LIMITS.maxVerifyListItems)) {
        state.violations.push({
          ruleId: v.ruleId,
          path: v.path,
          line: v.line,
          text: v.text,
        });
      }
    }
  }

  yield* runFinalRecheck(fs, input, realWorktree, head, state);

  return buildVerifyResult(input, state);
});
