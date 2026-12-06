import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import {
  gitCommonDir,
  realPathOrSelf,
  resolveRegisteredWorktree,
} from "../../vcs/projectWorktree.ts";
import { PLAN_LIMITS } from "./planWire.ts";

export interface AuthorizedWorkspace {
  readonly path: string;
  readonly commonDir: string;
}

export type WorkspaceAuthResult =
  | { readonly ok: true; readonly workspace: AuthorizedWorkspace }
  | { readonly ok: false; readonly detail: string };

export interface TrustedProject {
  readonly workspaceRoot: string;
  readonly trackedFolders?: ReadonlyArray<{ readonly path: string }> | undefined;
}

const ABSOLUTE_PATH = /^(?:\/|[A-Za-z]:[\\/])/;

const isCanonicalAbsolute = (path: string): boolean =>
  ABSOLUTE_PATH.test(path) &&
  path.length <= PLAN_LIMITS.maxWorkspacePath &&
  !path.includes("\0") &&
  !path.includes("\\") &&
  !/\/\/|\/\.{0,2}(?:\/|$)/.test(path) &&
  (path === "/" || !path.endsWith("/"));

const isToplevel = Effect.fn("planWorkspace.isToplevel")(function* (directory: string) {
  const git = yield* GitVcsDriver.GitVcsDriver;
  const fileSystem = yield* FileSystem.FileSystem;
  const result = yield* git
    .execute({
      operation: "planWorkspace.isToplevel",
      cwd: directory,
      args: ["rev-parse", "--show-toplevel"],
      allowNonZeroExit: true,
      timeoutMs: 5_000,
    })
    .pipe(Effect.orElseSucceed(() => null));
  if (result === null || result.exitCode !== 0) return false;
  const top = yield* realPathOrSelf(fileSystem, result.stdout.trim());
  return top === (yield* realPathOrSelf(fileSystem, directory));
});

/** The project's repositories a plan workspace may belong to; no directory scanning. */
export const trustedReposOf = Effect.fn("planWorkspace.trustedReposOf")(function* (
  project: TrustedProject,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const rootReal = yield* realPathOrSelf(fileSystem, project.workspaceRoot);
  if (yield* isToplevel(rootReal)) return [rootReal];
  const repos: Array<string> = [];
  for (const folder of project.trackedFolders ?? []) {
    const real = yield* realPathOrSelf(fileSystem, folder.path);
    if (!real.startsWith(`${rootReal}/`) || repos.includes(real)) continue;
    if (yield* isToplevel(real)) repos.push(real);
  }
  return repos;
});

export const authorizeWorkspacePath = Effect.fn("planWorkspace.authorizeWorkspacePath")(
  function* (input: {
    readonly path: string;
    readonly trustedRepos: ReadonlyArray<string>;
    readonly expected?: AuthorizedWorkspace | null | undefined;
  }): Effect.fn.Return<
    WorkspaceAuthResult,
    never,
    GitVcsDriver.GitVcsDriver | FileSystem.FileSystem
  > {
    const fileSystem = yield* FileSystem.FileSystem;
    const invalid = (detail: string) => ({ ok: false, detail }) as const;
    if (!isCanonicalAbsolute(input.path)) {
      return invalid("the workspace path must be a canonical absolute path of at most 1024 chars");
    }
    const real = yield* fileSystem.realPath(input.path).pipe(Effect.orElseSucceed(() => null));
    if (real === null) return invalid(`the workspace ${input.path} does not exist`);
    if (!(yield* isToplevel(real))) return invalid(`${real} is not the root of a git worktree`);
    for (const repo of input.trustedRepos) {
      const registered = yield* resolveRegisteredWorktree(repo, real);
      if (registered === null || registered.commonDir === null) continue;
      if (registered.commonDir !== (yield* gitCommonDir(repo))) continue;
      const workspace = { path: real, commonDir: registered.commonDir };
      const expected = input.expected;
      if (
        expected != null &&
        (expected.path !== real || expected.commonDir !== workspace.commonDir)
      ) {
        return invalid(`the workspace changed since the plan was created (${expected.path})`);
      }
      return { ok: true, workspace };
    }
    return invalid(`${real} is not a registered git worktree of this project`);
  },
);

/** Authorizes against the repositories of the root thread's project. */
export const authorizePlanWorkspace = Effect.fn("planWorkspace.authorizePlanWorkspace")(function* (
  rootThreadId: string,
  path: string,
  expected?: AuthorizedWorkspace | null,
): Effect.fn.Return<
  WorkspaceAuthResult,
  never,
  | GitVcsDriver.GitVcsDriver
  | FileSystem.FileSystem
  | ThreadManagementService.ThreadManagementService
  | ProjectService.ProjectService
> {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(rootThreadId))
    .pipe(Effect.orElseSucceed(() => null));
  if (shell === null || shell.deletedAt !== null) {
    return { ok: false, detail: "the root thread is unavailable" };
  }
  const project = yield* projects.getById(shell.projectId).pipe(
    Effect.map(Option.getOrNull),
    Effect.orElseSucceed(() => null),
  );
  if (project === null) return { ok: false, detail: "the root project is unavailable" };
  const trustedRepos = yield* trustedReposOf(project);
  return yield* authorizeWorkspacePath({ path, trustedRepos, expected });
});
