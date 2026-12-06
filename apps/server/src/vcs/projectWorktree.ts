import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import * as GitVcsDriver from "./GitVcsDriver.ts";

export interface RegisteredWorktree {
  readonly path: string;
  readonly commonDir: string | null;
}

const ABSOLUTE_PATH = /^(?:\/|[A-Za-z]:[\\/]|\\\\)/;

export const realPathOrSelf = (fileSystem: FileSystem.FileSystem, target: string) =>
  fileSystem.realPath(target).pipe(Effect.orElseSucceed(() => target));

/** The canonical path of the repository's shared git directory, or null when Git cannot say. */
export const gitCommonDir = Effect.fn("vcs.gitCommonDir")(function* (cwd: string) {
  const git = yield* GitVcsDriver.GitVcsDriver;
  const fileSystem = yield* FileSystem.FileSystem;
  const result = yield* git
    .execute({
      operation: "vcs.gitCommonDir",
      cwd,
      args: ["rev-parse", "--git-common-dir"],
      allowNonZeroExit: true,
      timeoutMs: 5_000,
    })
    .pipe(Effect.orElseSucceed(() => null));
  const raw = result?.exitCode === 0 ? result.stdout.trim() : "";
  if (raw.length === 0) return null;
  return yield* realPathOrSelf(fileSystem, ABSOLUTE_PATH.test(raw) ? raw : `${cwd}/${raw}`);
});

/** The worktree Git registered for `worktreePath` in `repoRoot`'s repository, or null. */
export const resolveRegisteredWorktree = Effect.fn("vcs.resolveRegisteredWorktree")(function* (
  repoRoot: string,
  worktreePath: string,
) {
  const git = yield* GitVcsDriver.GitVcsDriver;
  const fileSystem = yield* FileSystem.FileSystem;
  const registered = yield* git
    .listWorktreePaths(repoRoot)
    .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
  const requested = yield* realPathOrSelf(fileSystem, worktreePath);
  for (const candidate of registered) {
    if ((yield* realPathOrSelf(fileSystem, candidate)) === requested) {
      return {
        path: candidate,
        commonDir: yield* gitCommonDir(candidate),
      } satisfies RegisteredWorktree;
    }
  }
  return null;
});
