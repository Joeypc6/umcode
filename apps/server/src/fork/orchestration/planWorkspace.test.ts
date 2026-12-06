import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../../config.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { authorizeWorkspacePath, trustedReposOf } from "./planWorkspace.ts";

const testLayer = GitVcsDriver.layer.pipe(
  Layer.provideMerge(VcsProcess.layer),
  Layer.provideMerge(
    ServerConfig.layerTest(process.cwd(), { prefix: "t3-plan-workspace-" }).pipe(
      Layer.provide(NodeServices.layer),
    ),
  ),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const gitEnv: NodeJS.ProcessEnv = {
  GIT_AUTHOR_NAME: "Test",
  GIT_AUTHOR_EMAIL: "test@example.com",
  GIT_COMMITTER_NAME: "Test",
  GIT_COMMITTER_EMAIL: "test@example.com",
  GIT_CONFIG_GLOBAL: "/dev/null",
  GIT_CONFIG_SYSTEM: "/dev/null",
};

const run = (cwd: string, args: ReadonlyArray<string>) =>
  Effect.gen(function* () {
    const vcs = yield* VcsProcess.VcsProcess;
    return yield* vcs.run({
      operation: "test.planWorkspace",
      command: "git",
      cwd,
      args,
      env: gitEnv,
    });
  });

const initRepo = (dir: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    yield* fs.makeDirectory(dir, { recursive: true });
    yield* run(dir, ["init", "-b", "main"]);
    yield* run(dir, ["commit", "--allow-empty", "-m", "seed"]);
  });

const makeWorld = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "pws-" }));
  const repo = `${root}/project`;
  const lane = `${root}/lane`;
  const outside = `${root}/outside`;
  yield* initRepo(repo);
  yield* initRepo(outside);
  yield* run(repo, ["worktree", "add", "-b", "lane", lane, "HEAD"]);
  return { root, repo, lane, outside };
});

const authorize = (
  path: string,
  trustedRepos: ReadonlyArray<string>,
  expected?: { path: string; commonDir: string },
) => authorizeWorkspacePath({ path, trustedRepos, expected });

describe("authorizeWorkspacePath", () => {
  it.live("accepts the repo root and its registered worktrees with the common dir", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { repo, lane } = yield* makeWorld;
        const trusted = yield* trustedReposOf({ workspaceRoot: repo });
        expect(trusted).toEqual([repo]);

        const main = yield* authorize(repo, trusted);
        expect(main).toEqual({ ok: true, workspace: { path: repo, commonDir: `${repo}/.git` } });
        const secondary = yield* authorize(lane, trusted);
        expect(secondary).toEqual({
          ok: true,
          workspace: { path: lane, commonDir: `${repo}/.git` },
        });
        expect(
          yield* authorize(lane, trusted, { path: lane, commonDir: `${repo}/.git` }),
        ).toMatchObject({ ok: true });
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("rejects paths outside the project, subfolders, links out and malformed paths", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { root, repo, lane, outside } = yield* makeWorld;
        const trusted = [repo];
        yield* fs.makeDirectory(`${repo}/src`);
        yield* fs.symlink(outside, `${root}/link-out`);

        for (const bad of [
          outside,
          `${repo}/src`,
          `${root}/link-out`,
          `${root}/missing`,
          "relative/path",
          `${repo}/`,
          `${lane}/../lane`,
          `${root}//lane`,
          `${lane}/.`,
          `${lane}\\x`,
          `${"/a".repeat(600)}`,
        ]) {
          const result = yield* authorize(bad, trusted);
          expect(result.ok, bad).toBe(false);
        }
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("rejects a re-pointed .git, a clone and a worktree of another repository", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { root, repo, lane, outside } = yield* makeWorld;
        const trusted = [repo];

        const otherLane = `${root}/other-lane`;
        yield* run(outside, ["worktree", "add", "-b", "other", otherLane, "HEAD"]);
        expect((yield* authorize(otherLane, trusted)).ok).toBe(false);

        const clone = `${root}/clone`;
        yield* run(root, ["clone", repo, clone]);
        expect((yield* authorize(clone, trusted)).ok).toBe(false);

        const original = yield* fs.readFileString(`${lane}/.git`);
        const foreignGitdir = (yield* fs.readFileString(`${otherLane}/.git`)).trim();
        yield* fs.writeFileString(`${lane}/.git`, `${foreignGitdir}\n`);
        const repointed = yield* authorize(lane, trusted);
        expect(repointed.ok).toBe(false);
        yield* fs.writeFileString(`${lane}/.git`, original);
        expect((yield* authorize(lane, trusted)).ok).toBe(true);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("rechecks the persisted path and common dir on every use", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { root, repo, lane } = yield* makeWorld;
        const trusted = [repo];
        const expected = { path: lane, commonDir: `${repo}/.git` };

        expect(
          (yield* authorize(lane, trusted, { ...expected, commonDir: "/elsewhere/.git" })).ok,
        ).toBe(false);
        expect((yield* authorize(repo, trusted, expected)).ok).toBe(false);

        yield* fs.rename(lane, `${root}/lane-moved`);
        expect((yield* authorize(lane, trusted, expected)).ok).toBe(false);
        expect((yield* authorize(`${root}/lane-moved`, trusted, expected)).ok).toBe(false);

        yield* fs.symlink(repo, lane);
        const swapped = yield* authorize(lane, trusted, expected);
        expect(swapped.ok).toBe(false);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("anchors a non-git project to its tracked repositories only", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const root = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "pws-multi-" }),
        );
        const tracked = `${root}/tracked`;
        const untracked = `${root}/untracked`;
        const trackedLane = `${root}/tracked-lane`;
        const untrackedLane = `${root}/untracked-lane`;
        yield* initRepo(tracked);
        yield* initRepo(untracked);
        yield* run(tracked, ["worktree", "add", "-b", "lane", trackedLane, "HEAD"]);
        yield* run(untracked, ["worktree", "add", "-b", "lane", untrackedLane, "HEAD"]);

        const trusted = yield* trustedReposOf({
          workspaceRoot: root,
          trackedFolders: [{ path: tracked }, { path: "/not/inside" }, { path: `${root}/nope` }],
        });
        expect(trusted).toEqual([tracked]);

        expect(yield* authorize(tracked, trusted)).toMatchObject({ ok: true });
        expect(yield* authorize(trackedLane, trusted)).toMatchObject({ ok: true });
        expect((yield* authorize(root, trusted)).ok).toBe(false);
        expect((yield* authorize(untracked, trusted)).ok).toBe(false);
        expect((yield* authorize(untrackedLane, trusted)).ok).toBe(false);
        expect((yield* authorize(tracked, [])).ok).toBe(false);
      }),
    ).pipe(Effect.provide(testLayer)),
  );
});
