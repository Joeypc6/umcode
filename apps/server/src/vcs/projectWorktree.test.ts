import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";
import * as GitVcsDriver from "./GitVcsDriver.ts";
import { gitCommonDir, resolveRegisteredWorktree } from "./projectWorktree.ts";
import * as VcsProcess from "./VcsProcess.ts";

const testLayer = GitVcsDriver.layer.pipe(
  Layer.provideMerge(VcsProcess.layer),
  Layer.provideMerge(
    ServerConfig.layerTest(process.cwd(), { prefix: "t3-project-worktree-" }).pipe(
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
      operation: "test.projectWorktree",
      command: "git",
      cwd,
      args,
      env: gitEnv,
    });
  });

describe("resolveRegisteredWorktree", () => {
  it.live("returns the registered worktree with its common dir and null for anything else", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "pw-" }));
        const repo = `${root}/repo`;
        const lane = `${root}/lane`;
        const stranger = `${root}/stranger`;
        yield* fs.makeDirectory(repo);
        yield* fs.makeDirectory(stranger);
        yield* run(repo, ["init", "-b", "main"]);
        yield* run(repo, ["commit", "--allow-empty", "-m", "seed"]);
        yield* run(repo, ["worktree", "add", "-b", "lane", lane, "HEAD"]);
        yield* run(stranger, ["init", "-b", "main"]);

        const registered = yield* resolveRegisteredWorktree(repo, lane);
        expect(registered?.path).toBe(lane);
        expect(registered?.commonDir).toBe(`${repo}/.git`);
        expect(yield* gitCommonDir(lane)).toBe(`${repo}/.git`);

        const viaLink = `${root}/lane-link`;
        yield* fs.symlink(lane, viaLink);
        expect((yield* resolveRegisteredWorktree(repo, viaLink))?.path).toBe(lane);

        expect(yield* resolveRegisteredWorktree(repo, stranger)).toBeNull();
        expect(yield* resolveRegisteredWorktree(repo, `${root}/missing`)).toBeNull();
        expect(yield* gitCommonDir(`${root}/missing`)).toBeNull();
      }),
    ).pipe(Effect.provide(testLayer)),
  );
});
