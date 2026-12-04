// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test makes a FIFO with mkfifo.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test builds real workspace trees with symlinks.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- fixture paths.
import * as NodePath from "node:path";

import { afterEach, beforeEach, describe, expect, it } from "@effect/vitest";

import { NO_PROC_MESSAGE, OpenBeneathError, openBeneath } from "./openBeneath.ts";

let scratch: string;
let root: string;
let outside: string;

const write = (relative: string, content: string) => {
  const path = NodePath.join(root, relative);
  NodeFS.mkdirSync(NodePath.dirname(path), { recursive: true });
  NodeFS.writeFileSync(path, content);
};

const refusal = async (promise: Promise<unknown>): Promise<OpenBeneathError> => {
  const error = await promise.then(
    () => null,
    (cause: unknown) => cause,
  );
  expect(error).toBeInstanceOf(OpenBeneathError);
  return error as OpenBeneathError;
};

const text = (bytes: Uint8Array) => Buffer.from(bytes).toString("utf8");

beforeEach(() => {
  scratch = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-beneath-"));
  root = NodePath.join(scratch, "ws");
  outside = NodePath.join(scratch, "outside");
  NodeFS.mkdirSync(root);
  NodeFS.mkdirSync(outside);
  NodeFS.writeFileSync(NodePath.join(outside, "f.txt"), "SECRET");
});

afterEach(() => {
  NodeFS.rmSync(scratch, { recursive: true, force: true });
});

describe("openBeneath", () => {
  it("reads a normal nested file through descriptors", async () => {
    write("a/b/f.txt", "inside");
    const result = await openBeneath(root, "a/b/f.txt");
    expect(text(result.bytes)).toBe("inside");
    expect(result.name).toBe("f.txt");
    expect(result.size).toBe(6);
  });

  it("converts an absolute path under the real root to a relative one", async () => {
    write("a/f.txt", "inside");
    const viaLink = NodePath.join(scratch, "ws-link");
    NodeFS.symlinkSync(root, viaLink);
    expect(
      text((await openBeneath(viaLink, NodePath.join(NodeFS.realpathSync(root), "a/f.txt"))).bytes),
    ).toBe("inside");
    expect(text((await openBeneath(root, NodePath.join(root, "a/f.txt"))).bytes)).toBe("inside");
  });

  it("refuses a symlinked directory segment with ENOTDIR", async () => {
    NodeFS.symlinkSync(outside, NodePath.join(root, "link"));
    const error = await refusal(openBeneath(root, "link/f.txt"));
    expect(error.code).toBe("symlink");
    expect(error.errno).toBe("ENOTDIR");
  });

  it("refuses a symlinked final component with ELOOP", async () => {
    write("a/keep.txt", "x");
    NodeFS.symlinkSync(NodePath.join(outside, "f.txt"), NodePath.join(root, "a", "lf.txt"));
    const error = await refusal(openBeneath(root, "a/lf.txt"));
    expect(error.code).toBe("symlink");
    expect(error.errno).toBe("ELOOP");
  });

  it("refuses '..', '.', empty segments, NUL, too many segments, long segments and outside absolute paths", async () => {
    write("a/f.txt", "inside");
    const bad = [
      "../outside/f.txt",
      "a/../a/f.txt",
      "./a/f.txt",
      "a//f.txt",
      "a/f.txt/",
      "",
      "a/f\0.txt",
      Array.from({ length: 33 }, () => "d").join("/"),
      `${"x".repeat(256)}.txt`,
      NodePath.join(outside, "f.txt"),
      root,
    ];
    for (const path of bad)
      expect((await refusal(openBeneath(root, path))).code).toBe("invalid_path");
  });

  it("opens a FIFO without blocking and refuses it as non-regular", async () => {
    NodeChildProcess.execFileSync("mkfifo", [NodePath.join(root, "pipe.txt")]);
    expect((await refusal(openBeneath(root, "pipe.txt"))).code).toBe("not_regular");
  });

  it("refuses a directory as the final component", async () => {
    NodeFS.mkdirSync(NodePath.join(root, "dir"));
    expect((await refusal(openBeneath(root, "dir"))).code).toBe("not_regular");
  });

  it("refuses empty and oversized files", async () => {
    write("empty.txt", "");
    write("big.txt", "12345");
    expect((await refusal(openBeneath(root, "empty.txt"))).code).toBe("empty");
    expect((await refusal(openBeneath(root, "big.txt", 4))).code).toBe("too_large");
    expect(text((await openBeneath(root, "big.txt", 5)).bytes)).toBe("12345");
  });

  it("refuses a mount crossing seen as a device change", async () => {
    write("a/f.txt", "inside");
    let calls = 0;
    const error = await refusal(
      openBeneath(root, "a/f.txt", undefined, {
        fstat: async (handle) => {
          const stats = await handle.stat();
          calls += 1;
          return calls === 1 ? stats : Object.assign(stats, { dev: stats.dev + 1 });
        },
      }),
    );
    expect(error.code).toBe("mount_crossing");
  });

  it("refuses a same-device bind mount seen only through mnt_id", async () => {
    write("a/f.txt", "inside");
    let calls = 0;
    const error = await refusal(
      openBeneath(root, "a/f.txt", undefined, {
        readFdInfo: async () => {
          calls += 1;
          return `pos:\t0\nflags:\t0100000\nmnt_id:\t${calls === 1 ? 40 : 41}\n`;
        },
      }),
    );
    expect(error.code).toBe("mount_crossing");
  });

  it("refuses the final file on another mount even when every directory matched", async () => {
    write("a/f.txt", "inside");
    const error = await refusal(
      openBeneath(root, "a/f.txt", undefined, {
        fstat: async (handle) => {
          const stats = await handle.stat();
          return stats.isFile() ? Object.assign(stats, { dev: stats.dev + 1 }) : stats;
        },
      }),
    );
    expect(error.code).toBe("mount_crossing");
  });

  it("reads the original file after a held ancestor is swapped for a symlink (Fact 27)", async () => {
    write("a/f.txt", "inside");
    const result = await openBeneath(root, "a/f.txt", undefined, {
      onDirectoryOpened: (segments) => {
        expect(segments).toEqual(["a"]);
        NodeFS.renameSync(NodePath.join(root, "a"), NodePath.join(root, "a-moved"));
        NodeFS.symlinkSync(outside, NodePath.join(root, "a"));
      },
    });
    expect(text(result.bytes)).toBe("inside");
    const fresh = await refusal(openBeneath(root, "a/f.txt"));
    expect(fresh.code).toBe("symlink");
  });

  it("refuses uploads when /proc/self/fd is missing, without a weaker fallback", async () => {
    write("f.txt", "inside");
    const error = await refusal(
      openBeneath(root, "f.txt", undefined, { procFdRoot: NodePath.join(scratch, "no-proc") }),
    );
    expect(error.code).toBe("no_proc");
    expect(error.message).toBe(NO_PROC_MESSAGE);
  });

  it("closes every descriptor it opened", async () => {
    write("a/b/f.txt", "inside");
    NodeFS.symlinkSync(outside, NodePath.join(root, "a", "link"));
    const before = NodeFS.readdirSync("/proc/self/fd").length;
    await openBeneath(root, "a/b/f.txt");
    await refusal(openBeneath(root, "a/link/f.txt"));
    await refusal(openBeneath(root, "a/b/missing.txt"));
    expect(NodeFS.readdirSync("/proc/self/fd").length).toBe(before);
  });
});
