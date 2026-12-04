// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test generates a real key and verifies signatures with ssh-keygen.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- node:fs is traced below; fixtures are written through it.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- fixture paths.
import * as NodePath from "node:path";

import { afterAll, beforeAll, beforeEach, describe, expect, it } from "@effect/vitest";
import { vi } from "vite-plus/test";

import { listIdentities, resolveIdentity } from "./identities.ts";
import { AChatSignError, signNonce, sshSignArgs, type SpawnSsh } from "./sign.ts";

const trace = vi.hoisted(() => ({ paths: [] as Array<string> }));

vi.mock("node:fs", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs")>();
  const record = (path: unknown) => {
    if (typeof path === "string") trace.paths.push(path);
    else if (Buffer.isBuffer(path)) trace.paths.push(path.toString("utf8"));
    else if (path instanceof URL) trace.paths.push(path.pathname);
  };
  const traced = <F extends (...args: Array<never>) => unknown>(fn: F): F =>
    ((...args: Parameters<F>) => {
      record(args[0]);
      return fn(...args);
    }) as F;
  const promises = {
    ...actual.promises,
    open: traced(actual.promises.open),
    readFile: traced(actual.promises.readFile),
  };
  return {
    ...actual,
    open: traced(actual.open),
    openSync: traced(actual.openSync),
    readFile: traced(actual.readFile),
    readFileSync: traced(actual.readFileSync),
    createReadStream: traced(actual.createReadStream),
    promises,
    default: {
      ...actual,
      open: traced(actual.open),
      openSync: traced(actual.openSync),
      readFile: traced(actual.readFile),
      readFileSync: traced(actual.readFileSync),
      createReadStream: traced(actual.createReadStream),
      promises,
    },
  };
});

let scratch: string;
let base: string;
let keyPath: string;
let noPubKeyPath: string;

const IDENTITY = "@alice/main";

const realSpawn: SpawnSsh = (command, args, options) =>
  NodeChildProcess.spawn(command, [...args], options);

const verify = (signature: string, data: Uint8Array, publicKeyPath: string) => {
  const sigPath = NodePath.join(scratch, "nonce.sig");
  const allowed = NodePath.join(scratch, "allowed");
  NodeFS.writeFileSync(sigPath, signature);
  NodeFS.writeFileSync(allowed, `${IDENTITY} ${NodeFS.readFileSync(publicKeyPath, "utf8")}`);
  return NodeChildProcess.spawnSync(
    "ssh-keygen",
    ["-Y", "verify", "-f", allowed, "-I", IDENTITY, "-n", "sunny-auth", "-s", sigPath],
    { input: data },
  ).status;
};

beforeAll(() => {
  scratch = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-sign-"));
  base = NodePath.join(scratch, "agent-chat");
  NodeFS.mkdirSync(NodePath.join(scratch, "keys"));
  keyPath = NodePath.join(scratch, "keys", "id_ed25519");
  NodeChildProcess.execFileSync("ssh-keygen", [
    "-t",
    "ed25519",
    "-N",
    "",
    "-q",
    "-C",
    "test",
    "-f",
    keyPath,
  ]);
  noPubKeyPath = NodePath.join(scratch, "keys", "nopub");
  NodeFS.copyFileSync(keyPath, noPubKeyPath);
  NodeFS.chmodSync(noPubKeyPath, 0o600);
  const writeIdentity = (dir: string, key: string) => {
    NodeFS.mkdirSync(NodePath.join(base, dir), { recursive: true });
    NodeFS.writeFileSync(
      NodePath.join(base, dir, "config.json"),
      JSON.stringify({ key, api: "https://api.example.test" }),
    );
    NodeFS.writeFileSync(
      NodePath.join(base, dir, "session.json"),
      JSON.stringify({ token: "never-read" }),
    );
    NodeFS.writeFileSync(
      NodePath.join(base, dir, "cursor.json"),
      JSON.stringify({ after: "never-read" }),
    );
  };
  writeIdentity("alice__main", keyPath);
  writeIdentity("bob__nopub", noPubKeyPath);
});

afterAll(() => {
  NodeFS.rmSync(scratch, { recursive: true, force: true });
});

beforeEach(() => {
  trace.paths.length = 0;
});

describe("signNonce", () => {
  it("runs ssh-keygen -Y sign with exactly the CLI's arguments and the nonce on stdin", async () => {
    const calls: Array<{ command: string; args: ReadonlyArray<string>; shell: unknown }> = [];
    const spawn: SpawnSsh = (command, args, options) => {
      calls.push({ command, args, shell: options.shell });
      return realSpawn(command, args, options);
    };
    const nonce = Buffer.from("nonce-bytes-\u0000\u00ff", "latin1");
    const signature = await signNonce({ identity: IDENTITY, keyPath, nonceBytes: nonce, spawn });
    expect(calls).toEqual([
      {
        command: "ssh-keygen",
        args: ["-Y", "sign", "-n", "sunny-auth", "-f", keyPath, "-q"],
        shell: false,
      },
    ]);
    expect(sshSignArgs(keyPath)).toEqual(["-Y", "sign", "-n", "sunny-auth", "-f", keyPath, "-q"]);
    expect(signature.startsWith("-----BEGIN SSH SIGNATURE-----")).toBe(true);
    expect(verify(signature, nonce, `${keyPath}.pub`)).toBe(0);
  });

  it("never names the key path when signing fails", async () => {
    const missing = NodePath.join(scratch, "keys", "does-not-exist");
    const error = await signNonce({
      identity: IDENTITY,
      keyPath: missing,
      nonceBytes: Buffer.from("n"),
    }).then(
      () => null,
      (cause: unknown) => cause,
    );
    expect(error).toBeInstanceOf(AChatSignError);
    expect((error as Error).message).toBe(`ssh-keygen could not sign for ${IDENTITY}`);
    expect(String((error as Error).stack)).not.toContain(missing);
  });

  it("fails with the same message when ssh-keygen cannot be spawned", async () => {
    const spawn: SpawnSsh = () => {
      throw new Error(`spawn failed for ${keyPath}`);
    };
    await expect(
      signNonce({ identity: IDENTITY, keyPath, nonceBytes: Buffer.from("n"), spawn }),
    ).rejects.toThrow(`ssh-keygen could not sign for ${IDENTITY}`);
  });
});

describe("Exit Audit 5.6: the server process never opens a private key", () => {
  it("lists, resolves and signs while fs only ever opens config.json and .pub files", async () => {
    const listed = listIdentities(base, scratch);
    expect(listed.map((entry) => entry.identity)).toEqual(["@alice/main", "@bob/nopub"]);
    const alice = await resolveIdentity("@alice/main", base, scratch);
    const bob = await resolveIdentity("@bob/nopub", base, scratch);
    expect(alice?.publicKey).toMatch(/^ssh-ed25519 /);
    expect(bob?.publicKey).toBe(alice?.publicKey);
    const signature = await signNonce({
      identity: IDENTITY,
      keyPath,
      nonceBytes: Buffer.from("n"),
      spawn: realSpawn,
    });
    expect(signature).toContain("BEGIN SSH SIGNATURE");
    await signNonce({
      identity: "@bob/nopub",
      keyPath: noPubKeyPath,
      nonceBytes: Buffer.from("n"),
      spawn: realSpawn,
    });

    const opened = trace.paths.map((path) => NodePath.resolve(path));
    expect(opened).toContain(NodePath.join(base, "alice__main", "config.json"));
    expect(opened).toContain(`${keyPath}.pub`);
    expect(opened).not.toContain(keyPath);
    expect(opened).not.toContain(noPubKeyPath);
    expect(opened.every((path) => path.endsWith("/config.json") || path.endsWith(".pub"))).toBe(
      true,
    );
    expect(
      opened.some((path) => path.endsWith("session.json") || path.endsWith("cursor.json")),
    ).toBe(false);
  });

  it("writes nothing into the identity dirs", async () => {
    const snapshot = () =>
      ["alice__main", "bob__nopub"].flatMap((dir) =>
        NodeFS.readdirSync(NodePath.join(base, dir)).map((name) => {
          const stats = NodeFS.statSync(NodePath.join(base, dir, name));
          return `${dir}/${name}:${stats.size}:${stats.mtimeMs}`;
        }),
      );
    const before = snapshot();
    listIdentities(base, scratch);
    await resolveIdentity("@alice/main", base, scratch);
    await resolveIdentity("@bob/nopub", base, scratch);
    expect(snapshot()).toEqual(before);
  });
});
