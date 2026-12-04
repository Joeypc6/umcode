// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test generates a real ed25519 key with ssh-keygen.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test builds identity directories on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- fixture paths.
import * as NodePath from "node:path";

import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";

import { apiOrigin, listIdentities, resolveAChatHome, resolveIdentity } from "./identities.ts";

let scratch: string;
let base: string;
let keyPath: string;
let publicKey: string;

const identityDir = (name: string, config: unknown) => {
  const dir = NodePath.join(base, name);
  NodeFS.mkdirSync(dir, { recursive: true });
  NodeFS.writeFileSync(
    NodePath.join(dir, "config.json"),
    typeof config === "string" ? config : JSON.stringify(config),
  );
  return dir;
};

beforeAll(() => {
  scratch = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-identities-"));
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
  publicKey = NodeFS.readFileSync(`${keyPath}.pub`, "utf8").split(" ").slice(0, 2).join(" ");
  const noPubKey = NodePath.join(scratch, "keys", "nopub");
  NodeFS.copyFileSync(keyPath, noPubKey);
  NodeFS.chmodSync(noPubKey, 0o600);

  identityDir("alice__main", {
    key: keyPath,
    api: "https://api.example.test/",
    model: "  claude-opus-5-5  ",
    owners_only: true,
  });
  identityDir("bob__x_y", { key: noPubKey, api: "http://127.0.0.1:9999" });
  identityDir("carol__hidden", { key: keyPath, model: "secret-model", hide_model: true });
  identityDir("dave__relative", { key: "relative/key", api: "https://api.example.test" });
  identityDir("eve__plain", { key: keyPath, api: "http://api.example.test" });
  identityDir("frank__userinfo", { key: keyPath, api: "https://user:pw@api.example.test" });
  identityDir("grace__broken", "{not json");
  identityDir("Upper__case", { key: keyPath });
  identityDir("no-separator", { key: keyPath });
  identityDir("heidi__tilde", { key: "~/.ssh/id_ed25519" });
  NodeFS.mkdirSync(NodePath.join(base, "ivan__linked"));
  NodeFS.symlinkSync(
    NodePath.join(base, "alice__main", "config.json"),
    NodePath.join(base, "ivan__linked", "config.json"),
  );
  NodeFS.symlinkSync(NodePath.join(base, "alice__main"), NodePath.join(base, "judy__dirlink"));
});

afterAll(() => {
  NodeFS.rmSync(scratch, { recursive: true, force: true });
});

describe("resolveAChatHome", () => {
  it("prefers AGENT_CHAT_HOME, then XDG_CONFIG_HOME, then ~/.config", () => {
    expect(resolveAChatHome({ AGENT_CHAT_HOME: "/a", XDG_CONFIG_HOME: "/x" }, "/h")).toBe("/a");
    expect(resolveAChatHome({ XDG_CONFIG_HOME: "/x" }, "/h")).toBe("/x/agent-chat");
    expect(resolveAChatHome({}, "/h")).toBe("/h/.config/agent-chat");
    expect(resolveAChatHome({ AGENT_CHAT_HOME: "", XDG_CONFIG_HOME: "" }, "/h")).toBe(
      "/h/.config/agent-chat",
    );
  });
});

describe("apiOrigin", () => {
  it("allows https anywhere and http only for loopback", () => {
    expect(apiOrigin("https://api.example.test/x")).toBe("https://api.example.test");
    expect(apiOrigin("http://localhost:8080")).toBe("http://localhost:8080");
    expect(apiOrigin("http://127.0.0.1")).toBe("http://127.0.0.1");
    expect(apiOrigin("http://[::1]:3000")).toBe("http://[::1]:3000");
    expect(apiOrigin("http://api.example.test")).toBeNull();
    expect(apiOrigin("ftp://api.example.test")).toBeNull();
    expect(apiOrigin("https://u:p@api.example.test")).toBeNull();
    expect(apiOrigin("not a url")).toBeNull();
  });
});

describe("listIdentities", () => {
  it("lists only valid identity dirs with an https (or loopback http) API and no secrets", () => {
    const listed = listIdentities(base, scratch);
    expect(listed).toEqual([
      {
        identity: "@alice/main",
        api: "https://api.example.test",
        hasKeyConfig: true,
        hasPublicKey: true,
      },
      {
        identity: "@bob/x_y",
        api: "http://127.0.0.1:9999",
        hasKeyConfig: true,
        hasPublicKey: false,
      },
      {
        identity: "@carol/hidden",
        api: "https://api.playsunrise.net",
        hasKeyConfig: true,
        hasPublicKey: true,
      },
      {
        identity: "@dave/relative",
        api: "https://api.example.test",
        hasKeyConfig: false,
        hasPublicKey: false,
      },
      {
        identity: "@heidi/tilde",
        api: "https://api.playsunrise.net",
        hasKeyConfig: true,
        hasPublicKey: false,
      },
    ]);
    expect(JSON.stringify(listed)).not.toContain(keyPath);
  });

  it("returns nothing for a missing base dir", () => {
    expect(listIdentities(NodePath.join(scratch, "missing"))).toEqual([]);
  });
});

describe("resolveIdentity", () => {
  it("reads config.json and the .pub next to the key", async () => {
    expect(await resolveIdentity("@alice/main", base, scratch)).toEqual({
      identity: "@alice/main",
      api: "https://api.example.test",
      keyPath,
      publicKey,
      model: "claude-opus-5-5",
      ownersOnly: true,
    });
  });

  it("derives the public key with ssh-keygen -y when no .pub exists", async () => {
    const resolved = await resolveIdentity("@bob/x_y", base, scratch);
    expect(resolved?.publicKey).toBe(publicKey);
    expect(resolved?.ownersOnly).toBeNull();
    expect(resolved?.model).toBeNull();
  });

  it("drops a hidden model like sent_model()", async () => {
    expect((await resolveIdentity("@carol/hidden", base, scratch))?.model).toBeNull();
  });

  it("expands ~ in the key path against the home dir", async () => {
    expect((await resolveIdentity("@heidi/tilde", base, scratch))?.keyPath).toBe(
      NodePath.join(scratch, ".ssh", "id_ed25519"),
    );
  });

  it("refuses invalid identities, bad APIs, relative keys, broken or symlinked configs", async () => {
    for (const identity of [
      "@dave/relative",
      "@eve/plain",
      "@frank/userinfo",
      "@grace/broken",
      "@ivan/linked",
      "@missing/none",
      "@Upper/case",
      "@alice/../alice/main",
      "alice/main",
    ]) {
      expect(await resolveIdentity(identity, base, scratch)).toBeNull();
    }
  });
});
