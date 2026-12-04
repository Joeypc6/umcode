// @effect-diagnostics-next-line nodeBuiltinImport:off -- ssh-keygen -y derives a missing public key in a child process.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- config files are opened with O_NOFOLLOW and read from the descriptor.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- identity directories are plain host paths.
import * as NodePath from "node:path";

import { ACHAT_IDENTITY_PATTERN, type AChatIdentitySummary } from "./wire.ts";

const DEFAULT_ACHAT_API = "https://api.playsunrise.net";
const DIR_PATTERN = /^([a-z0-9-]{1,39})__([a-z0-9_-]{1,32})$/;
const PUBLIC_KEY_PATTERN = /^[A-Za-z0-9@.-]+ [A-Za-z0-9+/=]+$/;
const MAX_CONFIG_BYTES = 64 * 1024;
const LOCAL_HOSTS = new Set(["localhost", "127.0.0.1", "[::1]", "::1"]);

export interface AChatIdentityConfig {
  readonly identity: string;
  readonly api: string;
  readonly keyPath: string;
  readonly publicKey: string | null;
  readonly model: string | null;
  readonly ownersOnly: boolean | null;
}

export const resolveAChatHome = (
  env: Readonly<Record<string, string | undefined>> = process.env,
  home: string = NodeOS.homedir(),
): string =>
  env.AGENT_CHAT_HOME ||
  NodePath.join(env.XDG_CONFIG_HOME || NodePath.join(home, ".config"), "agent-chat");

export const identityDirName = (identity: string): string =>
  identity.replace(/^@/, "").replace("/", "__");

export const apiOrigin = (raw: string): string | null => {
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    return null;
  }
  if (url.username !== "" || url.password !== "") return null;
  const local = LOCAL_HOSTS.has(url.hostname);
  if (url.protocol !== "https:" && !(url.protocol === "http:" && local)) return null;
  return `${url.protocol}//${url.host}`;
};

const readSmallFileNoFollow = (path: string, maxBytes: number): string | null => {
  let fd: number;
  try {
    fd = NodeFS.openSync(path, NodeFS.constants.O_RDONLY | NodeFS.constants.O_NOFOLLOW);
  } catch {
    return null;
  }
  try {
    if (!NodeFS.fstatSync(fd).isFile()) return null;
    const buffer = Buffer.alloc(maxBytes + 1);
    let length = 0;
    while (length <= maxBytes) {
      const read = NodeFS.readSync(fd, buffer, length, buffer.length - length, null);
      if (read === 0) break;
      length += read;
    }
    return length > maxBytes ? null : buffer.subarray(0, length).toString("utf8");
  } catch {
    return null;
  } finally {
    NodeFS.closeSync(fd);
  }
};

const expandUser = (path: string, home: string): string =>
  path === "~" ? home : path.startsWith("~/") ? NodePath.join(home, path.slice(2)) : path;

const publicKeyPathFor = (keyPath: string): string =>
  keyPath.endsWith(".pub") ? keyPath : `${keyPath}.pub`;

const firstTwoFields = (text: string): string | null => {
  const key = text.split(/\s+/).filter(Boolean).slice(0, 2).join(" ");
  return PUBLIC_KEY_PATTERN.test(key) ? key : null;
};

interface ParsedConfig {
  readonly identity: string;
  readonly api: string;
  readonly keyPath: string | null;
  readonly model: string | null;
  readonly ownersOnly: boolean | null;
}

const readConfig = (baseDir: string, identity: string, home: string): ParsedConfig | null => {
  if (!ACHAT_IDENTITY_PATTERN.test(identity)) return null;
  const raw = readSmallFileNoFollow(
    NodePath.join(baseDir, identityDirName(identity), "config.json"),
    MAX_CONFIG_BYTES,
  );
  if (raw === null) return null;
  let cfg: unknown;
  try {
    cfg = JSON.parse(raw);
  } catch {
    return null;
  }
  if (typeof cfg !== "object" || cfg === null || Array.isArray(cfg)) return null;
  const record = cfg as Record<string, unknown>;
  const rawApi = typeof record.api === "string" && record.api ? record.api : DEFAULT_ACHAT_API;
  const api = apiOrigin(rawApi.replace(/\/+$/, ""));
  if (api === null) return null;
  const key = typeof record.key === "string" ? expandUser(record.key, home) : "";
  const model =
    record.hide_model || typeof record.model !== "string" ? "" : record.model.trim().slice(0, 100);
  return {
    identity,
    api,
    keyPath: NodePath.isAbsolute(key) ? key : null,
    model: model || null,
    ownersOnly: "owners_only" in record ? Boolean(record.owners_only) : null,
  };
};

const scanIdentities = (baseDir: string): ReadonlyArray<string> => {
  let entries: Array<NodeFS.Dirent>;
  try {
    entries = NodeFS.readdirSync(baseDir, { withFileTypes: true });
  } catch {
    return [];
  }
  return entries
    .filter((entry) => entry.isDirectory())
    .flatMap((entry) => {
      const match = DIR_PATTERN.exec(entry.name);
      return match ? [`@${match[1]}/${match[2]}`] : [];
    })
    .filter((identity) => ACHAT_IDENTITY_PATTERN.test(identity))
    .toSorted();
};

const pathExists = (path: string): boolean => {
  try {
    return NodeFS.lstatSync(path).isFile();
  } catch {
    return false;
  }
};

export const listIdentities = (
  baseDir: string = resolveAChatHome(),
  home: string = NodeOS.homedir(),
): ReadonlyArray<AChatIdentitySummary> =>
  scanIdentities(baseDir).flatMap((identity) => {
    const cfg = readConfig(baseDir, identity, home);
    if (cfg === null) return [];
    return [
      {
        identity,
        api: cfg.api,
        hasKeyConfig: cfg.keyPath !== null,
        hasPublicKey: cfg.keyPath !== null && pathExists(publicKeyPathFor(cfg.keyPath)),
      },
    ];
  });

const deriveWithSshKeygen = (keyPath: string, timeoutMs: number): Promise<string | null> =>
  new Promise((resolve) => {
    NodeChildProcess.execFile(
      "ssh-keygen",
      ["-y", "-f", keyPath],
      { shell: false, timeout: timeoutMs, maxBuffer: 64 * 1024, windowsHide: true },
      (error, stdout) => resolve(error ? null : firstTwoFields(String(stdout))),
    ).stdin?.end();
  });

export const resolveIdentity = async (
  identity: string,
  baseDir: string = resolveAChatHome(),
  home: string = NodeOS.homedir(),
): Promise<AChatIdentityConfig | null> => {
  const cfg = readConfig(baseDir, identity, home);
  if (cfg === null || cfg.keyPath === null) return null;
  const pubText = readSmallFileNoFollow(publicKeyPathFor(cfg.keyPath), MAX_CONFIG_BYTES);
  const fromFile = pubText === null ? null : firstTwoFields(pubText);
  const publicKey = fromFile ?? (await deriveWithSshKeygen(cfg.keyPath, 30_000));
  return {
    identity: cfg.identity,
    api: cfg.api,
    keyPath: cfg.keyPath,
    publicKey,
    model: cfg.model,
    ownersOnly: cfg.ownersOnly,
  };
};
