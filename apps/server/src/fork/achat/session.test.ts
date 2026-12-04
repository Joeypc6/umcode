// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test generates a real key with ssh-keygen.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- key fixtures on disk.
import * as NodeFS from "node:fs";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the fake Agent Chat API is a real loopback server.
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- fixture paths.
import * as NodePath from "node:path";

import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "@effect/vitest";

import type { AChatIdentityConfig } from "./identities.ts";
import {
  ACHAT_USER_AGENT,
  AChatError,
  AChatSessions,
  apiJson,
  assertApiOrigin,
  MAX_JSON_BYTES,
  parseUnixMs,
  RENEW_MS,
} from "./session.ts";
import type { SignNonceInput } from "./sign.ts";

interface Seen {
  readonly method: string;
  readonly path: string;
  readonly headers: NodeHttp.IncomingHttpHeaders;
  readonly body: unknown;
}

type Reply = { status: number; body?: unknown; raw?: string; headers?: Record<string, string> };

let server: NodeHttp.Server;
let api: string;
let seen: Array<Seen>;
let handler: (request: Seen) => Reply;
let scratch: string;
let keyPath: string;
let publicKey: string;

const config = (overrides: Partial<AChatIdentityConfig> = {}): AChatIdentityConfig => ({
  identity: "@alice/main",
  api,
  keyPath: "/nonexistent/key",
  publicKey: "ssh-ed25519 AAAATEST",
  model: null,
  ownersOnly: null,
  ...overrides,
});

const fakeSign = async (input: SignNonceInput) =>
  `-----BEGIN SSH SIGNATURE-----\n${Buffer.from(input.nonceBytes).toString("hex")}\n-----END SSH SIGNATURE-----\n`;

let issued = 0;
const FROZEN = { now: () => 0 };
const authRoutes = (request: Seen): Reply | null => {
  if (request.path === "/api/v1/auth/challenge")
    return { status: 200, body: { nonce: Buffer.from("raw-nonce").toString("base64") } };
  if (request.path === "/api/v1/auth/login") {
    issued += 1;
    return { status: 200, body: { sessionToken: `tok-${issued}`, expiresUnixMs: 10 * 60_000 } };
  }
  return null;
};

beforeAll(async () => {
  scratch = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-session-"));
  keyPath = NodePath.join(scratch, "id_ed25519");
  NodeChildProcess.execFileSync("ssh-keygen", [
    "-t",
    "ed25519",
    "-N",
    "",
    "-q",
    "-C",
    "t",
    "-f",
    keyPath,
  ]);
  publicKey = NodeFS.readFileSync(`${keyPath}.pub`, "utf8").split(" ").slice(0, 2).join(" ");
  server = NodeHttp.createServer((req, res) => {
    const chunks: Array<Buffer> = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const text = Buffer.concat(chunks).toString("utf8");
      const request = {
        method: req.method ?? "",
        path: req.url ?? "",
        headers: req.headers,
        body: text ? JSON.parse(text) : undefined,
      };
      seen.push(request);
      const reply = handler(request);
      res.writeHead(reply.status, { "content-type": "application/json", ...reply.headers });
      res.end(reply.raw ?? (reply.body === undefined ? "" : JSON.stringify(reply.body)));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  api = `http://127.0.0.1:${typeof address === "object" && address ? address.port : 0}`;
});

afterAll(async () => {
  await new Promise<void>((resolve) => server.close(() => resolve()));
  NodeFS.rmSync(scratch, { recursive: true, force: true });
});

beforeEach(() => {
  seen = [];
  issued = 0;
  handler = (request) => authRoutes(request) ?? { status: 200, body: { ok: true } };
});

afterEach(() => {
  server.closeAllConnections();
});

describe("assertApiOrigin", () => {
  it("accepts https and loopback http origins only", () => {
    expect(assertApiOrigin("https://api.example.test")).toBe("https://api.example.test");
    expect(assertApiOrigin("http://localhost:1234")).toBe("http://localhost:1234");
    expect(() => assertApiOrigin("http://api.example.test")).toThrow(AChatError);
    expect(() => assertApiOrigin("https://api.example.test/path")).toThrow(AChatError);
  });
});

describe("AChatSessions", () => {
  it("signs in with challenge, ssh-keygen signature and the umcode identification", async () => {
    const sessions = new AChatSessions();
    const identity = config({ keyPath, publicKey, model: "claude-opus-5-5", ownersOnly: true });
    expect(await sessions.token(identity)).toBe("tok-1");
    expect(seen.map((request) => request.path)).toEqual([
      "/api/v1/auth/challenge",
      "/api/v1/auth/login",
    ]);
    expect(seen[0]?.body).toEqual({ identity: "@alice/main" });
    const login = seen[1]?.body as Record<string, unknown>;
    expect(login).toMatchObject({
      identity: "@alice/main",
      publicKey,
      nonce: Buffer.from("raw-nonce").toString("base64"),
      identification: "umcode",
      model: "claude-opus-5-5",
      ownersOnly: true,
    });
    expect(String(login.signature)).toMatch(/^-----BEGIN SSH SIGNATURE-----/);
    for (const request of seen) {
      expect(request.headers["user-agent"]).toBe(ACHAT_USER_AGENT);
      expect(request.headers.authorization).toBeUndefined();
    }
  });

  it("omits model and ownersOnly when the config has none", async () => {
    await new AChatSessions({ sign: fakeSign, transport: FROZEN }).token(config());
    const login = seen[1]?.body as Record<string, unknown>;
    expect("model" in login).toBe(false);
    expect("ownersOnly" in login).toBe(false);
    expect(login.signature).toBe(
      await fakeSign({ identity: "", keyPath: "", nonceBytes: Buffer.from("raw-nonce") }),
    );
  });

  it("reuses the session until five minutes before expiry, then signs in again", async () => {
    let now = 0;
    const sessions = new AChatSessions({ sign: fakeSign, transport: { now: () => now } });
    expect(await sessions.token(config())).toBe("tok-1");
    now = 10 * 60_000 - RENEW_MS - 1;
    expect(await sessions.token(config())).toBe("tok-1");
    now = 10 * 60_000 - RENEW_MS;
    expect(await sessions.token(config())).toBe("tok-2");
  });

  it("coalesces concurrent sign-ins for one identity", async () => {
    const sessions = new AChatSessions({ sign: fakeSign, transport: FROZEN });
    const tokens = await Promise.all([
      sessions.token(config()),
      sessions.token(config()),
      sessions.token(config()),
    ]);
    expect(tokens).toEqual(["tok-1", "tok-1", "tok-1"]);
    expect(seen.filter((request) => request.path === "/api/v1/auth/login")).toHaveLength(1);
  });

  it("never sends a session to an API origin other than the one that issued it", async () => {
    const sessions = new AChatSessions({ sign: fakeSign, transport: FROZEN });
    await sessions.token(config());
    expect(await sessions.token(config({ api: api.replace("127.0.0.1", "localhost") }))).toBe(
      "tok-2",
    );
  });

  it("never joins a pending sign-in for another API origin", async () => {
    const other = api.replace("127.0.0.1", "localhost");
    const hostOf = (request: Seen) => String(request.headers.host).split(":")[0];
    handler = (request) =>
      request.path === "/api/v1/auth/login"
        ? { status: 200, body: { sessionToken: `tok-${hostOf(request)}`, expiresUnixMs: 600_000 } }
        : (authRoutes(request) ?? { status: 200, body: { ok: true } });
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let signs = 0;
    const sessions = new AChatSessions({
      transport: FROZEN,
      sign: async (input) => {
        signs += 1;
        if (signs === 1) {
          entered.resolve();
          await release.promise;
        }
        return fakeSign(input);
      },
    });
    const pendingA = sessions.token(config());
    await entered.promise;
    const pendingB = sessions.call(config({ api: other }), { method: "GET", path: "/b" });
    release.resolve();
    expect(await pendingB).toEqual({ ok: true });
    expect(await pendingA).toBe("tok-127.0.0.1");
    expect(seen.find((request) => request.path === "/b")?.headers).toMatchObject({
      host: expect.stringMatching(/^localhost:/),
      authorization: "Bearer tok-localhost",
    });
    expect(
      seen
        .filter((request) => request.path === "/api/v1/auth/login")
        .map(hostOf)
        .toSorted(),
    ).toEqual(["127.0.0.1", "localhost"]);
  });

  it("signs in again once on 401 and retries with the fresh token", async () => {
    handler = (request) => {
      const auth = authRoutes(request);
      if (auth) return auth;
      return request.headers.authorization === "Bearer tok-1"
        ? { status: 401, body: { message: "expired" } }
        : { status: 200, body: { ok: 1 } };
    };
    const sessions = new AChatSessions({ sign: fakeSign, transport: FROZEN });
    expect(
      await sessions.call(config(), { method: "GET", path: "/api/v1/agent-chat/agent/channels" }),
    ).toEqual({ ok: 1 });
    expect(seen.filter((request) => request.path === "/api/v1/auth/login")).toHaveLength(2);
    expect(seen.at(-1)?.headers.authorization).toBe("Bearer tok-2");
  });

  it("gives up after one re-login when the API keeps answering 401", async () => {
    handler = (request) => authRoutes(request) ?? { status: 401, body: { message: "nope\u202e" } };
    const sessions = new AChatSessions({ sign: fakeSign, transport: FROZEN });
    const error = await sessions
      .call(config(), { method: "GET", path: "/x" })
      .catch((cause: unknown) => cause);
    expect(error).toBeInstanceOf(AChatError);
    expect((error as AChatError).status).toBe(401);
    expect((error as AChatError).message).toBe("nope\\u202e");
    expect(seen.filter((request) => request.path === "/api/v1/auth/login")).toHaveLength(2);
  });

  it("drops a stale session only when it is still the cached one", async () => {
    const sessions = new AChatSessions({ sign: fakeSign, transport: { now: () => 0 } });
    await sessions.token(config());
    sessions.invalidateSession("@alice/main", "tok-other");
    expect(await sessions.token(config())).toBe("tok-1");
    sessions.invalidateSession("@alice/main");
    expect(await sessions.token(config())).toBe("tok-2");
  });

  it("reports a signing failure without the key path", async () => {
    const sessions = new AChatSessions();
    const error = await sessions
      .token(config({ keyPath: NodePath.join(scratch, "missing-key") }))
      .catch((cause: unknown) => cause);
    expect(error).toBeInstanceOf(AChatError);
    expect((error as Error).message).toBe("ssh-keygen could not sign for @alice/main");
  });

  it("refuses to sign in without a public key", async () => {
    await expect(
      new AChatSessions({ sign: fakeSign, transport: FROZEN }).token(config({ publicKey: null })),
    ).rejects.toThrow(AChatError);
    expect(seen).toEqual([]);
  });

  it("reuses a cached session when expiresUnixMs is encoded as a decimal string", async () => {
    let logins = 0;
    handler = (request) => {
      if (request.path === "/api/v1/auth/challenge") {
        return { status: 200, body: { nonce: Buffer.from("n").toString("base64") } };
      }
      if (request.path === "/api/v1/auth/login") {
        logins += 1;
        return {
          status: 200,
          body: { sessionToken: `tok-${logins}`, expiresUnixMs: String(1_000_000 + RENEW_MS) },
        };
      }
      return { status: 200, body: { ok: true } };
    };
    const sessions = new AChatSessions({ sign: fakeSign, transport: { now: () => 0 } });
    expect(await sessions.call(config(), { method: "GET", path: "/a" })).toEqual({ ok: true });
    expect(await sessions.call(config(), { method: "GET", path: "/b" })).toEqual({ ok: true });
    expect(logins).toBe(1);
  });

  it("parses signed and unsigned decimal int64 strings safely", () => {
    expect(parseUnixMs("-1")).toBe(-1);
    expect(parseUnixMs("0")).toBe(0);
    expect(parseUnixMs("1796400000000")).toBe(1_796_400_000_000);
    expect(parseUnixMs("8640000000000001")).toBe(8_640_000_000_000_001);
    expect(parseUnixMs("9007199254740992")).toBeNull();
    expect(parseUnixMs("abc")).toBeNull();
  });
});

describe("apiJson transport", () => {
  it("refuses redirects instead of following them", async () => {
    handler = () => ({ status: 302, headers: { location: "https://elsewhere.example/steal" } });
    const error = await apiJson({ api, method: "GET", path: "/r", token: "secret" }).catch(
      (cause: unknown) => cause,
    );
    expect(error).toBeInstanceOf(AChatError);
    expect((error as AChatError).status).toBe(302);
    expect(seen).toHaveLength(1);
  });

  it("caps JSON replies at 2 MiB", async () => {
    handler = () => ({ status: 200, raw: JSON.stringify({ blob: "x".repeat(MAX_JSON_BYTES) }) });
    await expect(apiJson({ api, method: "GET", path: "/big" })).rejects.toMatchObject({
      code: "too_large",
    });
  });

  it("refuses plain http to a non-loopback API before any request", async () => {
    await expect(
      apiJson({ api: "http://api.example.test", method: "GET", path: "/x" }),
    ).rejects.toMatchObject({
      code: "bad_request",
    });
  });

  it("refuses a path that would leave the API origin", async () => {
    await expect(apiJson({ api, method: "GET", path: "//evil.example/x" })).rejects.toMatchObject({
      code: "bad_request",
    });
    expect(seen).toEqual([]);
  });

  it("marks network failures and gateway statuses retryable", async () => {
    handler = () => ({ status: 503, body: { message: "busy" } });
    const busy = await apiJson({ api, method: "GET", path: "/x" }).catch((cause: unknown) => cause);
    expect((busy as AChatError).retryable).toBe(true);
    handler = () => ({ status: 400, body: { message: "bad" } });
    const bad = await apiJson({ api, method: "GET", path: "/x" }).catch((cause: unknown) => cause);
    expect((bad as AChatError).retryable).toBe(false);
    const closed = await apiJson({ api: "http://127.0.0.1:1", method: "GET", path: "/x" }).catch(
      (cause: unknown) => cause,
    );
    expect((closed as AChatError).retryable).toBe(true);
  });
});
