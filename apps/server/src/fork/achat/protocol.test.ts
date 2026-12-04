// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test mints a self-signed certificate with openssl.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- certificate and workspace fixtures on disk.
import * as NodeFS from "node:fs";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the fake API and file store are a real local TLS server.
import * as NodeHttps from "node:https";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- fixture paths.
import * as NodePath from "node:path";
import * as NodeTls from "node:tls";

import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "@effect/vitest";

import type { AChatIdentityConfig } from "./identities.ts";
import { OpenBeneathError } from "./openBeneath.ts";
import {
  assertApiOrigin,
  assertApprovedStorageUrl,
  channels,
  downloadFileStream,
  history,
  joinChannel,
  leaveChannel,
  poll,
  sendMessage,
  uploadFiles,
  who,
  type AChatClientConfig,
} from "./protocol.ts";
import { ACHAT_USER_AGENT, AChatError, AChatSessions, MAX_JSON_BYTES } from "./session.ts";
import type { SignNonceInput } from "./sign.ts";

interface Seen {
  readonly method: string;
  readonly host: string;
  readonly path: string;
  readonly headers: Record<string, string | Array<string> | undefined>;
  readonly raw: Buffer;
  readonly json: Record<string, unknown> | undefined;
}

type Reply = {
  status: number;
  body?: unknown;
  raw?: string | Buffer;
  headers?: Record<string, string>;
  drop?: boolean;
};

let scratch: string;
let workspace: string;
let server: NodeHttps.Server;
let agent: NodeHttps.Agent;
let seen: Array<Seen>;
let route: (request: Seen) => Reply;
let sleeps: Array<number>;
let issued: number;

const IDENTITY = "@alice/main";
const API = "https://api.test";
const APPROVED = ["storage.test"];

const fakeSign = async (input: SignNonceInput) =>
  `-----BEGIN SSH SIGNATURE-----\n${Buffer.from(input.nonceBytes).toString("base64")}\n-----END SSH SIGNATURE-----\n`;

const identity = (api = API): AChatIdentityConfig => ({
  identity: IDENTITY,
  api,
  keyPath: "/nonexistent/key",
  publicKey: "ssh-ed25519 AAAATEST",
  model: null,
  ownersOnly: null,
});

const client = (api = API): AChatClientConfig => ({
  identity: identity(api),
  sessions: new AChatSessions({
    sign: fakeSign,
    transport: {
      httpsAgent: agent,
      now: () => 0,
      sleep: async (ms) => {
        sleeps.push(ms);
      },
    },
  }),
});

const auth = (request: Seen): Reply | null => {
  if (request.host !== "api.test") return null;
  if (request.path === "/api/v1/auth/challenge")
    return { status: 200, body: { nonce: Buffer.from("n0nce").toString("base64") } };
  if (request.path === "/api/v1/auth/login") {
    issued += 1;
    return { status: 200, body: { sessionToken: `tok-${issued}`, expiresUnixMs: 3_600_000 } };
  }
  return null;
};

const apiCalls = () =>
  seen.filter(
    (request) => request.host === "api.test" && !request.path.startsWith("/api/v1/auth/"),
  );
const storageCalls = () => seen.filter((request) => request.host !== "api.test");

const failure = async (promise: Promise<unknown>) => {
  const error = await promise.then(
    () => null,
    (cause: unknown) => cause,
  );
  expect(error).toBeInstanceOf(Error);
  return error as AChatError;
};

const writeFile = (name: string, content: string | Buffer) => {
  const path = NodePath.join(workspace, name);
  NodeFS.mkdirSync(NodePath.dirname(path), { recursive: true });
  NodeFS.writeFileSync(path, content);
};

beforeAll(async () => {
  scratch = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "achat-protocol-"));
  workspace = NodePath.join(scratch, "ws");
  NodeFS.mkdirSync(workspace);
  const keyFile = NodePath.join(scratch, "tls.key");
  const certFile = NodePath.join(scratch, "tls.crt");
  NodeChildProcess.execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "ec",
      "-pkeyopt",
      "ec_paramgen_curve:prime256v1",
      "-nodes",
      "-keyout",
      keyFile,
      "-out",
      certFile,
      "-days",
      "1",
      "-subj",
      "/CN=api.test",
      "-addext",
      "subjectAltName=DNS:api.test,DNS:storage.test,DNS:evil.test",
    ],
    { stdio: "ignore" },
  );
  const cert = NodeFS.readFileSync(certFile);
  server = NodeHttps.createServer({ key: NodeFS.readFileSync(keyFile), cert }, (req, res) => {
    const chunks: Array<Buffer> = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const raw = Buffer.concat(chunks);
      const isJson = String(req.headers["content-type"] ?? "").startsWith("application/json");
      const request: Seen = {
        method: req.method ?? "",
        host: String(req.headers.host ?? ""),
        path: req.url ?? "",
        headers: { ...req.headers },
        raw,
        json: isJson && raw.length > 0 ? JSON.parse(raw.toString("utf8")) : undefined,
      };
      seen.push(request);
      const reply = auth(request) ?? route(request);
      if (reply.drop) {
        req.socket.destroy();
        return;
      }
      res.writeHead(reply.status, { "content-type": "application/json", ...reply.headers });
      res.end(reply.raw ?? (reply.body === undefined ? "" : JSON.stringify(reply.body)));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  const port = typeof address === "object" && address ? address.port : 0;
  agent = new NodeHttps.Agent({ ca: cert });
  Object.assign(agent, {
    createConnection: (options: NodeTls.ConnectionOptions, callback: () => void) =>
      NodeTls.connect({ ...options, host: "127.0.0.1", port }, callback),
  });
});

afterAll(async () => {
  agent.destroy();
  await new Promise<void>((resolve) => server.close(() => resolve()));
  NodeFS.rmSync(scratch, { recursive: true, force: true });
});

beforeEach(() => {
  seen = [];
  sleeps = [];
  issued = 0;
  route = () => ({ status: 404, body: { message: "no route" } });
});

afterEach(() => {
  server.closeAllConnections();
});

describe("origins", () => {
  it("allows only https APIs, or http on loopback", () => {
    expect(assertApiOrigin("https://api.test")).toBe("https://api.test");
    expect(assertApiOrigin("http://127.0.0.1:8080")).toBe("http://127.0.0.1:8080");
    expect(() => assertApiOrigin("http://api.test")).toThrow(AChatError);
  });

  it("refuses a non-HTTPS API before sending anything", async () => {
    const error = await failure(channels(client("http://api.test")));
    expect(error.code).toBe("bad_request");
    expect(seen).toEqual([]);
  });

  it("approves storage URLs only for https, default port, no userinfo and an exact approved host", () => {
    expect(
      assertApprovedStorageUrl("https://storage.test/put/1?sig=x", IDENTITY, APPROVED).hostname,
    ).toBe("storage.test");
    for (const [url, host] of [
      ["http://storage.test/x", "storage.test"],
      ["https://storage.test:8443/x", "storage.test"],
      ["https://u:p@storage.test/x", "storage.test"],
      ["https://user@storage.test/x", "storage.test"],
      ["https://evil.test/x", "evil.test"],
      ["https://storage.test.evil.test/x", "storage.test.evil.test"],
      ["https://sub.storage.test/x", "sub.storage.test"],
      ["not a url", ""],
    ] as const) {
      let error: unknown = null;
      try {
        assertApprovedStorageUrl(url, IDENTITY, APPROVED);
      } catch (cause) {
        error = cause;
      }
      expect(error).toBeInstanceOf(AChatError);
      expect((error as AChatError).message).toBe(
        `storage host ${host} is not approved for ${IDENTITY}`,
      );
      expect((error as AChatError).code).toBe("storage_unapproved");
      expect((error as AChatError).host).toBe(host);
    }
    expect(() => assertApprovedStorageUrl("https://storage.test/x", IDENTITY, [])).toThrow(
      AChatError,
    );
  });
});

describe("REST client over HTTPS", () => {
  it("signs in, polls from now, then long-polls after the cursor with escaped messages", async () => {
    route = (request) =>
      request.path.startsWith("/api/v1/agent-chat/poll")
        ? {
            status: 200,
            body: {
              cursor: request.path.includes("fromNow") ? "c1" : "c2",
              messages: [
                {
                  id: "m1",
                  channel: "general",
                  from: "@bob/x",
                  kind: "msg",
                  text: "hi\n\u202eevil",
                  mentions: [IDENTITY],
                  files: [{ id: "f1", name: "a\u0007.png", bytes: 10 }],
                  at: "2026-12-04T00:00:00Z",
                },
                { nope: true },
              ],
            },
          }
        : { status: 404 };
    const config = client();
    const first = await poll(config, { fromNow: true });
    const second = await poll(config, { after: "c1", waitS: 25 });
    expect(apiCalls().map((request) => request.path)).toEqual([
      "/api/v1/agent-chat/poll?fromNow=true",
      "/api/v1/agent-chat/poll?after=c1&waitS=25",
    ]);
    expect(first.cursor).toBe("c1");
    expect(second.cursor).toBe("c2");
    expect(second.messages).toEqual([
      {
        id: "m1",
        channel: "#general",
        from: "@bob/x",
        to: null,
        kind: "msg",
        replyTo: null,
        text: "hi \u23ce \\u202eevil",
        files: [{ id: "f1", name: "a\\u0007.png", bytes: 10 }],
        mentions: [IDENTITY],
        at: "2026-12-04T00:00:00Z",
      },
    ]);
    for (const request of seen) expect(request.headers["user-agent"]).toBe(ACHAT_USER_AGENT);
    expect(apiCalls().every((request) => request.headers.authorization === "Bearer tok-1")).toBe(
      true,
    );
    expect(seen.filter((request) => request.path === "/api/v1/auth/login")).toHaveLength(1);
  });

  it("signs in again on 401 and retries once", async () => {
    route = (request) =>
      request.headers.authorization === "Bearer tok-1"
        ? { status: 401, body: { message: "expired" } }
        : {
            status: 200,
            body: {
              channels: [
                { name: "general", joined: true, members: 3, topic: "t\u2028" },
                { name: "#ops", joined: true },
                { name: "@bob/x", dm: true },
              ],
            },
          };
    expect(await channels(client())).toEqual([
      { name: "#general", dm: false, joined: true, members: 3, topic: "t\\u2028" },
      { name: "#ops", dm: false, joined: true, members: 0, topic: null },
      { name: "@bob/x", dm: true, joined: false, members: 0, topic: null },
    ]);
    expect(seen.filter((request) => request.path === "/api/v1/auth/login")).toHaveLength(2);
  });

  it("reads history, who and joins without a password parameter", async () => {
    route = (request) => {
      if (request.path.startsWith("/api/v1/agent-chat/history"))
        return {
          status: 200,
          body: {
            messages: [
              { id: 7, channel: "general", from: "@bob/x", text: "x" },
              { id: 8, channel: "#ops", from: "@bob/x", text: "y" },
              { id: 9, channel: null, to: IDENTITY, from: "@bob/x", text: "dm" },
            ],
            more: true,
          },
        };
      if (request.path.startsWith("/api/v1/agent-chat/who"))
        return {
          status: 200,
          body: { agents: [{ identity: "@bob/x", online: true, lead: true }] },
        };
      return { status: 200, body: { name: "room", topic: "" } };
    };
    const config = client();
    const page = await history(config, { channel: "#general", before: "m9", limit: 20 });
    expect(page.hasMore).toBe(true);
    expect(page.messages.map((message) => [message.id, message.channel])).toEqual([
      ["7", "#general"],
      ["8", "#ops"],
      ["9", null],
    ]);
    expect(await who(config, "#general")).toEqual([
      { identity: "@bob/x", online: true, lead: true },
    ]);
    await joinChannel(config, { channel: "#room", topic: "hello" });
    await expect(joinChannel(config, { channel: "#Bad Room" })).rejects.toThrow(AChatError);
    expect(apiCalls().map((request) => request.path)).toEqual([
      "/api/v1/agent-chat/history?channel=%23general&before=m9&pageSize=20",
      "/api/v1/agent-chat/who?channel=%23general",
      "/api/v1/agent-chat/channels/room:join",
    ]);
    expect(apiCalls()[2]?.json).toEqual({ password: "", topic: "hello" });
  });

  it("retries a send on gateway errors and dropped connections with the same clientId", async () => {
    let attempts = 0;
    route = () => {
      attempts += 1;
      if (attempts === 1) return { status: 503, body: { message: "busy" } };
      if (attempts === 2) return { status: 0, drop: true };
      if (attempts === 3) return { status: 522 };
      return { status: 200, body: { id: "m42" } };
    };
    const sent = await sendMessage(client(), {
      to: "#general",
      text: "hi",
      kind: "question",
      replyTo: "m1",
      attachments: ["f1"],
    });
    expect(sent).toEqual({ id: "m42" });
    const bodies = apiCalls().map((request) => request.json);
    expect(bodies).toHaveLength(4);
    const clientId = bodies[0]?.clientId;
    expect(clientId).toMatch(/^[0-9a-f]{32}$/);
    expect(bodies.every((body) => body?.clientId === clientId)).toBe(true);
    expect(bodies[0]).toEqual({
      to: "#general",
      text: "hi",
      clientId,
      kind: "question",
      replyTo: "m1",
      attachments: ["f1"],
    });
    expect(sleeps).toHaveLength(3);
  });

  it("does not retry a send the API refused, and stops after three retries", async () => {
    route = () => ({ status: 400, body: { message: "bad" } });
    expect((await failure(sendMessage(client(), { to: "#general", text: "x" }))).status).toBe(400);
    expect(apiCalls()).toHaveLength(1);
    seen = [];
    route = () => ({ status: 502 });
    expect(
      (await failure(sendMessage(client(), { to: "#general", text: "x", clientId: "fixed" })))
        .status,
    ).toBe(502);
    expect(apiCalls().map((request) => request.json?.clientId)).toEqual([
      "fixed",
      "fixed",
      "fixed",
      "fixed",
    ]);
    await expect(sendMessage(client(), { to: "general", text: "x" })).rejects.toThrow(AChatError);
  });

  it("refuses API redirects", async () => {
    route = () => ({ status: 307, headers: { location: "https://evil.test/steal" } });
    const error = await failure(channels(client()));
    expect(error.status).toBe(307);
    expect(storageCalls()).toEqual([]);
  });

  it("caps JSON replies at 2 MiB", async () => {
    route = () => ({
      status: 200,
      raw: JSON.stringify({ messages: [], pad: "x".repeat(MAX_JSON_BYTES) }),
    });
    expect((await failure(history(client()))).code).toBe("too_large");
  });
});

describe("file transfer", () => {
  const slotRoute = (
    putUrl: string,
    storage: (request: Seen) => Reply = () => ({ status: 200 }),
  ) => {
    let slots = 0;
    return (request: Seen): Reply => {
      if (request.host === "api.test" && request.path === "/api/v1/agent-chat/uploads") {
        slots += 1;
        return {
          status: 200,
          body: {
            putUrl: `${putUrl}/${slots}`,
            headers: {
              "Content-Type": "image/png",
              "x-amz-meta-sha": "abc",
              "x-goog-meta-a": "b",
              "cache-control": "no-store",
              authorization: "Bearer leaked",
              cookie: "c=1",
              host: "evil.test",
            },
            file: { id: `file-${slots}` },
          },
        };
      }
      return request.host === "api.test" ? { status: 404 } : storage(request);
    };
  };

  it("uploads raw bytes to an approved host with only the slot's filtered headers", async () => {
    const png = Buffer.concat([
      Buffer.from("89504e470d0a1a0a0000000d49484452", "hex"),
      Buffer.from([0, 0, 0, 7, 0, 0, 0, 9]),
      Buffer.alloc(8),
    ]);
    writeFile("shots/a.png", png);
    writeFile("notes.md", "# hi");
    route = slotRoute("https://storage.test/put");
    const refs = await uploadFiles(client(), {
      workspaceRoot: workspace,
      paths: ["shots/a.png", "notes.md"],
      approvedHosts: APPROVED,
    });
    expect(refs).toEqual([
      { id: "file-1", name: "a.png", bytes: png.length },
      { id: "file-2", name: "notes.md", bytes: 4 },
    ]);
    const slots = apiCalls().map((request) => request.json);
    expect(slots[0]).toMatchObject({
      name: "a.png",
      type: "image/png",
      bytes: png.length,
      width: 7,
      height: 9,
    });
    expect(slots[1]).toMatchObject({
      name: "notes.md",
      type: "text/plain",
      bytes: 4,
      width: 0,
      height: 0,
    });
    const puts = storageCalls();
    expect(puts.map((request) => [request.method, request.host, request.path])).toEqual([
      ["PUT", "storage.test", "/put/1"],
      ["PUT", "storage.test", "/put/2"],
    ]);
    expect(puts[0]?.raw.equals(png)).toBe(true);
    expect(puts[1]?.raw.toString("utf8")).toBe("# hi");
    for (const put of puts) {
      expect(put.headers.authorization).toBeUndefined();
      expect(put.headers.cookie).toBeUndefined();
      expect(put.headers["user-agent"]).toBe(ACHAT_USER_AGENT);
      expect(put.headers["x-amz-meta-sha"]).toBe("abc");
      expect(put.headers["x-goog-meta-a"]).toBe("b");
      expect(put.headers["cache-control"]).toBe("no-store");
      expect(put.headers["content-length"]).toBe(String(put.raw.length));
    }
  });

  it("refuses an upload slot on an unapproved host before any bytes leave", async () => {
    writeFile("a.txt", "x");
    route = slotRoute("https://evil.test/put");
    const error = await failure(
      uploadFiles(client(), {
        workspaceRoot: workspace,
        paths: ["a.txt"],
        approvedHosts: APPROVED,
      }),
    );
    expect(error.message).toBe(`storage host evil.test is not approved for ${IDENTITY}`);
    expect(error.host).toBe("evil.test");
    expect(storageCalls()).toEqual([]);
    expect(
      (
        await failure(
          uploadFiles(client(), { workspaceRoot: workspace, paths: ["a.txt"], approvedHosts: [] }),
        )
      ).code,
    ).toBe("storage_unapproved");
  });

  it("refuses a storage redirect", async () => {
    writeFile("a.txt", "x");
    route = slotRoute("https://storage.test/put", () => ({
      status: 302,
      headers: { location: "https://evil.test/x" },
    }));
    expect(
      (
        await failure(
          uploadFiles(client(), {
            workspaceRoot: workspace,
            paths: ["a.txt"],
            approvedHosts: APPROVED,
          }),
        )
      ).status,
    ).toBe(302);
    expect(storageCalls().map((request) => request.host)).toEqual(["storage.test"]);
  });

  it("enforces count, extension, per-file size, total size and containment before any request", async () => {
    writeFile("1.txt", "1");
    writeFile("run.exe", "MZ");
    writeFile("big.log", Buffer.alloc(10 * 1024 * 1024 + 1, 0x61));
    for (const name of ["p1.log", "p2.log", "p3.log"])
      writeFile(name, Buffer.alloc(9 * 1024 * 1024, 0x62));
    NodeFS.symlinkSync("/etc/hostname", NodePath.join(workspace, "link.txt"));
    const upload = (paths: Array<string>) =>
      uploadFiles(client(), { workspaceRoot: workspace, paths, approvedHosts: APPROVED });
    expect((await failure(upload(["1.txt", "1.txt", "1.txt", "1.txt", "1.txt"]))).code).toBe(
      "too_large",
    );
    expect((await failure(upload(["run.exe"]))).code).toBe("unsupported_media_type");
    const big = await failure(upload(["big.log"]));
    expect(big).toBeInstanceOf(OpenBeneathError);
    expect(big.code).toBe("too_large");
    expect((await failure(upload(["p1.log", "p2.log", "p3.log"]))).message).toBe(
      "at most 25 MiB of files a message",
    );
    expect((await failure(upload(["link.txt"]))).code).toBe("symlink");
    expect((await failure(upload(["../outside.txt"]))).code).toBe("invalid_path");
    expect(seen).toEqual([]);
  });

  const collect = async (stream: { readonly body: AsyncIterable<Uint8Array> }) => {
    const chunks: Array<Uint8Array> = [];
    for await (const chunk of stream.body) chunks.push(chunk);
    return Buffer.concat(chunks);
  };

  const urlRoute =
    (url: string, body: Buffer, status = 200) =>
    (request: Seen): Reply =>
      request.host === "api.test"
        ? { status: 200, body: { urls: [{ id: "f1", url }] } }
        : { status, raw: body, headers: { "content-type": "image/png" } };

  it("streams from an approved host with only the user agent, peeking the head first", async () => {
    const payload = Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), Buffer.alloc(64, 7)]);
    route = urlRoute("https://storage.test/get/f1?sig=1", payload);
    const download = await downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED });
    expect(Buffer.from(download.head)).toEqual(payload.subarray(0, 16));
    expect((await collect(download)).equals(payload)).toBe(true);
    expect(apiCalls()[0]?.json).toEqual({ ids: ["f1"] });
    const get = storageCalls()[0];
    expect(get?.path).toBe("/get/f1?sig=1");
    expect(get?.headers.authorization).toBeUndefined();
    expect(Object.keys(get?.headers ?? {}).toSorted()).toEqual([
      "connection",
      "host",
      "user-agent",
    ]);
    expect(get?.headers["user-agent"]).toBe(ACHAT_USER_AGENT);

    route = urlRoute("https://storage.test/get/f1", Buffer.from("tiny"));
    const tiny = await downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED });
    expect(Buffer.from(tiny.head).toString("utf8")).toBe("tiny");
    expect((await collect(tiny)).toString("utf8")).toBe("tiny");
  });

  it("enforces the size cap while streaming, past the peeked head", async () => {
    route = urlRoute("https://storage.test/get/f1", Buffer.alloc(11));
    const early = await failure(
      downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED, maxBytes: 10 }),
    );
    expect(early.code).toBe("too_large");

    route = urlRoute("https://storage.test/get/f1", Buffer.alloc(200_000, 1));
    const late = await downloadFileStream(client(), {
      fileId: "f1",
      approvedHosts: APPROVED,
      maxBytes: 100_000,
    });
    expect(late.head).toHaveLength(16);
    expect((await failure(collect(late))).code).toBe("too_large");
  });

  it("destroying a download stops the upstream body", async () => {
    route = urlRoute("https://storage.test/get/f1", Buffer.alloc(200_000, 1));
    const download = await downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED });
    download.destroy();
    expect((await failure(collect(download))).code).toBe("upstream_error");
  });

  it("refuses unapproved hosts, redirects, error statuses and unknown files before streaming", async () => {
    route = urlRoute("https://evil.test/get/f1", Buffer.from("x"));
    expect(
      (await failure(downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED }))).code,
    ).toBe("storage_unapproved");
    expect(storageCalls()).toEqual([]);

    route = (request) =>
      request.host === "api.test"
        ? { status: 200, body: { urls: [{ url: "https://storage.test/r" }] } }
        : { status: 301, headers: { location: "https://evil.test/" } };
    expect(
      (await failure(downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED })))
        .status,
    ).toBe(301);

    route = urlRoute("https://storage.test/get/f1", Buffer.from("denied"), 403);
    const denied = await failure(
      downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED }),
    );
    expect([denied.code, denied.status]).toEqual(["upstream_error", 403]);

    route = () => ({ status: 200, body: { urls: [] } });
    expect(
      (await failure(downloadFileStream(client(), { fileId: "f1", approvedHosts: APPROVED }))).code,
    ).toBe("not_found");
  });

  it("preserves exact 24-hex dm keys, prefixes ordinary dm- rooms, decodes string createdUnixMs, and initializes empty fromNow cursors", async () => {
    const dmKey = "dm-0123456789abcdef01234567";
    let pollCalls = 0;
    route = (request) => {
      if (request.path === "/api/v1/agent-chat/agent/channels") {
        return {
          status: 200,
          body: {
            channels: [
              { name: "dm-ops", dm: false, joined: true, members: 2, topic: null },
              { name: dmKey, dm: true, joined: true, members: 2, topic: null },
            ],
          },
        };
      }
      if (request.path.startsWith("/api/v1/agent-chat/poll")) {
        pollCalls += 1;
        if (pollCalls === 1) return { status: 200, body: { messages: [] } };
        return {
          status: 200,
          body: {
            messages: [
              {
                id: "m-first",
                channel: "dm-ops",
                from: "@bob/main",
                text: "first",
                createdUnixMs: "1796400000000",
              },
            ],
            cursor: "c1",
          },
        };
      }
      return {
        status: 200,
        body: {
          messages: [
            {
              id: "m1",
              channel: "dm-ops",
              from: "@bob/main",
              text: "room",
              createdUnixMs: "1796400000000",
            },
            {
              id: "m2",
              channel: dmKey,
              from: "@bob/main",
              to: IDENTITY,
              text: "dm",
              createdUnixMs: "-1",
            },
            {
              id: "m3",
              channel: dmKey,
              from: "@bob/main",
              to: IDENTITY,
              text: "overflow",
              createdUnixMs: "8640000000000001",
            },
          ],
          more: false,
        },
      };
    };
    const c = client();
    const listed = await channels(c);
    expect(listed.map((ch) => ch.name)).toEqual(["#dm-ops", dmKey]);
    const page = await history(c, { channel: dmKey });
    expect(page.messages.map((m) => m.channel)).toEqual(["#dm-ops", dmKey, dmKey]);
    expect(page.messages[0]?.at).toBe("2026-12-04T16:00:00.000Z");
    expect(page.messages[1]?.at).toBe("1969-12-31T23:59:59.999Z");
    expect(page.messages[2]?.at).toBe("");

    await leaveChannel(c, { channel: "#dm-ops" });
    expect(seen.some((req) => req.path === "/api/v1/agent-chat/channels/dm-ops:leave")).toBe(true);
    await expect(leaveChannel(c, { channel: dmKey })).rejects.toThrow(AChatError);
    await expect(joinChannel(c, { channel: dmKey })).rejects.toThrow(AChatError);

    const init = await poll(c, { fromNow: true, waitS: 0 });
    expect(init.cursor).toBe("");
    const next = await poll(c, { after: init.cursor!, waitS: 0 });
    expect(next.messages.map((m) => m.id)).toEqual(["m-first"]);
    expect(next.messages[0]?.at).toBe("2026-12-04T16:00:00.000Z");
    const pollPaths = seen
      .filter((req) => req.path.startsWith("/api/v1/agent-chat/poll"))
      .map((req) => req.path);
    expect(pollPaths).toEqual([
      "/api/v1/agent-chat/poll?fromNow=true&waitS=0",
      "/api/v1/agent-chat/poll?waitS=0",
    ]);
  });

  it("aborts an in-flight download during the initial sniff and closes the upstream socket", async () => {
    const wroteHead = Promise.withResolvers<void>();
    const closed = Promise.withResolvers<void>();
    const cert = NodeFS.readFileSync(NodePath.join(scratch, "tls.crt"));
    const stallServer = NodeHttps.createServer(
      { key: NodeFS.readFileSync(NodePath.join(scratch, "tls.key")), cert },
      (req, res) => {
        if (req.url === "/api/v1/auth/challenge") {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ nonce: Buffer.from("n").toString("base64") }));
          return;
        }
        if (req.url === "/api/v1/auth/login") {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ sessionToken: "tok", expiresUnixMs: 9_999_999_999_000 }));
          return;
        }
        if (req.url === "/api/v1/agent-chat/files:urls") {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ urls: [{ url: "https://storage.test/stall" }] }));
          return;
        }
        req.on("close", () => closed.resolve());
        res.writeHead(200);
        res.write(Buffer.from([0x89, 0x50, 0x4e, 0x47]), () => wroteHead.resolve());
      },
    );
    await new Promise<void>((resolve) => stallServer.listen(0, "127.0.0.1", resolve));
    const port = (stallServer.address() as { port: number }).port;
    const stallAgent = new NodeHttps.Agent({ ca: cert });
    Object.assign(stallAgent, {
      createConnection: (options: NodeTls.ConnectionOptions, callback: () => void) =>
        NodeTls.connect({ ...options, host: "127.0.0.1", port }, callback),
    });
    const controller = new AbortController();
    const stallClient: AChatClientConfig = {
      identity: identity(),
      sessions: new AChatSessions({
        sign: fakeSign,
        transport: { httpsAgent: stallAgent, now: () => 0 },
      }),
    };
    try {
      const pending = downloadFileStream(stallClient, {
        fileId: "f1",
        approvedHosts: APPROVED,
        signal: controller.signal,
      });
      await wroteHead.promise;
      controller.abort();
      expect((await failure(pending)).code).toBe("upstream_error");
      await closed.promise;
    } finally {
      stallAgent.destroy();
      await new Promise<void>((resolve) => stallServer.close(() => resolve()));
    }
  });
});
