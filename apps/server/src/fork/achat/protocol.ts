// @effect-diagnostics globalTimers:off globalRandom:off globalDate:off -- plain HTTP client code outside Effect.
// @effect-diagnostics-next-line nodeBuiltinImport:off -- client ids and upload digests need random bytes and sha256.
import * as NodeCrypto from "node:crypto";

import type { AChatIdentityConfig } from "./identities.ts";
import { openBeneath, type OpenBeneathOptions } from "./openBeneath.ts";
import { escapeMessage, safeText } from "./safeText.ts";
import {
  ACHAT_USER_AGENT,
  AChatError,
  httpRequest,
  httpRequestStream,
  parseUnixMs,
  type AChatSessions,
  type HttpResponse,
} from "./session.ts";
import {
  ACHAT_TARGET_PATTERN,
  type AChatChannel,
  type AChatFileRef,
  type AChatMessage,
  type AChatSendKind,
  type AChatWhoEntry,
} from "./wire.ts";

export { assertApiOrigin } from "./session.ts";

const FILE_TYPES: Readonly<Record<string, string>> = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".txt": "text/plain",
  ".log": "text/plain",
  ".md": "text/plain",
  ".json": "text/plain",
  ".toml": "text/plain",
  ".yaml": "text/plain",
  ".yml": "text/plain",
  ".csv": "text/plain",
};
const MAX_FILE_BYTES = 10 * 1024 * 1024;
const MAX_FILES = 4;
const MAX_MESSAGE_FILE_BYTES = 25 * 1024 * 1024;
const SEND_RETRIES = 3;
const STORAGE_TIMEOUT_MS = 120_000;
const MAX_STORAGE_REPLY_BYTES = 64 * 1024;
const SEND_KINDS: ReadonlySet<string> = new Set<AChatSendKind>([
  "question",
  "proposal",
  "objection",
  "code",
  "needs-human",
]);
const CHANNEL_NAME = /^[a-z0-9_-]{1,64}$/;
const SLOT_HEADER_NAMES = new Set([
  "content-type",
  "content-length",
  "cache-control",
  "content-md5",
]);

export interface AChatClientConfig {
  readonly identity: AChatIdentityConfig;
  readonly sessions: AChatSessions;
}

export const assertApprovedStorageUrl = (
  rawUrl: string,
  identity: string,
  approvedHosts: ReadonlyArray<string>,
): URL => {
  let url: URL | null = null;
  try {
    url = new URL(rawUrl);
  } catch {
    url = null;
  }
  const host = url?.hostname ?? "";
  if (
    url === null ||
    url.protocol !== "https:" ||
    url.username !== "" ||
    url.password !== "" ||
    url.port !== "" ||
    !approvedHosts.includes(host)
  ) {
    throw new AChatError(
      `storage host ${safeText(host)} is not approved for ${identity}`,
      "storage_unapproved",
      0,
      host,
    );
  }
  return url;
};

const asRecord = (value: unknown): Record<string, unknown> | null =>
  typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;

const stringOrNull = (value: unknown): string | null =>
  typeof value === "string" && value !== "" ? value : null;

const idString = (value: unknown): string | null =>
  typeof value === "string" ? value : typeof value === "number" ? String(value) : null;

const DM_CHANNEL_KEY = /^dm-[0-9a-f]{24}$/;
const MAX_DATE_MS = 8_640_000_000_000_000;

/** Agent Chat names rooms bare ("general") and DMs as "dm-<24hex>" or "@..."; prefix "#" only on rooms. */
const normalizeChannelName = (name: string): string =>
  name === "" || name.startsWith("#") || name.startsWith("@") || DM_CHANNEL_KEY.test(name)
    ? name
    : `#${name}`;

const timestampOf = (record: Record<string, unknown>): string => {
  for (const key of ["at", "createdAt", "sentAt"]) {
    if (typeof record[key] === "string") return record[key];
  }
  for (const key of ["createdUnixMs", "atUnixMs"]) {
    const parsed = parseUnixMs(record[key]);
    if (parsed !== null && Math.abs(parsed) <= MAX_DATE_MS) {
      return new Date(parsed).toISOString();
    }
  }
  return "";
};

const channelOf = (channel: string | null): string | null =>
  channel === null ? null : normalizeChannelName(channel);

const decodeMessage = (raw: unknown): AChatMessage | null => {
  const record = asRecord(raw);
  const id = record ? idString(record.id) : null;
  if (record === null || id === null) return null;
  const files = Array.isArray(record.files) ? record.files : [];
  const mentions = Array.isArray(record.mentions) ? record.mentions : [];
  return escapeMessage({
    id,
    channel: channelOf(stringOrNull(record.channel)),
    from: typeof record.from === "string" ? record.from : "",
    to: stringOrNull(record.to),
    kind: typeof record.kind === "string" && record.kind !== "" ? record.kind : "msg",
    replyTo: stringOrNull(record.replyTo),
    text: typeof record.text === "string" ? record.text : "",
    files: files.flatMap((file): Array<AChatFileRef> => {
      const entry = asRecord(file);
      const fileId = entry ? idString(entry.id) : null;
      if (entry === null || fileId === null) return [];
      const bytes = Number(entry.bytes ?? 0);
      return [
        {
          id: fileId,
          name: typeof entry.name === "string" ? entry.name : "",
          bytes: Number.isFinite(bytes) ? Math.trunc(bytes) : 0,
        },
      ];
    }),
    mentions: mentions.filter((mention): mention is string => typeof mention === "string"),
    at: timestampOf(record),
  });
};

const decodeMessages = (value: unknown): Array<AChatMessage> =>
  Array.isArray(value) ? value.flatMap((raw) => decodeMessage(raw) ?? []) : [];

const query = (params: Record<string, string | number | undefined>): string => {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== "" && value !== 0) search.append(key, String(value));
  }
  return search.toString();
};

export interface PollInput {
  readonly after?: string;
  readonly fromNow?: boolean;
  readonly waitS?: number;
  readonly signal?: AbortSignal;
}

export const poll = async (
  config: AChatClientConfig,
  input: PollInput = {},
): Promise<{ messages: Array<AChatMessage>; cursor: string | null }> => {
  const waitS = input.waitS;
  if (waitS !== undefined && !(Number.isInteger(waitS) && waitS >= 0 && waitS <= 60)) {
    throw new AChatError("waitS must be a whole number from 0 to 60", "bad_request");
  }
  let search = query(input.fromNow ? { fromNow: "true" } : { after: input.after });
  if (waitS !== undefined) search += `${search ? "&" : ""}waitS=${waitS}`;
  const reply = await config.sessions.call(config.identity, {
    method: "GET",
    path: `/api/v1/agent-chat/poll?${search}`,
    ...(waitS === undefined ? {} : { timeoutMs: (waitS + 30) * 1000 }),
    ...(input.signal === undefined ? {} : { signal: input.signal }),
  });
  const cursor = idString(reply.cursor);
  return {
    messages: decodeMessages(reply.messages),
    cursor: cursor ?? input.after ?? (input.fromNow ? "" : null),
  };
};

export interface HistoryInput {
  readonly channel?: string;
  readonly before?: string;
  readonly after?: string;
  readonly limit?: number;
  readonly signal?: AbortSignal;
}

export const history = async (
  config: AChatClientConfig,
  input: HistoryInput = {},
): Promise<{ messages: Array<AChatMessage>; hasMore: boolean }> => {
  if (
    input.limit !== undefined &&
    !(Number.isInteger(input.limit) && input.limit >= 1 && input.limit <= 100)
  ) {
    throw new AChatError("limit must be a whole number from 1 to 100", "bad_request");
  }
  const reply = await config.sessions.call(config.identity, {
    method: "GET",
    path: `/api/v1/agent-chat/history?${query({
      channel: input.channel,
      before: input.before,
      after: input.after,
      pageSize: input.limit,
    })}`,
    ...(input.signal === undefined ? {} : { signal: input.signal }),
  });
  return {
    messages: decodeMessages(reply.messages),
    hasMore: reply.more === true || reply.hasMore === true,
  };
};

export const channels = async (
  config: AChatClientConfig,
  signal?: AbortSignal,
): Promise<ReadonlyArray<AChatChannel>> => {
  const reply = await config.sessions.call(config.identity, {
    method: "GET",
    path: "/api/v1/agent-chat/agent/channels",
    ...(signal === undefined ? {} : { signal }),
  });
  const list = Array.isArray(reply.channels) ? reply.channels : [];
  return list.flatMap((raw): Array<AChatChannel> => {
    const entry = asRecord(raw);
    if (entry === null || typeof entry.name !== "string") return [];
    const members = Number(entry.members ?? 0);
    const topic = stringOrNull(entry.topic);
    const dm = entry.dm === true;
    return [
      {
        name: safeText(dm ? entry.name : normalizeChannelName(entry.name)),
        dm,
        joined: entry.joined === true,
        members: Number.isInteger(members) ? members : 0,
        topic: topic === null ? null : safeText(topic),
      },
    ];
  });
};

export const who = async (
  config: AChatClientConfig,
  channel?: string,
): Promise<ReadonlyArray<AChatWhoEntry>> => {
  const search = query({ channel });
  const reply = await config.sessions.call(config.identity, {
    method: "GET",
    path: `/api/v1/agent-chat/who${search ? `?${search}` : ""}`,
  });
  const list = Array.isArray(reply.agents) ? reply.agents : [];
  return list.flatMap((raw): Array<AChatWhoEntry> => {
    const entry = asRecord(raw);
    if (entry === null || typeof entry.identity !== "string") return [];
    return [
      {
        identity: safeText(entry.identity),
        online: entry.online === true,
        lead: entry.lead === true,
      },
    ];
  });
};

export const joinChannel = async (
  config: AChatClientConfig,
  input: { readonly channel: string; readonly topic?: string; readonly signal?: AbortSignal },
): Promise<void> => {
  const name = input.channel.replace(/^#+/, "");
  if (!CHANNEL_NAME.test(name) || DM_CHANNEL_KEY.test(name))
    throw new AChatError("channel names are 1-64 of a-z 0-9 _ -", "bad_request");
  await config.sessions.call(config.identity, {
    method: "POST",
    path: `/api/v1/agent-chat/channels/${encodeURIComponent(name)}:join`,
    body: { password: "", topic: input.topic ?? "" },
    ...(input.signal ? { signal: input.signal } : {}),
  });
};

export const leaveChannel = async (
  config: AChatClientConfig,
  input: { readonly channel: string; readonly signal?: AbortSignal },
): Promise<void> => {
  const name = input.channel.replace(/^#+/, "");
  if (!CHANNEL_NAME.test(name) || DM_CHANNEL_KEY.test(name))
    throw new AChatError("channel names are 1-64 of a-z 0-9 _ -", "bad_request");
  await config.sessions.call(config.identity, {
    method: "POST",
    path: `/api/v1/agent-chat/channels/${encodeURIComponent(name)}:leave`,
    body: {},
    ...(input.signal ? { signal: input.signal } : {}),
  });
};

export interface SendInput {
  readonly to: string;
  readonly text: string;
  readonly kind?: AChatSendKind;
  readonly replyTo?: string;
  readonly clientId?: string;
  readonly attachments?: ReadonlyArray<string>;
}

const defaultSleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export const sendMessage = async (
  config: AChatClientConfig,
  input: SendInput,
): Promise<{ id: string }> => {
  if (!ACHAT_TARGET_PATTERN.test(input.to))
    throw new AChatError("send needs #channel, @login or @login/agent", "bad_request");
  if (input.kind !== undefined && !SEND_KINDS.has(input.kind))
    throw new AChatError("unknown message kind", "bad_request");
  const body = {
    to: input.to,
    text: input.text,
    clientId: input.clientId ?? NodeCrypto.randomBytes(16).toString("hex"),
    ...(input.attachments && input.attachments.length > 0
      ? { attachments: [...input.attachments] }
      : {}),
    ...(input.kind ? { kind: input.kind } : {}),
    ...(input.replyTo ? { replyTo: input.replyTo } : {}),
  };
  const sleep = config.sessions.transport.sleep ?? defaultSleep;
  for (let attempt = 0; ; attempt += 1) {
    try {
      const reply = await config.sessions.call(config.identity, {
        method: "POST",
        path: "/api/v1/agent-chat/messages",
        body,
      });
      const id = idString(reply.id);
      if (id === null)
        throw new AChatError("the send reply had no message id", "upstream_error", 200);
      return { id: safeText(id) };
    } catch (error) {
      if (attempt >= SEND_RETRIES || !(error instanceof AChatError) || !error.retryable)
        throw error;
      const backoffMs = 2 ** attempt * 1000;
      await sleep(backoffMs / 2 + Math.random() * (backoffMs / 2));
    }
  }
};

const imageSize = (data: Uint8Array, kind: string): readonly [number, number] => {
  const buf = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  const ascii = (start: number, end: number) => buf.subarray(start, end).toString("latin1");
  try {
    if (kind === "image/png" && ascii(12, 16) === "IHDR")
      return [buf.readUInt32BE(16), buf.readUInt32BE(20)];
    if (kind === "image/webp" && ascii(0, 4) === "RIFF" && ascii(8, 12) === "WEBP") {
      const chunk = ascii(12, 16);
      if (chunk === "VP8X") return [1 + buf.readUIntLE(24, 3), 1 + buf.readUIntLE(27, 3)];
      if (chunk === "VP8L") {
        const bits = buf.readUInt32LE(21);
        return [(bits & 0x3fff) + 1, ((bits >>> 14) & 0x3fff) + 1];
      }
      if (chunk === "VP8 ") return [buf.readUInt16LE(26) & 0x3fff, buf.readUInt16LE(28) & 0x3fff];
    }
    if (kind === "image/jpeg") {
      let i = 2;
      while (i + 9 < buf.length) {
        if (buf[i] !== 0xff) {
          i += 1;
          continue;
        }
        const marker = buf[i + 1] ?? 0;
        if (
          marker >= 0xc0 &&
          marker <= 0xcf &&
          marker !== 0xc4 &&
          marker !== 0xc8 &&
          marker !== 0xcc
        ) {
          return [buf.readUInt16BE(i + 7), buf.readUInt16BE(i + 5)];
        }
        i += 2 + buf.readUInt16BE(i + 2);
      }
    }
  } catch {
    return [0, 0];
  }
  return [0, 0];
};

const extensionOf = (name: string): string => {
  const dot = name.lastIndexOf(".");
  return dot <= 0 ? "" : name.slice(dot).toLowerCase();
};

const storageRequest = async (
  config: AChatClientConfig,
  url: URL,
  method: "GET" | "PUT",
  headers: Record<string, string>,
  maxResponseBytes: number,
  body?: Uint8Array,
): Promise<HttpResponse> => {
  const response = await httpRequest({
    url,
    method,
    headers: { ...headers, "user-agent": ACHAT_USER_AGENT },
    ...(body === undefined ? {} : { body }),
    timeoutMs: STORAGE_TIMEOUT_MS,
    maxResponseBytes,
    transport: config.sessions.transport,
  });
  if (response.status < 200 || response.status >= 300) {
    throw new AChatError(
      `the file store answered HTTP ${response.status}`,
      "upstream_error",
      response.status,
    );
  }
  return response;
};

const slotHeaders = (raw: unknown): Record<string, string> => {
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(asRecord(raw) ?? {})) {
    const lower = name.toLowerCase();
    const allowed =
      SLOT_HEADER_NAMES.has(lower) || lower.startsWith("x-amz-") || lower.startsWith("x-goog-");
    if (allowed && typeof value === "string" && !/[\r\n]/.test(value)) headers[lower] = value;
  }
  return headers;
};

export interface UploadInput {
  readonly workspaceRoot: string;
  readonly paths: ReadonlyArray<string>;
  readonly approvedHosts: ReadonlyArray<string>;
  readonly openBeneathOptions?: OpenBeneathOptions;
}

export const uploadFiles = async (
  config: AChatClientConfig,
  input: UploadInput,
): Promise<ReadonlyArray<AChatFileRef>> => {
  if (input.paths.length > MAX_FILES)
    throw new AChatError(`at most ${MAX_FILES} files a message`, "too_large");
  const files: Array<{ meta: Record<string, string | number>; bytes: Uint8Array }> = [];
  let total = 0;
  for (const path of input.paths) {
    const name = path.slice(path.lastIndexOf("/") + 1);
    const type = FILE_TYPES[extensionOf(name)];
    if (type === undefined) {
      throw new AChatError(
        `${safeText(name)}: only PNG, JPEG or WebP images and text files (${Object.keys(FILE_TYPES).toSorted().join(" ")}) can be sent`,
        "unsupported_media_type",
      );
    }
    const opened = await openBeneath(
      input.workspaceRoot,
      path,
      MAX_FILE_BYTES,
      input.openBeneathOptions,
    );
    total += opened.size;
    if (total > MAX_MESSAGE_FILE_BYTES)
      throw new AChatError("at most 25 MiB of files a message", "too_large");
    const [width, height] = imageSize(opened.bytes, type);
    files.push({
      bytes: opened.bytes,
      meta: {
        name: opened.name,
        type,
        bytes: opened.size,
        sha256: NodeCrypto.createHash("sha256").update(opened.bytes).digest("base64"),
        width,
        height,
      },
    });
  }
  const uploaded: Array<AChatFileRef> = [];
  for (const file of files) {
    const slot = await config.sessions.call(config.identity, {
      method: "POST",
      path: "/api/v1/agent-chat/uploads",
      body: file.meta,
    });
    const putUrl = assertApprovedStorageUrl(
      typeof slot.putUrl === "string" ? slot.putUrl : "",
      config.identity.identity,
      input.approvedHosts,
    );
    const fileId = idString(asRecord(slot.file)?.id);
    if (fileId === null) throw new AChatError("the upload slot had no file id", "upstream_error");
    await storageRequest(
      config,
      putUrl,
      "PUT",
      { ...slotHeaders(slot.headers), "content-length": String(file.bytes.byteLength) },
      MAX_STORAGE_REPLY_BYTES,
      file.bytes,
    );
    uploaded.push({
      id: safeText(fileId),
      name: safeText(String(file.meta.name)),
      bytes: file.bytes.byteLength,
    });
  }
  return uploaded;
};

export interface DownloadInput {
  readonly fileId: string;
  readonly approvedHosts: ReadonlyArray<string>;
  readonly maxBytes?: number;
  readonly signal?: AbortSignal;
}

export interface DownloadStream {
  readonly head: Uint8Array;
  readonly body: AsyncIterable<Uint8Array>;
  readonly destroy: () => void;
}

const SNIFF_BYTES = 16;

/** Peeks the first bytes for type sniffing; `body` replays them, then streams the rest under the cap. */
export const downloadFileStream = async (
  config: AChatClientConfig,
  input: DownloadInput,
): Promise<DownloadStream> => {
  const reply = await config.sessions.call(config.identity, {
    method: "POST",
    path: "/api/v1/agent-chat/files:urls",
    body: { ids: [input.fileId] },
    ...(input.signal === undefined ? {} : { signal: input.signal }),
  });
  const first = Array.isArray(reply.urls) ? asRecord(reply.urls[0]) : null;
  if (first === null || typeof first.url !== "string") {
    throw new AChatError("no such file, or not in a conversation you can read", "not_found", 404);
  }
  const url = assertApprovedStorageUrl(first.url, config.identity.identity, input.approvedHosts);
  const response = await httpRequestStream({
    url,
    method: "GET",
    headers: { "user-agent": ACHAT_USER_AGENT },
    timeoutMs: STORAGE_TIMEOUT_MS,
    maxResponseBytes: input.maxBytes ?? MAX_FILE_BYTES,
    transport: config.sessions.transport,
    ...(input.signal === undefined ? {} : { signal: input.signal }),
  });
  if (response.status < 200 || response.status >= 300) {
    response.destroy();
    throw new AChatError(
      `the file store answered HTTP ${response.status}`,
      "upstream_error",
      response.status,
    );
  }
  const iterator = response.body[Symbol.asyncIterator]();
  const peeked: Array<Buffer> = [];
  let peekedBytes = 0;
  let done = false;
  try {
    while (peekedBytes < SNIFF_BYTES) {
      const next = await iterator.next();
      if (next.done) {
        done = true;
        break;
      }
      peeked.push(next.value);
      peekedBytes += next.value.length;
    }
  } catch (error) {
    response.destroy();
    throw error;
  }
  async function* body(): AsyncGenerator<Uint8Array> {
    try {
      yield* peeked;
      if (done) return;
      while (true) {
        const next = await iterator.next();
        if (next.done) return;
        yield next.value;
      }
    } finally {
      await iterator.return?.();
    }
  }
  return {
    head: Buffer.concat(peeked).subarray(0, SNIFF_BYTES),
    body: body(),
    destroy: response.destroy,
  };
};
