// @effect-diagnostics extendsNativeError:off globalTimers:off globalDate:off -- plain HTTP client code outside Effect.
// @effect-diagnostics-next-line nodeBuiltinImport:off -- node:http never follows redirects, so none can carry a token.
import * as NodeHttp from "node:http";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- storage hosts need TLS with an injectable agent.
import * as NodeHttps from "node:https";

import { apiOrigin, type AChatIdentityConfig } from "./identities.ts";
import { safeText } from "./safeText.ts";
import { AChatSignError, signNonce, type SignNonceInput } from "./sign.ts";
import type { AChatErrorCode } from "./wire.ts";

export const ACHAT_USER_AGENT = "umcode-achat/1";
const ACHAT_IDENTIFICATION = "umcode";
export const RENEW_MS = 5 * 60_000;
const API_TIMEOUT_MS = 60_000;
export const MAX_JSON_BYTES = 2 * 1024 * 1024;
const RETRY_STATUSES = new Set([502, 503, 504, 522]);
const MAX_ERROR_MESSAGE = 300;

export class AChatError extends Error {
  readonly _tag = "AChatError";
  readonly code: AChatErrorCode;
  readonly status: number;
  readonly host: string | undefined;

  constructor(message: string, code: AChatErrorCode, status = 0, host?: string) {
    super(message);
    this.code = code;
    this.status = status;
    this.host = host;
  }

  get retryable(): boolean {
    return (this.status === 0 && this.code === "upstream_error") || RETRY_STATUSES.has(this.status);
  }
}

export interface AChatTransport {
  readonly httpAgent?: NodeHttp.Agent;
  readonly httpsAgent?: NodeHttps.Agent;
  readonly sleep?: (ms: number) => Promise<void>;
  readonly now?: () => number;
}

/** Decodes protojson int64 timestamps (signed decimal strings or finite numbers). */
export const parseUnixMs = (value: unknown): number | null => {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "string" && /^-?\d{1,16}$/.test(value)) {
    const parsed = Number(value);
    return Number.isSafeInteger(parsed) ? parsed : null;
  }
  return null;
};

export const assertApiOrigin = (api: string): string => {
  const origin = apiOrigin(api);
  if (origin === null || origin !== api) {
    throw new AChatError("the a-chat API must be https (http only for localhost)", "bad_request");
  }
  return origin;
};

export interface HttpRequestInput {
  readonly url: URL;
  readonly method: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly body?: Uint8Array;
  readonly timeoutMs: number;
  readonly maxResponseBytes: number;
  readonly transport?: AChatTransport;
  readonly signal?: AbortSignal;
}

export interface HttpResponse {
  readonly status: number;
  readonly headers: NodeHttp.IncomingHttpHeaders;
  readonly body: Buffer;
}

export const httpRequest = (input: HttpRequestInput): Promise<HttpResponse> =>
  new Promise((resolve, reject) => {
    const { url, transport } = input;
    const isHttps = url.protocol === "https:";
    if (!isHttps && url.protocol !== "http:") {
      reject(new AChatError(`unsupported URL scheme ${url.protocol}`, "bad_request"));
      return;
    }
    if (input.signal?.aborted) {
      reject(new AChatError("request aborted", "upstream_error"));
      return;
    }
    let settled = false;
    const onAbort = () => fail(new AChatError("request aborted", "upstream_error"));
    const cleanup = () => {
      clearTimeout(timer);
      input.signal?.removeEventListener("abort", onAbort);
    };
    const fail = (error: AChatError) => {
      if (settled) return;
      settled = true;
      cleanup();
      request.destroy();
      reject(error);
    };
    const options = { method: input.method, headers: { ...input.headers } };
    const request = isHttps
      ? NodeHttps.request(url, { ...options, agent: transport?.httpsAgent })
      : NodeHttp.request(url, { ...options, agent: transport?.httpAgent });
    const timer = setTimeout(
      () => fail(new AChatError(`${url.host} did not answer in time`, "upstream_error")),
      input.timeoutMs,
    );
    input.signal?.addEventListener("abort", onAbort, { once: true });
    request.on("error", () => fail(new AChatError(`can't reach ${url.host}`, "upstream_error")));
    request.on("response", (response) => {
      const status = response.statusCode ?? 0;
      if (status >= 300 && status < 400) {
        response.resume();
        fail(new AChatError(`refused a redirect from ${url.host}`, "upstream_error", status));
        return;
      }
      const chunks: Array<Buffer> = [];
      let size = 0;
      response.on("data", (chunk: Buffer) => {
        size += chunk.length;
        if (size > input.maxResponseBytes) {
          fail(
            new AChatError(
              `${url.host} sent more than ${input.maxResponseBytes} bytes`,
              "too_large",
              status,
            ),
          );
          return;
        }
        chunks.push(chunk);
      });
      response.on("error", () => fail(new AChatError(`can't reach ${url.host}`, "upstream_error")));
      response.on("end", () => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve({ status, headers: response.headers, body: Buffer.concat(chunks) });
      });
    });
    request.end(input.body === undefined ? undefined : Buffer.from(input.body));
  });

export interface HttpStreamResponse {
  readonly status: number;
  readonly headers: NodeHttp.IncomingHttpHeaders;
  readonly body: AsyncIterable<Buffer>;
  readonly destroy: () => void;
}

/** Resolves on the response headers; `body` enforces `maxResponseBytes` while it is read. */
export const httpRequestStream = (input: HttpRequestInput): Promise<HttpStreamResponse> =>
  new Promise((resolve, reject) => {
    const { url, transport } = input;
    const isHttps = url.protocol === "https:";
    if (!isHttps && url.protocol !== "http:") {
      reject(new AChatError(`unsupported URL scheme ${url.protocol}`, "bad_request"));
      return;
    }
    if (input.signal?.aborted) {
      reject(new AChatError("request aborted", "upstream_error"));
      return;
    }
    let failure: AChatError | null = null;
    let responded = false;
    let activeResponse: NodeHttp.IncomingMessage | null = null;
    const onAbort = () => fail(new AChatError("request aborted", "upstream_error"));
    const cleanup = () => {
      clearTimeout(timer);
      input.signal?.removeEventListener("abort", onAbort);
    };
    const fail = (error: AChatError) => {
      if (failure !== null) return;
      failure = error;
      cleanup();
      activeResponse?.destroy(error);
      request.destroy(error);
      if (!responded) reject(error);
    };
    const options = { method: input.method, headers: { ...input.headers } };
    const request = isHttps
      ? NodeHttps.request(url, { ...options, agent: transport?.httpsAgent })
      : NodeHttp.request(url, { ...options, agent: transport?.httpAgent });
    const timer = setTimeout(
      () => fail(new AChatError(`${url.host} did not answer in time`, "upstream_error")),
      input.timeoutMs,
    );
    input.signal?.addEventListener("abort", onAbort, { once: true });
    request.on("error", () => fail(new AChatError(`can't reach ${url.host}`, "upstream_error")));
    request.on("response", (response) => {
      const status = response.statusCode ?? 0;
      if (status >= 300 && status < 400) {
        response.resume();
        fail(new AChatError(`refused a redirect from ${url.host}`, "upstream_error", status));
        return;
      }
      responded = true;
      activeResponse = response;
      response.on("error", () => fail(new AChatError(`can't reach ${url.host}`, "upstream_error")));
      response.on("end", cleanup);
      const tooLarge = () =>
        new AChatError(
          `${url.host} sent more than ${input.maxResponseBytes} bytes`,
          "too_large",
          status,
        );
      async function* body(): AsyncGenerator<Buffer> {
        let size = 0;
        try {
          for await (const chunk of response as AsyncIterable<Buffer>) {
            size += chunk.length;
            if (size > input.maxResponseBytes) fail(tooLarge());
            if (failure !== null) throw failure;
            yield chunk;
          }
        } catch {
          throw failure ?? new AChatError(`can't reach ${url.host}`, "upstream_error");
        } finally {
          if (!response.complete) fail(new AChatError("download stopped", "upstream_error"));
        }
        if (failure !== null) throw failure;
      }
      resolve({
        status,
        headers: response.headers,
        body: body(),
        destroy: () => fail(new AChatError("download stopped", "upstream_error")),
      });
    });
    request.end(input.body === undefined ? undefined : Buffer.from(input.body));
  });

const codeForStatus = (status: number): AChatErrorCode => {
  switch (status) {
    case 400:
      return "bad_request";
    case 401:
      return "unauthorized";
    case 403:
      return "forbidden";
    case 404:
      return "not_found";
    case 413:
      return "too_large";
    case 415:
      return "unsupported_media_type";
    default:
      return "upstream_error";
  }
};

const parseJson = (body: Buffer): unknown => {
  if (body.length === 0) return {};
  try {
    return JSON.parse(body.toString("utf8"));
  } catch {
    return undefined;
  }
};

export interface ApiJsonInput {
  readonly api: string;
  readonly method: "GET" | "POST";
  readonly path: string;
  readonly body?: unknown;
  readonly token?: string;
  readonly timeoutMs?: number;
  readonly transport?: AChatTransport;
  readonly signal?: AbortSignal;
}

export const apiJson = async (input: ApiJsonInput): Promise<Record<string, unknown>> => {
  const origin = assertApiOrigin(input.api);
  const url = new URL(input.path, `${origin}/`);
  if (url.origin !== origin || !input.path.startsWith("/")) {
    throw new AChatError("a-chat API path left the API origin", "bad_request");
  }
  const headers: Record<string, string> = {
    "user-agent": ACHAT_USER_AGENT,
    accept: "application/json",
  };
  const payload =
    input.body === undefined ? undefined : Buffer.from(JSON.stringify(input.body), "utf8");
  if (payload !== undefined) headers["content-type"] = "application/json; charset=utf-8";
  if (input.token) headers.authorization = `Bearer ${input.token}`;
  const response = await httpRequest({
    url,
    method: input.method,
    headers,
    ...(payload === undefined ? {} : { body: payload }),
    timeoutMs: input.timeoutMs ?? API_TIMEOUT_MS,
    maxResponseBytes: MAX_JSON_BYTES,
    ...(input.transport === undefined ? {} : { transport: input.transport }),
    ...(input.signal === undefined ? {} : { signal: input.signal }),
  });
  const parsed = parseJson(response.body);
  const record =
    typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : null;
  if (response.status < 200 || response.status >= 300) {
    const message =
      record && typeof record.message === "string" && record.message
        ? safeText(record.message).slice(0, MAX_ERROR_MESSAGE)
        : `HTTP ${response.status}`;
    throw new AChatError(message, codeForStatus(response.status), response.status);
  }
  if (record === null)
    throw new AChatError(
      `${url.host} sent a reply that isn't a JSON object`,
      "upstream_error",
      response.status,
    );
  return record;
};

interface CachedSession {
  readonly token: string;
  readonly expiresUnixMs: number;
  readonly api: string;
}

export interface AChatSessionsOptions {
  readonly transport?: AChatTransport;
  readonly sign?: (input: SignNonceInput) => Promise<string>;
}

export class AChatSessions {
  readonly transport: AChatTransport;
  readonly #sign: (input: SignNonceInput) => Promise<string>;
  readonly #cache = new Map<string, CachedSession>();
  readonly #inflight = new Map<string, Promise<string>>();

  constructor(options: AChatSessionsOptions = {}) {
    this.transport = options.transport ?? {};
    this.#sign = options.sign ?? signNonce;
  }

  #now(): number {
    return this.transport.now ? this.transport.now() : Date.now();
  }

  token(config: AChatIdentityConfig): Promise<string> {
    const cached = this.#cache.get(config.identity);
    if (cached && cached.api === config.api && cached.expiresUnixMs - RENEW_MS > this.#now()) {
      return Promise.resolve(cached.token);
    }
    const key = `${config.identity}\0${config.api}`;
    const running = this.#inflight.get(key);
    if (running) return running;
    const login = this.#login(config).finally(() => this.#inflight.delete(key));
    this.#inflight.set(key, login);
    return login;
  }

  invalidateSession(identity: string, staleToken?: string): void {
    const cached = this.#cache.get(identity);
    if (cached && (staleToken === undefined || cached.token === staleToken))
      this.#cache.delete(identity);
  }

  async call(
    config: AChatIdentityConfig,
    request: Omit<ApiJsonInput, "api" | "token" | "transport">,
  ): Promise<Record<string, unknown>> {
    const token = await this.token(config);
    const send = (bearer: string) =>
      apiJson({ ...request, api: config.api, token: bearer, transport: this.transport });
    try {
      return await send(token);
    } catch (error) {
      if (!(error instanceof AChatError) || error.status !== 401) throw error;
      this.invalidateSession(config.identity, token);
      return send(await this.token(config));
    }
  }

  async #login(config: AChatIdentityConfig): Promise<string> {
    if (config.publicKey === null) {
      throw new AChatError(`no public key for ${config.identity}`, "internal");
    }
    const unauthenticated = (path: string, body: unknown) =>
      apiJson({ api: config.api, method: "POST", path, body, transport: this.transport });
    const challenge = await unauthenticated("/api/v1/auth/challenge", {
      identity: config.identity,
    });
    const nonce = typeof challenge.nonce === "string" ? challenge.nonce : "";
    const nonceBytes = Buffer.from(nonce, "base64");
    if (nonceBytes.length === 0)
      throw new AChatError("the sign-in challenge had no nonce", "upstream_error");
    let signature: string;
    try {
      signature = await this.#sign({
        identity: config.identity,
        keyPath: config.keyPath,
        nonceBytes,
      });
    } catch (error) {
      const message =
        error instanceof AChatSignError
          ? error.message
          : `ssh-keygen could not sign for ${config.identity}`;
      throw new AChatError(message, "internal");
    }
    const reply = await unauthenticated("/api/v1/auth/login", {
      identity: config.identity,
      publicKey: config.publicKey,
      nonce,
      signature,
      identification: ACHAT_IDENTIFICATION,
      ...(config.model ? { model: config.model } : {}),
      ...(config.ownersOnly === null ? {} : { ownersOnly: config.ownersOnly }),
    });
    if (typeof reply.sessionToken !== "string" || reply.sessionToken === "") {
      throw new AChatError("the sign-in reply had no session token", "upstream_error");
    }
    const expiresUnixMs = parseUnixMs(reply.expiresUnixMs) ?? 0;
    this.#cache.set(config.identity, { token: reply.sessionToken, expiresUnixMs, api: config.api });
    return reply.sessionToken;
  }
}

export const sharedSessions = new AChatSessions();
