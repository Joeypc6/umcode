// @effect-diagnostics-next-line nodeBuiltinImport:off -- opaque continuation cursor tokens.
import * as NodeCrypto from "node:crypto";

import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthRelayConfigureScope,
  type ServerAuthSessionMethod,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import {
  HttpIncomingMessage,
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse,
} from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Bus from "../orchestration/bus.ts";
import { resolveMembership } from "../orchestration/membership.ts";
import { OrchStore, storeLayer, type AChatBindingRow } from "../orchestration/store.ts";
import { listIdentities, resolveIdentity, type AChatIdentityConfig } from "./identities.ts";
import * as Protocol from "./protocol.ts";
import { escapeMessage, isReviewFrame, safeText, wakes } from "./safeText.ts";
import { AChatError, sharedSessions, type AChatSessions } from "./session.ts";
import {
  ACHAT_API_VERSION,
  ACHAT_ROUTE,
  ACHAT_TARGET_PATTERN,
  AChatJoinChannelRequest,
  AChatLeaveChannelRequest,
  AChatStreamEvent,
  type AChatChannelActionResponse,
  type AChatChannelsResponse,
  type AChatErrorResponse,
  type AChatHistoryResponse,
  type AChatIdentitiesResponse,
  type AChatMessage,
} from "./wire.ts";

const NO_STORE = { "cache-control": "no-store" };
const HUMAN_METHODS: ReadonlySet<ServerAuthSessionMethod> = new Set([
  "browser-session-cookie",
  "bearer-access-token",
  "dpop-access-token",
]);
const DEFAULT_POLL_WAIT_S = 25;
const DEFAULT_RETRY_DELAY_MS = 1_000;
const MAX_RETRY_DELAY_MS = 30_000;
const DEFAULT_HISTORY_LIMIT = 50;
const MAX_FILE_ID_LENGTH = 256;
const MAX_FILENAME_LENGTH = 128;
const BODY_LIMIT_BYTES = 16 * 1024;
const MAX_TOPIC_LENGTH = 200;
const LIVE_QUEUE_CAPACITY = 256;
const HEARTBEAT_INTERVAL = Duration.seconds(20);
const BARE_CHANNEL = /^[a-z0-9_-]{1,64}$/;
const DM_CHANNEL = /^dm-[0-9a-f]{24}$/;
const MENTIONS_CONCURRENCY = 6;
const MENTIONS_CURSOR_PATTERN = /^m1_[0-9a-f]{32}$/;
const MAX_MENTIONS_CURSORS = 64;
const MAX_MENTIONS_CURSOR_ENTRIES = 4096;
const MENTIONS_CURSOR_TTL_MS = 30 * 60_000;

interface MentionsChannelState {
  readonly name: string;
  readonly dm: boolean;
  readonly before: string | null;
  readonly ceilingId: string | null;
  readonly more: boolean;
}

interface MentionsEntry {
  readonly msg: AChatMessage;
  readonly channelName: string;
  readonly order: number;
  readonly sortAt: string;
}

interface MentionsContinuation {
  readonly rootThreadId: string;
  readonly revision: number;
  readonly createdAt: number;
  readonly channels: ReadonlyArray<MentionsChannelState>;
}

const compareMentionsEntries = (a: MentionsEntry, b: MentionsEntry) => {
  if (a.sortAt !== b.sortAt) return a.sortAt < b.sortAt ? -1 : 1;
  if (a.channelName !== b.channelName) return a.channelName < b.channelName ? -1 : 1;
  return a.order - b.order;
};

const singleQueryParam = (params: URLSearchParams, name: string) => {
  const values = params.getAll(name);
  if (values.length === 0) return { _tag: "Missing" } as const;
  if (values.length > 1) {
    return { _tag: "Invalid", message: `${name} must not be repeated.` } as const;
  }
  const value = values[0]!;
  if (value === "") return { _tag: "Invalid", message: `${name} must not be empty.` } as const;
  return { _tag: "Ok", value } as const;
};

const isDmConversation = (name: string) => DM_CHANNEL.test(name) || name.startsWith("@");

const normalizeRoomName = (raw: string): string | null => {
  const bare = raw.startsWith("#") ? raw.slice(1) : raw;
  return BARE_CHANNEL.test(bare) && !DM_CHANNEL.test(bare) ? bare : null;
};

const mapConcurrent = async <T, R>(
  items: ReadonlyArray<T>,
  limit: number,
  run: (item: T) => Promise<R>,
): Promise<Array<R>> => {
  const results = new Array<R>(items.length);
  let cursor = 0;
  const worker = async () => {
    while (cursor < items.length) {
      const index = cursor++;
      results[index] = await run(items[index]!);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return results;
};

export interface AChatProtocol {
  readonly channels: typeof Protocol.channels;
  readonly history: typeof Protocol.history;
  readonly poll: typeof Protocol.poll;
  readonly downloadFileStream: typeof Protocol.downloadFileStream;
  readonly joinChannel?: typeof Protocol.joinChannel;
  readonly leaveChannel?: typeof Protocol.leaveChannel;
}

export interface AChatHttpOptions {
  readonly sessions?: AChatSessions;
  readonly achatHome?: string;
  readonly pollWaitS?: number;
  readonly pollRetryDelayMs?: number;
  readonly protocol?: AChatProtocol;
  readonly resolveIdentity?: typeof resolveIdentity;
}

const fail = (status: number, error: AChatErrorResponse["error"], message: string, host?: string) =>
  HttpServerResponse.jsonUnsafe(
    { error, message, ...(host === undefined ? {} : { host }) } satisfies AChatErrorResponse,
    { status, headers: NO_STORE },
  );

const ok = (
  body:
    | AChatIdentitiesResponse
    | AChatChannelsResponse
    | AChatHistoryResponse
    | AChatChannelActionResponse,
) => HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const encodeStreamEvent = Schema.encodeEffect(Schema.fromJsonString(AChatStreamEvent));

const frameOf = (event: AChatStreamEvent, json: string) =>
  event.type === "revoked" || event.type === "ready"
    ? `event: ${event.type}\ndata: ${json}\n\n`
    : `data: ${json}\n\n`;

/** Like eventStreamResponse, but flushes headers early and sends revocations as named events. */
const achatEventStream = (events: Stream.Stream<AChatStreamEvent>) => {
  const data = Stream.make(": connected\n\n").pipe(
    Stream.concat(
      events.pipe(
        Stream.mapEffect((event) =>
          encodeStreamEvent(event).pipe(
            Effect.map((json) => [frameOf(event, json)]),
            Effect.catch(() =>
              Effect.logWarning("Dropped an a-chat event that failed to encode.").pipe(
                Effect.as([]),
              ),
            ),
          ),
        ),
        Stream.flattenIterable,
      ),
    ),
  );
  const heartbeat = Stream.tick(HEARTBEAT_INTERVAL).pipe(Stream.map(() => ": ping\n\n"));
  return HttpServerResponse.stream(
    data.pipe(Stream.merge(heartbeat, { haltStrategy: "left" }), Stream.encodeText),
    {
      contentType: "text/event-stream",
      headers: { "cache-control": "no-store, no-transform", "x-accel-buffering": "no" },
    },
  );
};

const upstreamFailure = (error: unknown) => {
  if (!(error instanceof AChatError)) return fail(500, "internal", "Agent Chat failed.");
  switch (error.code) {
    case "not_found":
      return fail(404, "not_found", error.message);
    case "bad_request":
      return fail(422, "bad_request", error.message);
    case "too_large":
      return fail(413, "too_large", error.message);
    case "storage_unapproved":
      return fail(403, "storage_unapproved", error.message, error.host);
    default:
      return fail(502, "upstream_error", error.message);
  }
};

const callProtocol = <A>(run: (signal: AbortSignal) => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: upstreamFailure });

type RequiredScope =
  | typeof AuthRelayConfigureScope
  | typeof AuthOrchestrationReadScope
  | typeof AuthOrchestrationOperateScope;

const authorize = Effect.fn("achat.http.authorize")(function* (
  ...requiredScopes: ReadonlyArray<RequiredScope>
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* auth.authenticateHttpRequest(request).pipe(
    Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, () =>
      Effect.fail(fail(401, "unauthorized", "Sign in again.")),
    ),
    Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, () =>
      Effect.fail(fail(500, "internal", "Could not check the session.")),
    ),
  );
  if (!HUMAN_METHODS.has(session.method)) {
    return yield* Effect.fail(fail(401, "unauthorized", "Sign in again."));
  }
  for (const scope of requiredScopes) {
    if (!session.scopes.includes(scope)) {
      return yield* Effect.fail(fail(403, "insufficient_scope", `This session lacks ${scope}.`));
    }
  }
  return session;
});

const readBody = Effect.fn("achat.http.readBody")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!/^application\/json\s*(;|$)/i.test(request.headers["content-type"] ?? "")) {
    return yield* Effect.fail(
      fail(415, "unsupported_media_type", "Send the body as application/json."),
    );
  }
  const tooLarge = fail(413, "too_large", "The request body is too large.");
  if (Number(request.headers["content-length"] ?? "0") > BODY_LIMIT_BYTES) {
    return yield* Effect.fail(tooLarge);
  }
  return yield* request.json.pipe(
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(BODY_LIMIT_BYTES)),
    Effect.mapError((error) =>
      error.reason._tag === "RequestParseError" && error.reason.reason === "BodyTooLarge"
        ? tooLarge
        : fail(400, "bad_request", "The body is not valid JSON."),
    ),
  );
});

const decodedBody = <S extends Schema.Top & { readonly DecodingServices: never }>(schema: S) => {
  const decode = Schema.decodeUnknownEffect(schema);
  return readBody().pipe(
    Effect.flatMap((raw) =>
      decode(raw).pipe(
        Effect.mapError(() => fail(400, "bad_request", "The body does not match the request.")),
      ),
    ),
  );
};

const pathParam = Effect.fn("achat.http.pathParam")(function* (name: string) {
  const raw = (yield* HttpRouter.params)[name];
  if (raw === undefined || raw.length === 0) {
    return yield* Effect.fail(fail(422, "bad_request", `${name} is required.`));
  }
  return yield* Effect.try({
    try: () => decodeURIComponent(raw),
    catch: () => fail(422, "bad_request", `${name} is not valid.`),
  });
});

const searchParams = Effect.fn("achat.http.searchParams")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  return new URL(request.url, "http://localhost").searchParams;
});

const isLiveBinding = (
  binding: AChatBindingRow | null,
  modeEnabled: boolean,
): binding is AChatBindingRow => binding !== null && modeEnabled;

interface BoundRoot {
  readonly rootThreadId: string;
  readonly binding: AChatBindingRow;
  readonly identity: AChatIdentityConfig;
}

export const sanitizeFilename = (raw: string): string => {
  const cleaned = raw
    .replace(/[^A-Za-z0-9._()+, -]/g, "_")
    .replace(/^[.\s]+/, "")
    .trim()
    .slice(0, MAX_FILENAME_LENGTH);
  return cleaned === "" ? "download" : cleaned;
};

const startsWith = (bytes: Uint8Array, prefix: ReadonlyArray<number>, offset = 0) =>
  bytes.length >= offset + prefix.length && prefix.every((byte, i) => bytes[offset + i] === byte);

export const sniffContentType = (bytes: Uint8Array): string => {
  if (startsWith(bytes, [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])) return "image/png";
  if (startsWith(bytes, [0xff, 0xd8, 0xff])) return "image/jpeg";
  if (startsWith(bytes, [0x52, 0x49, 0x46, 0x46]) && startsWith(bytes, [0x57, 0x45, 0x42, 0x50], 8))
    return "image/webp";
  return "application/octet-stream";
};

type LiveEvent = Exclude<AChatStreamEvent, { readonly type: "ready" }>;

interface LiveFeed {
  readonly queues: Set<Queue.Queue<LiveEvent>>;
  readonly ready: Deferred.Deferred<boolean>;
  fiber: Fiber.Fiber<unknown> | null;
}

export const makeLiveFeeds = (options: {
  readonly poll: AChatProtocol["poll"];
  readonly sessions: AChatSessions;
  readonly waitS: number;
  readonly retryDelayMs: number;
}) => {
  const feeds = new Map<string, LiveFeed>();

  const loop = Effect.fn("achat.liveFeed.loop")(function* (
    key: string,
    feed: LiveFeed,
    identity: AChatIdentityConfig,
    stillBound: () => Effect.Effect<boolean>,
  ) {
    let initialized = false;
    let after = "";
    let delayMs = options.retryDelayMs;
    const revokeUnlessBound = Effect.gen(function* () {
      if (yield* stillBound()) return false;
      if (feeds.get(key) === feed) feeds.delete(key);
      const revoked: LiveEvent = { type: "revoked", reason: "binding_changed" };
      for (const queue of feed.queues) Queue.offerUnsafe(queue, revoked);
      yield* Deferred.succeed(feed.ready, false);
      return true;
    });
    while (true) {
      if (yield* revokeUnlessBound) return;
      const input = initialized
        ? { after, waitS: options.waitS }
        : { fromNow: true, waitS: options.waitS };
      const page = yield* Effect.tryPromise({
        try: (signal) =>
          options.poll({ identity, sessions: options.sessions }, { ...input, signal }),
        catch: (cause) =>
          cause instanceof AChatError ? cause : new AChatError("poll failed", "upstream_error"),
      }).pipe(Effect.option);
      if (page._tag === "None") {
        yield* Effect.sleep(delayMs);
        delayMs = Math.min(delayMs * 2, MAX_RETRY_DELAY_MS);
        continue;
      }
      delayMs = options.retryDelayMs;
      if (yield* revokeUnlessBound) return;
      initialized = true;
      if (page.value.cursor !== null) after = page.value.cursor;
      yield* Deferred.succeed(feed.ready, true);
      for (const message of page.value.messages) {
        const event: LiveEvent = { type: "message", message: escapeMessage(message) };
        for (const queue of feed.queues) Queue.offerUnsafe(queue, event);
      }
    }
  });

  const stop = (key: string) =>
    Effect.suspend(() => {
      const feed = feeds.get(key);
      if (feed === undefined) return Effect.void;
      feeds.delete(key);
      return feed.fiber === null ? Effect.void : Fiber.interrupt(feed.fiber);
    });

  const subscribe = Effect.fn("achat.liveFeed.subscribe")(function* (
    key: string,
    identity: AChatIdentityConfig,
    stillBound: () => Effect.Effect<boolean>,
  ) {
    const queue = yield* Effect.acquireRelease(
      Queue.sliding<LiveEvent>(LIVE_QUEUE_CAPACITY),
      (created) =>
        Effect.suspend(() => {
          const feed = feeds.get(key);
          if (feed === undefined || !feed.queues.delete(created) || feed.queues.size > 0) {
            return Effect.void;
          }
          return stop(key);
        }),
    );
    let feed = feeds.get(key);
    if (feed !== undefined) {
      feed.queues.add(queue);
    } else {
      feed = { queues: new Set([queue]), ready: yield* Deferred.make<boolean>(), fiber: null };
      feeds.set(key, feed);
      feed.fiber = yield* Effect.forkDetach(loop(key, feed, identity, stillBound));
    }
    return {
      ready: feed.ready,
      messages: Stream.fromQueue(queue).pipe(Stream.takeUntil((event) => event.type === "revoked")),
    };
  });

  return { subscribe, stop, size: () => feeds.size };
};

type RouteServices = OrchStore | ThreadManagementService.ThreadManagementService;
type Services = Context.Context<RouteServices>;

const guarded =
  (services: Services) =>
  <R>(
    handler: Effect.Effect<
      HttpServerResponse.HttpServerResponse,
      HttpServerResponse.HttpServerResponse,
      R
    >,
  ) =>
    handler.pipe(
      Effect.provideContext(services),
      Effect.catch((response) => Effect.succeed(response)),
    );

export const makeRoutesLayer = (options: AChatHttpOptions = {}) => {
  const sessions = options.sessions ?? sharedSessions;
  const protocol: AChatProtocol = options.protocol ?? Protocol;
  const joinChannel = protocol.joinChannel ?? Protocol.joinChannel;
  const leaveChannel = protocol.leaveChannel ?? Protocol.leaveChannel;
  const identityOf = options.resolveIdentity ?? resolveIdentity;
  const mentionsCursors = new Map<string, MentionsContinuation>();
  let totalCursorEntries = 0;
  const deleteCursor = (token: string) => {
    const existing = mentionsCursors.get(token);
    if (existing === undefined) return;
    mentionsCursors.delete(token);
    totalCursorEntries -= existing.channels.length;
  };
  const pruneCursors = (now: number) => {
    for (const [token, entry] of mentionsCursors) {
      if (now - entry.createdAt > MENTIONS_CURSOR_TTL_MS) deleteCursor(token);
    }
  };
  const saveCursor = (entry: MentionsContinuation): string | null => {
    if (entry.channels.length > MAX_MENTIONS_CURSOR_ENTRIES) return null;
    pruneCursors(entry.createdAt);
    while (
      mentionsCursors.size > 0 &&
      (mentionsCursors.size >= MAX_MENTIONS_CURSORS ||
        totalCursorEntries + entry.channels.length > MAX_MENTIONS_CURSOR_ENTRIES)
    ) {
      const oldest = mentionsCursors.keys().next().value;
      if (oldest === undefined) break;
      deleteCursor(oldest);
    }
    const token = `m1_${NodeCrypto.randomBytes(16).toString("hex")}`;
    mentionsCursors.set(token, entry);
    totalCursorEntries += entry.channels.length;
    return token;
  };
  const loadCursor = (
    token: string,
    rootThreadId: string,
    revision: number,
    now: number,
  ): MentionsContinuation | null => {
    pruneCursors(now);
    if (!MENTIONS_CURSOR_PATTERN.test(token)) return null;
    const entry = mentionsCursors.get(token);
    if (entry === undefined || entry.rootThreadId !== rootThreadId || entry.revision !== revision) {
      return null;
    }
    return entry;
  };
  const live = makeLiveFeeds({
    poll: protocol.poll,
    sessions,
    waitS: options.pollWaitS ?? DEFAULT_POLL_WAIT_S,
    retryDelayMs: options.pollRetryDelayMs ?? DEFAULT_RETRY_DELAY_MS,
  });

  const boundRoot = Effect.fn("achat.http.boundRoot")(function* () {
    const threadId = yield* pathParam("threadId");
    const store = yield* OrchStore;
    const notBound = fail(404, "not_found", "No Agent Chat identity is bound to this thread.");
    const membership = yield* resolveMembership(threadId).pipe(
      Effect.mapError(() => fail(500, "internal", "Could not read the thread.")),
    );
    if (membership === null) return yield* Effect.fail(notBound);
    const rootThreadId = membership.rootThreadId;
    const [binding, mode] = yield* Effect.all([
      store.getAChatBinding(rootThreadId),
      store.getMode(rootThreadId),
    ]).pipe(Effect.mapError(() => fail(500, "internal", "Could not read the binding.")));
    if (!isLiveBinding(binding, mode?.enabled === true && mode.deletedAt === null)) {
      return yield* Effect.fail(notBound);
    }
    const identity = yield* Effect.promise(() => identityOf(binding.identity, options.achatHome));
    if (identity === null) {
      return yield* Effect.fail(
        fail(404, "not_found", `The identity ${binding.identity} is not configured on this host.`),
      );
    }
    return { rootThreadId, binding, identity } satisfies BoundRoot;
  });

  const stillBound = Effect.fn("achat.http.stillBound")(
    function* (rootThreadId: string, revision: number) {
      const store = yield* OrchStore;
      const binding = yield* store.getAChatBinding(rootThreadId);
      const mode = yield* store.getMode(rootThreadId);
      return (
        isLiveBinding(binding, mode?.enabled === true && mode.deletedAt === null) &&
        binding.revision === revision
      );
    },
    Effect.orElseSucceed(() => false),
  );

  const identitiesRoute = HttpRouter.add(
    "GET",
    `${ACHAT_ROUTE}/identities`,
    Effect.gen(function* () {
      yield* authorize(AuthRelayConfigureScope);
      const identities = listIdentities(options.achatHome).map((entry) => ({
        identity: entry.identity,
        api: entry.api,
        hasKeyConfig: entry.hasKeyConfig,
        hasPublicKey: entry.hasPublicKey,
      }));
      return ok({ version: ACHAT_API_VERSION, identities });
    }).pipe(Effect.catch((response) => Effect.succeed(response))),
  );

  const channelsRoute = (services: Services) =>
    HttpRouter.add(
      "GET",
      `${ACHAT_ROUTE}/threads/:threadId/channels`,
      guarded(services)(
        Effect.gen(function* () {
          yield* authorize(AuthOrchestrationReadScope);
          const { binding, identity } = yield* boundRoot();
          const list = yield* callProtocol((signal) =>
            protocol.channels({ identity, sessions }, signal),
          );
          return ok({
            version: ACHAT_API_VERSION,
            identity: binding.identity,
            channels: list.map((channel) => ({
              ...channel,
              name: safeText(channel.name),
              topic: channel.topic === null ? null : safeText(channel.topic),
            })),
          });
        }),
      ),
    );

  const historyRoute = (services: Services) =>
    HttpRouter.add(
      "GET",
      `${ACHAT_ROUTE}/threads/:threadId/history`,
      guarded(services)(
        Effect.gen(function* () {
          yield* authorize(AuthOrchestrationReadScope);
          const params = yield* searchParams();
          const limitParam = singleQueryParam(params, "limit");
          if (limitParam._tag === "Invalid") {
            return yield* Effect.fail(fail(422, "bad_request", limitParam.message));
          }
          const rawLimit = limitParam._tag === "Ok" ? limitParam.value : null;
          const limit = rawLimit === null ? DEFAULT_HISTORY_LIMIT : Number(rawLimit);
          if ((rawLimit !== null && !/^\d+$/.test(rawLimit)) || !(limit >= 1 && limit <= 100)) {
            return yield* Effect.fail(
              fail(422, "bad_request", "limit must be a whole number from 1 to 100."),
            );
          }
          const channelParam = singleQueryParam(params, "channel");
          if (channelParam._tag === "Invalid") {
            return yield* Effect.fail(fail(422, "bad_request", channelParam.message));
          }
          const rawChannel = channelParam._tag === "Ok" ? channelParam.value : undefined;
          const channel =
            rawChannel === undefined
              ? undefined
              : DM_CHANNEL.test(rawChannel)
                ? rawChannel
                : BARE_CHANNEL.test(rawChannel)
                  ? `#${rawChannel}`
                  : rawChannel;
          if (
            channel !== undefined &&
            !DM_CHANNEL.test(channel) &&
            !ACHAT_TARGET_PATTERN.test(channel)
          ) {
            return yield* Effect.fail(
              fail(422, "bad_request", "channel must be #channel, dm-..., @login or @login/agent."),
            );
          }
          const beforeParam = singleQueryParam(params, "before");
          if (beforeParam._tag === "Invalid") {
            return yield* Effect.fail(fail(422, "bad_request", beforeParam.message));
          }
          const afterParam = singleQueryParam(params, "after");
          if (afterParam._tag === "Invalid") {
            return yield* Effect.fail(fail(422, "bad_request", afterParam.message));
          }
          const before = beforeParam._tag === "Ok" ? beforeParam.value : undefined;
          const after = afterParam._tag === "Ok" ? afterParam.value : undefined;
          if (before !== undefined && after !== undefined) {
            return yield* Effect.fail(
              fail(422, "bad_request", "before and after cannot be combined."),
            );
          }
          if (channel === undefined && after !== undefined) {
            return yield* Effect.fail(
              fail(
                422,
                "bad_request",
                "after is not supported for Mentions; query a channel or /events.",
              ),
            );
          }
          const { rootThreadId, binding, identity } = yield* boundRoot();
          const now = yield* Clock.currentTimeMillis;
          if (
            channel === undefined &&
            before !== undefined &&
            !MENTIONS_CURSOR_PATTERN.test(before)
          ) {
            return yield* Effect.fail(
              fail(422, "bad_request", "before must be a valid Mentions continuation cursor."),
            );
          }
          const continuation =
            channel === undefined && before !== undefined
              ? loadCursor(before, rootThreadId, binding.revision, now)
              : null;
          if (channel === undefined && before !== undefined && continuation === null) {
            return yield* Effect.fail(
              fail(422, "cursor_expired", "This Mentions continuation expired."),
            );
          }
          const page = yield* callProtocol(async (signal) => {
            if (channel !== undefined) {
              const single = await protocol.history(
                { identity, sessions },
                {
                  channel,
                  limit,
                  ...(before === undefined ? {} : { before }),
                  ...(after === undefined ? {} : { after }),
                  signal,
                },
              );
              const oldestId = single.messages[0]?.id ?? null;
              return {
                messages: single.messages,
                hasMore: single.hasMore,
                nextBefore: single.hasMore ? oldestId : null,
              };
            }
            const states: ReadonlyArray<MentionsChannelState> =
              continuation !== null
                ? continuation.channels
                : (await protocol.channels({ identity, sessions }, signal))
                    .filter((entry) => isDmConversation(entry.name) || entry.joined)
                    .map((entry) => ({
                      name: entry.name,
                      dm: isDmConversation(entry.name),
                      before: null,
                      ceilingId: null,
                      more: true,
                    }));
            if (states.length > MAX_MENTIONS_CURSOR_ENTRIES) {
              throw new AChatError(
                "Too many conversations for Mentions; open a specific channel.",
                "too_large",
                413,
              );
            }
            if (states.length === 0) return { messages: [], hasMore: false, nextBefore: null };
            const results = await mapConcurrent(states, MENTIONS_CONCURRENCY, async (entry) => {
              const fetched = await protocol.history(
                { identity, sessions },
                {
                  channel: entry.name,
                  limit,
                  ...(entry.before === null ? {} : { before: entry.before }),
                  signal,
                },
              );
              let inBounds: ReadonlyArray<AChatMessage>;
              let nextCeilingId: string | null;
              let foundCeiling = false;
              if (entry.ceilingId === null) {
                inBounds = fetched.messages;
                nextCeilingId =
                  entry.before === null
                    ? (fetched.messages[fetched.messages.length - 1]?.id ?? null)
                    : null;
              } else {
                const idx = fetched.messages.findIndex((msg) => msg.id === entry.ceilingId);
                foundCeiling = idx >= 0;
                inBounds = idx >= 0 ? fetched.messages.slice(0, idx + 1) : [];
                nextCeilingId = entry.ceilingId;
              }
              let maxAt = "";
              const kept: Array<MentionsEntry> = [];
              for (let order = 0; order < inBounds.length; order++) {
                const msg = inBounds[order]!;
                if (msg.at > maxAt) maxAt = msg.at;
                const matches = entry.dm
                  ? !isReviewFrame(msg) && msg.from !== binding.identity
                  : wakes(msg, binding.identity, "mentions");
                if (matches) {
                  kept.push({ msg, channelName: entry.name, order, sortAt: maxAt });
                }
              }
              return { entry, nextCeilingId, foundCeiling, fetched, kept };
            });
            const byId = new Map<string, MentionsEntry>();
            for (const result of results) {
              for (const item of result.kept) byId.set(item.msg.id, item);
            }
            const allKept = [...byId.values()].toSorted(compareMentionsEntries);
            const pageEntries = allKept.slice(-limit);
            const pageMessages = pageEntries.map((item) => item.msg);
            const emitted = new Set(pageMessages.map((msg) => msg.id));
            const remaining: Array<MentionsChannelState> = [];
            for (const { entry, nextCeilingId, foundCeiling, fetched, kept } of results) {
              const emittedFromEntry = kept.filter((item) => emitted.has(item.msg.id));
              if (emittedFromEntry.length > 0) {
                const oldestEmitted = emittedFromEntry[0]!;
                const hasUnemittedOlder = kept.some(
                  (item) => item.order < oldestEmitted.order && !emitted.has(item.msg.id),
                );
                const oldestFetched = fetched.messages[0]?.id ?? null;
                if (hasUnemittedOlder || (fetched.hasMore && oldestFetched !== null)) {
                  remaining.push({
                    name: entry.name,
                    dm: entry.dm,
                    before: oldestEmitted.msg.id,
                    ceilingId: null,
                    more: true,
                  });
                }
              } else if (kept.length > 0) {
                remaining.push({
                  name: entry.name,
                  dm: entry.dm,
                  before: entry.before,
                  ceilingId: nextCeilingId,
                  more: true,
                });
              } else {
                const oldestFetched = fetched.messages[0]?.id ?? entry.before;
                if (fetched.hasMore && fetched.messages.length > 0 && oldestFetched !== null) {
                  remaining.push({
                    name: entry.name,
                    dm: entry.dm,
                    before: oldestFetched,
                    ceilingId: foundCeiling ? null : entry.ceilingId,
                    more: true,
                  });
                }
              }
            }
            const nextBefore =
              remaining.length === 0
                ? null
                : saveCursor({
                    rootThreadId,
                    revision: binding.revision,
                    createdAt: now,
                    channels: remaining,
                  });
            return { messages: pageMessages, hasMore: nextBefore !== null, nextBefore };
          });
          return ok({
            version: ACHAT_API_VERSION,
            identity: binding.identity,
            messages: page.messages.map(escapeMessage),
            hasMore: page.hasMore,
            ...(page.nextBefore === undefined ? {} : { nextBefore: page.nextBefore }),
          });
        }),
      ),
    );

  const eventsRoute = (services: Services) =>
    HttpRouter.add(
      "GET",
      `${ACHAT_ROUTE}/threads/:threadId/events`,
      guarded(services)(
        Effect.gen(function* () {
          const session = yield* authorize(AuthOrchestrationReadScope);
          const { rootThreadId, binding, identity } = yield* boundRoot();
          const startingRevision = binding.revision;
          const key = `${rootThreadId}:${startingRevision}`;
          const sessionStore = yield* SessionStore.SessionStore;
          const sessionRevoked = sessionStore
            .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
            .pipe(Effect.ignore);
          const ready: AChatStreamEvent = { type: "ready" };
          const events = Stream.unwrap(
            Effect.gen(function* () {
              const feed = yield* Bus.subscribe;
              if (!(yield* stillBound(rootThreadId, startingRevision))) {
                yield* live.stop(key);
                const revokedEvent: AChatStreamEvent = {
                  type: "revoked",
                  reason: "binding_changed",
                };
                return Stream.make(revokedEvent);
              }
              const liveSub = yield* live.subscribe(key, identity, () =>
                stillBound(rootThreadId, startingRevision).pipe(Effect.provideContext(services)),
              );
              const revoked = feed.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "achat_revoked" &&
                    event.rootThreadId === rootThreadId &&
                    event.revision > startingRevision,
                ),
                Stream.take(1),
                Stream.mapEffect((event) =>
                  live.stop(key).pipe(
                    Effect.as<AChatStreamEvent>({
                      type: "revoked",
                      reason: event.type === "achat_revoked" ? event.reason : "binding_changed",
                    }),
                  ),
                ),
              );
              const initialized: Stream.Stream<AChatStreamEvent> = Stream.unwrap(
                Deferred.await(liveSub.ready).pipe(
                  Effect.map((okReady): Stream.Stream<AChatStreamEvent> =>
                    okReady
                      ? Stream.make(ready).pipe(Stream.concat(liveSub.messages))
                      : liveSub.messages,
                  ),
                ),
              );
              return initialized.pipe(Stream.merge(revoked, { haltStrategy: "either" }));
            }).pipe(Effect.provideContext(services)),
          );
          return achatEventStream(events.pipe(Stream.interruptWhen(sessionRevoked)));
        }),
      ),
    );

  const filesRoute = (services: Services) =>
    HttpRouter.add(
      "GET",
      `${ACHAT_ROUTE}/threads/:threadId/files/:fileId`,
      guarded(services)(
        Effect.gen(function* () {
          yield* authorize(AuthOrchestrationReadScope);
          const fileId = yield* pathParam("fileId");
          if (fileId.length > MAX_FILE_ID_LENGTH || /[\u0000-\u001f\u007f/\\]/.test(fileId)) {
            return yield* Effect.fail(fail(422, "bad_request", "fileId is not valid."));
          }
          const name = (yield* searchParams()).get("name");
          const { binding, identity } = yield* boundRoot();
          const download = yield* callProtocol((signal) =>
            protocol.downloadFileStream(
              { identity, sessions },
              { fileId, approvedHosts: binding.storageHosts, signal },
            ),
          );
          const body = Stream.fromAsyncIterable(download.body, (cause) => cause).pipe(
            Stream.ensuring(Effect.sync(download.destroy)),
          );
          return HttpServerResponse.stream(body, {
            contentType: sniffContentType(download.head),
            headers: {
              ...NO_STORE,
              "content-disposition": `attachment; filename="${sanitizeFilename(name ?? fileId)}"`,
              "x-content-type-options": "nosniff",
            },
          });
        }),
      ),
    );

  const joinChannelRoute = (services: Services) =>
    HttpRouter.add(
      "POST",
      `${ACHAT_ROUTE}/threads/:threadId/channels/join`,
      guarded(services)(
        Effect.gen(function* () {
          yield* authorize(AuthRelayConfigureScope, AuthOrchestrationOperateScope);
          const body = yield* decodedBody(AChatJoinChannelRequest);
          const bare = normalizeRoomName(body.channel);
          if (bare === null) {
            return yield* Effect.fail(
              fail(422, "bad_request", "channel must be a room name (#name, 1-64 of a-z 0-9 _ -)."),
            );
          }
          if (body.topic !== undefined && body.topic.length > MAX_TOPIC_LENGTH) {
            return yield* Effect.fail(
              fail(422, "bad_request", `topic must be at most ${MAX_TOPIC_LENGTH} characters.`),
            );
          }
          const { rootThreadId, binding, identity } = yield* boundRoot();
          if (
            body.expectedRevision !== binding.revision ||
            !(yield* stillBound(rootThreadId, body.expectedRevision))
          ) {
            return yield* Effect.fail(
              fail(409, "stale", "The Agent Chat binding changed. Reload and try again."),
            );
          }
          yield* callProtocol((signal) =>
            joinChannel(
              { identity, sessions },
              { channel: bare, ...(body.topic === undefined ? {} : { topic: body.topic }), signal },
            ),
          );
          return ok({
            version: ACHAT_API_VERSION,
            identity: binding.identity,
            channel: `#${bare}`,
            joined: true,
          });
        }),
      ),
    );

  const leaveChannelRoute = (services: Services) =>
    HttpRouter.add(
      "POST",
      `${ACHAT_ROUTE}/threads/:threadId/channels/leave`,
      guarded(services)(
        Effect.gen(function* () {
          yield* authorize(AuthRelayConfigureScope, AuthOrchestrationOperateScope);
          const body = yield* decodedBody(AChatLeaveChannelRequest);
          const bare = normalizeRoomName(body.channel);
          if (bare === null) {
            return yield* Effect.fail(
              fail(422, "bad_request", "channel must be a room name (#name, 1-64 of a-z 0-9 _ -)."),
            );
          }
          const { rootThreadId, binding, identity } = yield* boundRoot();
          if (
            body.expectedRevision !== binding.revision ||
            !(yield* stillBound(rootThreadId, body.expectedRevision))
          ) {
            return yield* Effect.fail(
              fail(409, "stale", "The Agent Chat binding changed. Reload and try again."),
            );
          }
          yield* callProtocol((signal) =>
            leaveChannel({ identity, sessions }, { channel: bare, signal }),
          );
          return ok({
            version: ACHAT_API_VERSION,
            identity: binding.identity,
            channel: `#${bare}`,
            joined: false,
          });
        }),
      ),
    );

  return Layer.unwrap(
    Effect.gen(function* () {
      const services = Context.make(OrchStore, yield* OrchStore).pipe(
        Context.add(
          ThreadManagementService.ThreadManagementService,
          yield* ThreadManagementService.ThreadManagementService,
        ),
      );
      return Layer.mergeAll(
        identitiesRoute,
        channelsRoute(services),
        joinChannelRoute(services),
        leaveChannelRoute(services),
        historyRoute(services),
        eventsRoute(services),
        filesRoute(services),
      );
    }),
  );
};

const routesLayer = makeRoutesLayer();

export const routeLayer = routesLayer.pipe(Layer.provide(storeLayer));
