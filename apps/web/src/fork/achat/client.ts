/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Sse from "effect/encoding/Sse";
import { HttpClient, HttpClientRequest } from "effect/http";

import {
  OrchestrationErrorResponse,
  PutAChatBindingResponse,
  type PutAChatBindingRequest,
} from "../orchestration/wire";
import {
  AChatChannelActionResponse,
  AChatChannelsResponse,
  type AChatErrorCode,
  AChatErrorResponse,
  AChatHistoryResponse,
  AChatIdentitiesResponse,
  AChatMessage,
  AChatStreamEvent,
  ACHAT_ROUTE,
  type AChatJoinChannelRequest,
  type AChatLeaveChannelRequest,
} from "./wire";

export type AChatFetched<A> =
  | { readonly _tag: "Ok"; readonly data: A }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "Forbidden"; readonly message: string }
  | { readonly _tag: "NotFound" }
  | { readonly _tag: "Failed"; readonly message: string; readonly code?: AChatErrorCode };

export type BindingMutation =
  | { readonly _tag: "Done"; readonly response: PutAChatBindingResponse }
  | { readonly _tag: "Stale"; readonly currentRevision: number | undefined }
  | { readonly _tag: "Conflict"; readonly message: string }
  | { readonly _tag: "InsufficientScope"; readonly message: string }
  | { readonly _tag: "Failed"; readonly message: string };

export interface HistoryQuery {
  readonly channel?: string;
  readonly before?: string;
  readonly after?: string;
  readonly limit?: number;
}

const decodeAChatError = Schema.decodeUnknownEffect(Schema.fromJsonString(AChatErrorResponse));
const decodeOrchError = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationErrorResponse),
);
const decodeBinding = Schema.decodeUnknownEffect(Schema.fromJsonString(PutAChatBindingResponse));

const isJson = (contentType: string | undefined) => /^application\/json/i.test(contentType ?? "");

export const achatPath = (threadId: string, suffix: string) =>
  `${ACHAT_ROUTE}/threads/${encodeURIComponent(threadId)}/${suffix}`;

export const achatFilePath = (threadId: string, fileId: string) =>
  achatPath(threadId, `files/${encodeURIComponent(fileId)}`);

export const achatBindingPath = (threadId: string) =>
  `/api/fork/orchestration/threads/${encodeURIComponent(threadId)}/achat`;

export const historyParams = (query: HistoryQuery): Record<string, string> => ({
  ...(query.channel === undefined ? {} : { channel: query.channel }),
  ...(query.before === undefined ? {} : { before: query.before }),
  ...(query.after === undefined ? {} : { after: query.after }),
  ...(query.limit === undefined ? {} : { limit: String(query.limit) }),
});

/** One read. A server without the fork routes is Unsupported; a 403 is Forbidden, never a crash. */
const fetchJsonAt = Effect.fn("achat.fetch")(function* <S extends Schema.Top>(
  url: string,
  schema: S,
) {
  const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(schema));
  const client = yield* HttpClient.HttpClient;
  const response = yield* client.get(url, { headers: { "cache-control": "no-store" } });
  if (response.status >= 500) {
    return { _tag: "Failed", message: `The server answered ${response.status}.` } as AChatFetched<
      S["Type"]
    >;
  }
  if (!isJson(response.headers["content-type"])) return { _tag: "Unsupported" } as const;
  const text = yield* response.text;
  if (response.status === 200) {
    return yield* decode(text).pipe(
      Effect.map((data) => ({ _tag: "Ok", data }) as AChatFetched<S["Type"]>),
      Effect.orElseSucceed(() => ({ _tag: "Unsupported" }) as AChatFetched<S["Type"]>),
    );
  }
  const error = yield* decodeAChatError(text).pipe(Effect.option);
  if (Option.isNone(error)) {
    return (
      response.status === 404
        ? { _tag: "Unsupported" }
        : { _tag: "Failed", message: `The server answered ${response.status}.` }
    ) as AChatFetched<S["Type"]>;
  }
  const { error: code, message } = error.value;
  if (response.status === 404) return { _tag: "NotFound" } as AChatFetched<S["Type"]>;
  if (response.status === 403 || code === "insufficient_scope" || code === "forbidden") {
    return { _tag: "Forbidden", message } as AChatFetched<S["Type"]>;
  }
  return { _tag: "Failed", message, code } as AChatFetched<S["Type"]>;
});

const FAILED_OFF = (error: { readonly message: string }): AChatFetched<never> => ({
  _tag: "Failed",
  message: error.message,
});

export const fetchAChatIdentitiesAt = (url: string) =>
  fetchJsonAt(url, AChatIdentitiesResponse).pipe(
    Effect.catch((e) => Effect.succeed(FAILED_OFF(e))),
  );

export const fetchAChatChannelsAt = (url: string) =>
  fetchJsonAt(url, AChatChannelsResponse).pipe(Effect.catch((e) => Effect.succeed(FAILED_OFF(e))));

export const fetchAChatHistoryAt = (url: string) =>
  fetchJsonAt(url, AChatHistoryResponse).pipe(Effect.catch((e) => Effect.succeed(FAILED_OFF(e))));

const decodeChannelAction = Schema.decodeUnknownEffect(
  Schema.fromJsonString(AChatChannelActionResponse),
);

const postChannelActionAt = Effect.fn("achat.channel.action")(
  function* (url: string, body: AChatJoinChannelRequest | AChatLeaveChannelRequest) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(
      HttpClientRequest.post(url).pipe(HttpClientRequest.bodyJsonUnsafe(body)),
    );
    if (response.status >= 500) {
      return {
        _tag: "Failed",
        message: `The server answered ${response.status}.`,
      } satisfies AChatFetched<AChatChannelActionResponse>;
    }
    if (!isJson(response.headers["content-type"])) {
      return { _tag: "Unsupported" } satisfies AChatFetched<AChatChannelActionResponse>;
    }
    const text = yield* response.text;
    if (response.status === 200) {
      return yield* decodeChannelAction(text).pipe(
        Effect.map((data): AChatFetched<AChatChannelActionResponse> => ({ _tag: "Ok", data })),
        Effect.orElseSucceed((): AChatFetched<AChatChannelActionResponse> => ({
          _tag: "Unsupported",
        })),
      );
    }
    const error = yield* decodeAChatError(text).pipe(Effect.option);
    if (Option.isNone(error)) {
      return (
        response.status === 404
          ? { _tag: "Unsupported" }
          : { _tag: "Failed", message: `The server answered ${response.status}.` }
      ) satisfies AChatFetched<AChatChannelActionResponse>;
    }
    const { error: code, message } = error.value;
    if (response.status === 404) {
      return { _tag: "NotFound" } satisfies AChatFetched<AChatChannelActionResponse>;
    }
    if (response.status === 403 || code === "insufficient_scope" || code === "forbidden") {
      return { _tag: "Forbidden", message } satisfies AChatFetched<AChatChannelActionResponse>;
    }
    return { _tag: "Failed", message, code } satisfies AChatFetched<AChatChannelActionResponse>;
  },
  Effect.catch((e) => Effect.succeed<AChatFetched<AChatChannelActionResponse>>(FAILED_OFF(e))),
);

export const joinAChatChannelAt = (url: string, body: AChatJoinChannelRequest) =>
  postChannelActionAt(url, body);

export const leaveAChatChannelAt = (url: string, body: AChatLeaveChannelRequest) =>
  postChannelActionAt(url, body);

/** Binding goes through the orchestration route only; each refusal keeps its own meaning. */
export const putAChatBindingAt = Effect.fn("achat.binding.put")(
  function* (url: string, body: PutAChatBindingRequest) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(
      HttpClientRequest.put(url).pipe(HttpClientRequest.bodyJsonUnsafe(body)),
    );
    const text = yield* response.text;
    if (response.status === 200) {
      return yield* decodeBinding(text).pipe(
        Effect.map((decoded): BindingMutation => ({ _tag: "Done", response: decoded })),
      );
    }
    const error = yield* decodeOrchError(text).pipe(Effect.option);
    const message = Option.isSome(error)
      ? error.value.message
      : `The server answered ${response.status}.`;
    const code = Option.isSome(error) ? error.value.error : undefined;
    if (response.status === 403 || code === "insufficient_scope") {
      return { _tag: "InsufficientScope", message } satisfies BindingMutation;
    }
    if (code === "conflict") return { _tag: "Conflict", message } satisfies BindingMutation;
    if (response.status === 409) {
      return {
        _tag: "Stale",
        currentRevision: Option.isSome(error) ? error.value.currentRevision : undefined,
      } satisfies BindingMutation;
    }
    return { _tag: "Failed", message } satisfies BindingMutation;
  },
  Effect.catch((error) =>
    Effect.succeed<BindingMutation>({ _tag: "Failed", message: String(error.message) }),
  ),
);

const decodeStreamEvent = Schema.decodeUnknownOption(AChatStreamEvent);
const decodeMessage = Schema.decodeUnknownOption(AChatMessage);

/** Accepts `data: {"type":…}` and the named-event form, where `message` carries the bare message. */
export const parseAChatEvent = (event: {
  readonly event: string;
  readonly data: string;
}): Option.Option<AChatStreamEvent> => {
  try {
    const parsed: unknown = JSON.parse(event.data);
    if (typeof parsed !== "object" || parsed === null) return Option.none();
    if ("type" in parsed) return decodeStreamEvent(parsed);
    if (event.event === "message") {
      return Option.map(
        decodeMessage(parsed),
        (message) => ({ type: "message", message }) as const,
      );
    }
    return decodeStreamEvent({ ...parsed, type: event.event });
  } catch {
    return Option.none();
  }
};

class Disconnected extends Schema.TaggedError<Disconnected>()("AChatDisconnected", {}) {}

/** One connection's events. Ends quietly when the routes refuse; fails when the server closes it. */
const achatEventsAt = (url: string) =>
  Stream.unwrap(
    Effect.gen(function* () {
      const client = yield* HttpClient.HttpClient;
      const response = yield* client
        .get(url, { headers: { accept: "text/event-stream" } })
        .pipe(Effect.mapError(() => new Disconnected()));
      if (response.status >= 500) return yield* new Disconnected();
      if (
        response.status !== 200 ||
        !/^text\/event-stream/i.test(response.headers["content-type"] ?? "")
      ) {
        return Stream.empty;
      }
      return response.stream.pipe(
        Stream.decodeText,
        Stream.pipeThroughChannel(Sse.decode()),
        Stream.mapError(() => new Disconnected()),
        Stream.filterMap((event) => {
          const decoded = parseAChatEvent(event);
          return Option.isSome(decoded) ? Result.succeed(decoded.value) : Result.failVoid;
        }),
        Stream.concat(Stream.fail(new Disconnected())),
      );
    }),
  );

const DEFAULT_RECONNECT: Schedule.Schedule<unknown, unknown> = Schedule.min([
  Schedule.exponential("1 second"),
  Schedule.spaced("30 seconds"),
]);

/** Feeds `onEvent` until the binding is revoked: the stream is then closed and not reopened. */
export const openAChatStream = (
  url: string,
  onEvent: (event: AChatStreamEvent) => void,
  reconnect: Schedule.Schedule<unknown, unknown> = DEFAULT_RECONNECT,
) =>
  achatEventsAt(url).pipe(
    Stream.retry(reconnect),
    Stream.takeUntil((event) => event.type === "revoked"),
    Stream.runForEach((event) => Effect.sync(() => onEvent(event))),
    Effect.ignore,
  );
