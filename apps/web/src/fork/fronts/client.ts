/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Sse from "effect/encoding/Sse";
import { HttpClient, HttpClientError, HttpClientRequest } from "effect/http";

import {
  FrontsChangeEvent,
  FrontsErrorResponse,
  FrontsListResponse,
  FrontsMutationResponse,
  type FrontsRetireRequest,
  type FrontsUnparkRequest,
} from "./wire";

export type FrontsFetch =
  | { readonly _tag: "Ok"; readonly data: FrontsListResponse }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "Failed"; readonly message: string };

export type FrontsMutation =
  | { readonly _tag: "Done"; readonly response: FrontsMutationResponse }
  | { readonly _tag: "Stale" }
  | { readonly _tag: "Failed"; readonly message: string };

const UNSUPPORTED: FrontsFetch = { _tag: "Unsupported" };

const decodeList = Schema.decodeUnknownEffect(Schema.fromJsonString(FrontsListResponse));
const decodeError = Schema.decodeUnknownEffect(Schema.fromJsonString(FrontsErrorResponse));
const decodeMutation = Schema.decodeUnknownEffect(Schema.fromJsonString(FrontsMutationResponse));
const decodeChange = Schema.decodeUnknownOption(Schema.fromJsonString(FrontsChangeEvent));

const isJson = (contentType: string | undefined) => /^application\/json/i.test(contentType ?? "");

/** One read of the list. A server without the fork routes is Unsupported, never an error. */
export const fetchFrontsAt = Effect.fn("fronts.fetch")(function* (
  url: string,
): Effect.fn.Return<FrontsFetch, HttpClientError.HttpClientError, HttpClient.HttpClient> {
  const client = yield* HttpClient.HttpClient;
  const response = yield* client.get(url);
  // Unknown paths can fall through to the static route and answer HTML with 200.
  if (!isJson(response.headers["content-type"])) return UNSUPPORTED;
  const text = yield* response.text;
  if (response.status === 200) {
    return yield* decodeList(text).pipe(
      Effect.map((data): FrontsFetch => ({ _tag: "Ok", data })),
      Effect.orElseSucceed(() => UNSUPPORTED),
    );
  }
  const error = yield* decodeError(text).pipe(Effect.option);
  // Only the fork's own error body proves the routes exist; any other 404 is a stock server.
  if (Option.isNone(error)) return response.status === 404 ? UNSUPPORTED : failed(response.status);
  return { _tag: "Failed", message: error.value.message };
});

const failed = (status: number): FrontsFetch => ({
  _tag: "Failed",
  message: `The server answered ${status}.`,
});

class Disconnected extends Schema.TaggedError<Disconnected>()("FrontsDisconnected", {}) {}

/** Revisions the server announces, current one first. Ends without failing when the routes are absent. */
export const changesAt = (url: string) =>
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
          const change = decodeChange(event.data);
          return Option.isSome(change) ? Result.succeed(change.value.revision) : Result.failVoid;
        }),
        Stream.changes,
        // The server closed the stream; start again so a missed write is read on reconnect.
        Stream.concat(Stream.fail(new Disconnected())),
      );
    }),
  );

const RECONNECT = Schedule.min([Schedule.exponential("1 second"), Schedule.spaced("30 seconds")]);

/** One fetch per announced revision, so a write is read once, after its commit. */
export const frontsStreamAt = (urls: {
  readonly list: string;
  readonly events: string;
}): Stream.Stream<FrontsListResponse, never, HttpClient.HttpClient> =>
  changesAt(urls.events).pipe(
    Stream.mapEffect(() => fetchFrontsAt(urls.list)),
    Stream.filterMap((result) =>
      result._tag === "Ok" ? Result.succeed(result.data) : Result.failVoid,
    ),
    Stream.retry(RECONNECT),
    Stream.orDie,
  );

export const postFrontAt = Effect.fn("fronts.post")(
  function* (url: string, body: FrontsRetireRequest | FrontsUnparkRequest) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(
      HttpClientRequest.post(url).pipe(HttpClientRequest.bodyJsonUnsafe(body)),
    );
    const text = yield* response.text;
    if (response.status === 200) {
      return yield* decodeMutation(text).pipe(
        Effect.map((decoded): FrontsMutation => ({ _tag: "Done", response: decoded })),
      );
    }
    if (response.status === 409) return { _tag: "Stale" } satisfies FrontsMutation;
    const error = yield* decodeError(text).pipe(Effect.option);
    return {
      _tag: "Failed",
      message: Option.isSome(error)
        ? error.value.message
        : `The server answered ${response.status}.`,
    } satisfies FrontsMutation;
  },
  Effect.catch((error) =>
    Effect.succeed<FrontsMutation>({ _tag: "Failed", message: error.message }),
  ),
);
