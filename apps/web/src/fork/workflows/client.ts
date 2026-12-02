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
  ScriptRunChange,
  ScriptRunEvents,
  ScriptRunsErrorResponse,
  ScriptRunStopResponse,
  type ScriptRunStopRequest,
} from "./wire";

export type EventsFetch =
  | { readonly _tag: "Ok"; readonly data: ScriptRunEvents }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "Gone" }
  | { readonly _tag: "Failed"; readonly message: string; readonly retryable?: true };

export type StopResult =
  | { readonly _tag: "Done"; readonly response: ScriptRunStopResponse }
  | { readonly _tag: "Failed"; readonly message: string };

const UNSUPPORTED: EventsFetch = { _tag: "Unsupported" };

const decodeEvents = Schema.decodeUnknownEffect(Schema.fromJsonString(ScriptRunEvents));
const decodeError = Schema.decodeUnknownEffect(Schema.fromJsonString(ScriptRunsErrorResponse));
const decodeStop = Schema.decodeUnknownEffect(Schema.fromJsonString(ScriptRunStopResponse));
const decodeChange = Schema.decodeUnknownOption(Schema.fromJsonString(ScriptRunChange));

const isJson = (contentType: string | undefined) => /^application\/json/i.test(contentType ?? "");

const failed = (status: number): EventsFetch => ({
  _tag: "Failed",
  message: `The server answered ${status}.`,
  ...(status >= 500 ? { retryable: true as const } : {}),
});

/** One read of a run's status. A server without the fork routes is Unsupported, never an error. */
export const fetchEventsAt = Effect.fn("scriptRuns.fetch")(function* (
  url: string,
): Effect.fn.Return<EventsFetch, HttpClientError.HttpClientError, HttpClient.HttpClient> {
  const client = yield* HttpClient.HttpClient;
  const response = yield* client.get(url);
  if (response.status >= 500) return failed(response.status);
  // Unknown paths can fall through to the static route and answer HTML with 200.
  if (!isJson(response.headers["content-type"])) return UNSUPPORTED;
  const text = yield* response.text;
  if (response.status === 200) {
    return yield* decodeEvents(text).pipe(
      Effect.map((data): EventsFetch => ({ _tag: "Ok", data })),
      Effect.orElseSucceed(() => UNSUPPORTED),
    );
  }
  const error = yield* decodeError(text).pipe(Effect.option);
  // Only the fork's own error body proves the routes exist; any other 404 is a stock server.
  if (Option.isNone(error)) return response.status === 404 ? UNSUPPORTED : failed(response.status);
  return error.value.error === "run_not_found"
    ? { _tag: "Gone" }
    : { _tag: "Failed", message: error.value.message };
});

class Disconnected extends Schema.TaggedError<Disconnected>()("ScriptRunsDisconnected", {}) {}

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
const READ_RETRY = Schedule.exponential("500 millis");
const READ_RETRIES = 3;

class ReadUnavailable extends Schema.TaggedError<ReadUnavailable>()(
  "ScriptRunsReadUnavailable",
  {},
) {}

const fetchWithRetry = (url: string, schedule: Schedule.Schedule<unknown, unknown>) =>
  fetchEventsAt(url).pipe(
    Effect.filterOrFail(
      (result) => !(result._tag === "Failed" && result.retryable === true),
      () => new ReadUnavailable(),
    ),
    Effect.mapError(() => new ReadUnavailable()),
    Effect.retry({ schedule, times: READ_RETRIES }),
    // Out of retries: fail the stream so it reconnects and reads the current status again.
    Effect.mapError(() => new Disconnected()),
  );

/**
 * One read per announced revision, so a write is read once, after its commit. It ends once the
 * run's job has ended, and also when the run is gone or the routes are absent.
 */
export const eventsStreamAt = (
  urls: { readonly read: string; readonly changes: string },
  timing: {
    readonly read: Schedule.Schedule<unknown, unknown>;
    readonly reconnect: Schedule.Schedule<unknown, unknown>;
  } = { read: READ_RETRY, reconnect: RECONNECT },
): Stream.Stream<ScriptRunEvents, never, HttpClient.HttpClient> =>
  Stream.unwrap(
    Effect.sync(() => {
      // Outlives reconnects, so a reconnect that announces the revision already read fetches nothing.
      let read: number | null = null;
      return changesAt(urls.changes).pipe(
        Stream.filter((revision) => revision !== read),
        Stream.mapEffect((revision) =>
          fetchWithRetry(urls.read, timing.read).pipe(
            Effect.map((result) => ({ revision, result })),
          ),
        ),
        Stream.takeWhile(({ result }) => result._tag !== "Gone" && result._tag !== "Unsupported"),
        Stream.filterMap(({ revision, result }) => {
          if (result._tag !== "Ok") return Result.failVoid;
          read = revision;
          return Result.succeed(result.data);
        }),
        Stream.takeUntil((data) => data.job.state === "ended"),
        Stream.retry(timing.reconnect),
        Stream.orDie,
      );
    }),
  );

export const stopRunAt = Effect.fn("scriptRuns.stop")(
  function* (url: string, body: ScriptRunStopRequest) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(
      HttpClientRequest.post(url).pipe(HttpClientRequest.bodyJsonUnsafe(body)),
    );
    const text = yield* response.text;
    if (response.status === 200) {
      return yield* decodeStop(text).pipe(
        Effect.map((decoded): StopResult => ({ _tag: "Done", response: decoded })),
      );
    }
    const error = yield* decodeError(text).pipe(Effect.option);
    return {
      _tag: "Failed",
      message: Option.isSome(error)
        ? error.value.message
        : `The server answered ${response.status}.`,
    } satisfies StopResult;
  },
  Effect.catch((error) => Effect.succeed<StopResult>({ _tag: "Failed", message: error.message })),
);
