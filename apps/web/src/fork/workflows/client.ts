/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as Sse from "effect/encoding/Sse";
import { HttpClient, HttpClientRequest } from "effect/http";

import type { Mutated } from "../orchestration/client";
import {
  ScriptPauseResponse,
  ScriptRunEvents,
  ScriptRunsErrorResponse,
  ScriptSteerResponse,
  ScriptThreadRuns,
  ScriptThreadSignal,
  ScriptTimeline,
  type ScriptPauseRequest,
  type ScriptSteerRequest,
  type ScriptThreadRun,
} from "./wire";

export type Fetched<A> =
  | { readonly _tag: "Ok"; readonly data: A }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "NotFound" }
  | { readonly _tag: "Unauthorized" }
  | { readonly _tag: "Forbidden" }
  | { readonly _tag: "Failed"; readonly message: string; readonly retryable: boolean };

export type EventsFetch = Fetched<ScriptRunEvents>;
export type ThreadRunsFetch = Fetched<ReadonlyArray<ScriptThreadRun>>;

export const SIGN_IN_NOTICE = "Sign in again to view script logs and details.";
export const FORBIDDEN_NOTICE = "This session cannot read script logs and details.";
export const OFFLINE_NOTICE = "Disconnected from the server; retrying.";
export const MISSING_NOTICE = "Details for this run are no longer available.";

const UNSUPPORTED = { _tag: "Unsupported" } as const;

const decodeEvents = Schema.decodeUnknownEffect(Schema.fromJsonString(ScriptRunEvents));
const decodeThreadRuns = Schema.decodeUnknownEffect(Schema.fromJsonString(ScriptThreadRuns));
const decodeTimeline = Schema.decodeUnknownEffect(Schema.fromJsonString(ScriptTimeline));
const decodeError = Schema.decodeUnknownEffect(Schema.fromJsonString(ScriptRunsErrorResponse));
const decodeSignal = Schema.decodeUnknownOption(Schema.fromJsonString(ScriptThreadSignal));

const isJson = (contentType: string | undefined) => /^application\/json/i.test(contentType ?? "");

const retryable = (message: string): Fetched<never> => ({
  _tag: "Failed",
  message,
  retryable: true,
});

/** One read of a fork route. A server without the fork routes is Unsupported, never an error. */
const fetchAt = <A, E>(url: string, decode: (text: string) => Effect.Effect<A, E>) =>
  Effect.scoped(
    Effect.gen(function* () {
      // Scoping aborts any unread error body before returning or releasing a read permit.
      const client = HttpClient.withScope(yield* HttpClient.HttpClient);
      const response = yield* client.get(url);
      if (response.status >= 500) return retryable(`The server answered ${response.status}.`);
      if (response.status === 401) return { _tag: "Unauthorized" } as const;
      if (response.status === 403) return { _tag: "Forbidden" } as const;
      // Unknown paths can fall through to the static route and answer HTML with 200.
      if (!isJson(response.headers["content-type"])) return UNSUPPORTED;
      const text = yield* response.text;
      if (response.status === 200) {
        return yield* decode(text).pipe(
          Effect.map((data): Fetched<A> => ({ _tag: "Ok", data })),
          Effect.orElseSucceed((): Fetched<A> => UNSUPPORTED),
        );
      }
      const error = yield* decodeError(text).pipe(Effect.option);
      // Only the fork's own error body proves the routes exist; any other 404 is a stock server.
      if (Option.isNone(error)) {
        return response.status === 404
          ? UNSUPPORTED
          : ({
              _tag: "Failed",
              message: `The server answered ${response.status}.`,
              retryable: false,
            } as const);
      }
      return error.value.error === "run_not_found"
        ? ({ _tag: "NotFound" } as const)
        : ({ _tag: "Failed", message: error.value.message, retryable: false } as const);
    }),
  ).pipe(Effect.catch((error) => Effect.succeed(retryable(error.message)))) as Effect.Effect<
    Fetched<A>,
    never,
    HttpClient.HttpClient
  >;

export const fetchEventsAt = (
  url: string,
): Effect.Effect<EventsFetch, never, HttpClient.HttpClient> => fetchAt(url, decodeEvents);

export const fetchThreadRunsAt = (
  url: string,
): Effect.Effect<ThreadRunsFetch, never, HttpClient.HttpClient> =>
  fetchAt(url, (text) => Effect.map(decodeThreadRuns(text), (body) => body.runs));

export const fetchTimelineAt = (
  url: string,
): Effect.Effect<Fetched<ScriptTimeline>, never, HttpClient.HttpClient> =>
  fetchAt(url, decodeTimeline);

const mutateAt = <A, I>(request: HttpClientRequest.HttpClientRequest, schema: Schema.Codec<A, I>) =>
  Effect.scoped(
    Effect.gen(function* () {
      const client = HttpClient.withScope(yield* HttpClient.HttpClient);
      const response = yield* client.execute(request);
      const text = yield* response.text;
      if (response.status === 200) {
        const value = yield* Schema.decodeEffect(Schema.fromJsonString(schema))(text);
        return { _tag: "Done", value } as Mutated<A>;
      }
      const error = yield* decodeError(text).pipe(Effect.option);
      return {
        _tag: "Failed",
        message: Option.isSome(error)
          ? error.value.message
          : `The server answered ${response.status}.`,
      } as Mutated<A>;
    }),
  ).pipe(
    Effect.catch((error) =>
      Effect.succeed<Mutated<never>>({ _tag: "Failed", message: String(error.message) }),
    ),
  );

const post = <B>(url: string, body: B) =>
  HttpClientRequest.post(url).pipe(HttpClientRequest.bodyJsonUnsafe(body));

export const postPauseAt = (url: string, body: ScriptPauseRequest) =>
  mutateAt(post(url, body), ScriptPauseResponse);

export const postResumeAt = (url: string, body: ScriptPauseRequest) =>
  mutateAt(post(url, body), ScriptPauseResponse);

export const postSteerAt = (url: string, body: ScriptSteerRequest) =>
  mutateAt(post(url, body), ScriptSteerResponse);

/** Reads a thread's script list, retrying transient 5xx and transport failures with backoff. */
export const fetchThreadRunsWithRetry = Effect.fn("scriptRuns.fetchThreadRunsWithRetry")(function* (
  url: string,
  timing: Pick<SheetTiming, "retryBaseMs" | "retryMaxMs"> = SHEET_TIMING,
): Effect.fn.Return<ThreadRunsFetch, never, HttpClient.HttpClient> {
  let attempt = 0;
  while (true) {
    const result = yield* fetchThreadRunsAt(url);
    if (result._tag !== "Failed" || !result.retryable) return result;
    yield* Effect.sleep(backoff(timing.retryBaseMs, timing.retryMaxMs, attempt));
    attempt += 1;
  }
});

type StreamEnd =
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "Denied"; readonly status: 401 | 403 }
  | { readonly _tag: "Disconnected" };

/** Signals the thread's stream announces. It fails with why it ended: absent routes, a refusal or a drop. */
export const signalsAt = (
  url: string,
): Stream.Stream<ScriptThreadSignal, StreamEnd, HttpClient.HttpClient> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const client = HttpClient.withScope(yield* HttpClient.HttpClient);
      const response = yield* client
        .get(url, { headers: { accept: "text/event-stream" } })
        .pipe(Effect.mapError((): StreamEnd => ({ _tag: "Disconnected" })));
      if (response.status === 401 || response.status === 403) {
        return Stream.fail<StreamEnd>({ _tag: "Denied", status: response.status });
      }
      if (response.status >= 500) return Stream.fail<StreamEnd>({ _tag: "Disconnected" });
      if (
        response.status !== 200 ||
        !/^text\/event-stream/i.test(response.headers["content-type"] ?? "")
      ) {
        return Stream.fail<StreamEnd>({ _tag: "Unsupported" });
      }
      return response.stream.pipe(
        Stream.decodeText,
        Stream.pipeThroughChannel(Sse.decode()),
        Stream.mapError((): StreamEnd => ({ _tag: "Disconnected" })),
        Stream.filterMap((event) => {
          const signal = decodeSignal(event.data);
          return Option.isSome(signal) ? Result.succeed(signal.value) : Result.failVoid;
        }),
        // The server closed the stream; the caller opens it again and its ready refreshes what was missed.
        Stream.concat(Stream.fail<StreamEnd>({ _tag: "Disconnected" })),
      );
    }),
  );

export interface CardState {
  readonly events: ScriptRunEvents | undefined;
  readonly timeline?: ScriptTimeline | undefined;
  readonly notice: string | null;
}

export interface SheetState {
  readonly cards: ReadonlyMap<string, CardState>;
  readonly notice: string | null;
}

export interface SheetTarget {
  readonly runId: string;
  readonly active: boolean;
}

export interface SheetConfig {
  readonly readUrl: (runId: string) => string;
  readonly timelineUrl?: (runId: string) => string;
  readonly streamUrl: string;
  /** Called when a run's job or status moved, so the list of the thread's runs is read again. */
  readonly onRunsStale?: () => void;
}

export interface SheetTiming {
  readonly readPermits: number;
  readonly retryBaseMs: number;
  readonly retryMaxMs: number;
  readonly notFoundRetries: number;
  readonly reconnectBaseMs: number;
  readonly reconnectMaxMs: number;
}

const SHEET_TIMING: SheetTiming = {
  readPermits: 3,
  retryBaseMs: 500,
  retryMaxMs: 30_000,
  notFoundRetries: 6,
  reconnectBaseMs: 1_000,
  reconnectMaxMs: 30_000,
};

export interface ScriptSheet {
  readonly setTargets: (targets: ReadonlyArray<SheetTarget>) => void;
  /** While wanted, each read of a run is followed by a read of its timeline. */
  readonly setTimelineWanted: (wanted: boolean) => void;
  readonly subscribe: (listener: () => void) => () => void;
  readonly getSnapshot: () => SheetState;
  readonly close: () => void;
}

const EMPTY_CARD: CardState = { events: undefined, notice: null };
const EMPTY_STATE: SheetState = { cards: new Map(), notice: null };

const backoff = (base: number, max: number, attempt: number) => Math.min(max, base * 2 ** attempt);

// One open sheet: runs are read as JSON behind shared permits, and one thread stream is open only while a run is active.
export function createScriptSheet(
  layer: Layer.Layer<HttpClient.HttpClient>,
  config: SheetConfig,
  timing: SheetTiming = SHEET_TIMING,
): ScriptSheet {
  let state = EMPTY_STATE;
  const listeners = new Set<() => void>();
  const publish = (next: SheetState) => {
    state = next;
    for (const listener of listeners) listener();
  };
  const patchCard = (runId: string, patch: Partial<CardState>) => {
    if (!current.has(runId)) return;
    const cards = new Map(state.cards);
    cards.set(runId, { ...(cards.get(runId) ?? EMPTY_CARD), ...patch });
    publish({ ...state, cards });
  };

  const start = (effect: Effect.Effect<void, never, HttpClient.HttpClient>) =>
    Effect.runFork(effect.pipe(Effect.provide(layer)));

  const current = new Map<string, boolean>();
  const slots = new Map<
    string,
    { readonly wake: Queue.Queue<void>; readonly fiber: Fiber.Fiber<void> }
  >();
  let permits: Semaphore.Semaphore | undefined;
  let stream: Fiber.Fiber<void> | undefined;
  let timelineWanted = false;

  const isLive = (runId: string): boolean => {
    const loaded = state.cards.get(runId)?.events;
    if (loaded !== undefined) return loaded.job.state !== "ended";
    return current.get(runId) === true;
  };

  const stopStream = () => {
    if (stream === undefined) return;
    Effect.runFork(Fiber.interrupt(stream));
    stream = undefined;
  };

  const reconcileStream = () => {
    let anyLive = false;
    for (const runId of current.keys()) {
      if (isLive(runId)) {
        anyLive = true;
        break;
      }
    }
    if (anyLive && stream === undefined) stream = start(listen);
    else if (!anyLive) stopStream();
  };

  const request = (runId: string) => {
    const slot = slots.get(runId);
    if (slot !== undefined) Queue.offerUnsafe(slot.wake, undefined);
  };

  const readTimeline = Effect.fn("scriptSheet.readTimeline")(function* (runId: string) {
    if (!timelineWanted || config.timelineUrl === undefined) return;
    const result = yield* permits!.withPermits(1)(fetchTimelineAt(config.timelineUrl(runId)));
    if (current.has(runId) && result._tag === "Ok") patchCard(runId, { timeline: result.data });
  });

  const readOnce = Effect.fn("scriptSheet.readOnce")(function* (runId: string) {
    let attempt = 0;
    let missing = 0;
    while (true) {
      if (!current.has(runId)) return;
      const result = yield* permits!.withPermits(1)(fetchEventsAt(config.readUrl(runId)));
      if (!current.has(runId)) return;
      switch (result._tag) {
        case "Ok": {
          const before = state.cards.get(runId)?.events?.job;
          patchCard(runId, { events: result.data, notice: null });
          yield* readTimeline(runId);
          reconcileStream();
          const job = result.data.job;
          if (before === undefined || before.state !== job.state || before.status !== job.status) {
            config.onRunsStale?.();
          }
          return;
        }
        case "Unsupported":
          return;
        case "NotFound":
          // A script starting is listed a moment before the fork has bound its run.
          if (!isLive(runId) || missing >= timing.notFoundRetries) {
            patchCard(runId, { notice: MISSING_NOTICE });
            return;
          }
          missing += 1;
          break;
        case "Unauthorized":
          patchCard(runId, { notice: SIGN_IN_NOTICE });
          return;
        case "Forbidden":
          patchCard(runId, { notice: FORBIDDEN_NOTICE });
          return;
        case "Failed":
          if (!result.retryable) {
            patchCard(runId, { notice: result.message });
            return;
          }
          patchCard(runId, { notice: OFFLINE_NOTICE });
          break;
      }
      yield* Effect.sleep(backoff(timing.retryBaseMs, timing.retryMaxMs, attempt));
      attempt += 1;
    }
  });

  const startSlot = (runId: string) => {
    const wake = Effect.runSync(Queue.sliding<void>(1));
    const fiber = start(Stream.fromQueue(wake).pipe(Stream.runForEach(() => readOnce(runId))));
    slots.set(runId, { wake, fiber });
    Queue.offerUnsafe(wake, undefined);
  };

  const refreshActive = () => {
    for (const runId of current.keys()) if (isLive(runId)) request(runId);
  };

  const listen = Effect.gen(function* () {
    let delay = 0;
    let everReady = false;
    while (true) {
      const outcome = yield* signalsAt(config.streamUrl).pipe(
        Stream.runForEach((signal) =>
          Effect.sync(() => {
            if (signal.type === "ready") {
              everReady = true;
              delay = 0;
              if (state.notice !== null) publish({ ...state, notice: null });
              config.onRunsStale?.();
              refreshActive();
            } else if (current.has(signal.runId)) {
              request(signal.runId);
            }
          }),
        ),
        Effect.result,
      );
      const end = Result.isFailure(outcome) ? outcome.failure : undefined;
      if (end?._tag === "Unsupported" && !everReady) return;
      if (end?._tag === "Denied") {
        publish({ ...state, notice: end.status === 401 ? SIGN_IN_NOTICE : FORBIDDEN_NOTICE });
        return;
      }
      publish({ ...state, notice: OFFLINE_NOTICE });
      yield* Effect.sleep(backoff(timing.reconnectBaseMs, timing.reconnectMaxMs, delay));
      delay += 1;
    }
  });

  return {
    setTargets: (targets) => {
      permits ??= Semaphore.makeUnsafe(timing.readPermits);
      const wasActive = new Map(current);
      current.clear();
      for (const target of targets) current.set(target.runId, target.active);
      let cardsChanged = false;
      const cards = new Map(state.cards);
      for (const [runId, slot] of slots) {
        if (current.has(runId)) continue;
        Effect.runFork(Fiber.interrupt(slot.fiber));
        slots.delete(runId);
        if (cards.delete(runId)) cardsChanged = true;
      }
      if (cardsChanged) publish({ ...state, cards });
      for (const target of targets) {
        if (!slots.has(target.runId)) startSlot(target.runId);
        else if (wasActive.get(target.runId) === true && !target.active) request(target.runId);
      }
      reconcileStream();
    },
    setTimelineWanted: (wanted) => {
      if (timelineWanted === wanted) return;
      timelineWanted = wanted;
      if (wanted) for (const runId of current.keys()) request(runId);
    },
    subscribe: (listener) => {
      listeners.add(listener);
      return () => void listeners.delete(listener);
    },
    getSnapshot: () => state,
    close: () => {
      stopStream();
      for (const { fiber } of slots.values()) Effect.runFork(Fiber.interrupt(fiber));
      slots.clear();
      current.clear();
      permits = undefined;
      state = EMPTY_STATE;
    },
  };
}
