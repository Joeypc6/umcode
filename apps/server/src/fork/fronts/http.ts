import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ThreadId,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import { eventStreamResponse } from "../../eventStreamResponse.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { FrontsNotifier, notifierLayer, publicNotifyError } from "./notify.ts";
import { FrontsStore, storeLayer, type NotifyRow } from "./store.ts";
import {
  FrontsChangeEvent,
  FrontsRetireRequest,
  FrontsUnparkRequest,
  type FrontsErrorResponse,
  type FrontsListResponse,
  type FrontsMutationResponse,
  type FrontsNotifyStatus,
} from "./wire.ts";

const FRONTS_ROUTE = "/api/fork/fronts";

const FRONTS_API_VERSION = 1;
const FRONTS_BODY_LIMIT_BYTES = 16 * 1024;
const NO_STORE = { "cache-control": "no-store" };

const fail = (
  status: number,
  error: FrontsErrorResponse["error"],
  message: string,
  currentRevision?: number,
) =>
  HttpServerResponse.jsonUnsafe(
    { error, message, ...(currentRevision === undefined ? {} : { currentRevision }) },
    { status, headers: NO_STORE },
  );

const ok = (body: FrontsListResponse | FrontsMutationResponse) =>
  HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const encodeChange = Schema.encodeEffect(Schema.fromJsonString(FrontsChangeEvent));
const decodeRetire = Schema.decodeUnknownEffect(FrontsRetireRequest);
const decodeUnpark = Schema.decodeUnknownEffect(FrontsUnparkRequest);
const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);

const authorize = Effect.fn("fronts.http.authorize")(function* (
  scope: typeof AuthOrchestrationReadScope | typeof AuthOrchestrationOperateScope,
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
  if (!session.scopes.includes(scope)) {
    return yield* Effect.fail(fail(403, "forbidden", `This session lacks ${scope}.`));
  }
});

const readBody = Effect.fn("fronts.http.readBody")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!/^application\/json\s*(;|$)/i.test(request.headers["content-type"] ?? "")) {
    return yield* Effect.fail(
      fail(415, "unsupported_media_type", "Send the body as application/json."),
    );
  }
  const tooLarge = fail(413, "too_large", "The request body is too large.");
  // A declared length over the cap is refused before reading; chunked bodies hit the reader cap.
  if (Number(request.headers["content-length"] ?? "0") > FRONTS_BODY_LIMIT_BYTES) {
    return yield* Effect.fail(tooLarge);
  }
  return yield* request.json.pipe(
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(FRONTS_BODY_LIMIT_BYTES)),
    Effect.mapError((error) =>
      error.reason._tag === "RequestParseError" && error.reason.reason === "BodyTooLarge"
        ? tooLarge
        : fail(400, "bad_request", "The body is not valid JSON."),
    ),
  );
});

const decodeBody = <A>(decode: (input: unknown) => Effect.Effect<A, Schema.SchemaError>) =>
  readBody().pipe(
    Effect.flatMap((body) =>
      decode(body).pipe(
        Effect.mapError(() => fail(400, "bad_request", "The body does not match the request.")),
      ),
    ),
  );

const queryThreadId = Effect.fn("fronts.http.queryThreadId")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const raw = new URLSearchParams(request.url.split("?", 2)[1] ?? "").get("threadId");
  return yield* decodeThreadId(raw).pipe(
    Effect.mapError(() => fail(400, "bad_request", "threadId is required.")),
  );
});

const requireThread = Effect.fn("fronts.http.requireThread")(function* (threadId: ThreadId) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const shell = yield* threads
    .getThreadShell(threadId)
    .pipe(Effect.mapError(() => fail(500, "internal", "Could not read the thread.")));
  if (shell === null || shell.deletedAt !== null) {
    return yield* Effect.fail(fail(404, "thread_not_found", "That thread does not exist."));
  }
});

const toStatus = (row: NotifyRow): FrontsNotifyStatus => ({
  state: row.state,
  ...(row.delivery === null ? {} : { delivery: row.delivery }),
  ...(row.state !== "sent" && row.lastError !== null
    ? { error: publicNotifyError(row.lastError)! }
    : {}),
});

type Fronts = Context.Context<FrontsStore | FrontsNotifier>;

// Route handlers run with request-level services, so the fronts services are captured at build.
const guarded =
  (fronts: Fronts) =>
  <R>(
    handler: Effect.Effect<
      HttpServerResponse.HttpServerResponse,
      HttpServerResponse.HttpServerResponse,
      R
    >,
  ) =>
    handler.pipe(
      Effect.provideContext(fronts),
      Effect.catch((response) => Effect.succeed(response)),
    );

const listRoute = (fronts: Fronts) =>
  HttpRouter.add(
    "GET",
    FRONTS_ROUTE,
    guarded(fronts)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* queryThreadId();
        yield* requireThread(threadId);
        const store = yield* FrontsStore;
        const snapshot = yield* store
          .list(threadId)
          .pipe(Effect.mapError(() => fail(500, "internal", "Could not read fronts.")));
        return ok({
          version: FRONTS_API_VERSION,
          threadId,
          revision: snapshot.revision,
          items: snapshot.items,
          undelivered: snapshot.undelivered.map((row) => ({
            id: row.frontId,
            title: row.title,
            fromRevision: row.fromRevision,
            attempts: row.attempts,
            error: publicNotifyError(row.lastError),
          })),
        });
      }),
    ),
  );

const eventsRoute = (fronts: Fronts) =>
  HttpRouter.add(
    "GET",
    `${FRONTS_ROUTE}/events`,
    guarded(fronts)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* queryThreadId();
        yield* requireThread(threadId);
        const store = yield* FrontsStore;
        return eventStreamResponse(
          store.changes(threadId).pipe(
            Stream.map((revision) => ({ threadId, revision })),
            // A failed read closes the stream; the drawer reconnects and reads the current revision.
            Stream.catchCause(() => Stream.empty),
          ),
          encodeChange,
        );
      }),
    ),
  );

const mutation = Effect.fn("fronts.http.mutation")(function* (
  threadId: ThreadId,
  id: string,
  revision: number,
  action: Parameters<FrontsStore["Service"]["ownerAction"]>[3],
) {
  yield* requireThread(threadId);
  const store = yield* FrontsStore;
  const notifier = yield* FrontsNotifier;
  const result = yield* store.ownerAction(threadId, id, revision, action).pipe(
    Effect.catchTags({
      FrontNotFound: () => Effect.fail(fail(404, "front_not_found", "That front does not exist.")),
      FrontStale: (error) =>
        Effect.fail(
          fail(409, "stale", "This front changed since you opened it.", error.currentRevision),
        ),
      FrontsStoreError: () => Effect.fail(fail(500, "internal", "Could not update the front.")),
    }),
  );
  const notify =
    result.notify !== null && result.notify.state === "pending"
      ? ((yield* notifier.deliver(result.notify)) ?? result.notify)
      : result.notify;
  const threadRevision = yield* store.list(threadId).pipe(
    Effect.map((snapshot) => snapshot.revision),
    Effect.catch(() => Effect.succeed(result.threadRevision)),
  );
  return ok({
    version: FRONTS_API_VERSION,
    threadId,
    id,
    revision: result.item.revision,
    threadRevision,
    replayed: result.replayed,
    ...(notify === null ? {} : { notify: toStatus(notify) }),
  });
});

const retireRoute = (fronts: Fronts) =>
  HttpRouter.add(
    "POST",
    `${FRONTS_ROUTE}/retire`,
    guarded(fronts)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const body = yield* decodeBody(decodeRetire);
        return yield* mutation(body.threadId, body.id, body.revision, { _tag: "Retire" });
      }),
    ),
  );

const unparkRoute = (fronts: Fronts) =>
  HttpRouter.add(
    "POST",
    `${FRONTS_ROUTE}/unpark`,
    guarded(fronts)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const body = yield* decodeBody(decodeUnpark);
        return yield* mutation(body.threadId, body.id, body.revision, {
          _tag: "Unpark",
          notify: body.notifyAgent,
        });
      }),
    ),
  );

// One pass at build; whatever still fails stays pending and visible in the drawer.
const startupSweep = Layer.effectDiscard(
  Effect.gen(function* () {
    const store = yield* FrontsStore;
    const notifier = yield* FrontsNotifier;
    yield* forkParked(
      store.pendingNotifies().pipe(
        Effect.flatMap((rows) =>
          Effect.forEach(
            rows,
            (row) =>
              notifier.deliver(row).pipe(
                Effect.catchCause(() =>
                  Effect.logWarning("Fronts startup sweep skipped a note.", {
                    commandId: row.commandId,
                  }),
                ),
              ),
            { discard: true },
          ),
        ),
        Effect.catch((error) =>
          Effect.logWarning("Fronts startup sweep failed.", { message: error.message }),
        ),
      ),
    );
  }),
);

export const routesLayer = Layer.unwrap(
  Effect.gen(function* () {
    const fronts = yield* Effect.context<FrontsStore | FrontsNotifier>();
    return Layer.mergeAll(
      listRoute(fronts),
      eventsRoute(fronts),
      retireRoute(fronts),
      unparkRoute(fronts),
      startupSweep,
    );
  }),
);

export const routeLayer = routesLayer.pipe(
  Layer.provide(Layer.provideMerge(notifierLayer, storeLayer)),
);
