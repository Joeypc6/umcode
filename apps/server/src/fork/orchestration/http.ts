import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ThreadId,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import { eventStreamResponse } from "../../eventStreamResponse.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { WorkflowsJobStore, storeLayer as workflowsStoreLayer } from "../workflows/store.ts";
import * as Bus from "./bus.ts";
import { daemonsLayer } from "./mcp.ts";
import { applyMode, bootScan, resolveMembership, shellFacts } from "./membership.ts";
import { cachedMembership, isTopLevel } from "./membershipCache.ts";
import { roleView, roleViews } from "./roles/catalog.ts";
import { OrchStale, OrchStore, storeLayer, type ModeRow } from "./store.ts";
import { buildTree } from "./tree.ts";
import {
  MODES_MEMBER_LIMIT,
  ModesEvent,
  OpsEvent,
  ORCH_API_VERSION,
  ORCH_ROUTE,
  SetModeRequest,
  type MemberResponse,
  type ModeResponse,
  type ModesResponse,
  type ModeView,
  type OpsPartialResponse,
  type OpsResponse,
  type OrchErrorResponse,
  type Summary,
} from "./wire.ts";

const BODY_LIMIT_BYTES = 16 * 1024;
const NO_STORE = { "cache-control": "no-store" };
const SUMMARY_COALESCE = Duration.seconds(1);
const OPS_COALESCE = Duration.millis(250);

const fail = (
  status: number,
  error: OrchErrorResponse["error"],
  message: string,
  currentRevision?: number,
) =>
  HttpServerResponse.jsonUnsafe(
    { error, message, ...(currentRevision === undefined ? {} : { currentRevision }) },
    { status, headers: NO_STORE },
  );

const ok = (
  body: ModesResponse | MemberResponse | ModeResponse | OpsResponse | OpsPartialResponse,
) => HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const internal = (message: string) => () => fail(500, "internal", message);

const encodeModesEvent = Schema.encodeEffect(Schema.fromJsonString(ModesEvent));
const encodeOpsEvent = Schema.encodeEffect(Schema.fromJsonString(OpsEvent));
const decodeMode = Schema.decodeUnknownEffect(SetModeRequest);
const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);

const authorize = Effect.fn("orchestration.http.authorize")(function* (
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
  return session;
});

const pathThreadId = Effect.fn("orchestration.http.pathThreadId")(function* () {
  const raw = (yield* HttpRouter.params).threadId;
  return yield* decodeThreadId(raw).pipe(
    Effect.mapError(() => fail(400, "bad_request", "threadId is required.")),
  );
});

const readBody = Effect.fn("orchestration.http.readBody")(function* () {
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

const toModeView = (mode: ModeRow): ModeView => ({
  threadId: ThreadId.make(mode.threadId),
  enabled: mode.enabled,
  maxDepth: mode.maxDepth,
  maxActive: mode.maxActive,
  scriptsForLeads: mode.scriptsForLeads,
  quietAfterMs: mode.quietAfterMs,
  source: mode.source,
  revision: mode.revision,
});

const summaryOf = Effect.fn("orchestration.http.summary")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const active = yield* store.activeCount(rootThreadId);
  let activeScripts = 0;
  if (Option.isSome(jobs)) {
    const open = yield* jobs.value.openJobs();
    for (const job of open) {
      if (cachedMembership(job.callerThreadId)?.rootThreadId === rootThreadId) activeScripts += 1;
    }
  }
  return { active, activeScripts } satisfies Summary;
});

const modesOf = Effect.fn("orchestration.http.modes")(function* () {
  const store = yield* OrchStore;
  const roots = (yield* store.listModes()).filter(
    (mode) => mode.enabled && mode.deletedAt === null,
  );
  const rows = (yield* Effect.forEach(roots, (root) =>
    store.membersOfRoot(root.threadId, { limit: MODES_MEMBER_LIMIT + 1 }),
  )).flat();
  rows.sort((a, b) => (a.createdAt < b.createdAt ? 1 : a.createdAt > b.createdAt ? -1 : 0));
  const members = rows.slice(0, MODES_MEMBER_LIMIT);
  const summaries = yield* Effect.forEach(roots, (root) => summaryOf(root.threadId));
  return {
    version: ORCH_API_VERSION,
    roots: roots.map((root, index) => ({
      threadId: ThreadId.make(root.threadId),
      maxDepth: root.maxDepth,
      maxActive: root.maxActive,
      revision: root.revision,
      summary: summaries[index]!,
    })),
    members: members.map((row) => ({
      threadId: ThreadId.make(row.threadId),
      rootThreadId: ThreadId.make(row.rootThreadId),
      roleSlug: row.roleSlug,
    })),
    roles: roleViews(),
    truncated: rows.length > MODES_MEMBER_LIMIT,
  } satisfies ModesResponse;
});

type Services = Context.Context<OrchStore | ThreadManagementService.ThreadManagementService>;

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

const rootOf = Effect.fn("orchestration.http.rootOf")(function* (threadId: string) {
  const membership = yield* resolveMembership(threadId).pipe(
    Effect.mapError(internal("Could not read the thread.")),
  );
  return membership === null
    ? yield* Effect.fail(fail(404, "member_not_found", "That thread is not in an orchestration."))
    : membership;
});

const modesRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/modes`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        return ok(yield* modesOf().pipe(Effect.mapError(internal("Could not read modes."))));
      }),
    ),
  );

const memberRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/members/:threadId`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* pathThreadId();
        const store = yield* OrchStore;
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const rootIsLive = (id: string) =>
          threads.getThreadShell(ThreadId.make(id)).pipe(
            Effect.map((shell) => shell !== null && shell.deletedAt === null),
            Effect.mapError(internal("Could not read the member.")),
          );
        const mode = yield* store
          .getMode(threadId)
          .pipe(Effect.mapError(internal("Could not read the member.")));
        if (mode !== null && mode.enabled && mode.deletedAt === null) {
          if (!(yield* rootIsLive(threadId))) {
            return yield* Effect.fail(fail(404, "member_not_found", "That member does not exist."));
          }
          return ok({
            version: ORCH_API_VERSION,
            threadId,
            rootThreadId: threadId,
            depth: 0,
            kind: "root",
            role: null,
          });
        }
        const row = yield* store
          .getMember(threadId)
          .pipe(Effect.mapError(internal("Could not read the member.")));
        const rootMode =
          row === null
            ? null
            : yield* store
                .getMode(row.rootThreadId)
                .pipe(Effect.mapError(internal("Could not read the member.")));
        if (
          row === null ||
          row.deletedAt !== null ||
          rootMode === null ||
          !rootMode.enabled ||
          rootMode.deletedAt !== null ||
          !(yield* rootIsLive(row.rootThreadId))
        ) {
          return yield* Effect.fail(fail(404, "member_not_found", "That member does not exist."));
        }
        return ok({
          version: ORCH_API_VERSION,
          threadId,
          rootThreadId: ThreadId.make(row.rootThreadId),
          depth: row.depth,
          kind: row.kind,
          role: roleView(row.roleSlug),
        });
      }),
    ),
  );

const modeRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/threads/:threadId/mode`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const body = yield* readBody().pipe(
          Effect.flatMap((raw) =>
            decodeMode(raw).pipe(
              Effect.mapError(() =>
                fail(400, "bad_request", "The body does not match the request."),
              ),
            ),
          ),
        );
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const store = yield* OrchStore;
        const shell = yield* threads
          .getThreadShell(threadId)
          .pipe(Effect.mapError(internal("Could not read the thread.")));
        if (shell === null || shell.deletedAt !== null) {
          return yield* Effect.fail(fail(404, "thread_not_found", "That thread does not exist."));
        }
        if (!isTopLevel(shellFacts(shell))) {
          return yield* Effect.fail(
            fail(422, "not_top_level", "Only a top-level thread can run in orchestration mode."),
          );
        }
        const mode = yield* store
          .putMode(
            threadId,
            {
              enabled: body.enabled,
              maxDepth: body.maxDepth,
              maxActive: body.maxActive,
              quietAfterMs: body.quietAfterMs,
              scriptsForLeads: body.scriptsForLeads,
              source: "owner",
            },
            body.expectedRevision,
          )
          .pipe(
            Effect.catchTags({
              OrchStale: (error: OrchStale) =>
                Effect.fail(
                  fail(
                    409,
                    "stale",
                    "This mode changed since you opened it.",
                    error.currentRevision,
                  ),
                ),
              OrchStoreError: () => Effect.fail(fail(500, "internal", "Could not save the mode.")),
            }),
          );
        const evicted = applyMode(mode);
        if (mode.enabled) {
          yield* bootScan("boot", [threadId]).pipe(
            Effect.catch((error) =>
              Effect.logWarning("Scanning an enabled root failed.", { message: String(error) }),
            ),
          );
        }
        Bus.publish({ type: "mode", threadId, enabled: mode.enabled });
        if (evicted.length > 0)
          Bus.publish({ type: "members", rootThreadId: threadId, threadIds: evicted });
        return ok({ version: ORCH_API_VERSION, mode: toModeView(mode) });
      }),
    ),
  );

const OPS_SECTIONS: ReadonlyArray<"mode" | "summary" | "tree"> = ["mode", "summary", "tree"];

const requestedSections = Effect.fn("orchestration.http.sections")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const raw = new URL(request.url, "http://localhost").searchParams.get("sections");
  if (raw === null) return undefined;
  const names = raw.split(",").map((name) => name.trim());
  const valid = names.filter((name): name is (typeof OPS_SECTIONS)[number] =>
    (OPS_SECTIONS as ReadonlyArray<string>).includes(name),
  );
  if (names.length === 0 || valid.length !== names.length) {
    return yield* Effect.fail(
      fail(400, "bad_request", `sections must be a list of ${OPS_SECTIONS.join(", ")}.`),
    );
  }
  return new Set(valid);
});

const opsRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/threads/:threadId/ops`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* pathThreadId();
        const sections = yield* requestedSections();
        const membership = yield* rootOf(threadId);
        const store = yield* OrchStore;
        const mode = yield* store
          .getMode(membership.rootThreadId)
          .pipe(Effect.mapError(internal("Could not read the mode.")));
        if (mode === null) {
          return yield* Effect.fail(
            fail(404, "member_not_found", "That thread is not in an orchestration."),
          );
        }
        const wants = (name: (typeof OPS_SECTIONS)[number]) =>
          sections === undefined || sections.has(name);
        const tree = wants("tree")
          ? yield* buildTree({
              rootThreadId: membership.rootThreadId,
              scopeThreadId: membership.rootThreadId,
              focus: "all",
            }).pipe(Effect.mapError(internal("Could not read the tree.")))
          : undefined;
        const summary = wants("summary")
          ? yield* summaryOf(membership.rootThreadId).pipe(
              Effect.mapError(internal("Could not read the summary.")),
            )
          : undefined;
        return ok({
          version: ORCH_API_VERSION,
          ...(wants("mode") ? { mode: toModeView(mode) } : {}),
          ...(summary === undefined ? {} : { summary }),
          ...(tree === undefined ? {} : { tree: tree.nodes }),
        } as OpsPartialResponse);
      }),
    ),
  );

const modesEventsRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/modes/events`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorize(AuthOrchestrationReadScope);
        const sessions = yield* SessionStore.SessionStore;
        const revoked = sessions
          .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
          .pipe(Effect.ignore);
        const events = Stream.unwrap(
          Effect.gen(function* () {
            const direct = yield* Bus.subscribe;
            const summaries = yield* Bus.subscribe;
            const immediate: Stream.Stream<ModesEvent> = direct.pipe(
              Stream.flatMap((event) => {
                if (event.type === "mode") {
                  return Stream.make<[ModesEvent]>({
                    type: "changed",
                    threadId: ThreadId.make(event.threadId),
                    enabled: event.enabled,
                  });
                }
                if (event.type === "members") {
                  return Stream.make<[ModesEvent]>({
                    type: "members",
                    rootThreadId: ThreadId.make(event.rootThreadId),
                    threadIds: event.threadIds.map((id) => ThreadId.make(id)),
                  });
                }
                return Stream.empty;
              }),
            );
            const coalesced: Stream.Stream<ModesEvent> = summaries.pipe(
              Stream.flatMap((event) =>
                event.type === "summary" ? Stream.make(event.rootThreadId) : Stream.empty,
              ),
              Stream.groupedWithin(64, SUMMARY_COALESCE),
              Stream.mapEffect((roots) =>
                Effect.forEach([...new Set(roots)], (root) =>
                  summaryOf(root).pipe(
                    Effect.provideContext(services),
                    Effect.map((summary): ModesEvent => ({
                      type: "summary",
                      threadId: ThreadId.make(root),
                      summary,
                    })),
                  ),
                ),
              ),
              Stream.flattenIterable,
              Stream.catchCause(() => Stream.empty),
            );
            return Stream.make<[ModesEvent]>({ type: "ready" }).pipe(
              Stream.concat(Stream.merge(immediate, coalesced)),
            );
          }),
        );
        return eventStreamResponse(events.pipe(Stream.interruptWhen(revoked)), encodeModesEvent);
      }),
    ),
  );

const opsEventsRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/threads/:threadId/ops/events`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* pathThreadId();
        const membership = yield* rootOf(threadId);
        const root = membership.rootThreadId;
        const sessions = yield* SessionStore.SessionStore;
        const revoked = sessions
          .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
          .pipe(Effect.ignore);
        const events = Stream.unwrap(
          Effect.gen(function* () {
            const feed = yield* Bus.subscribe;
            const changed = feed.pipe(
              Stream.flatMap((event) => {
                if (event.type === "mode") {
                  return event.threadId === root ? Stream.make(["mode" as const]) : Stream.empty;
                }
                if (event.rootThreadId !== root) return Stream.empty;
                if (event.type === "summary") return Stream.make(["summary" as const]);
                if (event.type === "members") return Stream.make(["tree" as const]);
                return Stream.make(event.sections);
              }),
              Stream.groupedWithin(256, OPS_COALESCE),
              Stream.map((batches): OpsEvent => ({
                type: "changed",
                sections: [...new Set(batches.flat())] as never,
              })),
            );
            return Stream.make<[OpsEvent]>({ type: "ready" }).pipe(Stream.concat(changed));
          }),
        );
        return eventStreamResponse(events.pipe(Stream.interruptWhen(revoked)), encodeOpsEvent);
      }),
    ),
  );

export const routesLayer = Layer.unwrap(
  Effect.gen(function* () {
    const services = yield* Effect.context<
      OrchStore | ThreadManagementService.ThreadManagementService
    >();
    return Layer.mergeAll(
      modesRoute(services),
      memberRoute(services),
      modeRoute(services),
      opsRoute(services),
      modesEventsRoute(services),
      opsEventsRoute(services),
    );
  }),
);

export const routeLayer = Layer.merge(routesLayer, daemonsLayer).pipe(
  Layer.provide(Layer.mergeAll(storeLayer, workflowsStoreLayer)),
);
