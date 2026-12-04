import { AuthOrchestrationOperateScope, ThreadId } from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import type * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import type * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { resolveMembership } from "./membership.ts";
import { mintOwnerProof, ownerPlanOps, type PlanError } from "./plan.ts";
import {
  ArchivePlanRequest,
  type ArchivePlanResponse,
  ReopenDecisionRequest,
  type ReopenDecisionResponse,
  ResolveDecisionRequest,
  type ResolveDecisionResponse,
} from "./planWire.ts";
import type { OrchStore } from "./store.ts";
import { ORCH_ROUTE, type OrchErrorResponse } from "./wire.ts";

const BODY_LIMIT_BYTES = 16 * 1024;
const NO_STORE = { "cache-control": "no-store" };

const fail = (
  status: number,
  error: OrchErrorResponse["error"],
  message: string,
  extra?: Partial<
    Pick<
      OrchErrorResponse,
      "currentRevision" | "currentPlanId" | "reason" | "affected" | "prerequisites"
    >
  >,
) =>
  HttpServerResponse.jsonUnsafe(
    {
      error,
      message,
      ...(extra?.currentRevision === undefined ? {} : { currentRevision: extra.currentRevision }),
      ...(extra?.currentPlanId === undefined ? {} : { currentPlanId: extra.currentPlanId }),
      ...(extra?.reason === undefined ? {} : { reason: extra.reason }),
      ...(extra?.affected === undefined ? {} : { affected: extra.affected }),
      ...(extra?.prerequisites === undefined ? {} : { prerequisites: extra.prerequisites }),
    } satisfies OrchErrorResponse,
    { status, headers: NO_STORE },
  );

type PlanOk = ResolveDecisionResponse | ReopenDecisionResponse | ArchivePlanResponse;

const ok = (body: PlanOk) => HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const internal = (message: string) => () => fail(500, "internal", message);

const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);

const authorizeOwner = Effect.fn("orchestration.planHttp.authorizeOwner")(function* () {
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
  if (!session.scopes.includes(AuthOrchestrationOperateScope)) {
    return yield* Effect.fail(
      fail(403, "insufficient_scope", `This session lacks ${AuthOrchestrationOperateScope}.`),
    );
  }
  return session;
});

const pathThreadId = Effect.fn("orchestration.planHttp.pathThreadId")(function* () {
  const raw = (yield* HttpRouter.params).threadId;
  return yield* decodeThreadId(raw).pipe(
    Effect.mapError(() => fail(400, "bad_request", "threadId is required.")),
  );
});

const pathParam = Effect.fn("orchestration.planHttp.pathParam")(function* (name: string) {
  const raw = (yield* HttpRouter.params)[name];
  if (raw === undefined || raw.length === 0) {
    return yield* Effect.fail(fail(400, "bad_request", `${name} is required.`));
  }
  return yield* Effect.try({
    try: () => decodeURIComponent(raw),
    catch: () => fail(400, "bad_request", `${name} is not valid.`),
  });
});

const readBody = Effect.fn("orchestration.planHttp.readBody")(function* () {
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

const rootOf = Effect.fn("orchestration.planHttp.rootOf")(function* (threadId: string) {
  const membership = yield* resolveMembership(threadId).pipe(
    Effect.mapError(internal("Could not read the thread.")),
  );
  return membership === null
    ? yield* Effect.fail(fail(404, "member_not_found", "That thread is not in an orchestration."))
    : membership;
});

const planFailure = (action: string) => (error: PlanError) => {
  switch (error._tag) {
    case "PlanStale":
      return fail(409, "stale", error.message, {
        ...(error.currentPlanId === undefined ? {} : { currentPlanId: error.currentPlanId }),
        ...(error.currentRevision === undefined ? {} : { currentRevision: error.currentRevision }),
      });
    case "PlanNotFound":
      return fail(404, "not_found", error.message);
    case "PlanConflictError":
      return fail(409, "conflict", error.message, {
        reason: error.reason,
        ...(error.affected === undefined ? {} : { affected: error.affected }),
        ...(error.prerequisites === undefined ? {} : { prerequisites: error.prerequisites }),
      });
    case "PlanInvalid":
      return fail(422, "bad_request", error.message);
    case "PlanForbidden":
      return fail(403, "forbidden", error.message);
    case "OrchStoreError":
      return fail(500, "internal", `Could not ${action}.`);
  }
};

type PlanRouteServices = OrchStore | ThreadManagementService.ThreadManagementService;
type PlanServices = Context.Context<PlanRouteServices>;

const guarded =
  (services: PlanServices) =>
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

const resolveDecisionRoute = (services: PlanServices) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/decisions/:decisionId/resolve`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const decisionId = yield* pathParam("decisionId");
        const body = yield* decodedBody(ResolveDecisionRequest);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerPlanOps
          .resolveDecision(mintOwnerProof(session.sessionId), {
            rootThreadId: membership.rootThreadId,
            planId,
            decisionId,
            expectedRevision: body.expectedRevision,
            answer: body.answer,
            deferLinkedFindings: body.deferLinkedFindings,
          })
          .pipe(Effect.mapError(planFailure("resolve the decision")));
        return ok({
          version: result.version,
          planRevision: result.planRevision,
          decision: result.decision,
          newlyReady: result.newlyReady,
          notified: result.notified,
        } satisfies ResolveDecisionResponse);
      }),
    ),
  );

const reopenDecisionRoute = (services: PlanServices) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/decisions/:decisionId/reopen`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const decisionId = yield* pathParam("decisionId");
        const body = yield* decodedBody(ReopenDecisionRequest);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerPlanOps
          .reopenDecision(mintOwnerProof(session.sessionId), {
            rootThreadId: membership.rootThreadId,
            planId,
            decisionId,
            expectedRevision: body.expectedRevision,
          })
          .pipe(Effect.mapError(planFailure("reopen the decision")));
        return ok(result);
      }),
    ),
  );

const archivePlanRoute = (services: PlanServices) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/archive`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const body = yield* decodedBody(ArchivePlanRequest);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerPlanOps
          .archivePlan(mintOwnerProof(session.sessionId), {
            rootThreadId: membership.rootThreadId,
            planId,
            expectedRevision: body.expectedRevision,
          })
          .pipe(Effect.mapError(planFailure("archive the plan")));
        return ok(result);
      }),
    ),
  );

export const planRoutesLayer = Layer.unwrap(
  Effect.map(Effect.context<PlanRouteServices>(), (services) =>
    Layer.mergeAll(
      resolveDecisionRoute(services),
      reopenDecisionRoute(services),
      archivePlanRoute(services),
    ),
  ),
);
