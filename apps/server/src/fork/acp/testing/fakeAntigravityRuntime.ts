import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Scope from "effect/Scope";
import type * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/compat";

import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";

import {
  makeAntigravityRegistry,
  makeTrackAntigravityRuntime,
  type AntigravityRuntimeRecord,
} from "../antigravityRuntimeRecord.ts";

export type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
type PermissionHandler = Parameters<RuntimeService["handleRequestPermission"]>[0];
type ElicitationHandler = Parameters<RuntimeService["handleElicitation"]>[0];

const REQUEST_CONTEXT = { requestId: "request-1", method: "session/request_permission" };

export interface FakePromptCall {
  readonly released: Deferred.Deferred<void> | undefined;
  readonly result: Deferred.Deferred<EffectAcpSchema.PromptResponse, EffectAcpErrors.AcpError>;
}

const makeFakeRuntime = (
  sessionId: string,
  options?: { readonly cancelGate?: Deferred.Deferred<void> },
) => {
  const calls: Array<FakePromptCall> = [];
  const events: Array<string> = [];
  let permission: PermissionHandler | undefined;
  let elicitation: ElicitationHandler | undefined;
  let cancels = 0;
  const started = (id: string) => Effect.succeed({ sessionId: id } as never);
  const runtime = {
    handleRequestPermission: (handler: PermissionHandler) =>
      Effect.sync(() => {
        permission = handler;
      }),
    handleElicitation: (handler: ElicitationHandler) =>
      Effect.sync(() => {
        elicitation = handler;
      }),
    start: () => started(sessionId),
    loadSession: (id: string) => started(id),
    resumeSession: (id: string) => started(id),
    forkSession: () => started(`${sessionId}-fork`),
    prompt: (_payload: unknown, promptOptions?: { readonly released?: Deferred.Deferred<void> }) =>
      Effect.gen(function* () {
        const result = yield* Deferred.make<
          EffectAcpSchema.PromptResponse,
          EffectAcpErrors.AcpError
        >();
        calls.push({ released: promptOptions?.released, result });
        events.push("prompt");
        return yield* Deferred.await(result);
      }),
    cancel: Effect.gen(function* () {
      cancels += 1;
      events.push("cancel");
      if (options?.cancelGate !== undefined) yield* Deferred.await(options.cancelGate);
    }),
  } as unknown as RuntimeService;
  return {
    runtime,
    calls,
    events,
    cancels: () => cancels,
    askPermission: (request: EffectAcpSchema.RequestPermissionRequest = PERMISSION_REQUEST) =>
      permission === undefined
        ? Effect.die("permission handler not registered")
        : permission(request, REQUEST_CONTEXT as never),
    askElicitation: (request: EffectAcpSchema.CreateElicitationRequest) =>
      elicitation === undefined
        ? Effect.die("elicitation handler not registered")
        : elicitation(request, REQUEST_CONTEXT as never),
  };
};

const PERMISSION_REQUEST: EffectAcpSchema.RequestPermissionRequest = {
  sessionId: "session-1",
  options: [{ optionId: "main", name: "main", kind: "allow_once" }],
  toolCall: { toolCallId: "interaction_1", title: "Which branch?" },
};

export const FORM_ELICITATION = {
  mode: "form",
  requestId: "elicitation-1",
  message: "The agent has 1 question.",
  requestedSchema: { type: "object", properties: {} },
} as unknown as EffectAcpSchema.CreateElicitationRequest;

export const ELICITATION_FOR_SESSION = {
  ...FORM_ELICITATION,
  sessionId: "child-session",
} as unknown as EffectAcpSchema.CreateElicitationRequest;

export const flush = Effect.forEach(Array.from({ length: 20 }), () => Effect.yieldNow, {
  discard: true,
});

export const makeTrackedFake = Effect.fn("makeTrackedFake")(function* (input: {
  readonly registry: ReturnType<typeof makeAntigravityRegistry>;
  readonly sessionId: string;
  readonly cancelGate?: Deferred.Deferred<void>;
  readonly scope?: Scope.Closeable;
}) {
  const scope = input.scope ?? (yield* Scope.make());
  const terminations: Array<EffectAcpErrors.AcpError> = [];
  const closed = yield* Deferred.make<void>();
  yield* Scope.addFinalizer(scope, Deferred.succeed(closed, undefined));
  const fake = makeFakeRuntime(
    input.sessionId,
    input.cancelGate === undefined ? undefined : { cancelGate: input.cancelGate },
  );
  const track = makeTrackAntigravityRuntime(input.registry);
  const wrapped = yield* track(scope, (error) =>
    Effect.sync(() => {
      terminations.push(error);
    }),
  )(fake.runtime);
  yield* wrapped.start();
  const bound: AntigravityRuntimeRecord | undefined = input.registry.sessions.get(input.sessionId);
  if (bound === undefined) return yield* Effect.die("the runtime did not bind its session");
  const record = () => bound;
  return { ...fake, wrapped, scope, closed, terminations, record };
});
