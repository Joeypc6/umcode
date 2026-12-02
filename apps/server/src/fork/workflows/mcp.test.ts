// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  type ProviderInteractionMode,
  ProviderInstanceId,
  type RuntimeMode,
  ThreadId,
} from "@t3tools/contracts";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { ProviderRegistry } from "../../provider/ProviderRegistry.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import {
  handlersLayer,
  SCRIPT_ACCESS_REFUSAL,
  WorkflowScriptInput,
  WorkflowScriptToolkit,
} from "./mcp.ts";
import * as Store from "./store.ts";

const threadId = ThreadId.make("thread:script");

interface Caller {
  readonly runtimeMode?: RuntimeMode;
  readonly interactionMode?: ProviderInteractionMode;
  readonly ceiling?: RuntimeMode;
  readonly supported?: ReadonlyArray<RuntimeMode> | undefined;
  readonly client?: McpInvocationContext.McpClientCaller | undefined;
  readonly noThread?: boolean;
  readonly workflows?: boolean;
  readonly start?: Workflows.Workflows["Service"]["start"];
}

const started: Array<{ readonly name: string; readonly key: string; readonly version?: number }> =
  [];

const provide = (caller: Caller) => {
  const scope: McpInvocationContext.McpInvocationScope = {
    environmentId: EnvironmentId.make("environment:script"),
    requestNamespace: "provider:script",
    thread: caller.noThread
      ? undefined
      : {
          threadId,
          providerSessionId: "provider:script",
          providerInstanceId: ProviderInstanceId.make("codex"),
        },
    client: caller.client,
    capabilities: new Set(["orchestration" as const]),
    issuedAt: 0,
    workflows: caller.workflows ?? true,
    ...(caller.ceiling === undefined ? {} : { runtimeModeCeiling: caller.ceiling }),
  };
  const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadShell: () =>
      Effect.succeed(
        liveThreadShell(threadId, {
          runtimeMode: caller.runtimeMode ?? "full-access",
          interactionMode: caller.interactionMode ?? "default",
        }),
      ),
  });
  const providers = Layer.mock(ProviderRegistry)({
    getProviders: Effect.succeed([
      {
        instanceId: ProviderInstanceId.make("codex"),
        supportedRuntimeModes: "supported" in caller ? caller.supported : undefined,
      },
    ] as never),
  });
  const workflows = Layer.mock(Workflows.Workflows)({
    start:
      caller.start ??
      ((name, _input, options) => {
        started.push({
          name,
          key: options.idempotencyKey,
          ...(options.version === undefined ? {} : { version: options.version }),
        });
        return Effect.succeed({ runId: "run-1" });
      }),
  });
  return Layer.mergeAll(
    Layer.succeed(McpInvocationContext.McpInvocationContext, scope),
    threads,
    providers,
    workflows,
    SecureRandom.layerWebCrypto,
  );
};

type Reply = Record<string, any>;

const run = (caller: Caller, params: Record<string, unknown>) =>
  Effect.gen(function* () {
    const toolkit = yield* WorkflowScriptToolkit;
    const store = yield* Store.WorkflowsJobStore;
    const reply = yield* toolkit.handle("t3_workflow_script", params as never).pipe(
      Stream.unwrap,
      Stream.runCollect,
      Effect.map((parts) => parts.at(-1)?.result as Reply),
    );
    return { reply, jobs: yield* store.openJobs() };
  }).pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(handlersLayer).pipe(
        Layer.provideMerge(Layer.mergeAll(provide(caller), Store.layerMemory)),
      ),
    ),
  );

const call = { action: "run", script: "return 1;" };

it.effect("admits a full-access/default thread on a provider that lists full-access", () =>
  Effect.gen(function* () {
    started.length = 0;
    const { reply, jobs } = yield* run({ supported: ["approval-required", "full-access"] }, call);
    expect(reply).toMatchObject({ runId: "run-1", status: "running" });
    expect(started).toHaveLength(1);
    expect(started[0]).toMatchObject({ name: "umcode-script", version: 1 });
    const open = jobs;
    expect(open).toHaveLength(1);
    expect(open[0]).toMatchObject({ state: "running", runId: "run-1", startKey: started[0]?.key });
  }),
);

it.effect("admits a provider that lists no modes, as the runtime policy does", () =>
  Effect.gen(function* () {
    const { reply } = yield* run({}, call);
    expect(reply).toMatchObject({ status: "running" });
  }),
);

it.effect.each([
  ["auto", { runtimeMode: "auto" }],
  ["approval-required", { runtimeMode: "approval-required" }],
  ["full-access/plan", { interactionMode: "plan" }],
  ["a provider that does not offer full-access", { supported: ["approval-required", "auto"] }],
  ["an administrator ceiling of auto", { ceiling: "auto" }],
] as const)("refuses %s with the access text, and records nothing", ([, caller]) =>
  Effect.gen(function* () {
    started.length = 0;
    const { reply, jobs } = yield* run(caller as Caller, call);
    expect(reply).toMatchObject({ code: "capability_denied", message: SCRIPT_ACCESS_REFUSAL });
    expect(jobs).toHaveLength(0);
    expect(started).toHaveLength(0);
  }),
);

it.effect("refuses a linked environment and a client that is not a thread", () =>
  Effect.gen(function* () {
    const linked = yield* run(
      {
        noThread: true,
        client: { sessionId: "s", label: "peer", access: "auto", linked: true },
      },
      call,
    );
    expect(linked.reply.message).toContain("linked environment");
    const outside = yield* run(
      { noThread: true, client: { sessionId: "s", label: "client", access: "full-access" } },
      call,
    );
    expect(outside.reply).toMatchObject({ code: "invalid_request" });
    expect(outside.reply.message).toContain("calling thread");
  }),
);

it.effect("caps what the script's agents may do at what the caller asked for", () =>
  Effect.gen(function* () {
    const { reply, jobs } = yield* run(
      {},
      { ...call, runtimeMode: "auto", interactionMode: "plan" },
    );
    expect(reply).toMatchObject({ status: "running" });
    const [job] = jobs;
    expect(JSON.parse(job!.payloadJson)).toMatchObject({
      runtimeMode: "auto",
      interactionMode: "plan",
      callerThreadId: threadId,
    });
  }),
);

it.effect("takes no script path", () =>
  Effect.sync(() => {
    expect(Object.keys(WorkflowScriptInput.fields).sort()).toEqual(
      ["action", "args", "interactionMode", "runtimeMode", "script", "target"].sort(),
    );
  }),
);

it.effect("answers the Labs text with no row while Workflows are off", () =>
  Effect.gen(function* () {
    const { reply, jobs } = yield* run({ workflows: false }, call);
    expect(reply).toMatchObject({ code: "invalid_request", message: Workflows.OFF });
    expect(jobs).toHaveLength(0);
  }),
);

it.effect.each([
  [
    "Labs turned off in between",
    () => new Workflows.WorkflowInputError({ problem: Workflows.OFF }),
  ],
  [
    "a payload that does not encode",
    () => new Workflows.WorkflowInputError({ problem: "does not fit" }),
  ],
  [
    "a workflow that is not registered",
    () => new Workflows.WorkflowNotRegisteredError({ workflow: "umcode-script" }),
  ],
] as const)("deletes the admitted row after %s", ([, failure]) =>
  Effect.gen(function* () {
    const { reply, jobs } = yield* run({ start: () => Effect.fail(failure()) }, call);
    expect(reply).toMatchObject({ code: "invalid_request" });
    expect(jobs).toHaveLength(0);
  }),
);

it.effect("keeps the admitted row after a start that may still happen", () =>
  Effect.gen(function* () {
    const { reply, jobs } = yield* run({ start: () => Effect.die("the connection dropped") }, call);
    expect(reply).toMatchObject({ code: "invalid_request" });
    expect(reply.message).toContain("may still start");
    const [job] = jobs;
    expect(job).toMatchObject({ state: "admitted", runId: null });
    expect(reply.message).toContain(job!.startKey);
  }),
);
