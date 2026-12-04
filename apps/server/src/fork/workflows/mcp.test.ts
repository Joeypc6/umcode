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
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { ProviderRegistry } from "../../provider/ProviderRegistry.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import {
  registerClaudePermissionReader,
  type ClaudePermissionQueryState,
  type ClaudePermissionTurnState,
} from "./claudePermissions.ts";
import {
  handlersLayer,
  SCRIPT_ACCESS_REFUSAL,
  WorkflowScriptInput,
  WorkflowScriptToolkit,
} from "./mcp.ts";
import { OrchStore } from "../orchestration/store.ts";
import * as OrchTestkit from "../orchestration/testkit.ts";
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
  readonly startedModes?: {
    readonly runtimeMode: RuntimeMode;
    readonly interactionMode: ProviderInteractionMode;
  } | null;
  readonly noActiveRun?: boolean;
  readonly driver?: "codex" | "claudeAgent";
  readonly providerMissing?: boolean;
  readonly linked?: boolean;
  readonly readFails?: boolean;
  readonly get?: Workflows.Workflows["Service"]["get"];
  readonly cancel?: Workflows.Workflows["Service"]["cancel"];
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
  const landed = new Map<string, string>();
  const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
    dispatch: (command) =>
      Effect.sync(() => {
        if (command.type === "message.dispatch" && command.dispatchMode.type === "steer_active") {
          landed.set(command.messageId, command.dispatchMode.targetRunId);
        }
        return { replayed: false, storedEvents: [] } as never;
      }),
    getThreadShell: () =>
      Effect.succeed({
        ...liveThreadShell(threadId, {
          runtimeMode: caller.runtimeMode ?? "full-access",
          interactionMode: caller.interactionMode ?? "default",
          ...(caller.noActiveRun === true ? { activeRunId: null } : {}),
        }),
        ...(caller.linked === true
          ? { linkOrigin: { sessionId: "link-1", label: "peer", access: "full-access" as const } }
          : {}),
      }),
    getThreadRecords: (_id, _fields, filter) => {
      if (caller.readFails === true) {
        return Effect.fail({ _tag: "OrchestratorProjectionError", threadId }) as never;
      }
      const modes =
        caller.startedModes === undefined
          ? { runtimeMode: "full-access", interactionMode: "default" }
          : caller.startedModes;
      return Effect.succeed({
        runs: [{ id: "run:mcp-test", activeAttemptId: "attempt:1" }],
        attempts: [{ id: "attempt:1", ...(modes === null ? {} : { startedModes: modes }) }],
        turnItems: [{ nativeItemRef: { nativeId: "bypass-policy-downgrade:old-turn" } }],
        messages: [...landed]
          .filter(([id]) => filter?.messageIds?.some((wanted) => wanted === id) === true)
          .map(([id, runId]) => ({ id, runId })),
      }) as never;
    },
  });
  const providers = Layer.mock(ProviderRegistry)({
    getProviders: Effect.succeed(
      caller.providerMissing === true
        ? []
        : ([
            {
              instanceId: ProviderInstanceId.make("codex"),
              driver: caller.driver ?? "codex",
              supportedRuntimeModes: "supported" in caller ? caller.supported : undefined,
            },
          ] as never),
    ),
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
    ...(caller.get === undefined ? {} : { get: caller.get }),
    ...(caller.cancel === undefined ? {} : { cancel: caller.cancel }),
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
        Layer.provideMerge(
          Layer.mergeAll(
            provide(caller),
            Store.layerMemory,
            OrchTestkit.layerWithRoots([threadId]),
          ),
        ),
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
  [
    "a configured full-access thread whose active turn ran in auto",
    { startedModes: { runtimeMode: "auto", interactionMode: "default" } },
  ],
  [
    "a configured full-access thread whose active turn ran in approval-required",
    { startedModes: { runtimeMode: "approval-required", interactionMode: "default" } },
  ],
  [
    "a configured full-access thread whose active turn ran in plan",
    { startedModes: { runtimeMode: "full-access", interactionMode: "plan" } },
  ],
  ["an active turn that recorded no modes", { startedModes: null }],
  ["an unknown provider instance", { providerMissing: true }],
  ["a Claude turn with no live permission reader", { driver: "claudeAgent" }],
  ["a turn that cannot be read", { readFails: true }],
] as const)("refuses %s with the access text, and records nothing", ([, caller]) =>
  Effect.gen(function* () {
    started.length = 0;
    const { reply, jobs } = yield* run(caller as Caller, call);
    expect(reply).toMatchObject({ code: "capability_denied", message: SCRIPT_ACCESS_REFUSAL });
    expect(jobs).toHaveLength(0);
    expect(started).toHaveLength(0);
  }),
);

it.effect("refuses a thread with no active turn, whoever refuses it first", () =>
  Effect.gen(function* () {
    started.length = 0;
    const { reply, jobs } = yield* run({ noActiveRun: true }, call);
    expect(reply).toMatchObject({ code: expect.any(String) });
    expect(reply.runId).toBeUndefined();
    expect(jobs).toHaveLength(0);
    expect(started).toHaveLength(0);
  }),
);

it.effect("refuses a thread a full-access link started, though it is not fenced", () =>
  Effect.gen(function* () {
    started.length = 0;
    const { reply, jobs } = yield* run({ linked: true }, call);
    expect(reply).toMatchObject({ code: "capability_denied" });
    expect(reply.message).toContain("linked environment");
    expect(jobs).toHaveLength(0);
    expect(started).toHaveLength(0);
    const client = yield* run(
      { client: { sessionId: "s", label: "peer", access: "full-access", linked: true } },
      call,
    );
    expect(client.reply).toMatchObject({ code: "capability_denied" });
    expect(client.reply.message).toContain("linked environment");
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
      [
        "action",
        "args",
        "concurrency",
        "interactionMode",
        "label",
        "resumeFromRunId",
        "runId",
        "runtimeMode",
        "script",
        "target",
        "text",
        "tokenBudget",
      ].sort(),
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

const MAX = 4 * 1024 * 1024;

it.effect("counts a script in UTF-8 bytes, not UTF-16 units", () =>
  Effect.gen(function* () {
    const over = yield* run({}, { ...call, script: "é".repeat(MAX / 2 + 1) });
    expect(over.reply).toMatchObject({ code: "invalid_request" });
    expect(over.reply.message).toContain("4 MiB");
    expect(over.jobs).toHaveLength(0);
    const exact = yield* run({}, { ...call, script: "é".repeat(MAX / 2) });
    expect(exact.reply).toMatchObject({ status: "running" });
  }),
);

it.effect("counts args in UTF-8 bytes and refuses a start the worker could not take", () =>
  Effect.gen(function* () {
    const wide = yield* run({}, { ...call, args: "€".repeat(MAX / 3 + 1) });
    expect(wide.reply.message).toContain("args");
    expect(wide.reply.message).toContain("4 MiB");
    const together = yield* run(
      {},
      { ...call, script: "\n".repeat(MAX), args: '"'.repeat(MAX / 2 - 2) },
    );
    expect(together.reply).toMatchObject({ code: "invalid_request" });
    expect(together.reply.message).toContain("together");
    expect(together.jobs).toHaveLength(0);
  }),
);

it.effect("keeps a job whose run another runner recorded while the start was refused", () =>
  Effect.gen(function* () {
    const { reply, jobs } = yield* run(
      {
        start: (() =>
          Effect.gen(function* () {
            const store = yield* Store.WorkflowsJobStore;
            const [job] = yield* store.openJobs();
            yield* store.started(job!.startKey, "run-elsewhere");
            return yield* new Workflows.WorkflowInputError({ problem: Workflows.OFF });
          })) as never,
      },
      call,
    );
    expect(reply).toMatchObject({ code: "invalid_request" });
    expect(reply.message).toContain("may still start");
    expect(jobs).toHaveLength(1);
    expect(jobs[0]).toMatchObject({ runId: "run-elsewhere", state: "running" });
  }),
);

it.effect("verifies Claude's live permission state and ignores historical downgrade notices", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const queryContext = yield* Ref.make<ClaudePermissionQueryState | null>({
        receivedInit: true,
        permissionMode: "bypassPermissions",
        stopping: false,
      });
      const activeTurn = yield* Ref.make<ClaudePermissionTurnState | null>({
        queryPolicy: { permissionMode: "bypassPermissions", installPermissionCallback: false },
      });
      yield* registerClaudePermissionReader("provider:script", queryContext, activeTurn);

      const allowed = yield* run({ driver: "claudeAgent" }, call);
      expect(allowed.reply).toMatchObject({ status: "running" });

      yield* Ref.set(queryContext, {
        receivedInit: true,
        permissionMode: "auto",
        stopping: false,
      });
      const runtimeDowngraded = yield* run({ driver: "claudeAgent" }, call);
      expect(runtimeDowngraded.reply).toMatchObject({
        code: "capability_denied",
        message: SCRIPT_ACCESS_REFUSAL,
      });

      yield* Ref.set(queryContext, {
        receivedInit: true,
        permissionMode: "bypassPermissions",
        stopping: false,
      });
      yield* Ref.set(activeTurn, {
        queryPolicy: { permissionMode: "default", installPermissionCallback: true },
      });
      const callbackTurn = yield* run({ driver: "claudeAgent" }, call);
      expect(callbackTurn.reply).toMatchObject({
        code: "capability_denied",
        message: SCRIPT_ACCESS_REFUSAL,
      });

      yield* Ref.set(activeTurn, {
        queryPolicy: { permissionMode: "bypassPermissions", installPermissionCallback: false },
      });
      yield* Ref.set(queryContext, {
        receivedInit: false,
        permissionMode: "bypassPermissions",
        stopping: false,
      });
      const beforeInit = yield* run({ driver: "claudeAgent" }, call);
      expect(beforeInit.reply).toMatchObject({
        code: "capability_denied",
        message: SCRIPT_ACCESS_REFUSAL,
      });
    }),
  ),
);

const session = (caller: Caller) =>
  Effect.gen(function* () {
    const context = yield* Layer.build(
      McpToolAccess.HandlersLayer.layer(handlersLayer).pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            provide(caller),
            Store.layerMemory,
            OrchTestkit.layerWithRoots([threadId]),
          ),
        ),
      ),
    );
    const call = (params: Record<string, unknown>) =>
      Effect.gen(function* () {
        const toolkit = yield* WorkflowScriptToolkit;
        return yield* toolkit.handle("t3_workflow_script", params as never).pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.map((parts) => parts.at(-1)?.result as Reply),
        );
      }).pipe(Effect.provide(context));
    const store = Effect.service(Store.WorkflowsJobStore).pipe(Effect.provide(context));
    const orch = Effect.service(OrchStore).pipe(Effect.provide(context));
    return { call, store, orch };
  });

const seedJob = (
  store: Store.WorkflowsJobStore["Service"],
  runId: string,
  over: { callerThreadId?: string; payload?: object } = {},
) =>
  Effect.gen(function* () {
    const startKey = `script:${runId}`;
    yield* store.admit({
      startKey,
      hostVersion: 1,
      callerThreadId: over.callerThreadId ?? threadId,
      projectId: "project-a",
      payloadJson: JSON.stringify({
        meta: { name: "review", tokenBudget: 500 },
        ...over.payload,
      }),
    });
    yield* store.started(startKey, runId);
  });

const runRecord = (over: Record<string, unknown> = {}) =>
  ({
    run: { status: "running", detail: null, result: null, endedAt: null, ...over },
    steps: [],
    references: [],
  }) as never;

it.effect("reads status grouped by phase, with the last 50 logs and the budget", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({
      get: (id) =>
        Effect.succeed(
          id === "run-s"
            ? runRecord()
            : ({
                run: { status: "paused", detail: "needs you", endedAt: null },
                steps: [{ kind: "agent", threadId: "thread-live" }],
                references: [],
              } as never),
        ),
    });
    const store = yield* getStore;
    yield* seedJob(store, "run-s");
    const callBody = (label: string, phase: string | undefined) => ({
      label,
      ...(phase === undefined ? {} : { phase }),
      callHash: "h",
      call: {},
    });
    yield* store.appendCall("run-s", "a·1", callBody("A", "Plan"));
    yield* store.setChild("run-s", "a·1", "child-a");
    yield* store.appendCall("run-s", "b·1", callBody("B", "Plan"));
    yield* store.setChild("run-s", "b·1", "child-b");
    yield* store.appendCall("run-s", "c·1", callBody("C", "Ship"));
    yield* store.appendCall("run-s", "d·1", {
      ...callBody("D", undefined),
      refused: { name: "LimitError", message: "BudgetExceeded" },
    });
    yield* store.appendBudget("run-s", "a·1", {
      delta: 120,
      usageUnknown: false,
      threadId: "thread-a",
    });
    yield* store.appendBudget("run-s", "x", { delta: 10, usageUnknown: true });
    yield* store.appendSettle("run-s", "a·1", { outcome: { ok: true, value: "done" } });
    yield* store.appendSettle("run-s", "d·1", {
      error: { name: "LimitError", message: "BudgetExceeded" },
    });
    for (let n = 1; n <= 60; n++) {
      yield* store.appendLog("run-s", { n, text: `line ${n}`, phase: n > 55 ? "Plan" : null });
    }
    const reply = yield* call({ action: "status", runId: "run-s" });
    expect(reply).toMatchObject({
      runId: "run-s",
      name: "review",
      status: "running",
      jobState: "running",
      budget: { total: 500, spent: 130, usageUnknown: true },
    });
    expect(reply.phases.map((group: { phase: string }) => group.phase)).toEqual([
      "Plan",
      "Ship",
      "(no phase)",
    ]);
    const [plan, ship, none] = reply.phases;
    expect(plan.children).toMatchObject([
      {
        callName: "a·1",
        label: "A",
        childRunId: "child-a",
        threadId: "thread-a",
        status: "settled",
        outcome: "completed",
      },
      {
        callName: "b·1",
        childRunId: "child-b",
        threadId: "thread-live",
        status: "paused",
        reason: "needs you",
      },
    ]);
    expect(ship.children).toMatchObject([{ callName: "c·1", status: "starting", threadId: null }]);
    expect(none.children).toMatchObject([{ status: "refused", reason: "BudgetExceeded" }]);
    expect(reply.logs).toHaveLength(50);
    expect(reply.logs[0]).toMatchObject({ text: "line 11", phase: null });
    expect(reply.logs.at(-1)).toMatchObject({ text: "line 60", phase: "Plan" });
    expect(typeof reply.logs[0].at).toBe("string");
  }),
);

it.effect("reads the result or error of a run that ended", () =>
  Effect.gen(function* () {
    let record = runRecord({ status: "completed", result: { ok: 1 }, endedAt: "now" });
    const { call, store: getStore } = yield* session({ get: () => Effect.succeed(record) });
    yield* seedJob(yield* getStore, "run-e");
    expect(yield* call({ action: "status", runId: "run-e" })).toMatchObject({
      status: "completed",
      result: { ok: 1 },
    });
    record = runRecord({ status: "stopped", detail: "boom", endedAt: "now" });
    const failed = yield* call({ action: "status", runId: "run-e" });
    expect(failed).toMatchObject({ status: "stopped", error: "boom" });
    expect(failed.result).toBeUndefined();
  }),
);

it.effect("refuses status and stop of a run another thread started, or an unknown run", () =>
  Effect.gen(function* () {
    const cancelled: Array<string> = [];
    const { call, store: getStore } = yield* session({
      get: () => Effect.succeed(runRecord()),
      cancel: (id) => Effect.sync(() => void cancelled.push(id)),
    });
    yield* seedJob(yield* getStore, "run-other", { callerThreadId: "thread:other" });
    for (const action of ["status", "stop"]) {
      for (const runId of ["run-other", "run-none"]) {
        const reply = yield* call({ action, runId });
        expect(reply).toMatchObject({ code: "capability_denied" });
        expect(reply.message).toBe("This thread has no workflow script run with that id.");
      }
      expect(yield* call({ action })).toMatchObject({ code: "invalid_request" });
    }
    expect(cancelled).toEqual([]);
  }),
);

it.effect("stops a run of this thread through Workflows.cancel", () =>
  Effect.gen(function* () {
    const cancelled: Array<[string, string | undefined]> = [];
    const { call, store: getStore } = yield* session({
      cancel: (id, reason) => Effect.sync(() => void cancelled.push([id, reason])),
    });
    const store = yield* getStore;
    yield* seedJob(store, "run-mine");
    expect(yield* call({ action: "stop", runId: "run-mine" })).toEqual({
      runId: "run-mine",
      status: "cancelling",
    });
    expect(cancelled).toEqual([["run-mine", "stopped by calling thread"]]);
    yield* store.stopping("run-mine", ["running"], "cancelled", null);
    yield* store.ended("run-mine", "cancelled", null, {
      commandId: "c",
      messageId: "m",
      threadId,
      projectId: "p",
      text: "t",
    });
    expect(yield* call({ action: "stop", runId: "run-mine" })).toEqual({
      runId: "run-mine",
      status: "cancelled",
    });
    expect(cancelled).toHaveLength(1);
  }),
);

it.effect("lets status and stop through a thread that has since left full access", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({
      runtimeMode: "approval-required",
      get: () => Effect.succeed(runRecord()),
      cancel: () => Effect.void,
    });
    yield* seedJob(yield* getStore, "run-low");
    expect(yield* call({ action: "status", runId: "run-low" })).toMatchObject({ runId: "run-low" });
    expect(yield* call({ action: "stop", runId: "run-low" })).toMatchObject({
      status: "cancelling",
    });
    expect(yield* call({ action: "run", script: "return 1;" })).toMatchObject({
      code: "capability_denied",
    });
  }),
);

it.effect("answers status and stop with the Labs text while Workflows are off", () =>
  Effect.gen(function* () {
    const { call } = yield* session({ workflows: false });
    for (const action of ["status", "stop"]) {
      expect(yield* call({ action, runId: "r" })).toMatchObject({
        code: "invalid_request",
        message: Workflows.OFF,
      });
    }
  }),
);

it.effect("records the source run, the budget and the concurrency in the payload", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({});
    const store = yield* getStore;
    yield* seedJob(store, "run-src");
    yield* store.transition("run-src", ["running"], "ended");
    const reply = yield* call({
      ...callInput,
      resumeFromRunId: "run-src",
      tokenBudget: 900,
      concurrency: 3,
    });
    expect(reply).toMatchObject({ status: "running" });
    const jobs = yield* store.openJobs();
    expect(JSON.parse(jobs.find((job) => job.runId === "run-1")!.payloadJson)).toMatchObject({
      resumeFromRunId: "run-src",
      tokenBudget: 900,
      concurrency: 3,
      meta: { name: "script" },
    });
  }),
);

const callInput = { action: "run", script: "return 1;" };

it.effect("refuses to resume from a run that has not ended, and accepts one that has", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({});
    const store = yield* getStore;
    yield* seedJob(store, "run-live");
    const refused = yield* call({ ...callInput, resumeFromRunId: "run-live" });
    expect(refused).toMatchObject({ code: "invalid_request" });
    expect(refused.message).toContain("still running");
    expect((yield* store.openJobs()).filter((job) => job.runId !== "run-live")).toHaveLength(0);
    yield* store.transition("run-live", ["running"], "ended");
    expect(yield* call({ ...callInput, resumeFromRunId: "run-live" })).toMatchObject({
      status: "running",
    });
  }),
);

it.effect("refuses to resume from a run of another thread or an unknown run, writing no job", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({});
    const store = yield* getStore;
    yield* seedJob(store, "run-foreign", { callerThreadId: "thread:other" });
    for (const resumeFromRunId of ["run-foreign", "run-nope"]) {
      expect(yield* call({ ...callInput, resumeFromRunId })).toMatchObject({
        code: "capability_denied",
      });
    }
    expect((yield* store.openJobs()).filter((job) => job.runId !== "run-foreign")).toHaveLength(0);
  }),
);

it.effect(
  "reads meta from the script, lets the tool inputs win, and defaults the concurrency",
  () =>
    Effect.gen(function* () {
      const { call, store: getStore } = yield* session({});
      const store = yield* getStore;
      const payloadOf = Effect.gen(function* () {
        const [job] = yield* store.openJobs();
        return JSON.parse(job!.payloadJson);
      });
      yield* call({
        ...callInput,
        script: `export const meta = { name: "Audit", description: "d", concurrency: 5, tokenBudget: 70 }\nreturn 1;`,
      });
      const first = yield* payloadOf;
      expect(first).toMatchObject({ meta: { name: "Audit", concurrency: 5, tokenBudget: 70 } });
      expect(first.script).toContain("export const meta");
      expect(first.concurrency).toBe(5);
      const stored = yield* store.openJobs();
      yield* store.refused(stored[0]!.startKey);
      yield* store.transition("run-1", ["running"], "ended");
      yield* call({
        ...callInput,
        script: `export const meta = { name: "Audit", concurrency: 5 }\nreturn 1;`,
        concurrency: 2,
      });
      const jobs = yield* store.openJobs();
      const second = JSON.parse(jobs.find((job) => job.state !== "ended")!.payloadJson);
      expect(second.concurrency).toBe(2);
    }),
);

it.effect("defaults the concurrency to the CPU count and refuses bad meta or limits", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({});
    const store = yield* getStore;
    expect(yield* call({ ...callInput, concurrency: 65 })).toMatchObject({
      code: "invalid_request",
    });
    const bad = yield* call({ ...callInput, script: `export const meta = { name: foo() }` });
    expect(bad).toMatchObject({ code: "invalid_request" });
    expect(bad.message).toContain("pure literal");
    expect(yield* store.openJobs()).toHaveLength(0);
    yield* call(callInput);
    const [job] = yield* store.openJobs();
    const { concurrency } = JSON.parse(job!.payloadJson);
    expect(concurrency).toBeGreaterThanOrEqual(1);
    expect(concurrency).toBeLessThanOrEqual(16);
  }),
);

const endRun = (store: Store.WorkflowsJobStore["Service"], runId: string) =>
  Effect.gen(function* () {
    yield* store.stopping(runId, ["running"], "cancelled", null);
    yield* store.ended(runId, "cancelled", null, {
      commandId: `c-${runId}`,
      messageId: `m-${runId}`,
      threadId,
      projectId: "p",
      text: "t",
    });
  });

it.effect("pauses and resumes a run of this thread idempotently, as the agent", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({ get: () => Effect.succeed(runRecord()) });
    const store = yield* getStore;
    yield* seedJob(store, "run-p");
    const paused = {
      runId: "run-p",
      status: "paused",
      paused: true,
      pausedBy: "agent",
      pauseSeq: 1,
    };
    expect(yield* call({ action: "pause", runId: "run-p" })).toEqual(paused);
    expect(yield* call({ action: "pause", runId: "run-p" })).toEqual(paused);
    expect((yield* store.jobByRun("run-p"))?.pausedBy).toBe("agent");
    expect(yield* call({ action: "resume", runId: "run-p" })).toEqual({
      runId: "run-p",
      status: "running",
      paused: false,
      pausedBy: null,
      pauseSeq: 2,
    });
    yield* endRun(store, "run-p");
    for (const action of ["pause", "resume"]) {
      expect(yield* call({ action, runId: "run-p" })).toEqual({
        runId: "run-p",
        status: "cancelled",
        paused: false,
        pausedBy: null,
      });
    }
    expect(yield* call({ action: "pause" })).toMatchObject({ code: "invalid_request" });
  }),
);

it.effect("lets an ancestor member pause, resume and steer a member's run, but not read it", () =>
  Effect.gen(function* () {
    const {
      call,
      store: getStore,
      orch: getOrch,
    } = yield* session({
      get: () => Effect.succeed(runRecord()),
    });
    const store = yield* getStore;
    const orch = yield* getOrch;
    const member = (id: string, parent: string, depth: number) =>
      orch.upsertMember({
        threadId: id,
        rootThreadId: threadId,
        parentThreadId: parent,
        depth,
        kind: "subagent",
        source: "delegate",
      });
    yield* member("thread:lead", threadId, 1);
    yield* member("thread:worker", "thread:lead", 2);
    yield* member("thread:cousin", "thread:elsewhere", 1);
    yield* seedJob(store, "run-worker", { callerThreadId: "thread:worker" });
    yield* seedJob(store, "run-cousin", { callerThreadId: "thread:cousin" });
    yield* seedJob(store, "run-stranger", { callerThreadId: "thread:stranger" });
    expect(yield* call({ action: "pause", runId: "run-worker" })).toMatchObject({
      paused: true,
      pausedBy: "agent",
    });
    expect(yield* call({ action: "resume", runId: "run-worker" })).toMatchObject({
      paused: false,
    });
    const notYours = {
      code: "capability_denied",
      message: "This thread has no workflow script run with that id.",
    };
    expect(yield* call({ action: "status", runId: "run-worker" })).toMatchObject(notYours);
    for (const runId of ["run-cousin", "run-stranger"]) {
      for (const action of ["pause", "resume"]) {
        expect(yield* call({ action, runId })).toMatchObject(notYours);
      }
      expect(yield* call({ action: "steer", runId, label: "a", text: "b" })).toMatchObject(
        notYours,
      );
    }
    expect((yield* store.jobByRun("run-cousin"))?.pausedAt).toBeNull();
  }),
);

it.effect("reports pause, held counts, hold reasons, models and retried children in status", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({
      get: (id) =>
        Effect.succeed(
          id === "child-retry"
            ? ({
                run: { status: "running", detail: null, endedAt: null },
                steps: [{ kind: "agent", threadId: "thread-retry" }],
                references: [],
              } as never)
            : runRecord(),
        ),
    });
    const store = yield* getStore;
    yield* seedJob(store, "run-h");
    const model = (name: string) => JSON.stringify({ instanceId: "codex", model: name });
    const decide = (name: string, capacity: Store.AttemptCapacity) =>
      store.decideAttempt({
        runId: "run-h",
        callName: name,
        payloadJson: "{}",
        payloadHash: name,
        modelJson: model(`model-${name}`),
        capacity,
      });
    for (const name of ["full", "later", "retry"]) {
      yield* store.appendCall("run-h", name, { label: name, phase: "Work", call: {} });
    }
    yield* decide("full", { _tag: "Full" });
    yield* decide("retry", { _tag: "Untracked" });
    yield* store.setChild("run-h", "retry", "child-old");
    yield* store.bindAttemptChild("run-h", "retry", "child-old");
    yield* store.appendAttempt({
      runId: "run-h",
      callName: "retry",
      attemptIndex: 1,
      attemptKey: "retry~a1",
      payloadJson: "{}",
      payloadHash: "retry-1",
      modelJson: model("model-retry-1"),
      routeJson: null,
      decisionJson: "{}",
      failed: { attemptKey: "retry", tokenDelta: 0, tokenUnknown: false },
    });
    yield* store.bindAttemptChild("run-h", "retry~a1", "child-retry");
    yield* call({ action: "pause", runId: "run-h" });
    yield* decide("later", { _tag: "Untracked" });
    const reply = yield* call({ action: "status", runId: "run-h" });
    expect(reply).toMatchObject({
      paused: true,
      pausedBy: "agent",
      held: { paused: 1, capacity: 1 },
    });
    expect(reply.phases[0].children).toEqual([
      {
        callName: "full",
        label: "full",
        childRunId: null,
        threadId: null,
        status: "held",
        holdReason: "capacity",
        model: "model-full",
      },
      {
        callName: "later",
        label: "later",
        childRunId: null,
        threadId: null,
        status: "held",
        holdReason: "paused",
        model: "model-later",
      },
      {
        callName: "retry",
        label: "retry",
        childRunId: "child-retry",
        threadId: "thread-retry",
        status: "running",
        model: "model-retry-1",
      },
    ]);
  }),
);

it.effect("refuses a steer without a label or text before reaching the worker", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({ get: () => Effect.succeed(runRecord()) });
    yield* seedJob(yield* getStore, "run-steer");
    for (const params of [
      { text: "go" },
      { label: "a" },
      { label: "  ", text: "go" },
      { label: "a", text: "" },
    ]) {
      expect(yield* call({ action: "steer", runId: "run-steer", ...params })).toMatchObject({
        code: "invalid_request",
        message: "steer needs a label and a text.",
      });
    }
    const decode = Schema.decodeUnknownExit(WorkflowScriptInput);
    expect(decode({ action: "steer", label: "x".repeat(121), text: "t" })._tag).toBe("Failure");
    expect(decode({ action: "steer", label: "x", text: "t".repeat(4001) })._tag).toBe("Failure");
    expect(decode({ action: "steer", label: "x".repeat(120), text: "t".repeat(4000) })._tag).toBe(
      "Success",
    );
  }),
);

it.effect("steers a running worker of this thread's script and reports where it landed", () =>
  Effect.gen(function* () {
    const { call, store: getStore } = yield* session({
      get: (runId) =>
        Effect.succeed(
          runId === "child-worker"
            ? ({ run: {}, steps: [{ threadId: "thread:worker" }], references: [] } as never)
            : runRecord(),
        ),
    });
    const store = yield* getStore;
    yield* seedJob(store, "run-steer");
    yield* store.appendCall("run-steer", "worker~1", { label: "Worker", callHash: "h", call: {} });
    yield* store.journalAttempt({
      runId: "run-steer",
      callName: "worker~1",
      payloadJson: "{}",
      payloadHash: "h",
      reservationId: "res-worker",
    });
    yield* store.bindAttemptChild("run-steer", "worker~1", "child-worker");
    expect(
      yield* call({ action: "steer", runId: "run-steer", label: "work", text: " use the cache " }),
    ).toEqual({
      runId: "run-steer",
      status: "steered",
      next: "steered the active turn",
      steer: {
        seq: 1,
        callName: "worker~1",
        attemptIndex: 0,
        childThreadId: "thread:worker",
        targetRunId: "run:mcp-test",
        state: "steered",
        landedRunId: "run:mcp-test",
        message: "steered the active turn",
        error: null,
      },
    });
    expect(yield* store.getSteer("run-steer", 1)).toMatchObject({
      by: "agent",
      text: "use the cache",
      state: "steered",
    });
  }),
);
