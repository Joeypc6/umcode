// oxlint-disable t3code/prefer-effect-fn -- the kit builds test doubles.

// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { type ThreadId } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import type * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import WorkflowsMigration from "../../persistence/Migrations/110_Workflows.ts";
import WorkflowSkippedRunsMigration from "../../persistence/Migrations/113_WorkflowSkippedRuns.ts";
import WorkflowRunTagsMigration from "../../persistence/Migrations/115_WorkflowRunTags.ts";
import WorkflowMailSenderMigration from "../../persistence/Migrations/117_WorkflowMailSender.ts";
import WorkflowPoolsMigration from "../../persistence/Migrations/118_WorkflowPools.ts";
import WorkflowRunSubjectMigration from "../../persistence/Migrations/119_WorkflowRunSubject.ts";
import WorkflowOpenedRunReceiptsMigration from "../../persistence/Migrations/122_WorkflowOpenedRunReceipts.ts";
import WorkflowRunTagIndexMigration from "../../persistence/Migrations/123_WorkflowRunTagIndex.ts";
import {
  type AgentResult,
  WorkflowAgentError,
  WorkflowAgents,
} from "../../workflows/WorkflowAgents.ts";
import * as WorkflowEngine from "../../workflows/WorkflowEngine.ts";
import { unavailable, WorkflowForge } from "../../workflows/WorkflowForge.ts";
import * as WorkflowRuntime from "../../workflows/WorkflowRuntime.ts";
import type { WorkflowDefinition } from "../../workflows/workflow.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { WorkflowInputError, WorkflowRunNotFoundError } from "../../workflows/Workflows.ts";
import * as WorkflowStore from "../../workflows/WorkflowStore.ts";
import { kickDrivers, whileAdmitting } from "./driver.ts";
import { hostedWith } from "./host.ts";
import { jsonText } from "./names.ts";
import * as Store from "./store.ts";
import {
  HOST_AGENT,
  HOST_AGENT_VERSION,
  HOST_SCRIPT,
  HOST_SCRIPT_VERSION,
  type ModelRef,
  type ScriptPayload,
} from "./wire.ts";

export type StartInput = Parameters<WorkflowAgents["Service"]["start"]>[0];

const DEFAULT_REPLY = "PONG";

const fakeAgents = () => {
  const inputs = new Map<string, StartInput>();
  const turns = new Map<string, { readonly threadId: string; readonly turnId: string }>();
  const holds = new Map<string, Deferred.Deferred<AgentResult>>();
  const answers = new Map<string, Partial<AgentResult>>();
  const starts: Array<StartInput> = [];
  const interrupted: Array<{ readonly threadId: string; readonly turnId?: string | undefined }> =
    [];
  const failing = new Set<string>();
  let threads = 0;
  const complete = (result: Partial<AgentResult>): AgentResult => ({
    ending: "completed",
    detail: "",
    reply: DEFAULT_REPLY,
    ...result,
  });
  return {
    service: WorkflowAgents.of({
      start: (input) =>
        Effect.gen(function* () {
          if (failing.has(input.prompt)) {
            return yield* new WorkflowAgentError({ reason: "No project is registered there." });
          }
          const known = turns.get(input.key);
          if (known !== undefined) return known;
          starts.push(input);
          inputs.set(input.key, input);
          const turn = { threadId: `thread-${++threads}`, turnId: input.key };
          turns.set(input.key, turn);
          return turn;
        }),
      result: (turn) =>
        Effect.gen(function* () {
          const input = inputs.get(turn.turnId);
          const prompt = input?.prompt ?? "";
          const held = holds.get(prompt);
          if (held !== undefined) return yield* Deferred.await(held);
          const picked = answers.get(prompt);
          const base = complete(picked ?? {});
          if (input?.outputSchema !== undefined && picked?.output === undefined) {
            return { ...base, output: { answer: DEFAULT_REPLY } };
          }
          return base;
        }),
      interrupt: (thread) =>
        Effect.sync(() => {
          interrupted.push(thread);
          return "stopped" as const;
        }),
    }),
    starts,
    interrupted,
    promptOfThread: (threadId: string) => {
      const key = [...turns].find(([, turn]) => turn.threadId === threadId)?.[0];
      return key === undefined ? undefined : inputs.get(key)?.prompt;
    },
    countFor: (prompt: string) => starts.filter((input) => input.prompt === prompt).length,
    hold: (prompt: string) => {
      const gate = Deferred.makeUnsafe<AgentResult>();
      holds.set(prompt, gate);
      return {
        release: (result: Partial<AgentResult> = {}) =>
          Deferred.succeed(gate, complete(result)).pipe(Effect.asVoid),
      };
    },
    answer: (prompt: string, result: Partial<AgentResult>) => {
      answers.set(prompt, result);
    },
    unstartable: (prompt: string) => {
      failing.add(prompt);
    },
  };
};

export type FakeAgents = ReturnType<typeof fakeAgents>;

export type SendMode =
  | "accept"
  | "held"
  | "archived"
  | "gone"
  | "fail"
  | "commit-then-throw"
  | "shell-null";

export interface SentMessage {
  readonly commandId: string;
  readonly messageId: string;
  readonly text: string;
  readonly mode: string;
}

export const fakeThreads = (threadId: string) => {
  const state = {
    mode: "accept" as SendMode,
    archived: false,
    deleted: false,
    failReceiptRead: false,
    afterCommit: () => {},
    childModel: undefined as { instanceId: string; model: string } | undefined,
    turnsFor: ((_id: string) => undefined) as (id: string) => ReadonlyArray<unknown> | undefined,
    onSend: Effect.void as Effect.Effect<void>,
  };
  const sent: Array<SentMessage> = [];
  const receipts = new Set<string>();
  const rejected = new Set<string>();
  const attempts: Array<string> = [];
  const turns = new Map<string, ReadonlyArray<unknown>>();
  const failure = (tag: string) => ({ _tag: tag, message: tag, threadId });
  const layer = Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadShell: (id) =>
      Effect.succeed(
        state.mode === "shell-null" || state.deleted
          ? null
          : {
              ...liveThreadShell(id as ThreadId),
              ...(state.childModel === undefined || id === threadId
                ? {}
                : { modelSelection: state.childModel }),
              archivedAt: state.archived ? "2026-01-01T00:00:00.000Z" : null,
            },
      ) as never,
    hasReceipt: (commandId) =>
      state.failReceiptRead
        ? Effect.fail(failure("OrchestratorProjectionError") as never)
        : Effect.succeed(receipts.has(commandId) || rejected.has(commandId)),
    getThreadRecords: (id, _fields, filter) =>
      Effect.succeed({
        messages: sent
          .filter((message) => filter?.messageIds?.includes(message.messageId as never) ?? true)
          .map((message) => ({ id: message.messageId })),
        providerTurns: turns.get(id) ?? state.turnsFor(id) ?? [],
      }) as never,
    sendToThread: (input) =>
      Effect.gen(function* () {
        attempts.push(input.commandId);
        yield* state.onSend;
        if (state.archived)
          return yield* Effect.fail(failure("ThreadManagementThreadArchivedError") as never);
        if (state.deleted)
          return yield* Effect.fail(failure("ThreadManagementThreadNotFoundError") as never);
        if (state.mode === "gone")
          return yield* Effect.fail(failure("ThreadManagementThreadNotFoundError") as never);
        if (state.mode === "fail")
          return yield* Effect.fail(failure("ThreadManagementWorktreeRestoreError") as never);
        if (!receipts.has(input.commandId)) {
          receipts.add(input.commandId);
          sent.push({
            commandId: input.commandId,
            messageId: input.messageId,
            text: input.text,
            mode: input.mode,
          });
        }
        if (state.mode === "commit-then-throw") {
          state.mode = "accept";
          state.afterCommit();
          return yield* Effect.fail(failure("ThreadManagementDurableRunProjectionError") as never);
        }
        return { delivery: state.mode === "held" ? "queued" : "started" } as never;
      }),
  });
  const accept = (commandId: string, messageId: string) => {
    receipts.add(commandId);
    sent.push({ commandId, messageId, text: "", mode: "queue" });
  };
  return { layer, state, sent, receipts, rejected, attempts, accept, turns };
};

export type FakeThreads = ReturnType<typeof fakeThreads>;

export interface Faults {
  failSignal: number;
  holdAgentStart: Deferred.Deferred<void> | undefined;
  dieSetChild: boolean;
  dieEventsOnce: boolean;
  failAgentStart: number;
  dieAppendSettle: boolean;
  failCallReads: number;
  failNotice: number;
  failAgentReads: number;
  dropStepThreads: boolean;
}

export interface KitOptions {
  readonly threadId?: string;
  readonly crashOnce?: ReadonlyArray<string>;
}

const databaseMigrations = Effect.andThen(WorkflowsMigration, WorkflowSkippedRunsMigration).pipe(
  Effect.andThen(WorkflowRunTagsMigration),
  Effect.andThen(WorkflowMailSenderMigration),
  Effect.andThen(WorkflowPoolsMigration),
  Effect.andThen(WorkflowRunSubjectMigration),
  Effect.andThen(WorkflowOpenedRunReceiptsMigration),
  Effect.andThen(WorkflowRunTagIndexMigration),
);

export const makeKit = Effect.fn("forkWorkflows.kit")(function* (options: KitOptions = {}) {
  let submitted = 0;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-workflows-" });
  const directory = path.join(home, "workflows");
  yield* fileSystem.makeDirectory(directory);
  const forkFile = path.join(home, "fork", "workflows.sqlite");
  yield* fileSystem.makeDirectory(path.join(home, "fork"));
  const database = NodeSqliteClient.layer({ filename: path.join(home, "state.sqlite") });
  yield* Effect.provide(databaseMigrations, database);
  const threadId = options.threadId ?? "thread-caller";
  const agents = fakeAgents();
  const threads = fakeThreads(threadId);
  const usage = new Map<string, ReadonlyArray<unknown>>();
  threads.state.turnsFor = (id) => {
    const prompt = agents.promptOfThread(id);
    return prompt === undefined ? undefined : usage.get(prompt);
  };
  const crashes = new Set(options.crashOnce ?? []);
  const crashingStore = Layer.effect(
    WorkflowStore.WorkflowStore,
    Effect.map(WorkflowStore.make, (real) =>
      WorkflowStore.WorkflowStore.of({
        ...real,
        runStarted: (run) =>
          crashes.delete(run.workflow)
            ? Effect.andThen(real.runStarted(run), Effect.die("crash after the run row"))
            : real.runStarted(run),
      }),
    ),
  );
  const faults: Faults = {
    failSignal: 0,
    holdAgentStart: undefined,
    dieSetChild: false,
    dieEventsOnce: false,
    failAgentStart: 0,
    dieAppendSettle: false,
    failCallReads: 0,
    failNotice: 0,
    failAgentReads: 0,
    dropStepThreads: false,
  };
  const defaults = { model: { instanceId: "codex", model: "gpt-5" } as ModelRef | undefined };
  const faulty = Layer.effect(
    Workflows.Workflows,
    Effect.map(Effect.service(Workflows.Workflows), (service) =>
      Workflows.Workflows.of({
        ...service,
        signal: (...input) => {
          if (faults.failSignal > 0) {
            faults.failSignal -= 1;
            return Effect.fail(new WorkflowInputError({ problem: "injected signal failure" }));
          }
          return service.signal(...input);
        },
        get: (runId) =>
          service.get(runId).pipe(
            Effect.flatMap((detail) => {
              if (detail.run.workflow === HOST_AGENT && faults.dropStepThreads) {
                return Effect.succeed({
                  ...detail,
                  steps: detail.steps.map((step) => ({ ...step, threadId: null })),
                });
              }
              if (detail.run.workflow !== HOST_AGENT || faults.failAgentReads <= 0) {
                return Effect.succeed(detail);
              }
              faults.failAgentReads -= 1;
              return Effect.fail(new WorkflowRunNotFoundError({ runId }));
            }),
          ),
        start: (name, input, startOptions) => {
          if (name === HOST_AGENT && faults.failAgentStart > 0) {
            faults.failAgentStart -= 1;
            return Effect.fail(new WorkflowInputError({ problem: "injected agent start refusal" }));
          }
          const latch = faults.holdAgentStart;
          return name === HOST_AGENT && latch !== undefined
            ? Deferred.await(latch).pipe(Effect.andThen(service.start(name, input, startOptions)))
            : service.start(name, input, startOptions);
        },
      }),
    ),
  );
  const engineFactory = (definitions: ReadonlyArray<WorkflowDefinition>) =>
    faulty.pipe(
      Layer.provide(
        WorkflowEngine.layer(definitions, crashingStore).pipe(
          Layer.provide(Layer.succeed(WorkflowAgents, agents.service)),
          Layer.provide(Layer.succeed(WorkflowForge, unavailable)),
          Layer.provide(database),
          Layer.provide(NodeCrypto.layer),
        ),
      ),
    );
  const forkStore = Store.layerFile(forkFile);
  const faultyStore = Layer.effect(
    Store.WorkflowsJobStore,
    Effect.map(Effect.service(Store.WorkflowsJobStore), (store) =>
      Store.WorkflowsJobStore.of({
        ...store,
        call: (...input) =>
          faults.failCallReads > 0
            ? Effect.fail(new Store.WorkflowsStoreError({ message: "injected call read failure" }))
            : store.call(...input),
        setChild: (...input) =>
          faults.dieSetChild ? Effect.die("injected setChild crash") : store.setChild(...input),
        appendSettle: (...input) => {
          if (!faults.dieAppendSettle) return store.appendSettle(...input);
          faults.dieAppendSettle = false;
          return Effect.die("injected appendSettle crash");
        },
        settleCharged: (...input) => {
          if (!faults.dieAppendSettle) return store.settleCharged(...input);
          faults.dieAppendSettle = false;
          return Effect.die("injected settleCharged crash");
        },
        notice: (...input) => {
          if (faults.failNotice <= 0) return store.notice(...input);
          faults.failNotice -= 1;
          return Effect.fail(new Store.WorkflowsStoreError({ message: "injected notice failure" }));
        },
        events: (runId) => {
          if (!faults.dieEventsOnce) return store.events(runId);
          faults.dieEventsOnce = false;
          return Effect.die("injected events crash");
        },
      }),
    ),
  ).pipe(Layer.provide(forkStore), Layer.orDie);
  const sql = <A, E, R>(body: Effect.Effect<A, E, R>) =>
    Effect.provide(body, NodeSqliteClient.layer({ filename: forkFile }));
  const made = hostedWith(
    WorkflowRuntime.make,
    faultyStore,
    Effect.succeed((_project: string) => Effect.sync(() => defaults.model)),
  )(Effect.succeed(engineFactory), directory, Effect.succeed(true));
  const runtime = Layer.effectContext(made).pipe(Layer.provide(threads.layer));
  const inspect = <A, E>(
    body: (store: Store.WorkflowsJobStore["Service"]) => Effect.Effect<A, E>,
  ) =>
    Effect.gen(function* () {
      const store = yield* Store.WorkflowsJobStore;
      return yield* body(store);
    }).pipe(Effect.provide(forkStore));
  const submit = (
    script: string,
    over: Partial<ScriptPayload> = {},
  ): Effect.Effect<
    { readonly runId: string; readonly startKey: string },
    never,
    Workflows.Workflows
  > =>
    Effect.gen(function* () {
      const workflows = yield* Workflows.Workflows;
      const startKey = `script:${++submitted}`;
      const payload: ScriptPayload = {
        startKey,
        callerThreadId: threadId,
        projectId: "project:mcp-test",
        script,
        args: null,
        meta: { name: "script" },
        runtimeMode: "full-access",
        interactionMode: "default",
        ...over,
      };
      const runId = yield* whileAdmitting(
        startKey,
        threadId,
        Effect.gen(function* () {
          yield* inspect((store) =>
            store.admit({
              startKey,
              hostVersion: HOST_SCRIPT_VERSION,
              callerThreadId: payload.callerThreadId,
              projectId: payload.projectId,
              payloadJson: jsonText(payload),
            }),
          );
          const started = yield* workflows.start(HOST_SCRIPT, payload, {
            idempotencyKey: startKey,
            version: HOST_SCRIPT_VERSION,
          });
          yield* inspect((store) => store.started(startKey, started.runId));
          return started.runId;
        }).pipe(Effect.orDie),
      );
      yield* kickDrivers(startKey);
      return { runId, startKey };
    });
  const seedRuns = (count: number) =>
    Effect.gen(function* () {
      const store = yield* WorkflowStore.WorkflowStore;
      for (let index = 0; index < count; index++) {
        const runId = `seed-${index}`;
        yield* store.runStarted({
          runId,
          workflow: HOST_AGENT,
          version: 1,
          engineTag: `${HOST_AGENT}@1`,
          idempotencyKey: runId,
          input: {},
        });
        yield* store.runEnded(runId, "stopped", "seed", null);
      }
    }).pipe(Effect.provide(WorkflowStore.layer.pipe(Layer.provide(database))));
  const seedChildUnderKey = (scriptRunId: string, callName: string, input: Schema.Json) =>
    Effect.gen(function* () {
      const store = yield* WorkflowStore.WorkflowStore;
      const idempotencyKey = `${scriptRunId}/${callName}`;
      const runId = `cut-off-${scriptRunId}`;
      yield* store.runStarted({
        runId,
        workflow: HOST_AGENT,
        version: HOST_AGENT_VERSION,
        engineTag: `${HOST_AGENT}@${HOST_AGENT_VERSION}`,
        idempotencyKey,
        input,
        parent: { runId: scriptRunId, wait: "agents" },
      });
      return (yield* store.runByKey(HOST_AGENT, idempotencyKey))?.run_id ?? runId;
    }).pipe(Effect.provide(WorkflowStore.layer.pipe(Layer.provide(database))));
  return {
    defaults,
    usage,
    seedRuns,
    seedChildUnderKey,
    crashes,
    faults,
    sql,
    home,
    directory,
    forkFile,
    agents,
    threads,
    runtime,
    inspect,
    submit,
    engineFactory,
  };
});

export type Kit = Effect.Success<ReturnType<typeof makeKit>>;

export type KitServices = FileSystem.FileSystem | Path.Path | Scope.Scope;
