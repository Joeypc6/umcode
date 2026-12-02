// @effect-diagnostics nodeBuiltinImport:off -- the wire log is a plain file the agent appends to.
import * as NodeFS from "node:fs";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  MessageId,
  ProviderInstanceId,
  ProviderSessionId,
  RunId,
  ThreadId,
  type OrchestrationV2ProviderThread,
  type ProviderTurnId,
} from "@t3tools/contracts";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/process";
import * as TestClock from "effect/testing/TestClock";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { makeAcpAdapterV2 } from "@t3tools/provider-acp/server/adapter";

import { makeTurnInput } from "../../orchestration-v2/Adapters/AcpAdapterV2.testkit.ts";
import {
  makeAntigravityAcpAdapterFlavor,
  makeAntigravityAdapterV2,
  type AntigravityAdapterV2Options,
} from "../../orchestration-v2/Adapters/AntigravityAdapterV2.ts";
import { makeAntigravityAcpRuntime } from "../../provider/acp/AntigravityAcpSupport.ts";
import { ROOT } from "../../provider/acp/AntigravityChildWork.testkit.ts";
import { antigravitySettleHeldTurn } from "./antigravityHeldTurnOutcome.ts";

const layerSession = Layer.mergeAll(
  NodeServices.layer,
  NodeCrypto.layer,
  IdAllocator.layer,
  McpProviderSessions.layer,
  TestProviderHost.layer().pipe(
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  ),
);

type Event = ProviderAdapter.ProviderAdapterV2Event;
type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];

const COMMAND_ID = "call_wedge_command";
const BUSY = "busy waiting for user input";
const WAKE_MESSAGE = "Child ended its turn with a pending background task wake that never replied.";
const ASKING = {
  WEDGE_ASK_ON_FIRST_PROMPT: "1",
  WEDGE_REJECT_WHILE_ASKING: "1",
  WEDGE_ON_CANCEL: "settle",
} as const;
const COMMAND = { WEDGE_COMMAND_ON_FIRST_PROMPT: "1" } as const;

let harnessCount = 0;

interface HarnessOptions {
  readonly env?: Record<string, string>;
  readonly unguarded?: boolean;
  readonly delegated?: boolean;
  readonly profileDirectory?: string;
  readonly sessionId?: string;
  readonly beforeSettleDecision?: Effect.Effect<void>;
}

function readWire(logPath: string): ReadonlyArray<string> {
  let raw = "";
  try {
    raw = NodeFS.readFileSync(logPath, "utf8");
  } catch {
    return [];
  }
  const labels: Array<string> = [];
  const promptIds = new Map<string, number>();
  const askIds = new Set<string>();
  let prompts = 0;
  for (const line of raw.split("\n")) {
    if (line.trim() === "") continue;
    const entry = JSON.parse(line) as { direction?: string; line?: string; event?: string };
    if (entry.event !== undefined) {
      labels.push(`event:${entry.event}`);
      continue;
    }
    const message = JSON.parse(entry.line ?? "{}") as {
      id?: string | number;
      method?: string;
      result?: { outcome?: { outcome?: string } };
      error?: { message?: string };
    };
    const id = message.id === undefined ? undefined : String(message.id);
    if (entry.direction === "incoming") {
      if (message.method === "session/prompt" && id !== undefined) {
        prompts += 1;
        promptIds.set(id, prompts);
        labels.push(`prompt#${prompts}`);
      } else if (message.method === "session/cancel") {
        labels.push("cancel");
      } else if (id !== undefined && askIds.has(id) && message.result !== undefined) {
        labels.push(`answer:${message.result.outcome?.outcome ?? "unknown"}`);
      }
    } else if (message.method === "session/request_permission" && id !== undefined) {
      askIds.add(id);
      labels.push("ask");
    } else if (id !== undefined && promptIds.has(id)) {
      const ordinal = promptIds.get(id);
      labels.push(
        message.error === undefined
          ? `prompt#${ordinal}:response`
          : `prompt#${ordinal}:error:${message.error.message}`,
      );
    }
  }
  return labels;
}

const makeHarness = Effect.fn("makeHarness")(function* (options: HarnessOptions = {}) {
  const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const crypto = yield* SecureRandom.SecureRandom;
  const agentPath = yield* path.fromFileUrl(
    new URL("./testing/antigravityWedgeAgent.ts", import.meta.url),
  );
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-wedge-" });
  const logPath = path.join(directory, "wire.ndjson");
  harnessCount += 1;
  const sessionId = options.sessionId ?? `wedge-${harnessCount}`;
  const instanceId = ProviderInstanceId.make("antigravity-wedge-test");
  const threadId = ThreadId.make(`thread-${sessionId}`);

  // Every change a test can wait on wakes this queue; waits re-check their condition.
  const changes = yield* Queue.sliding<void>(1);
  const signal = Effect.sync(() => void Queue.offerUnsafe(changes, undefined));
  const watcher = NodeFS.watch(directory, () => Queue.offerUnsafe(changes, undefined));
  yield* Effect.addFinalizer(() => Effect.sync(() => watcher.close()));
  const waitFor = (done: () => boolean): Effect.Effect<void> =>
    Effect.suspend(() =>
      done() ? Effect.void : Queue.take(changes).pipe(Effect.andThen(waitFor(done))),
    );

  const live: { runtime: RuntimeService | undefined } = { runtime: undefined };
  const closures: Array<Deferred.Deferred<void>> = [];
  const scheduled: Array<unknown> = [];
  const settledWithBackgroundWork = { count: 0 };
  const adapterOptions: AntigravityAdapterV2Options = {
    instanceId,
    selfInvocation: yield* resolveSelfInvocation(),
    makeRuntime: (input) =>
      Effect.gen(function* () {
        const runtimeScope = yield* Effect.scope;
        const closed = yield* Deferred.make<void>();
        closures.push(closed);
        yield* Scope.addFinalizer(runtimeScope, Deferred.succeed(closed, undefined));
        const runtime = yield* makeAntigravityAcpRuntime({
          ...input,
          childProcessSpawner,
          spawn: {
            command: process.execPath,
            args: [agentPath],
            cwd: input.cwd,
            env: { ...options.env, WEDGE_LOG: logPath, WEDGE_SESSION_ID: sessionId },
          },
        }).pipe(Effect.provideService(SecureRandom.SecureRandom, crypto));
        live.runtime = runtime;
        return runtime;
      }),
    withProcess: (_stop, task) => task,
    defaultModel: Effect.undefined,
    ...(options.profileDirectory === undefined
      ? {}
      : { profileDirectory: options.profileDirectory }),
  };
  const needsHooks =
    options.unguarded === true ||
    options.beforeSettleDecision !== undefined ||
    options.delegated === true;
  const adapter = needsHooks
    ? yield* makeAcpAdapterV2({
        instanceId,
        flavor: {
          ...makeAntigravityAcpAdapterFlavor({
            ...adapterOptions,
            random: crypto,
            fileSystem,
            path,
            host: yield* ProviderHost.ProviderHost,
          }),
          ...(options.beforeSettleDecision === undefined
            ? {}
            : {
                settleHeldTurn: antigravitySettleHeldTurn(options.profileDirectory, {
                  beforeSettleDecision: options.beforeSettleDecision,
                }),
              }),
        },
        selfInvocation: adapterOptions.selfInvocation,
        testHooks: {
          onDeferredFinalizeScheduled: (debounce) =>
            Effect.sync(() => void scheduled.push(debounce)).pipe(Effect.andThen(signal)),
          afterPromptSettledWithBackgroundWork: () =>
            Effect.sync(() => void (settledWithBackgroundWork.count += 1)).pipe(
              Effect.andThen(signal),
            ),
        },
      })
    : yield* makeAntigravityAdapterV2(adapterOptions);
  const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
    runtimeMode: "full-access",
    interactionMode: "default",
    cwd: process.cwd(),
  });
  const modelSelection = { instanceId, model: "gemini-test-low" } as const;
  const session = yield* adapter.openSession({
    threadId,
    providerSessionId: ProviderSessionId.make(`provider-session-${sessionId}`),
    modelSelection,
    runtimePolicy,
  });
  const seen: Array<Event> = [];
  yield* session.events.pipe(
    Stream.runForEach((event) =>
      Effect.sync(() => void seen.push(event)).pipe(Effect.andThen(signal)),
    ),
    Effect.forkScoped,
  );
  const initialThread: OrchestrationV2ProviderThread = yield* session.ensureThread({
    threadId,
    modelSelection,
    runtimePolicy,
  });
  const now = yield* DateTime.now;
  const providerThread = (): OrchestrationV2ProviderThread => {
    const update = seen.findLast(
      (event) =>
        event.type === "provider_thread.updated" && event.providerThread.id === initialThread.id,
    );
    return update?.type === "provider_thread.updated" ? update.providerThread : initialThread;
  };
  const turnInput = (ordinal: number) => {
    const base = makeTurnInput({
      threadId,
      providerThread: providerThread(),
      instanceId,
      modelSelection,
      runtimePolicy,
      now,
      ordinal,
    });
    return options.delegated === true
      ? {
          ...base,
          appThread: {
            ...base.appThread,
            lineage: {
              parentThreadId: ThreadId.make("thread-parent"),
              relationshipToParent: "subagent" as const,
              rootThreadId: ThreadId.make("thread-parent"),
            },
          },
        }
      : base;
  };
  const wire = () => readWire(logPath);
  const terminals = () => seen.flatMap((event) => (event.type === "turn.terminal" ? [event] : []));
  const providerTurnId = (): ProviderTurnId => {
    const event = seen.findLast((candidate) => candidate.type === "provider_turn.updated");
    if (event?.type !== "provider_turn.updated") throw new Error("no provider turn yet");
    return event.providerTurn.id;
  };
  const settle = Effect.forEach(Array.from({ length: 10 }), () => Effect.yieldNow, {
    discard: true,
  });
  return {
    session,
    live,
    seen,
    wire,
    terminals,
    waitFor,
    closures,
    scheduled,
    settledWithBackgroundWork,
    settle,
    startTurn: (ordinal: number) => session.startTurn(turnInput(ordinal)),
    steer: (ordinal: number) =>
      session.steerTurn({
        threadId,
        runId: RunId.make(`run:steer:${ordinal}`),
        providerThread: providerThread(),
        providerTurnId: providerTurnId(),
        message: {
          messageId: MessageId.make(`message-steer-${ordinal}`),
          text: "steer now",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        },
      }),
    stop: () =>
      session.interruptTurn({ providerThread: providerThread(), providerTurnId: providerTurnId() }),
    waitForQuestion: waitFor(() => seen.some((event) => event.type === "runtime_request.updated")),
    waitForTerminals: (count: number) => waitFor(() => terminals().length >= count),
    waitForWire: (label: string) => waitFor(() => wire().includes(label)),
    releaseOrphan: Effect.suspend(() =>
      live.runtime === undefined
        ? Effect.die("no runtime yet")
        : live.runtime.request("_wedge/release-orphan", {}),
    ),
    commandUpdates: () =>
      seen.filter(
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.nativeItemRef?.nativeId === COMMAND_ID,
      ).length,
    commandStatus: () => {
      const item = seen.findLast(
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.nativeItemRef?.nativeId === COMMAND_ID,
      );
      return item?.type === "turn_item.updated" ? item.turnItem.status : undefined;
    },
  };
});

const indexesIn = (wire: ReadonlyArray<string>, labels: ReadonlyArray<string>) =>
  labels.map((label) => wire.indexOf(label));

const assertInOrder = (indexes: ReadonlyArray<number>) => {
  assert.isTrue(
    indexes.every((index) => index >= 0),
    `all present: ${JSON.stringify(indexes)}`,
  );
  assert.deepEqual(
    indexes,
    indexes.toSorted((left, right) => left - right),
  );
};

const countOf = (wire: ReadonlyArray<string>, label: string) =>
  wire.filter((entry) => entry === label).length;

const withWake = Effect.fn("withWake")(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const profile = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-wedge-profile-" });
  const file = path.join(
    profile,
    "antigravity-acp",
    "brain",
    ROOT,
    ".system_generated",
    "messages",
    "wake.json",
  );
  yield* fileSystem.makeDirectory(path.dirname(file), { recursive: true });
  yield* fileSystem.writeFileString(
    file,
    JSON.stringify({ id: "high-1", priority: "MESSAGE_PRIORITY_HIGH", sender: `${ROOT}/task-1` }),
  );
  return { profile, clear: fileSystem.remove(file, { force: true }) };
});

type Harness = Effect.Success<ReturnType<typeof makeHarness>>;

describe("antigravity hardening", () => {
  describe("G1 steer while a question is open", () => {
    it.effect("declines the steer and sends no second prompt", () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({ env: { WEDGE_ASK_ON_FIRST_PROMPT: "1" } });
        yield* h.startTurn(1);
        yield* h.waitForQuestion;
        const error = yield* h.steer(2).pipe(Effect.flip);
        assert.instanceOf(error, ProviderAdapter.ProviderAdapterSteerDeclinedError);
        assert.equal(h.wire().filter((label) => label.startsWith("prompt#")).length, 1);
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("recovers the orphaned prompt and keeps the process for the next turn", () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({ unguarded: true, env: ASKING });
        yield* h.startTurn(1);
        yield* h.waitForQuestion;
        yield* h.steer(2).pipe(Effect.exit);
        yield* h.waitForTerminals(1);
        const failed = h.terminals()[0];
        assert.equal(failed?.status, "failed");
        assert.equal(failed?.failure?.message, BUSY);
        yield* h.waitForWire("prompt#1:response");

        const wire = h.wire();
        assertInOrder(
          indexesIn(wire, [
            "prompt#1",
            "ask",
            "prompt#2",
            `prompt#2:error:${BUSY}`,
            "cancel",
            "answer:cancelled",
            "prompt#1:response",
          ]),
        );
        assert.equal(countOf(wire, "cancel"), 1);

        yield* h.startTurn(2);
        yield* h.waitForTerminals(2);
        assert.equal(h.terminals()[1]?.status, "completed");
        assert.equal(countOf(h.wire(), "event:spawn"), 1);
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("holds the next turn's prompt until the orphan has answered", () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          unguarded: true,
          env: { ...ASKING, WEDGE_HOLD_ORPHAN: "1" },
        });
        yield* h.startTurn(1);
        yield* h.waitForQuestion;
        yield* h.steer(2).pipe(Effect.exit);
        yield* h.waitForTerminals(1);
        yield* h.waitForWire("answer:cancelled");
        const next = yield* h.startTurn(2).pipe(Effect.forkScoped({ startImmediately: true }));
        yield* h.settle;
        const held = h.wire();
        assert.isFalse(held.includes("prompt#3"), "the next prompt waits while the orphan is open");
        assert.isFalse(held.includes("prompt#1:response"));

        yield* h.releaseOrphan;
        yield* Fiber.join(next);
        yield* h.waitForTerminals(2);
        assert.equal(h.terminals()[1]?.status, "completed");
        const wire = h.wire();
        assertInOrder(indexesIn(wire, ["prompt#1:response", "prompt#3"]));
        assert.equal(countOf(wire, "cancel"), 1);
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("retires an agent that ignores the cancel and starts a fresh one", () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          unguarded: true,
          env: { ...ASKING, WEDGE_ON_CANCEL: "ignore" },
        });
        yield* h.startTurn(1);
        yield* h.waitForQuestion;
        yield* h.steer(2).pipe(Effect.exit);
        yield* h.waitForTerminals(1);
        yield* h.waitForWire("answer:cancelled");
        yield* h.settle;
        yield* TestClock.adjust("15 seconds");
        yield* Deferred.await(h.closures[0]!);

        yield* h.startTurn(2);
        yield* h.waitForTerminals(2);
        assert.equal(h.terminals()[1]?.status, "completed");
        assert.equal(countOf(h.wire(), "event:spawn"), 2);
      }).pipe(Effect.provide(layerSession)),
    );

    // Stop waits on a native-response timer, which only a real clock fires.
    it.live("sends one cancel when Stop is already writing it as the steer is rejected", () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          unguarded: true,
          env: { ...ASKING, WEDGE_HOLD_REJECT_UNTIL_CANCEL: "1", WEDGE_HOLD_ORPHAN: "1" },
        });
        yield* h.startTurn(1);
        yield* h.waitForQuestion;
        const steer = yield* h
          .steer(2)
          .pipe(Effect.exit, Effect.forkScoped({ startImmediately: true }));
        yield* h.waitForWire("prompt#2");
        const stop = yield* h
          .stop()
          .pipe(Effect.exit, Effect.forkScoped({ startImmediately: true }));
        yield* h.waitForWire(`prompt#2:error:${BUSY}`);
        assert.isFalse(h.wire().includes("prompt#1:response"), "the orphan is still open");

        yield* h.releaseOrphan;
        const stopExit = yield* Fiber.join(stop);
        assert.isTrue(Exit.isSuccess(stopExit), "Stop succeeds once the orphan recovers");
        yield* Fiber.join(steer);
        yield* h.waitForWire("prompt#1:response");
        assert.equal(countOf(h.wire(), "cancel"), 1);
        yield* h.waitForTerminals(1);

        yield* h.startTurn(2);
        yield* h.waitForTerminals(2);
        assert.equal(h.terminals()[1]?.status, "completed");
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("does not send a queued next turn if the user stops it during orphan recovery", () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          unguarded: true,
          env: { ...ASKING, WEDGE_HOLD_ORPHAN: "1" },
        });
        yield* h.startTurn(1);
        yield* h.waitForQuestion;
        yield* h.steer(2).pipe(Effect.exit);
        yield* h.waitForTerminals(1);
        yield* h.waitForWire("answer:cancelled");

        const queued = yield* h.startTurn(2).pipe(Effect.forkScoped({ startImmediately: true }));
        yield* h.settle;
        assert.isFalse(h.wire().includes("prompt#3"));

        const stop = yield* h
          .stop()
          .pipe(Effect.exit, Effect.forkScoped({ startImmediately: true }));
        yield* h.settle;
        yield* h.releaseOrphan;
        assert.isTrue(Exit.isSuccess(yield* Fiber.join(stop)));
        yield* Fiber.join(queued);
        yield* h.waitForTerminals(2);
        assert.equal(h.terminals()[1]?.status, "interrupted");
        assert.isFalse(
          h.wire().includes("prompt#3"),
          "stopped turn never dispatches after recovery",
        );

        yield* h.startTurn(3);
        yield* h.waitForTerminals(3);
        assert.equal(h.terminals()[2]?.status, "completed");
      }).pipe(Effect.provide(layerSession)),
    );
  });

  describe("G2 delegated child with a held turn", () => {
    const holdThroughCommandExpiry = Effect.fn("holdThroughCommandExpiry")(function* (h: Harness) {
      yield* h.startTurn(1);
      yield* h.waitFor(() => h.settledWithBackgroundWork.count >= 1);
      yield* h.settle;
      yield* TestClock.adjust("20 minutes");
      yield* TestClock.adjust("11 minutes");
    });

    it.effect.each([
      { name: "with a profile directory", profile: true },
      { name: "without a profile directory", profile: false },
    ])("fails a delegated child whose command hold expires $name", ({ profile }) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const profileDirectory = profile
          ? yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-wedge-profile-" })
          : undefined;
        const h = yield* makeHarness({
          env: COMMAND,
          delegated: true,
          ...(profileDirectory === undefined ? {} : { profileDirectory }),
        });
        yield* holdThroughCommandExpiry(h);
        yield* h.waitForTerminals(1);
        const terminal = h.terminals()[0];
        assert.equal(terminal?.status, "failed");
        assert.equal(
          terminal?.failure?.message,
          `Child ended its turn with a background task still running: ${COMMAND_ID}`,
        );
        assert.equal(h.commandStatus(), "failed");
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("completes a thread that is not a delegated child, as upstream does", () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({ env: COMMAND, unguarded: true });
        yield* holdThroughCommandExpiry(h);
        yield* h.waitForTerminals(1);
        assert.equal(h.terminals()[0]?.status, "completed");
        assert.isNull(h.terminals()[0]?.failure);
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect.each([
      { name: "fails a delegated child whose wake never replied", wakePending: true },
      { name: "completes when the wake has been answered by then", wakePending: false },
    ])("$name once the open reply goes quiet", ({ wakePending }) =>
      Effect.gen(function* () {
        const { profile, clear } = yield* withWake();
        const h = yield* makeHarness({
          delegated: true,
          profileDirectory: profile,
          sessionId: ROOT,
        });
        yield* h.startTurn(1);
        yield* h.waitFor(() => h.scheduled.length >= 1);
        yield* h.settle;
        if (!wakePending) yield* clear;
        yield* TestClock.adjust("2 minutes");
        yield* h.waitForTerminals(1);
        const terminal = h.terminals()[0];
        if (wakePending) {
          assert.equal(terminal?.status, "failed");
          assert.equal(terminal?.failure?.message, WAKE_MESSAGE);
        } else {
          assert.equal(terminal?.status, "completed");
        }
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("leaves a revived open reply running when the hook was parked as it expired", () =>
      Effect.gen(function* () {
        const { profile, clear } = yield* withWake();
        const reached = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const h = yield* makeHarness({
          delegated: true,
          profileDirectory: profile,
          sessionId: ROOT,
          beforeSettleDecision: Deferred.succeed(reached, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
          ),
        });
        yield* h.startTurn(1);
        yield* h.waitFor(() => h.scheduled.length >= 1);
        yield* h.settle;
        yield* TestClock.adjust("2 minutes");
        yield* Deferred.await(reached);

        yield* h.steer(2);
        yield* h.waitFor(() => h.scheduled.length >= 2);
        yield* Deferred.succeed(release, undefined);
        yield* h.settle;
        assert.lengthOf(h.terminals(), 0);

        yield* clear;
        yield* TestClock.adjust("2 minutes");
        yield* h.waitForTerminals(1);
        assert.equal(h.terminals()[0]?.status, "completed");
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("leaves a finished command alone when the hook was parked as the hold expired", () =>
      Effect.gen(function* () {
        const reached = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const h = yield* makeHarness({
          env: COMMAND,
          delegated: true,
          beforeSettleDecision: Deferred.succeed(reached, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
          ),
        });
        yield* holdThroughCommandExpiry(h);
        yield* Deferred.await(reached);

        const runtime = h.live.runtime;
        assert.isDefined(runtime);
        yield* runtime!.request("_wedge/complete-command", {});
        yield* h.waitFor(() => h.commandStatus() === "completed");
        yield* h.waitFor(() => h.scheduled.length >= 1);
        yield* h.settle;
        yield* Deferred.succeed(release, undefined);
        yield* h.settle;
        assert.equal(h.commandStatus(), "completed");
        assert.lengthOf(h.terminals(), 0);

        yield* TestClock.adjust("2 minutes");
        yield* h.waitForTerminals(1);
        assert.equal(h.terminals()[0]?.status, "completed");
      }).pipe(Effect.provide(layerSession)),
    );

    it.effect("does not fail a command that kept making progress while the hook was parked", () =>
      Effect.gen(function* () {
        const reached = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const h = yield* makeHarness({
          env: COMMAND,
          delegated: true,
          beforeSettleDecision: Deferred.succeed(reached, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
          ),
        });
        yield* holdThroughCommandExpiry(h);
        yield* Deferred.await(reached);

        const runtime = h.live.runtime;
        assert.isDefined(runtime);
        const before = h.commandUpdates();
        yield* runtime!.request("_wedge/progress", {});
        yield* h.waitFor(() => h.commandUpdates() > before);
        yield* Deferred.succeed(release, undefined);
        yield* h.settle;
        assert.equal(h.commandStatus(), "running");
        assert.lengthOf(h.terminals(), 0);

        yield* TestClock.adjust("31 minutes");
        yield* h.waitForTerminals(1);
        assert.equal(h.terminals()[0]?.status, "failed");
        assert.equal(h.commandStatus(), "failed");
      }).pipe(Effect.provide(layerSession)),
    );
  });
});
