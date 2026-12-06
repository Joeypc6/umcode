// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it, vi } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { WorkflowDefinitions } from "../../workflows/WorkflowRuntime.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { lowerBarrier, raiseBarrier } from "../orchestration/barrier.ts";
import {
  awaitAdmissionsDrained,
  kickDrivers,
  needsPerson,
  realmHooks,
  resumeScriptRun,
  turnsUsage,
  whileAdmitting,
} from "./driver.ts";
import { reservedNotes } from "./host.ts";
import { doneWait, hashOf, jsonText } from "./names.ts";
import {
  capacityFreed,
  installScriptHooks,
  type ScriptHooks,
  type ScriptRouteRequest,
} from "./scriptHooks.ts";
import * as Schemas from "./schema.ts";
import * as Store from "./store.ts";
import { fakeThreads, type FakeThreads, makeKit, type Kit, type SendMode } from "./testkit.ts";
import { makeWakeNotifier } from "./wake.ts";
import { HOST_AGENT, HOST_SCRIPT, ScriptAdmission, type AgentCall } from "./wire.ts";

const serve = <A, E>(
  kit: Kit,
  body: Effect.Effect<A, E, Workflows.Workflows | WorkflowDefinitions>,
) =>
  Effect.provide(body, kit.runtime).pipe(
    Effect.scoped,
    Effect.raceFirst(Effect.forever(TestClock.adjust("1 second"))),
  );

const real = (millis: number) => TestClock.withLive(Effect.sleep(millis));

const until = (condition: () => boolean | Promise<boolean>) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 1500; attempt++) {
      if (yield* Effect.promise(async () => condition())) return;
      yield* real(20);
    }
    return yield* Effect.die("condition never held");
  });

const ended = (run: { readonly endedAt: string | null }) => run.endedAt !== null;

const untilJob = (kit: Kit, key: string, condition: (job: Store.JobRow | null) => boolean) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 1500; attempt++) {
      if (condition(yield* jobOf(kit, key))) return;
      yield* real(20);
    }
    return yield* Effect.die("job condition never held");
  });

const untilWake = (kit: Kit, runId: string, condition: (wake: Store.WakeRow | null) => boolean) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 1500; attempt++) {
      if (condition(yield* wakeRow(kit, runId))) return;
      yield* real(20);
    }
    return yield* Effect.die("wake condition never held");
  });

const finished = (runId: string) =>
  Effect.flatMap(Effect.service(Workflows.Workflows), (workflows) =>
    workflows.waitFor(runId, ended),
  );

const probeRealms = Effect.acquireRelease(
  Effect.sync(() => {
    const original = realmHooks.open;
    const live = new Set<unknown>();
    const seen = { opened: 0 };
    realmHooks.open = (input) => {
      seen.opened += 1;
      const session = original(input);
      live.add(session);
      return {
        send: session.send,
        terminate: async () => {
          live.delete(session);
          await session.terminate();
        },
      };
    };
    return { live, seen, original };
  }),
  (probe) =>
    Effect.sync(() => {
      realmHooks.open = probe.original;
    }),
);

const setup = (options?: Parameters<typeof makeKit>[0]) =>
  Effect.gen(function* () {
    const kit = yield* makeKit(options);
    const probe = yield* probeRealms;
    return { kit, probe };
  });

const wakeRow = (kit: Kit, runId: string) =>
  kit.inspect((store) => store.wake(`fork-wf:${runId}:end`)).pipe(Effect.orDie);

const jobOf = (kit: Kit, startKey: string) =>
  kit.inspect((store) => store.job(startKey)).pipe(Effect.orDie);

const definition = (name: string, version = 1) =>
  `T3.workflow(${JSON.stringify(name)}, { version: ${version}, payload: Schema.Struct({}), returns: Schema.String }, () => Effect.succeed(${JSON.stringify(name)}));\n`;

const waiting = (name: string) =>
  `T3.workflow(${JSON.stringify(name)}, { version: 1, payload: Schema.Struct({}), returns: Schema.String }, () => Effect.map(T3.wait("go", { returns: Schema.String }), (said) => Option.getOrElse(said, () => "none")));\n`;

const ok = Effect.provide(NodeServices.layer);

it.effect("runs one agent() as a child run and wakes the caller once, after the run ended", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const { runId } = yield* kit.submit(`return await agent("say PONG", { label: "ping" });`);
        const done = yield* finished(runId);
        expect(done).toMatchObject({ status: "completed", result: "PONG" });
        yield* until(() => kit.threads.sent.length > 0);
        expect(kit.threads.sent).toHaveLength(1);
        expect(kit.threads.sent[0]?.text).toContain("(run " + runId + ") completed.");
        expect(kit.threads.sent[0]?.text).toContain('Result: "PONG"');
        expect(kit.threads.sent[0]?.mode).toBe("queue");
        const children = yield* workflows.list({ tag: `script:${runId}` });
        expect(children).toHaveLength(1);
        expect(children[0]).toMatchObject({
          workflow: HOST_AGENT,
          version: 1,
          parentRunId: runId,
        });
        const started = kit.agents.starts[0];
        expect(started?.key.startsWith(children[0]!.runId)).toBe(true);
        expect(started?.prompt).toBe("say PONG");
        const wake = yield* wakeRow(kit, runId);
        expect(wake).toMatchObject({ state: "sent", delivery: "started" });
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("keeps one agent turn and one wake across a server restart mid-agent", () =>
  Effect.gen(function* () {
    const { kit, probe } = yield* setup();
    const gate = kit.agents.hold("work");
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(`return await agent("work", { label: "w" });`);
        yield* until(() => kit.agents.countFor("work") === 1);
        return submitted;
      }),
    );
    expect(probe.live.size).toBe(0);
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* gate.release({ reply: "finished work" });
        const done = yield* finished(first.runId);
        expect(done).toMatchObject({ status: "completed", result: "finished work" });
        yield* until(() => kit.threads.sent.length > 0);
      }),
    );
    expect(kit.agents.countFor("work")).toBe(1);
    expect(kit.threads.sent).toHaveLength(1);
    expect(probe.seen.opened).toBe(2);
  }).pipe(ok, Effect.scoped),
);

it.effect("takes a user save while a script runs, leaving no worker behind", () =>
  Effect.gen(function* () {
    const { kit, probe } = yield* setup();
    const gate = kit.agents.hold("work");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const definitions = yield* WorkflowDefinitions;
        const { runId } = yield* kit.submit(`return await agent("work");`);
        yield* until(() => kit.agents.countFor("work") === 1);
        expect(probe.live.size).toBe(1);
        const saved = yield* definitions.save("report.ts", definition("report"));
        expect(saved).toMatchObject({ changed: true, problems: [] });
        yield* until(() => probe.seen.opened === 2);
        yield* until(() => probe.live.size === 1);
        yield* gate.release({ reply: "after reload" });
        expect(yield* finished(runId)).toMatchObject({
          status: "completed",
          result: "after reload",
        });
        yield* until(() => kit.threads.sent.length === 1);
        yield* until(() => probe.live.size === 0);
      }),
    );
    expect(kit.agents.countFor("work")).toBe(1);
    expect(kit.threads.sent).toHaveLength(1);
  }).pipe(ok, Effect.scoped),
);

it.effect("starts a job that was admitted and never reached upstream", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* kit
      .inspect((store) =>
        store.admit({
          startKey: "script:orphan",
          hostVersion: 1,
          callerThreadId: "thread-caller",
          projectId: "project:mcp-test",
          payloadJson: jsonText({
            startKey: "script:orphan",
            callerThreadId: "thread-caller",
            projectId: "project:mcp-test",
            script: "return 41 + 1;",
            args: null,
            meta: { name: "script" },
            runtimeMode: "full-access",
            interactionMode: "default",
          }),
        }),
      )
      .pipe(Effect.orDie);
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* untilJob(kit, "script:orphan", (job) => job?.state === "ended");
        yield* until(() => kit.threads.sent.length === 1);
      }),
    );
    const job = yield* jobOf(kit, "script:orphan");
    expect(job).toMatchObject({ state: "ended", outcome: "completed" });
    expect(kit.threads.sent[0]?.text).toContain("Result: 42");
  }).pipe(ok, Effect.scoped),
);

it.effect("re-executes an upstream row whose start was cut off after the row was written", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup({ crashOnce: ["umcode-script"] });
    const key = "script:cut-off";
    const payload = {
      startKey: key,
      callerThreadId: "thread-caller",
      projectId: "project:mcp-test",
      script: "return 'back';",
      args: null,
      meta: { name: "script" },
      runtimeMode: "full-access",
      interactionMode: "default",
    };
    yield* kit
      .inspect((store) =>
        store.admit({
          startKey: key,
          hostVersion: 1,
          callerThreadId: "thread-caller",
          projectId: "project:mcp-test",
          payloadJson: jsonText(payload),
        }),
      )
      .pipe(Effect.orDie);
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* untilJob(kit, key, (job) => job?.state === "ended");
        yield* until(() => kit.threads.sent.length === 1);
      }),
    );
    expect(kit.crashes.size).toBe(0);
    expect(yield* jobOf(kit, key)).toMatchObject({ outcome: "completed" });
    expect(kit.threads.sent).toHaveLength(1);
  }).pipe(ok, Effect.scoped),
);

it.effect("re-starts a child whose id was never recorded, from the replayed call", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return await agent("x");`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "PONG" });
        yield* until(() => kit.threads.sent.length === 1);
      }),
    );
    expect(kit.agents.countFor("x")).toBe(1);
    expect(kit.threads.sent).toHaveLength(1);
  }).pipe(ok, Effect.scoped),
);

it.effect("finds an open job after more than 500 newer agent runs", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const gate = kit.agents.hold("work");
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(`return await agent("work");`);
        yield* until(() => kit.agents.countFor("work") === 1);
        return submitted;
      }),
    );
    yield* kit.seedRuns(600);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        expect((yield* workflows.list()).some((run) => run.runId === first.runId)).toBe(false);
        yield* gate.release({ reply: "late" });
        expect(yield* finished(first.runId)).toMatchObject({
          status: "completed",
          result: "late",
        });
        yield* until(() => kit.threads.sent.length === 1);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

const RACE = `
  const a = agent("A", { label: "a" }).then(() => "A");
  const b = agent("B", { label: "b" }).then(() => "B");
  const winner = await Promise.race([a, b]);
  return await agent("follow " + winner, { label: "follow" });
`;

it.effect("replays a race in the recorded order, not the order the fake would give now", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const holdA = kit.agents.hold("A");
    const holdB = kit.agents.hold("B");
    const holdFollow = kit.agents.hold("follow B");
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(RACE);
        yield* until(() => kit.agents.countFor("A") === 1 && kit.agents.countFor("B") === 1);
        yield* holdB.release({ reply: "b" });
        yield* until(() => kit.agents.countFor("follow B") === 1);
        return submitted;
      }),
    );
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* holdA.release({ reply: "a" });
        yield* holdFollow.release({ reply: "followed" });
        expect(yield* finished(first.runId)).toMatchObject({
          status: "completed",
          result: "followed",
        });
      }),
    );
    expect(kit.agents.countFor("follow B")).toBe(1);
    expect(kit.agents.countFor("follow A")).toBe(0);
  }).pipe(ok, Effect.scoped),
);

it.effect("stops a script that changes its calls on replay, and drains its children", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.hold("work");
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(`return await agent("work");`);
        yield* until(() => kit.agents.countFor("work") === 1);
        return submitted;
      }),
    );
    yield* kit.sql(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql.unsafe(
          "UPDATE fork_wf_events SET call_name = 'other·0000000000' WHERE kind = 'call'",
        );
      }),
    );
    yield* serve(
      kit,
      Effect.gen(function* () {
        const done = yield* finished(first.runId);
        expect(done.status).toBe("stopped");
        expect(done.detail).toContain("script is not deterministic");
        yield* until(() => kit.threads.sent.length === 1);
        expect(kit.threads.sent[0]?.text).toContain("stopped");
      }),
    );
  }).pipe(ok, Effect.scoped),
);

const refusedSchema = `{ if: { type: "string" }, then: { minLength: 1 } }`;

it.effect("replays a recorded refusal that won a race, without checking the schema again", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const holdA = kit.agents.hold("A");
    const holdFollow = kit.agents.hold("after bad");
    const script = `
      const bad = agent("B", { label: "bad", schema: ${refusedSchema} }).then(() => "good", (error) => "bad");
      const good = agent("A", { label: "good" }).then(() => "good");
      const winner = await Promise.race([bad, good]);
      return await agent("after " + winner, { label: "after" });
    `;
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(script);
        yield* until(() => kit.agents.countFor("after bad") === 1);
        return submitted;
      }),
    );
    const spy = vi.spyOn(Schemas.schemaHooks, "check").mockReturnValue({
      ok: true,
      schema: {},
      codec: undefined as never,
    });
    try {
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* holdA.release();
          yield* holdFollow.release({ reply: "fine" });
          expect(yield* finished(first.runId)).toMatchObject({ result: "fine" });
        }),
      );
      expect(spy).not.toHaveBeenCalled();
    } finally {
      spy.mockRestore();
    }
    expect(kit.agents.countFor("B")).toBe(0);
    expect(kit.agents.countFor("after good")).toBe(0);
  }).pipe(ok, Effect.scoped),
);

it.effect("keeps a result that was agreed before the realm ran, and never reruns the realm", () =>
  Effect.gen(function* () {
    const { kit, probe } = yield* setup();
    kit.agents.hold("work");
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(`return await agent("work");`);
        yield* until(() => kit.agents.countFor("work") === 1);
        return submitted;
      }),
    );
    yield* kit
      .inspect((store) =>
        Effect.gen(function* () {
          yield* store.stopping(first.runId, ["running"], "completed", '{"ok":true,"result":7}');
          yield* store.finish(first.runId);
        }),
      )
      .pipe(Effect.orDie);
    const before = probe.seen.opened;
    yield* serve(
      kit,
      Effect.gen(function* () {
        expect(yield* finished(first.runId)).toMatchObject({ status: "completed", result: 7 });
        yield* until(() => kit.threads.sent.length === 1);
      }),
    );
    expect(probe.seen.opened).toBe(before);
    expect(kit.threads.sent[0]?.text).toContain("Result: 7");
  }).pipe(ok, Effect.scoped),
);

it.effect.each([
  ["completed", '{"ok":true,"result":"R"}', "completed", 'Result: "R"'],
  ["failed", '{"ok":false,"error":"the script broke"}', "stopped: the script broke", ""],
  ["cancelled", null, "cancelled", ""],
] as const)(
  "resumes a drain stopped as %s without running the realm",
  ([reason, resultJson, expected, extra]) =>
    Effect.gen(function* () {
      const { kit, probe } = yield* setup();
      kit.agents.hold("work");
      const first = yield* serve(
        kit,
        Effect.gen(function* () {
          const submitted = yield* kit.submit(`return await agent("work");`);
          yield* until(() => kit.agents.countFor("work") === 1);
          return submitted;
        }),
      );
      yield* kit
        .inspect((store) => store.stopping(first.runId, ["running"], reason, resultJson))
        .pipe(Effect.orDie);
      const before = probe.seen.opened;
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* finished(first.runId);
          yield* until(() => kit.threads.sent.length === 1);
        }),
      );
      expect(probe.seen.opened).toBe(before);
      expect(kit.threads.sent).toHaveLength(1);
      expect(kit.threads.sent[0]?.text).toContain(expected);
      if (extra !== "") expect(kit.threads.sent[0]?.text).toContain(extra);
    }).pipe(ok, Effect.scoped),
);

it.effect("finds a child whose id was never saved and stops it before any agent turn", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(`agent("x"); return 1;`);
        for (let i = 0; i < 200; i++) {
          const events = yield* kit.inspect((s) => s.events(submitted.runId)).pipe(Effect.orDie);
          if (events.some((event) => event.kind === "call")) break;
          yield* real(10);
        }
        return submitted;
      }),
    );
    yield* kit
      .inspect((store) =>
        store.stopping(first.runId, ["running"], "completed", '{"ok":true,"result":1}'),
      )
      .pipe(Effect.orDie);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        expect(yield* finished(first.runId)).toMatchObject({ status: "completed", result: 1 });
        const children = yield* workflows.list({ tag: `script:${first.runId}` });
        expect(children.length).toBeLessThanOrEqual(1);
        for (const child of children) expect(ended(child)).toBe(true);
      }),
    );
    expect(kit.agents.countFor("x")).toBe(0);
  }).pipe(ok, Effect.scoped),
);

it.effect(
  "says cancelled with no result when the run is cancelled, and completed when it is not",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.agents.hold("never");
      yield* serve(
        kit,
        Effect.gen(function* () {
          const workflows = yield* Workflows.Workflows;
          const cancelled = yield* kit.submit(`return await agent("never");`);
          yield* until(() => kit.agents.countFor("never") === 1);
          yield* workflows.cancel(cancelled.runId);
          yield* until(() => kit.threads.sent.length === 1);
          expect(kit.threads.sent[0]?.text).toContain("cancelled");
          expect(kit.threads.sent[0]?.text).not.toContain("Result");
          const done = yield* kit.submit(`return "fast";`);
          expect(yield* finished(done.runId)).toMatchObject({ status: "completed" });
          yield* workflows.cancel(done.runId);
          yield* until(() => kit.threads.sent.length === 2);
          expect(kit.threads.sent[1]?.text).toContain("completed");
          expect(kit.threads.sent[1]?.text).toContain('Result: "fast"');
        }),
      );
    }).pipe(ok, Effect.scoped),
);

it.effect("retries a send that committed and then failed without sending twice", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.threads.state.mode = "commit-then-throw";
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return "one";`);
        yield* untilWake(kit, runId, (wake) => wake?.state === "sent");
        expect(kit.threads.sent).toHaveLength(1);
        expect(kit.threads.attempts.length).toBeGreaterThanOrEqual(2);
        expect(yield* wakeRow(kit, runId)).toMatchObject({ state: "sent" });
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect.each([["archived"], ["deleted"]] as const)(
  "records a delivered wake as sent by receipt when the thread went %s after the commit",
  ([how]) =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.threads.state.mode = "commit-then-throw";
      kit.threads.state.afterCommit = () => {
        if (how === "archived") kit.threads.state.archived = true;
        else kit.threads.state.deleted = true;
      };
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId } = yield* kit.submit(`return "one";`);
          yield* untilWake(kit, runId, (wake) => wake?.state === "sent");
          expect(yield* wakeRow(kit, runId)).toMatchObject({ state: "sent", delivery: "receipt" });
          expect(kit.threads.sent).toHaveLength(1);
        }),
      );
    }).pipe(ok, Effect.scoped),
);

const withWake = <A, E>(
  mode: SendMode,
  body: (ctx: {
    readonly notifier: ReturnType<typeof makeWakeNotifier>;
    readonly row: Effect.Effect<Store.WakeRow | null>;
    readonly fake: FakeThreads;
  }) => Effect.Effect<A, E>,
) => {
  const fake = fakeThreads("thread-caller");
  fake.state.mode = mode;
  return Effect.gen(function* () {
    const store = yield* Store.WorkflowsJobStore;
    const threads = yield* ThreadManagement.ThreadManagementService;
    yield* store.admit({
      startKey: "k",
      hostVersion: 1,
      callerThreadId: "thread-caller",
      projectId: "project:mcp-test",
      payloadJson: "{}",
    });
    yield* store.started("k", "run-1");
    yield* store.ended("run-1", "completed", null, {
      commandId: "fork-wf:run-1:end",
      messageId: "fork-wf-msg:run-1:end",
      threadId: "thread-caller",
      projectId: "project:mcp-test",
      text: "done",
    });
    const row = store.wake("fork-wf:run-1:end").pipe(Effect.orDie);
    return yield* body({ notifier: makeWakeNotifier(store, threads), row, fake });
  }).pipe(Effect.provide(Layer.merge(Store.layerMemory, fake.layer)));
};

it.effect("a held queue is a delivered wake", () =>
  withWake("held", ({ notifier, row }) =>
    Effect.gen(function* () {
      yield* notifier.deliver((yield* row)!);
      expect(yield* row).toMatchObject({ state: "sent", delivery: "queued" });
    }),
  ),
);

it.effect("abandons a wake for an archived thread, unless it was delivered already", () =>
  Effect.gen(function* () {
    yield* withWake("accept", ({ notifier, row, fake }) =>
      Effect.gen(function* () {
        fake.state.archived = true;
        yield* notifier.deliver((yield* row)!);
        expect(yield* row).toMatchObject({ state: "abandoned", lastError: "thread archived" });
      }),
    );
    yield* withWake("accept", ({ notifier, row, fake }) =>
      Effect.gen(function* () {
        fake.state.archived = true;
        fake.accept("fork-wf:run-1:end", "fork-wf-msg:run-1:end");
        yield* notifier.deliver((yield* row)!);
        expect(yield* row).toMatchObject({ state: "sent", delivery: "receipt" });
      }),
    );
  }),
);

it.effect("abandons a wake for a gone thread, unless it was delivered already", () =>
  Effect.gen(function* () {
    yield* withWake("shell-null", ({ notifier, row }) =>
      Effect.gen(function* () {
        yield* notifier.deliver((yield* row)!);
        expect(yield* row).toMatchObject({ state: "abandoned", lastError: "thread is gone" });
      }),
    );
    yield* withWake("gone", ({ notifier, row }) =>
      Effect.gen(function* () {
        yield* notifier.deliver((yield* row)!);
        expect(yield* row).toMatchObject({ state: "abandoned", lastError: "thread is gone" });
      }),
    );
    yield* withWake("shell-null", ({ notifier, row, fake }) =>
      Effect.gen(function* () {
        fake.accept("fork-wf:run-1:end", "fork-wf-msg:run-1:end");
        yield* notifier.deliver((yield* row)!);
        expect(yield* row).toMatchObject({ state: "sent", delivery: "receipt" });
      }),
    );
  }),
);

it.effect("backs a failing wake off, then gives up after a day", () =>
  withWake("fail", ({ notifier, row }) =>
    Effect.gen(function* () {
      yield* notifier.deliver((yield* row)!);
      const first = yield* row;
      expect(first).toMatchObject({ state: "pending", attempts: 1 });
      expect(Date.parse(first!.nextAt)).toBeGreaterThanOrEqual(5000);
      yield* TestClock.adjust("25 hours");
      yield* notifier.deliver((yield* row)!);
      expect(yield* row).toMatchObject({ state: "abandoned", lastError: "undeliverable" });
    }),
  ),
);

const payloadOf = (startKey: string, script: string, over: Record<string, unknown> = {}) => ({
  startKey,
  callerThreadId: "thread-caller",
  projectId: "project:mcp-test",
  script,
  args: null,
  meta: { name: "script" },
  runtimeMode: "full-access",
  interactionMode: "default",
  ...over,
});

const admitOnly = (kit: Kit, startKey: string, script: string, hostVersion = 1) =>
  kit
    .inspect((store) =>
      store.admit({
        startKey,
        hostVersion,
        callerThreadId: "thread-caller",
        projectId: "project:mcp-test",
        payloadJson: jsonText(payloadOf(startKey, script)),
      }),
    )
    .pipe(Effect.orDie);

it.effect("cancels a child that was starting while its script run was cancelled", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.hold("x");
    const latch = Deferred.makeUnsafe<void>();
    kit.faults.holdAgentStart = latch;
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const { runId } = yield* kit.submit(`return await agent("x");`);
        yield* real(700);
        yield* workflows.cancel(runId);
        yield* Deferred.succeed(latch, undefined);
        yield* until(() => kit.threads.sent.length === 1);
        expect(kit.threads.sent[0]?.text).toContain("cancelled");
        const children = yield* workflows.list({ tag: `script:${runId}` });
        for (const child of children) expect(ended(child)).toBe(true);
        expect(kit.agents.interrupted.length).toBe(kit.agents.countFor("x"));
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("cancels an agent nobody awaited before the script's result is signalled", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.hold("long");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const { runId } = yield* kit.submit(`agent("long", { label: "l" }); return "done";`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "done" });
        yield* until(() => kit.threads.sent.length === 1);
        const events = yield* kit.inspect((store) => store.events(runId)).pipe(Effect.orDie);
        const child = events.find((event) => event.kind === "call")?.childRunId;
        expect(child).toBeTruthy();
        expect((yield* workflows.get(child!)).run.status).toBe("cancelled");
        expect(kit.threads.sent[0]?.text).toContain('Result: "done"');
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("drops only a reserved name and keeps every other workflow online", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fileSystem.writeFileString(
      path.join(kit.directory, "a.ts"),
      definition("umcode-script") + definition("report"),
    );
    yield* fileSystem.writeFileString(
      path.join(kit.directory, "b.ts"),
      definition("umcode-report"),
    );
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const definitions = yield* WorkflowDefinitions;
        expect(reservedNotes.names.join("\n")).toContain("umcode-script@1");
        expect((yield* definitions.read).problem).toBeNull();
        const report = yield* workflows.start("report", {}, { idempotencyKey: "r1" });
        const other = yield* workflows.start("umcode-report", {}, { idempotencyKey: "r2" });
        expect(yield* finished(report.runId)).toMatchObject({ result: "report" });
        expect(yield* finished(other.runId)).toMatchObject({ result: "umcode-report" });
        const { runId } = yield* kit.submit(`return 5;`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: 5 });
      }),
    );
    expect(reservedNotes.names).toEqual([]);
  }).pipe(ok, Effect.scoped),
);

it.effect("takes a later save of a reserved name without refusing any other change", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const definitions = yield* WorkflowDefinitions;
        const clash = yield* definitions.save(
          "a.ts",
          definition("umcode-agent") + definition("report"),
        );
        expect(clash).toMatchObject({ changed: true, problems: [] });
        const other = yield* definitions.save("c.ts", definition("other"));
        expect(other).toMatchObject({ changed: true, problems: [] });
        const started = yield* workflows.start("other", {}, { idempotencyKey: "o1" });
        expect(yield* finished(started.runId)).toMatchObject({ result: "other" });
        expect(reservedNotes.names.join("\n")).toContain("umcode-agent@1");
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("holds back removing a user workflow that has runs, and hides only the host runs", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.hold("work");
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fileSystem.writeFileString(path.join(kit.directory, "b.ts"), waiting("umcode-report"));
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const definitions = yield* WorkflowDefinitions;
        yield* kit.submit(`return await agent("work");`);
        yield* until(() => kit.agents.countFor("work") === 1);
        const mine = yield* workflows.start("umcode-report", {}, { idempotencyKey: "u1" });
        yield* workflows.waitFor(mine.runId, (run) => run.status === "waiting");
        expect((yield* workflows.unfinished).map((row) => row.workflow)).toEqual(["umcode-report"]);
        const removed = yield* definitions.remove("b.ts");
        expect(removed.changed).toBe(false);
        expect(removed.problems.map((problem) => problem.message).join("\n")).toContain(
          "umcode-report@1",
        );
        const saved = yield* definitions.save("x.ts", definition("unrelated"));
        expect(saved).toMatchObject({ changed: true, problems: [] });
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("starts one drive and one worker however often the run is found", () =>
  Effect.gen(function* () {
    const { kit, probe } = yield* setup();
    kit.agents.hold("work");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { startKey } = yield* kit.submit(`return await agent("work");`);
        yield* Effect.forEach([1, 2, 3, 4, 5], () => kickDrivers(startKey), { discard: true });
        yield* until(() => kit.agents.countFor("work") === 1);
        yield* real(300);
        expect(probe.seen.opened).toBe(1);
        expect(probe.live.size).toBe(1);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("drives a run in the next engine when a drive fiber was cut off before it started", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* admitOnly(kit, "script:cut", "return 'again';");
    yield* serve(kit, kickDrivers("script:cut"));
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* untilJob(kit, "script:cut", (job) => job?.state === "ended");
      }),
    );
    expect(yield* jobOf(kit, "script:cut")).toMatchObject({ outcome: "completed" });
  }).pipe(ok, Effect.scoped),
);

const caught = (schema: string) => `
  try { await agent("B", { label: "b", schema: ${schema} }); return "no error"; }
  catch (error) { return error.name; }
`;

it.effect("refuses a schema the engine cannot use, without starting a child", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const bad = yield* kit.submit(caught(refusedSchema));
        expect(yield* finished(bad.runId)).toMatchObject({ result: "AgentSchemaError" });
        const large = yield* kit.submit(
          caught(
            `{ type: "object", properties: { big: { type: "string", description: "x".repeat(40000) } } }`,
          ),
        );
        expect(yield* finished(large.runId)).toMatchObject({ result: "AgentSchemaError" });
        expect(kit.agents.starts).toHaveLength(0);
        expect(yield* workflows.list({ tag: `script:${bad.runId}` })).toHaveLength(0);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("hands a supported schema to the agent and the agent's data back to the script", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`
          return await agent("S", { schema: { type: "object", properties: { answer: { type: "string" } }, required: ["answer"] } });
        `);
        expect(yield* finished(runId)).toMatchObject({
          status: "completed",
          result: { answer: "PONG" },
        });
        expect(JSON.stringify(kit.agents.starts[0]?.outputSchema)).toContain("answer");
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("ends stopped with one wake when the script throws", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const { runId } = yield* kit.submit(`throw new Error("boom");`);
        const done = yield* finished(runId);
        expect(done.status).toBe("stopped");
        expect(done.detail).toContain("boom");
        yield* until(() => kit.threads.sent.length === 1);
        expect(kit.threads.sent[0]?.text).toContain("stopped");
        expect(yield* workflows.list({ tag: `script:${runId}` })).toHaveLength(0);
      }),
    );
    expect(kit.threads.sent).toHaveLength(1);
  }).pipe(ok, Effect.scoped),
);

it.effect("gives the script null for an agent that failed, and the script goes on", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.answer("x", { ending: "failed", detail: "nope" });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return (await agent("x")) === null ? "null" : "value";`,
        );
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "null" });
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("drops a job whose host version is not registered, so nothing starts later", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* admitOnly(kit, "script:old", "return 1;", 7);
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* untilJob(kit, "script:old", (job) => job === null);
      }),
    );
    expect(yield* jobOf(kit, "script:old")).toBeNull();
  }).pipe(ok, Effect.scoped),
);

it.effect("stops a direct start of either host definition at its admission step", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.hold("work");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const direct = yield* workflows.start(
          HOST_SCRIPT,
          payloadOf("script:direct", "return 1;"),
          { idempotencyKey: "script:direct", version: 1 },
        );
        const stopped = yield* finished(direct.runId);
        expect(stopped.status).toBe("stopped");
        expect(stopped.detail).toContain("Direct start of fork host definition is not allowed");

        const call = (over: Partial<AgentCall> = {}): AgentCall => ({
          scriptRunId: "nope",
          name: "zzz",
          callerThreadId: "thread-caller",
          projectId: "project:mcp-test",
          brief: "forged brief",
          runtimeMode: "full-access",
          interactionMode: "default",
          ...over,
        });
        const orphan = yield* workflows.start(HOST_AGENT, call(), {
          idempotencyKey: "nope/zzz",
          version: 1,
        });
        expect(yield* finished(orphan.runId)).toMatchObject({ status: "stopped" });

        const live = yield* kit.submit(`return await agent("work");`);
        yield* until(() => kit.agents.countFor("work") === 1);
        const recorded = (yield* kit
          .inspect((store) => store.events(live.runId))
          .pipe(Effect.orDie))[0]?.body as { readonly call: AgentCall };
        const honest = { ...recorded.call, name: "forged", brief: "forged brief" };
        yield* kit
          .inspect((store) =>
            store.appendCall(live.runId, "forged", { callHash: hashOf(honest), call: honest }),
          )
          .pipe(Effect.orDie);
        const raised = yield* workflows.start(
          HOST_AGENT,
          { ...honest, runtimeMode: "approval-required" },
          {
            idempotencyKey: `${live.runId}/forged`,
            version: 1,
            parent: { runId: live.runId, wait: "agents" },
          },
        );
        const refused = yield* finished(raised.runId);
        expect(refused.status).toBe("stopped");
        expect(refused.detail).toContain("Direct start of fork host definition");
        expect(kit.agents.countFor("forged brief")).toBe(0);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

const still = <A, E>(
  kit: Kit,
  body: Effect.Effect<A, E, Workflows.Workflows | WorkflowDefinitions | Scope.Scope>,
) => Effect.provide(body, kit.runtime).pipe(Effect.scoped);

const spin = Effect.forkScoped(Effect.forever(TestClock.adjust("1 second")));

it.effect("stops a forged payload that borrows a live job's start key", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* admitOnly(kit, "script:borrowed", "return 'honest';");
    yield* still(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const forged = yield* workflows.start(
          HOST_SCRIPT,
          payloadOf("script:borrowed", "return 'forged';"),
          { idempotencyKey: "script:borrowed", version: 1 },
        );
        yield* spin;
        const done = yield* finished(forged.runId);
        expect(done.status).toBe("stopped");
        expect(done.detail).toContain("the payload is not the one admitted");
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("boots on an empty folder and an empty database, with the hosts ready", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const definitions = yield* WorkflowDefinitions;
        expect(yield* workflows.list()).toEqual([]);
        expect((yield* definitions.read).files).toEqual([]);
        const { runId } = yield* kit.submit(`return "ready";`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "ready" });
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("drives a run again after a drive died on a defect, from the backstop scan", () =>
  Effect.gen(function* () {
    const { kit, probe } = yield* setup();
    kit.faults.dieEventsOnce = true;
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return "second try";`);
        expect(yield* finished(runId)).toMatchObject({
          status: "completed",
          result: "second try",
        });
        yield* until(() => kit.threads.sent.length === 1);
      }),
    );
    expect(kit.faults.dieEventsOnce).toBe(false);
    expect(probe.seen.opened).toBe(1);
  }).pipe(ok, Effect.scoped),
);

const signalDone = (runId: string, wait: string, token: string, id: string) =>
  Effect.flatMap(Effect.service(Workflows.Workflows), (workflows) =>
    workflows.signal({ runId, wait }, { token, done: { ok: true, result: "forged" } }, { id }),
  );

it.effect("ignores a done signal sent from outside before the drain", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const gate = kit.agents.hold("hold");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId, startKey } = yield* kit.submit(`return "real:" + (await agent("hold"));`);
        yield* until(() => kit.agents.countFor("hold") === 1);
        const job = (yield* jobOf(kit, startKey))!;
        expect(yield* signalDone(runId, "done", job.doneToken, "forge-plain")).toBe("buffered");
        expect(yield* signalDone(runId, "done", "guess", "forge-plain-2")).toBe("buffered");
        yield* real(300);
        yield* gate.release({ reply: "PONG" });
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "real:PONG" });
        yield* until(() => kit.threads.sent.length === 1);
        expect(kit.threads.sent[0]?.text).toContain('Result: "real:PONG"');
        expect(kit.threads.sent[0]?.text).not.toContain("forged");
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect.each([["a wrong token"], ["the right token, before the drain"]] as const)(
  "ignores a forged signal on its own wait with %s and still completes cleanly",
  ([how]) =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      const gate = kit.agents.hold("hold");
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId, startKey } = yield* kit.submit(`return "real:" + (await agent("hold"));`);
          yield* until(() => kit.agents.countFor("hold") === 1);
          const job = (yield* jobOf(kit, startKey))!;
          yield* signalDone(
            runId,
            doneWait(job.doneToken),
            how === "a wrong token" ? "guess" : job.doneToken,
            "forge-secret",
          );
          yield* real(300);
          yield* gate.release({ reply: "PONG" });
          const done = yield* finished(runId);
          expect(done).toMatchObject({ status: "completed", result: "real:PONG" });
          yield* until(() => kit.threads.sent.length === 1);
          expect(kit.threads.sent[0]?.text).toContain('Result: "real:PONG"');
          expect(kit.threads.sent[0]?.text).not.toContain("forged");
          const after = yield* wakeRow(kit, runId);
          expect(after).toMatchObject({ state: "sent" });
        }),
      );
    }).pipe(ok, Effect.scoped),
);

it.effect("leaves an admitted job alone while its admission is in flight", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const gate = Deferred.makeUnsafe<void>();
        yield* Effect.forkDetach(
          whileAdmitting(
            "script:racing",
            "thread-caller",
            Effect.andThen(admitOnly(kit, "script:racing", "return 1;"), Deferred.await(gate)),
          ),
        );
        yield* untilJob(kit, "script:racing", (job) => job !== null);
        yield* kickDrivers("script:racing");
        yield* real(400);
        expect(yield* jobOf(kit, "script:racing")).toMatchObject({
          state: "admitted",
          runId: null,
        });
        yield* Deferred.succeed(gate, undefined);
        yield* untilJob(kit, "script:racing", (job) => job?.state === "ended");
        expect(yield* jobOf(kit, "script:racing")).toMatchObject({ outcome: "completed" });
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("withdraws an admitted job whose caller is being stopped instead of starting it", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    raiseBarrier(["thread-caller"], "stop-token");
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => lowerBarrier(["thread-caller"], "stop-token")),
    );
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* admitOnly(kit, "script:fenced", "return 1;");
        yield* kickDrivers("script:fenced");
        yield* untilJob(kit, "script:fenced", (job) => job === null);
        expect(yield* jobOf(kit, "script:fenced")).toBeNull();
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("lets a stop wait for the admission in flight under its root", () =>
  Effect.gen(function* () {
    const gate = Deferred.makeUnsafe<void>();
    const started = Deferred.makeUnsafe<void>();
    yield* Effect.forkDetach(
      whileAdmitting(
        "script:inflight",
        "thread-caller",
        Effect.andThen(Deferred.succeed(started, undefined), Deferred.await(gate)),
      ),
    );
    yield* Deferred.await(started);
    const drained = yield* Effect.forkDetach(awaitAdmissionsDrained("thread-caller"));
    yield* real(100);
    expect(drained.pollUnsafe()).toBeUndefined();
    yield* Deferred.succeed(gate, undefined);
    yield* Fiber.join(drained);
  }).pipe(ok, Effect.scoped),
);

it.effect(
  "never launches a child again that upstream refused, after a reload before its settle",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.faults.failAgentStart = 1;
      kit.faults.dieAppendSettle = true;
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId } = yield* kit.submit(
            `return [await agent("x", { label: "x" }), "after"];`,
          );
          yield* until(() => kit.faults.dieAppendSettle === false);
          const events = yield* kit.inspect((store) => store.events(runId)).pipe(Effect.orDie);
          const recorded = events.find((event) => event.kind === "call");
          expect(recorded?.body).toMatchObject({ startRefused: { reason: expect.any(String) } });
          expect(yield* finished(runId)).toMatchObject({
            status: "completed",
            result: [null, "after"],
          });
          yield* until(() => kit.threads.sent.length === 1);
        }),
      );
      expect(kit.agents.countFor("x")).toBe(0);
      expect(kit.agents.starts).toHaveLength(0);
    }).pipe(ok, Effect.scoped),
);

it.effect("persists the normalized schema the child and the replay both use", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const raw = { type: ["string", "null"] };
    const checked = Schemas.checkAgentSchema(raw);
    expect(checked.ok && JSON.stringify(checked.schema) !== JSON.stringify(raw)).toBe(true);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return await agent("S", { schema: ${JSON.stringify(raw)} });`,
        );
        expect(yield* finished(runId)).toMatchObject({ status: "completed" });
        const events = yield* kit.inspect((store) => store.events(runId)).pipe(Effect.orDie);
        const body = events.find((event) => event.kind === "call")!.body as {
          readonly call: AgentCall;
          readonly callHash: string;
        };
        expect(body.call.schema).toEqual(checked.ok ? checked.schema : null);
        expect(body.callHash).toBe(hashOf(body.call));
        expect(kit.agents.starts[0]?.outputSchema).toBeDefined();
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("does not take a rejected receipt for a delivered wake", () =>
  withWake("accept", ({ notifier, row, fake }) =>
    Effect.gen(function* () {
      fake.state.archived = true;
      fake.rejected.add("fork-wf:run-1:end");
      yield* notifier.deliver((yield* row)!);
      expect(yield* row).toMatchObject({ state: "abandoned", lastError: "thread archived" });
      expect(fake.sent).toHaveLength(0);
    }),
  ),
);

it.effect("finds a committed receipt before it gives up after a day", () =>
  withWake("fail", ({ notifier, row, fake }) =>
    Effect.gen(function* () {
      yield* notifier.deliver((yield* row)!);
      expect(yield* row).toMatchObject({ state: "pending", attempts: 1 });
      fake.accept("fork-wf:run-1:end", "fork-wf-msg:run-1:end");
      yield* TestClock.adjust("25 hours");
      yield* notifier.deliver((yield* row)!);
      expect(yield* row).toMatchObject({ state: "sent", delivery: "receipt" });
    }),
  ),
);

it.effect("does not act on a due row a concurrent scan already backed off", () =>
  withWake("fail", ({ notifier, row, fake }) =>
    Effect.gen(function* () {
      const stale = (yield* row)!;
      yield* notifier.deliver(stale);
      expect(fake.attempts).toHaveLength(1);
      expect(yield* row).toMatchObject({ state: "pending", attempts: 1 });
      yield* notifier.deliver(stale);
      expect(fake.attempts).toHaveLength(1);
      expect(yield* row).toMatchObject({ state: "pending", attempts: 1 });
    }),
  ),
);

it.effect("abandons a wake past the 24-hour cutoff before sending to an available thread", () =>
  withWake("accept", ({ notifier, row, fake }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("25 hours");
      yield* notifier.deliver((yield* row)!);
      expect(fake.attempts).toHaveLength(0);
      expect(fake.sent).toHaveLength(0);
      expect(yield* row).toMatchObject({ state: "abandoned", lastError: "undeliverable" });
    }),
  ),
);

it.effect("retries instead of abandoning when receipt verification fails transiently", () =>
  withWake("accept", ({ notifier, row, fake }) =>
    Effect.gen(function* () {
      fake.state.archived = true;
      fake.state.failReceiptRead = true;
      fake.accept("fork-wf:run-1:end", "fork-wf-msg:run-1:end");
      yield* notifier.deliver((yield* row)!);
      expect(yield* row).toMatchObject({ state: "pending", attempts: 1 });
      fake.state.failReceiptRead = false;
      yield* TestClock.adjust("10 seconds");
      yield* notifier.deliver((yield* row)!);
      expect(yield* row).toMatchObject({ state: "sent", delivery: "receipt" });
    }),
  ),
);

const decodeScriptAdmission = Schema.decodeUnknownEffect(ScriptAdmission);

it.effect("decodes a legacy v1 admission without a wait field", () =>
  Effect.gen(function* () {
    const legacy: unknown = { ok: true };
    const decoded = yield* decodeScriptAdmission(legacy);
    expect(decoded).toEqual({ ok: true });
  }),
);

const eventsOf = (kit: Kit, runId: string) =>
  kit.inspect((store) => store.events(runId)).pipe(Effect.orDie);

const usageTurn = (input: number, output: number) => ({
  tokenUsage: { usedTokens: 1, inputTokens: input, outputTokens: output, updatedAt: "now" },
});

it.effect("tags children and logs with the active phase, and records each log once", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const gate = kit.agents.hold("work");
    const script = `
      log("start", { n: 1 });
      await phase("Build", async () => {
        log("inside");
        return await agent("work", { label: "w" });
      });
      phase("Ship");
      log("after");
      return await agent("ship", { label: "s" });
    `;
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(script);
        yield* until(() => kit.agents.countFor("work") === 1);
        return submitted;
      }),
    );
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* gate.release({ reply: "built" });
        expect(yield* finished(first.runId)).toMatchObject({ status: "completed", result: "PONG" });
        const workflows = yield* Workflows.Workflows;
        expect(yield* workflows.list({ tag: "phase:Build" })).toHaveLength(1);
        expect(yield* workflows.list({ tag: "phase:Ship" })).toHaveLength(1);
      }),
    );
    const logs = (yield* eventsOf(kit, first.runId)).filter((event) => event.kind === "log");
    expect(logs.map((event) => event.body)).toMatchObject([
      { text: 'start {"n":1}', phase: null },
      { text: "inside", phase: "Build" },
      { text: "after", phase: "Ship" },
    ]);
  }).pipe(ok, Effect.scoped),
);

it.effect("starts at most `concurrency` agents of one script at a time", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const gate = kit.agents.hold("a");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return await parallel(["a", "b", "c"], (prompt) => agent(prompt));`,
          { concurrency: 1 },
        );
        yield* until(() => kit.agents.countFor("a") === 1);
        yield* real(300);
        expect(kit.agents.countFor("b")).toBe(0);
        yield* gate.release({ reply: "first" });
        expect(yield* finished(runId)).toMatchObject({
          status: "completed",
          result: ["first", "PONG", "PONG"],
        });
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("sums the child's input and output tokens and refuses agent() past the budget", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.usage.set("p1", [usageTurn(60, 50)]);
    const script = `
      await agent("p1", { label: "one" });
      const seen = [budget.total, budget.spent(), budget.remaining(), budget.exceeded()];
      let refused = null;
      try { await agent("p2", { label: "two" }); } catch (error) { refused = [error.name, error.message]; }
      return { seen, refused };
    `;
    const { runId } = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(script, { tokenBudget: 100 });
        const done = yield* finished(submitted.runId);
        expect(done.status).toBe("completed");
        const result = done.result as { seen: Array<unknown>; refused: Array<string> };
        expect(result.seen).toEqual([100, 110, 0, true]);
        expect(result.refused[0]).toBe("LimitError");
        expect(result.refused[1]).toContain("BudgetExceeded");
        return submitted;
      }),
    );
    expect(kit.agents.countFor("p2")).toBe(0);
    const events = yield* eventsOf(kit, runId);
    expect(events.filter((event) => event.kind === "budget").map((event) => event.body)).toEqual([
      expect.objectContaining({ spent: 110, delta: 110, usageUnknown: false }),
    ]);
    const refused = events.find(
      (event) => event.kind === "call" && event.callName?.startsWith("two"),
    );
    expect(refused?.body).toMatchObject({ refused: { name: "LimitError" } });
    expect(refused?.childRunId).toBeNull();
  }).pipe(ok, Effect.scoped),
);

it.effect("replays budget.spent() from the recorded events across a restart", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.usage.set("p1", [usageTurn(60, 50)]);
    kit.usage.set("p2", [usageTurn(3, 2)]);
    const gate = kit.agents.hold("p2");
    const script = `
      await agent("p1", { label: "one" });
      const first = budget.spent();
      await agent("p2", { label: "two" });
      return [first, budget.spent()];
    `;
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(script, { tokenBudget: 1000 });
        yield* until(() => kit.agents.countFor("p2") === 1);
        return submitted;
      }),
    );
    kit.usage.set("p1", [usageTurn(1, 1)]);
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* gate.release({});
        expect(yield* finished(first.runId)).toMatchObject({
          status: "completed",
          result: [110, 115],
        });
      }),
    );
    const budgets = (yield* eventsOf(kit, first.runId)).filter((event) => event.kind === "budget");
    expect(budgets).toHaveLength(2);
  }).pipe(ok, Effect.scoped),
);

it.effect("counts a child with no reported usage as zero and flags it unknown", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`await agent("quiet"); return budget.spent();`, {
          tokenBudget: 50,
        });
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: 0 });
        const budgets = (yield* eventsOf(kit, runId)).filter((event) => event.kind === "budget");
        expect(budgets.map((event) => event.body)).toMatchObject([
          { spent: 0, delta: 0, usageUnknown: true },
        ]);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("marks usage unknown when a snapshot carries only one of its two counters", () =>
  Effect.sync(() => {
    expect(turnsUsage([{ tokenUsage: { inputTokens: 4 } }])).toEqual({ tokens: 4, unknown: true });
    expect(turnsUsage([{ tokenUsage: { outputTokens: 6 } }])).toEqual({ tokens: 6, unknown: true });
    expect(turnsUsage([usageTurn(4, 6)])).toEqual({ tokens: 10, unknown: false });
  }),
);

it.effect("charges what a drained child used before the run finishes", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.usage.set("long", [usageTurn(7, 8)]);
    kit.agents.hold("long");
    const gate = kit.agents.hold("gate");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `agent("long", { label: "l" }); await agent("gate"); return "done";`,
          { tokenBudget: 1000 },
        );
        yield* until(() => kit.agents.countFor("long") === 1 && kit.agents.countFor("gate") === 1);
        yield* gate.release({});
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "done" });
        yield* until(() => kit.threads.sent.length === 1);
        const events = yield* eventsOf(kit, runId);
        const budgets = events.filter((event) => event.kind === "budget");
        expect(budgets.map((event) => event.callName?.split("·")[0])).toEqual(["gate", "l"]);
        expect(budgets.at(-1)?.body).toMatchObject({ delta: 15, spent: 15, usageUnknown: false });
        expect(events.filter((event) => event.kind === "settle")).toHaveLength(1);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("keeps the total growing and one charge per call after a crash while settling", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.usage.set("p1", [usageTurn(60, 50)]);
    kit.usage.set("p2", [usageTurn(3, 2)]);
    kit.faults.dieAppendSettle = true;
    const script = `
      await agent("p1", { label: "one" });
      const first = budget.spent();
      await agent("p2", { label: "two" });
      return [first, budget.spent()];
    `;
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(script, { tokenBudget: 1000 });
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: [110, 115] });
        const budgets = (yield* eventsOf(kit, runId)).filter((event) => event.kind === "budget");
        expect(budgets.map((event) => event.body)).toMatchObject([
          { spent: 110, delta: 110 },
          { spent: 115, delta: 5 },
        ]);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("sums turn usage, preferring the per-turn counts, and skips dropped prompts", () =>
  Effect.sync(() => {
    expect(turnsUsage([])).toEqual({ tokens: 0, unknown: true });
    expect(turnsUsage([usageTurn(10, 5), usageTurn(1, 1)])).toEqual({ tokens: 17, unknown: false });
    expect(
      turnsUsage([
        {
          turnTokenUsage: {
            usageStatus: "complete",
            inputTokens: 7,
            outputTokens: 3,
            otherUsage: { inputTokens: 2, outputTokens: 1 },
          },
          tokenUsage: { inputTokens: 999, outputTokens: 999 },
        },
      ]),
    ).toEqual({ tokens: 13, unknown: false });
    expect(turnsUsage([{ turnTokenUsage: { usageStatus: "partial", inputTokens: 4 } }])).toEqual({
      tokens: 4,
      unknown: true,
    });
    expect(turnsUsage([{ promptDropped: true }, usageTurn(1, 1)])).toEqual({
      tokens: 2,
      unknown: false,
    });
    expect(turnsUsage([{ tokenUsage: {} }])).toEqual({ tokens: 0, unknown: true });
  }),
);

const RESUME_SCRIPT = `return [await agent("one", { label: "one" }), await agent("two", { label: "two" })];`;

it.effect("reuses completed children of the source run and re-runs failed or changed calls", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.answer("two", { ending: "failed", detail: "nope" });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const source = yield* kit.submit(RESUME_SCRIPT);
        expect(yield* finished(source.runId)).toMatchObject({ result: ["PONG", null] });
        yield* untilJob(kit, source.startKey, (job) => job?.state === "ended");
        const twoBefore = kit.agents.countFor("two");
        kit.agents.answer("two", { ending: "completed", reply: "second" });
        const again = yield* kit.submit(RESUME_SCRIPT, { resumeFromRunId: source.runId });
        expect(yield* finished(again.runId)).toMatchObject({ result: ["PONG", "second"] });
        expect(kit.agents.countFor("one")).toBe(1);
        expect(kit.agents.countFor("two")).toBe(twoBefore + 1);
        const calls = (yield* eventsOf(kit, again.runId)).filter((event) => event.kind === "call");
        expect(calls.map((event) => (event.body as { reused?: unknown }).reused)).toMatchObject([
          { fromRunId: source.runId },
          undefined,
        ]);
        const moved = yield* kit.submit(
          `return await phase("Other", () => agent("one", { label: "one" }));`,
          { resumeFromRunId: source.runId },
        );
        expect(yield* finished(moved.runId)).toMatchObject({ result: "PONG" });
        expect(kit.agents.countFor("one")).toBe(2);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

const ONE = `return await agent("one", { label: "one" });`;

const useModel = (kit: Kit, model: { instanceId: string; model: string } | undefined) => {
  kit.defaults.model = model;
  kit.threads.state.childModel = model;
};

it.effect("does not reuse a result when the project default model changed since", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const reusedOf = (runId: string) =>
          eventsOf(kit, runId).pipe(
            Effect.map(
              (events) =>
                events.filter(
                  (event) => event.kind === "call" && (event.body as { reused?: unknown }).reused,
                ).length,
            ),
          );
        const ended = (startKey: string) =>
          untilJob(kit, startKey, (job) => job?.state === "ended");
        const modelA = { instanceId: "codex", model: "gpt-5" };
        const modelB = { instanceId: "codex", model: "gpt-6" };
        useModel(kit, modelA);
        const source = yield* kit.submit(ONE);
        yield* finished(source.runId);
        yield* ended(source.startKey);
        const same = yield* kit.submit(ONE, { resumeFromRunId: source.runId });
        yield* finished(same.runId);
        yield* ended(same.startKey);
        expect(kit.agents.countFor("one")).toBe(1);
        expect(yield* reusedOf(same.runId)).toBe(1);
        useModel(kit, modelB);
        const changed = yield* kit.submit(ONE, { resumeFromRunId: source.runId });
        yield* finished(changed.runId);
        yield* ended(changed.startKey);
        expect(kit.agents.countFor("one")).toBe(2);
        expect(yield* reusedOf(changed.runId)).toBe(0);
        const settled = (yield* eventsOf(kit, changed.runId)).find(
          (event) => event.kind === "settle",
        );
        expect(settled?.body).toMatchObject({ model: modelB });
        const onB = yield* kit.submit(ONE, { resumeFromRunId: changed.runId });
        yield* finished(onB.runId);
        yield* ended(onB.startKey);
        expect(kit.agents.countFor("one")).toBe(2);
        expect(yield* reusedOf(onB.runId)).toBe(1);
        useModel(kit, undefined);
        const unknown = yield* kit.submit(ONE, { resumeFromRunId: changed.runId });
        yield* finished(unknown.runId);
        expect(kit.agents.countFor("one")).toBe(3);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("does not reuse results of a source run that is still going", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const gate = kit.agents.hold("hold");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const source = yield* kit.submit(
          `await agent("one", { label: "one" }); return await agent("hold");`,
        );
        yield* until(() => kit.agents.countFor("hold") === 1);
        const again = yield* kit.submit(ONE, { resumeFromRunId: source.runId });
        expect(yield* finished(again.runId)).toMatchObject({ result: "PONG" });
        expect(kit.agents.countFor("one")).toBe(2);
        yield* gate.release({});
        yield* finished(source.runId);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("does not reuse results of another thread's run", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const source = yield* kit.submit(`return await agent("one", { label: "one" });`, {
          callerThreadId: "thread-other",
        });
        yield* finished(source.runId);
        yield* untilJob(kit, source.startKey, (job) => job?.state === "ended");
        const again = yield* kit.submit(`return await agent("one", { label: "one" });`, {
          resumeFromRunId: source.runId,
        });
        yield* finished(again.runId);
        expect(kit.agents.countFor("one")).toBe(2);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

it.effect("tells the caller once when a child pauses for a person, across a restart", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.faults.failCallReads = 4;
    const pauseNotices = () =>
      kit.threads.sent.filter((message) => message.text.includes("paused"));
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(`return await agent("x", { label: "worker" });`);
        yield* until(() => pauseNotices().length === 1);
        return submitted;
      }),
    );
    const [child] = (yield* kit
      .inspect((store) => store.calls(first.runId))
      .pipe(Effect.orDie)).map((event) => event.childRunId!);
    expect(pauseNotices()[0]?.text).toContain(`umcode workflow resume ${child}`);
    expect(pauseNotices()[0]?.text).toContain(`umcode workflow cancel ${child}`);
    expect(pauseNotices()[0]?.text).toContain('agent "worker"');
    expect(pauseNotices()[0]?.commandId).toMatch(new RegExp(`^fork-wf:${child}:pause:[0-9]+$`));
    kit.faults.failCallReads = 0;
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* real(300);
        expect(pauseNotices()).toHaveLength(1);
        const workflows = yield* Workflows.Workflows;
        yield* workflows.resume(child!);
        expect(yield* finished(first.runId)).toMatchObject({ status: "completed", result: "PONG" });
        yield* until(() => kit.threads.sent.length === 2);
      }),
    );
    expect(pauseNotices()).toHaveLength(1);
  }).pipe(ok, Effect.scoped),
);

it.effect("tells a person only about a held pause that is new", () =>
  Effect.sync(() => {
    const run = (over: Record<string, unknown>) =>
      ({ status: "paused", resumesAt: null, pauses: 1, ...over }) as never;
    expect(needsPerson(run({}), 0)).toBe(true);
    expect(needsPerson(run({}), 1)).toBe(false);
    expect(needsPerson(run({ pauses: 2 }), 1)).toBe(true);
    expect(needsPerson(run({ resumesAt: "2030-01-01T00:00:00.000Z" }), 0)).toBe(false);
    expect(needsPerson(run({ status: "running" }), 0)).toBe(false);
  }),
);

it.effect("retries a pause notice whose outbox write failed, on the next tick", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.faults.failCallReads = 4;
    kit.faults.failNotice = 2;
    const pauseNotices = () =>
      kit.threads.sent.filter((message) => message.text.includes("paused"));
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* kit.submit(`return await agent("x", { label: "worker" });`);
        yield* until(() => pauseNotices().length === 1);
        expect(kit.faults.failNotice).toBe(0);
        yield* real(300);
        expect(pauseNotices()).toHaveLength(1);
      }),
    );
  }).pipe(ok, Effect.scoped),
);

const recordingHooks = (
  over: Partial<ScriptHooks> = {},
): { readonly hooks: ScriptHooks; readonly log: Array<string> } => {
  const log: Array<string> = [];
  const hooks: ScriptHooks = {
    admit: (attempt) => {
      log.push(`admit:${attempt.attemptKey}`);
      return Effect.succeed({ ok: true, reservationId: "res-1" });
    },
    fence: () => Effect.succeed({ ok: true }),
    bind: (attempt, childRunId) => {
      log.push(`bind:${childRunId}`);
      return Effect.void;
    },
    release: (attempt, reason) => {
      log.push(`release:${reason}`);
      return Effect.void;
    },
    ...over,
  };
  return { hooks, log };
};

const callOf = (kit: Kit, runId: string) =>
  kit
    .inspect((store) => store.calls(runId))
    .pipe(
      Effect.orDie,
      Effect.map((calls) => calls[0]!),
    );

it.effect("journals an admitted attempt with its reservation before the agent starts", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const seen = recordingHooks({
      bind: (_attempt, childRunId) =>
        Effect.sync(
          () => void seen.log.push(`bind:${childRunId}:starts=${kit.agents.starts.length}`),
        ),
    });
    installScriptHooks(seen.hooks);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        const { runId } = yield* kit.submit(`return await agent("say PONG", { label: "ping" });`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "PONG" });
        const call = yield* callOf(kit, runId);
        const child = (yield* workflows.list({ tag: `script:${runId}` }))[0]!.runId;
        for (let polls = 0; polls < 1500; polls++) {
          const row = yield* kit
            .inspect((store) => store.attempt(runId, call.callName!))
            .pipe(Effect.orDie);
          if (row?.status === "settled") break;
          yield* real(20);
        }
        const attempt = yield* kit
          .inspect((store) => store.attempt(runId, call.callName!))
          .pipe(Effect.orDie);
        expect(attempt).toMatchObject({
          childRunId: child,
          reservationId: "res-1",
          payloadHash: (call.body as { readonly callHash: string }).callHash,
        });
        expect(seen.log[0]).toMatch(/^admit:/);
        expect(seen.log.find((line) => line.startsWith("bind:"))).toBe(`bind:${child}:starts=0`);
        expect(seen.log).toContain("release:terminal");
      }),
    );
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("journals without a reservation when no admission hook is installed", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return await agent("say PONG");`);
        yield* finished(runId);
        const call = yield* callOf(kit, runId);
        const attempt = yield* kit
          .inspect((store) => store.attempt(runId, call.callName!))
          .pipe(Effect.orDie);
        expect(attempt?.reservationId).toBeNull();
        expect(attempt?.childRunId).not.toBeNull();
      }),
    );
  }).pipe(ok, Effect.scoped),
);

const ANCESTOR_CANCELLING = "an ancestor is cancelling this script";

it.effect("stops an admitted attempt whose cancel fence trips, and settles it cancelling", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const seen = recordingHooks({
      fence: () =>
        Effect.succeed({ ok: false, reason: "this subtree is being cancelled", cancelling: true }),
    });
    installScriptHooks(seen.hooks);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return (await agent("x")) === null ? "null" : "value";`,
        );
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "null" });
        expect(kit.agents.starts).toHaveLength(0);
        const call = yield* callOf(kit, runId);
        const attempt = yield* kit
          .inspect((store) => store.attempt(runId, call.callName!))
          .pipe(Effect.orDie);
        expect(attempt).toMatchObject({
          status: "stopped",
          refusal: { kind: "refused", reason: ANCESTOR_CANCELLING },
        });
        const settle = yield* kit
          .inspect((store) => store.settleOf(runId, call.callName!))
          .pipe(Effect.orDie);
        expect(settle?.body).toMatchObject({ outcome: { ok: false, reason: ANCESTOR_CANCELLING } });
        const releases = seen.log.filter((line) => line.startsWith("release:"));
        expect(releases[0]).toBe("release:cancelling");
        expect(releases).not.toContain("release:refused");
        expect(releases).not.toContain("release:stopped");
      }),
    );
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("closes an attempt refused at the fence for any other reason as refused", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const seen = recordingHooks({
      fence: () => Effect.succeed({ ok: false, reason: "its slot was released" }),
    });
    installScriptHooks(seen.hooks);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return (await agent("x")) === null;`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: true });
        const call = yield* callOf(kit, runId);
        const attempt = yield* kit
          .inspect((store) => store.attempt(runId, call.callName!))
          .pipe(Effect.orDie);
        expect(attempt?.status).toBe("refused");
        expect(seen.log).toContain("release:refused");
      }),
    );
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("settles a cancel-stopped attempt on replay when the crash beat its settle", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    installScriptHooks(recordingHooks({ admit: () => Effect.never }).hooks);
    const script = `return (await agent("x", { label: "x" })) === null ? "null" : "value";`;
    const { runId } = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(script);
        yield* untilStore(kit, (store) =>
          store.calls(submitted.runId).pipe(Effect.map((calls) => calls.length === 1)),
        );
        return submitted;
      }),
    );
    const call = yield* callOf(kit, runId);
    yield* kit
      .inspect((store) =>
        store
          .journalAttempt({
            runId,
            callName: call.callName!,
            payloadJson: "{}",
            payloadHash: "h",
            reservationId: "res-1",
          })
          .pipe(
            Effect.andThen(
              store.closeUnboundAttempt(runId, call.callName!, {
                status: "stopped",
                refusal: { kind: "refused", reason: ANCESTOR_CANCELLING },
              }),
            ),
          ),
      )
      .pipe(Effect.orDie);
    const seen = recordingHooks();
    installScriptHooks(seen.hooks);
    yield* serve(
      kit,
      Effect.gen(function* () {
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "null" });
      }),
    );
    expect(kit.agents.starts).toHaveLength(0);
    expect(seen.log.filter((line) => line.startsWith("admit:"))).toEqual([]);
    const settle = yield* kit
      .inspect((store) => store.settleOf(runId, call.callName!))
      .pipe(Effect.orDie);
    expect(settle?.body).toMatchObject({ outcome: { ok: false, reason: ANCESTOR_CANCELLING } });
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

const heldCall = (kit: Kit) =>
  Effect.gen(function* () {
    kit.agents.hold("work");
    return yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(`return await agent("work");`);
        yield* until(() => kit.agents.countFor("work") === 1);
        return submitted;
      }),
    );
  });

const crashedCall = (kit: Kit) =>
  serve(
    kit,
    Effect.gen(function* () {
      const submitted = yield* kit.submit(`agent("x"); return 1;`);
      for (let i = 0; i < 200; i++) {
        const events = yield* kit.inspect((s) => s.events(submitted.runId)).pipe(Effect.orDie);
        if (events.some((event) => event.kind === "call")) break;
        yield* real(10);
      }
      return submitted;
    }),
  );

const drainAfterCrash = (kit: Kit, runId: string, hooks: ScriptHooks) =>
  Effect.gen(function* () {
    yield* kit
      .inspect((store) => store.stopping(runId, ["running"], "completed", '{"ok":true,"result":1}'))
      .pipe(Effect.orDie);
    installScriptHooks(hooks);
    yield* serve(
      kit,
      Effect.gen(function* () {
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: 1 });
      }),
    );
    const call = yield* callOf(kit, runId);
    return yield* kit.inspect((store) => store.attempt(runId, call.callName!)).pipe(Effect.orDie);
  });

const treeFull = (log: Array<string>) =>
  recordingHooks({
    admit: (attempt) =>
      Effect.sync(() => void log.push(`admit:${attempt.attemptKey}`)).pipe(
        Effect.as({ ok: false, reason: "the tree is full" } as const),
      ),
    fence: () => Effect.succeed({ ok: false, reason: "the tree is full" }),
  });

it.effect(
  "reattaches a replayed journaled call to its live child at a full tree, and the drain stops it",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      const first = yield* heldCall(kit);
      const call = yield* callOf(kit, first.runId);
      expect(call.childRunId).not.toBeNull();
      expect(
        yield* kit
          .inspect((store) => store.attempt(first.runId, call.callName!))
          .pipe(Effect.orDie),
      ).toMatchObject({ status: "journaled", childRunId: call.childRunId });
      const log: Array<string> = [];
      const seen = treeFull(log);
      installScriptHooks(seen.hooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* until(() => seen.log.includes(`bind:${call.childRunId}`));
        }),
      );
      const replayed = yield* callOf(kit, first.runId);
      expect(log).toHaveLength(0);
      expect(seen.log).not.toContain("release:refused");
      expect(replayed.body).not.toHaveProperty("startRefused");
      expect(
        yield* kit
          .inspect((store) => store.attempt(first.runId, call.callName!))
          .pipe(Effect.orDie),
      ).toMatchObject({ status: "journaled", childRunId: call.childRunId });
      const attempt = yield* drainAfterCrash(kit, first.runId, seen.hooks);
      expect(attempt?.status).toBe("stopped");
      expect(seen.log).toContain("release:stopped");
      expect(seen.log).not.toContain("release:refused");
      yield* serve(
        kit,
        Effect.gen(function* () {
          const workflows = yield* Workflows.Workflows;
          expect(ended((yield* workflows.get(call.childRunId!)).run)).toBe(true);
        }),
      );
      expect(kit.agents.countFor("work")).toBe(1);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "reattaches a replayed admitted call to its recorded child without passing the fence",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      installScriptHooks(recordingHooks().hooks);
      const first = yield* heldCall(kit);
      let fenced = 0;
      const seen = recordingHooks({
        fence: () => {
          fenced += 1;
          return Effect.succeed({ ok: false, reason: "its slot is bound" });
        },
      });
      installScriptHooks(seen.hooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* until(() => seen.log.some((line) => line.startsWith("bind:")));
        }),
      );
      const call = yield* callOf(kit, first.runId);
      const attempt = yield* kit
        .inspect((store) => store.attempt(first.runId, call.callName!))
        .pipe(Effect.orDie);
      expect(fenced).toBe(0);
      expect(seen.log).not.toContain(`admit:${call.callName}`);
      expect(seen.log).not.toContain("release:refused");
      expect(seen.log).toContain(`bind:${call.childRunId}`);
      expect(attempt).toMatchObject({ status: "admitted", childRunId: call.childRunId });
      expect(kit.agents.countFor("work")).toBe(1);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

const unboundChildOf = (kit: Kit, runId: string) =>
  Effect.gen(function* () {
    const call = yield* callOf(kit, runId);
    const body = call.body as { readonly call: Schema.Json };
    return yield* kit.seedChildUnderKey(runId, call.callName!, body.call);
  });

const bindingThenRefusing = (kit: Kit, runId: string, name: string, child: string) =>
  kit
    .inspect((store) => store.bindAttemptChild(runId, name, child))
    .pipe(Effect.orDie, Effect.as({ ok: false, reason: "the tree is full" } as const));

it.effect(
  "adopts a child that binds itself under the start key while repair is refused admission",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
      const first = yield* crashedCall(kit);
      const call = yield* callOf(kit, first.runId);
      expect(call.childRunId).toBeNull();
      const child = yield* unboundChildOf(kit, first.runId);
      const seen = recordingHooks({
        admit: () => bindingThenRefusing(kit, first.runId, call.callName!, child),
      });
      installScriptHooks(seen.hooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* until(() => seen.log.includes(`bind:${child}`));
        }),
      );
      const replayed = yield* callOf(kit, first.runId);
      expect(replayed.childRunId).toBe(child);
      expect(replayed.body).not.toHaveProperty("startRefused");
      expect(seen.log).not.toContain("release:refused");
      const attempt = yield* kit
        .inspect((store) => store.attempt(first.runId, call.callName!))
        .pipe(Effect.orDie);
      expect(attempt?.childRunId).toBe(child);
      expect(attempt?.status).not.toBe("refused");
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "refuses an unbound replayed call at a full tree, and its start-key child can no longer bind",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
      const first = yield* crashedCall(kit);
      const call = yield* callOf(kit, first.runId);
      const child = yield* unboundChildOf(kit, first.runId);
      const seen = treeFull([]);
      installScriptHooks(seen.hooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* until(() => seen.log.includes("release:refused"));
        }),
      );
      expect((yield* callOf(kit, first.runId)).body).toMatchObject({
        startRefused: { reason: "the tree is full" },
      });
      expect(
        yield* kit
          .inspect((store) => store.bindAttemptChild(first.runId, call.callName!, child))
          .pipe(Effect.orDie),
      ).toBe(false);
      expect(kit.agents.countFor("x")).toBe(0);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "checks the fence before a drain starts an admitted call whose agent was never recorded",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
      installScriptHooks(recordingHooks().hooks);
      const first = yield* crashedCall(kit);
      const before = yield* callOf(kit, first.runId);
      expect(
        yield* kit
          .inspect((store) => store.attempt(first.runId, before.callName!))
          .pipe(Effect.orDie),
      ).toMatchObject({ status: "admitted", reservationId: "res-1" });
      const seen = recordingHooks({
        fence: () => Effect.succeed({ ok: false, reason: "this subtree is being cancelled" }),
      });
      const attempt = yield* drainAfterCrash(kit, first.runId, seen.hooks);
      expect(kit.agents.countFor("x")).toBe(0);
      expect(attempt?.status).toBe("refused");
      expect(seen.log).toContain("release:refused");
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("persists the cancelling settle when the cancel fence trips during a drain", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
    installScriptHooks(recordingHooks().hooks);
    const first = yield* crashedCall(kit);
    const before = yield* callOf(kit, first.runId);
    expect(
      yield* kit
        .inspect((store) => store.attempt(first.runId, before.callName!))
        .pipe(Effect.orDie),
    ).toMatchObject({ status: "admitted", reservationId: "res-1" });
    const seen = recordingHooks({
      fence: () =>
        Effect.succeed({ ok: false, reason: "this subtree is being cancelled", cancelling: true }),
    });
    const attempt = yield* drainAfterCrash(kit, first.runId, seen.hooks);
    expect(kit.agents.countFor("x")).toBe(0);
    expect(attempt).toMatchObject({
      status: "stopped",
      refusal: { kind: "refused", reason: ANCESTOR_CANCELLING },
    });
    const releases = seen.log.filter((line) => line.startsWith("release:"));
    expect(releases[0]).toBe("release:cancelling");
    expect(releases).not.toContain("release:refused");
    const settle = yield* kit
      .inspect((store) => store.settleOf(first.runId, before.callName!))
      .pipe(Effect.orDie);
    expect(settle?.body).toEqual({ outcome: { ok: false, reason: ANCESTOR_CANCELLING } });
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "persists the recorded cancelling settle when an already-stopped attempt enters drain",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
      installScriptHooks(recordingHooks().hooks);
      const first = yield* crashedCall(kit);
      const before = yield* callOf(kit, first.runId);
      yield* kit
        .inspect((store) =>
          store.closeUnboundAttempt(
            first.runId,
            before.callName!,
            {
              status: "stopped",
              refusal: { kind: "refused", reason: ANCESTOR_CANCELLING },
            },
            before.callName!,
          ),
        )
        .pipe(Effect.orDie);
      const seen = recordingHooks();
      const attempt = yield* drainAfterCrash(kit, first.runId, seen.hooks);
      expect(kit.agents.countFor("x")).toBe(0);
      expect(attempt).toMatchObject({
        status: "stopped",
        refusal: { kind: "refused", reason: ANCESTOR_CANCELLING },
      });
      expect(seen.log.filter((line) => line.startsWith("release:"))).toEqual([
        "release:cancelling",
      ]);
      const settle = yield* kit
        .inspect((store) => store.settleOf(first.runId, before.callName!))
        .pipe(Effect.orDie);
      expect(settle?.body).toEqual({ outcome: { ok: false, reason: ANCESTOR_CANCELLING } });
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "retries drain instead of persisting a refusal settle while reservation release fails",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
      installScriptHooks(recordingHooks().hooks);
      const first = yield* crashedCall(kit);
      const before = yield* callOf(kit, first.runId);
      yield* kit
        .inspect((store) =>
          store.closeUnboundAttempt(
            first.runId,
            before.callName!,
            {
              status: "stopped",
              refusal: { kind: "refused", reason: ANCESTOR_CANCELLING },
            },
            before.callName!,
          ),
        )
        .pipe(Effect.orDie);
      let failReleases = 1;
      const failedOnce = yield* Deferred.make<void>();
      const allowRetry = yield* Deferred.make<void>();
      const seen = recordingHooks();
      const flakyHooks: ScriptHooks = {
        ...seen.hooks,
        release: (attempt, reason) =>
          failReleases > 0
            ? Effect.sync(() => {
                failReleases -= 1;
                seen.log.push(`release-failed:${reason}`);
              }).pipe(
                Effect.andThen(Deferred.succeed(failedOnce, undefined)),
                Effect.andThen(
                  Effect.fail(new Store.WorkflowsStoreError({ message: "orch sqlite busy" })),
                ),
              )
            : Deferred.await(allowRetry).pipe(Effect.andThen(seen.hooks.release(attempt, reason))),
      };
      yield* kit
        .inspect((store) =>
          store.stopping(first.runId, ["running"], "completed", '{"ok":true,"result":1}'),
        )
        .pipe(Effect.orDie);
      installScriptHooks(flakyHooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* Deferred.await(failedOnce);
          // The settle must not be written before release succeeds; retry on backstop finishes both.
          const midSettle = yield* kit
            .inspect((store) => store.settleOf(first.runId, before.callName!))
            .pipe(Effect.orDie);
          expect(midSettle).toBeNull();
          yield* Deferred.succeed(allowRetry, undefined);
          yield* TestClock.adjust("1 minute");
          expect(yield* finished(first.runId)).toMatchObject({ status: "completed", result: 1 });
        }),
      );
      expect(seen.log.filter((line) => line.startsWith("release"))).toEqual([
        "release-failed:cancelling",
        "release:cancelling",
      ]);
      const settle = yield* kit
        .inspect((store) => store.settleOf(first.runId, before.callName!))
        .pipe(Effect.orDie);
      expect(settle?.body).toEqual({ outcome: { ok: false, reason: ANCESTOR_CANCELLING } });
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "retries drain before persisting settle when drain detects cancellation and release fails",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
      installScriptHooks(recordingHooks().hooks);
      const first = yield* crashedCall(kit);
      const before = yield* callOf(kit, first.runId);
      let failReleases = 1;
      const failedOnce = yield* Deferred.make<void>();
      const allowRetry = yield* Deferred.make<void>();
      const seen = recordingHooks({
        fence: () =>
          Effect.succeed({
            ok: false,
            reason: "this subtree is being cancelled",
            cancelling: true,
          }),
      });
      const flakyHooks: ScriptHooks = {
        ...seen.hooks,
        release: (attempt, reason) =>
          failReleases > 0
            ? Effect.sync(() => {
                failReleases -= 1;
                seen.log.push(`release-failed:${reason}`);
              }).pipe(
                Effect.andThen(Deferred.succeed(failedOnce, undefined)),
                Effect.andThen(
                  Effect.fail(new Store.WorkflowsStoreError({ message: "orch sqlite busy" })),
                ),
              )
            : Deferred.await(allowRetry).pipe(Effect.andThen(seen.hooks.release(attempt, reason))),
      };
      yield* kit
        .inspect((store) =>
          store.stopping(first.runId, ["running"], "completed", '{"ok":true,"result":1}'),
        )
        .pipe(Effect.orDie);
      installScriptHooks(flakyHooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* Deferred.await(failedOnce);
          const midSettle = yield* kit
            .inspect((store) => store.settleOf(first.runId, before.callName!))
            .pipe(Effect.orDie);
          expect(midSettle).toBeNull();
          yield* Deferred.succeed(allowRetry, undefined);
          yield* TestClock.adjust("1 minute");
          expect(yield* finished(first.runId)).toMatchObject({ status: "completed", result: 1 });
        }),
      );
      expect(seen.log.filter((line) => line.startsWith("release"))).toEqual([
        "release-failed:cancelling",
        "release:cancelling",
      ]);
      const settle = yield* kit
        .inspect((store) => store.settleOf(first.runId, before.callName!))
        .pipe(Effect.orDie);
      expect(settle?.body).toEqual({ outcome: { ok: false, reason: ANCESTOR_CANCELLING } });
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "still runs strict release before settle when an already-stopped cancellation row has null reservationId",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
      const first = yield* crashedCall(kit);
      const before = yield* callOf(kit, first.runId);
      yield* kit
        .inspect((store) =>
          store.closeUnboundAttempt(
            first.runId,
            before.callName!,
            {
              status: "stopped",
              refusal: { kind: "refused", reason: ANCESTOR_CANCELLING },
            },
            before.callName!,
          ),
        )
        .pipe(Effect.orDie);
      const beforeDrain = yield* kit
        .inspect((store) => store.attempt(first.runId, before.callName!))
        .pipe(Effect.orDie);
      expect(beforeDrain?.reservationId).toBeNull();
      let failReleases = 1;
      const failedOnce = yield* Deferred.make<void>();
      const allowRetry = yield* Deferred.make<void>();
      const seen = recordingHooks();
      const flakyHooks: ScriptHooks = {
        ...seen.hooks,
        release: (attempt, reason) =>
          failReleases > 0
            ? Effect.sync(() => {
                failReleases -= 1;
                seen.log.push(`release-failed:${reason}`);
              }).pipe(
                Effect.andThen(Deferred.succeed(failedOnce, undefined)),
                Effect.andThen(
                  Effect.fail(new Store.WorkflowsStoreError({ message: "orch sqlite busy" })),
                ),
              )
            : Deferred.await(allowRetry).pipe(Effect.andThen(seen.hooks.release(attempt, reason))),
      };
      yield* kit
        .inspect((store) =>
          store.stopping(first.runId, ["running"], "completed", '{"ok":true,"result":1}'),
        )
        .pipe(Effect.orDie);
      installScriptHooks(flakyHooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          yield* Deferred.await(failedOnce);
          const midSettle = yield* kit
            .inspect((store) => store.settleOf(first.runId, before.callName!))
            .pipe(Effect.orDie);
          expect(midSettle).toBeNull();
          yield* Deferred.succeed(allowRetry, undefined);
          yield* TestClock.adjust("1 minute");
          expect(yield* finished(first.runId)).toMatchObject({ status: "completed", result: 1 });
        }),
      );
      expect(seen.log.filter((line) => line.startsWith("release"))).toEqual([
        "release-failed:cancelling",
        "release:cancelling",
      ]);
      const settle = yield* kit
        .inspect((store) => store.settleOf(first.runId, before.callName!))
        .pipe(Effect.orDie);
      expect(settle?.body).toEqual({ outcome: { ok: false, reason: ANCESTOR_CANCELLING } });
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("settles a journaled call as ScriptStopping on drain without starting its agent", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
    const first = yield* crashedCall(kit);
    const before = yield* callOf(kit, first.runId);
    expect(
      yield* kit
        .inspect((store) => store.attempt(first.runId, before.callName!))
        .pipe(Effect.orDie),
    ).toMatchObject({ status: "journaled", reservationId: null });
    let fenced = 0;
    const seen = recordingHooks({
      fence: () => {
        fenced += 1;
        return Effect.succeed({ ok: true });
      },
    });
    const attempt = yield* drainAfterCrash(kit, first.runId, seen.hooks);
    expect(kit.agents.countFor("x")).toBe(0);
    expect(fenced).toBe(0);
    expect(attempt?.status).toBe("stopped");
    expect(seen.log).toContain("release:stopped");
    const settle = yield* kit
      .inspect((store) => store.settleOf(first.runId, before.callName!))
      .pipe(Effect.orDie);
    expect(settle?.body).toMatchObject({ error: { name: "ScriptStopping" } });
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("adopts a start-key child that binds while the drain's fence refuses, and stops it", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup({ crashOnce: ["umcode-agent"] });
    installScriptHooks(recordingHooks().hooks);
    const first = yield* crashedCall(kit);
    const call = yield* callOf(kit, first.runId);
    const child = yield* unboundChildOf(kit, first.runId);
    const seen = recordingHooks({
      fence: () => bindingThenRefusing(kit, first.runId, call.callName!, child),
    });
    const attempt = yield* drainAfterCrash(kit, first.runId, seen.hooks);
    expect(attempt).toMatchObject({ status: "stopped", childRunId: child });
    expect(seen.log).toContain(`bind:${child}`);
    expect(seen.log).not.toContain("release:refused");
    expect((yield* callOf(kit, first.runId)).body).not.toHaveProperty("startRefused");
    yield* serve(
      kit,
      Effect.gen(function* () {
        const workflows = yield* Workflows.Workflows;
        expect(ended((yield* workflows.get(child)).run)).toBe(true);
      }),
    );
    expect(kit.agents.countFor("x")).toBe(0);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

const PRIMARY = { instanceId: "claudeAgent", model: "claude-opus" };
const FALLBACK = { instanceId: "codex", model: "gpt-5" };

const routedHooks = (kit: Kit, onRetry: () => void = () => {}) => {
  const routes: Array<ScriptRouteRequest> = [];
  const seen = recordingHooks({
    admit: (attempt) =>
      Effect.sync(() => {
        seen.log.push(`admit:${attempt.attemptKey}`);
        return { ok: true, reservationId: `res:${attempt.attemptKey}` } as const;
      }),
    route: (request) =>
      Effect.sync(() => {
        routes.push(request);
        const retry = (request.failed?.length ?? 0) > 0;
        if (retry) onRetry();
        return {
          kind: "routed",
          routeJson: jsonText({ entryIndex: retry ? 1 : 0 }),
          chainLength: 2,
          target: retry ? FALLBACK : PRIMARY,
        } as const;
      }),
    classify: (threadId) =>
      Effect.succeed({
        preExecution:
          threadId !== null && (kit.threads.state.turnsFor(threadId) ?? []).length === 0,
      }),
  });
  return { ...seen, routes };
};

const callEvents = (kit: Kit, runId: string, name: string) =>
  Effect.map(eventsOf(kit, runId), (events) => {
    const of = (kind: string) =>
      events.filter((event) => event.kind === kind && event.callName === name);
    return { calls: of("call"), settles: of("settle"), budgets: of("budget") };
  });

const attemptsOf = (kit: Kit, runId: string, name: string) =>
  kit.inspect((store) => store.attemptsOf(runId, name)).pipe(Effect.orDie);

it.effect(
  "retries a routed start refusal on the next target, admitting and charging each attempt once",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.faults.failAgentStart = 1;
      const seen = routedHooks(kit);
      installScriptHooks(seen.hooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId } = yield* kit.submit(
            `return await agent("x", { label: "x", role: "reviewer" });`,
          );
          expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "PONG" });
          const name = (yield* callOf(kit, runId)).callName!;
          yield* until(() => seen.log.filter((line) => line === "release:terminal").length === 2);
          const rows = yield* attemptsOf(kit, runId, name);
          expect(rows.map((row) => [row.attemptKey, row.reservationId, row.charged])).toEqual([
            [name, `res:${name}`, true],
            [`${name}~a1`, `res:${name}~a1`, true],
          ]);
          for (const row of rows) expect(row.payloadHash).toBe(hashOf(JSON.parse(row.payloadJson)));
          expect(JSON.parse(rows[1]!.decisionJson!)).toMatchObject({
            failedAttempt: 0,
            reason: "start_refused",
          });
          expect(rows[1]!.status).toBe("settled");
          expect(seen.routes[1]!.failed).toEqual([
            { providerInstanceId: "claudeAgent", model: "claude-opus", reason: "start_refused" },
          ]);
          expect(seen.log.filter((line) => line.startsWith("admit:"))).toEqual([
            `admit:${name}`,
            `admit:${name}~a1`,
          ]);
          const events = yield* callEvents(kit, runId, name);
          expect([events.calls.length, events.settles.length, events.budgets.length]).toEqual([
            1, 1, 1,
          ]);
        }),
      );
      expect(kit.agents.starts.map((start) => start.model?.model)).toEqual(["gpt-5"]);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect.each([
  ["retries a quota failure with no provider turn", [], ["claude-opus", "gpt-5"], "PONG"],
  ["keeps a failure after a provider turn", [usageTurn(4, 3)], ["claude-opus"], null],
] as const)("%s", ([, turns, models, result]) =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.answer("x", { ending: "failed", detail: "usage limit reached" });
    kit.usage.set("x", turns);
    const seen = routedHooks(kit, () => kit.agents.answer("x", {}));
    installScriptHooks(seen.hooks);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return await agent("x", { label: "x", role: "reviewer" });`,
        );
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result });
        const name = (yield* callOf(kit, runId)).callName!;
        const rows = yield* attemptsOf(kit, runId, name);
        expect(rows).toHaveLength(models.length);
        expect(rows.every((row) => row.childRunId !== null)).toBe(true);
        const events = yield* callEvents(kit, runId, name);
        expect([events.calls.length, events.settles.length, events.budgets.length]).toEqual([
          1, 1, 1,
        ]);
      }),
    );
    expect([...new Set(kit.agents.starts.map((start) => start.model?.model))]).toEqual(models);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("replays a retried call after a restart without routing or starting it again", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.faults.failAgentStart = 1;
    const gate = kit.agents.hold("x");
    const seen = routedHooks(kit);
    installScriptHooks(seen.hooks);
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(
          `return await agent("x", { label: "x", role: "reviewer" });`,
        );
        yield* until(() => kit.agents.countFor("x") === 1);
        return submitted;
      }),
    );
    const name = (yield* callOf(kit, first.runId)).callName!;
    const before = yield* attemptsOf(kit, first.runId, name);
    const routed = seen.routes.length;
    yield* serve(
      kit,
      Effect.gen(function* () {
        yield* gate.release({ reply: "reviewed" });
        expect(yield* finished(first.runId)).toMatchObject({
          status: "completed",
          result: "reviewed",
        });
      }),
    );
    const after = yield* attemptsOf(kit, first.runId, name);
    expect(after.map((row) => [row.attemptKey, row.childRunId, row.payloadHash])).toEqual(
      before.map((row) => [row.attemptKey, row.childRunId, row.payloadHash]),
    );
    expect(seen.routes).toHaveLength(routed);
    expect(kit.agents.starts.map((start) => start.model?.model)).toEqual(["gpt-5"]);
    const events = yield* callEvents(kit, first.runId, name);
    expect([events.calls.length, events.settles.length, events.budgets.length]).toEqual([1, 1, 1]);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "settles a routed call whose fence refused it after a crash before the settle, never retrying",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.faults.dieAppendSettle = true;
      let fenced = 0;
      const seen = routedHooks(kit);
      installScriptHooks({
        ...seen.hooks,
        fence: () =>
          Effect.sync(() =>
            ++fenced === 1
              ? { ok: false, reason: "this subtree is being cancelled." }
              : { ok: true },
          ),
      });
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId } = yield* kit.submit(
            `return await agent("x", { label: "x", role: "reviewer" });`,
          );
          expect(yield* finished(runId)).toMatchObject({ status: "completed", result: null });
          expect(kit.faults.dieAppendSettle).toBe(false);
          const name = (yield* callOf(kit, runId)).callName!;
          const rows = yield* attemptsOf(kit, runId, name);
          expect(rows.map((row) => [row.attemptKey, row.status, row.refusal?.kind])).toEqual([
            [name, "refused", "refused"],
          ]);
          expect(seen.routes).toHaveLength(1);
          const events = yield* callEvents(kit, runId, name);
          expect([events.calls.length, events.settles.length, events.budgets.length]).toEqual([
            1, 1, 0,
          ]);
        }),
      );
      expect(kit.agents.starts).toHaveLength(0);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "charges a call exhausted by two start refusals with one budget event and its settle",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.usage.set("p1", [usageTurn(60, 50)]);
      const gate = kit.agents.hold("p1");
      const seen = routedHooks(kit);
      installScriptHooks(seen.hooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId } = yield* kit.submit(
            `await agent("p1", { label: "one" });
           return [await agent("x", { label: "x", role: "reviewer" }), budget.spent()];`,
            { tokenBudget: 1000 },
          );
          yield* until(() => kit.agents.countFor("p1") === 1);
          kit.faults.failAgentStart = 2;
          yield* gate.release({});
          expect(yield* finished(runId)).toMatchObject({
            status: "completed",
            result: [null, 110],
          });
          const name = (yield* kit.inspect((store) => store.calls(runId)).pipe(Effect.orDie)).find(
            (event) => event.callName !== null && event.callName.startsWith("x"),
          )!.callName!;
          const rows = yield* attemptsOf(kit, runId, name);
          expect(
            rows.map((row) => [row.attemptKey, row.status, row.charged, row.refusal?.kind]),
          ).toEqual([
            [name, "settled", true, "start_refused"],
            [`${name}~a1`, "refused", true, "start_refused"],
          ]);
          const events = yield* callEvents(kit, runId, name);
          expect([events.calls.length, events.settles.length, events.budgets.length]).toEqual([
            1, 1, 1,
          ]);
          expect(events.budgets[0]!.body).toMatchObject({ delta: 0, spent: 110 });
          expect(yield* kit.inspect((store) => store.spentTotal(runId)).pipe(Effect.orDie)).toBe(
            110,
          );
        }),
      );
      expect(kit.agents.starts.map((start) => start.model?.model)).toEqual([undefined]);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("never retries a failed worker whose run cannot be read", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.answer("x", { ending: "failed", detail: "usage limit reached" });
    kit.faults.failAgentReads = 1;
    const seen = routedHooks(kit, () => kit.agents.answer("x", {}));
    installScriptHooks({
      ...seen.hooks,
      classify: (threadId) => Effect.succeed({ preExecution: threadId === null }),
    });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return await agent("x", { label: "x", role: "reviewer" });`,
        );
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: null });
        expect(kit.faults.failAgentReads).toBe(0);
        const name = (yield* callOf(kit, runId)).callName!;
        expect(yield* attemptsOf(kit, runId, name)).toHaveLength(1);
      }),
    );
    expect([...new Set(kit.agents.starts.map((start) => start.model?.model))]).toEqual([
      "claude-opus",
    ]);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "sends the target a chainless role would inherit with excludeModels, null when unknown",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      const routes: Array<ScriptRouteRequest> = [];
      installScriptHooks(
        recordingHooks({
          route: (request) =>
            Effect.sync(() => {
              routes.push(request);
              return { kind: "refused", message: "excluded" } as const;
            }),
        }).hooks,
      );
      const script = `try { await agent("x", { label: "x", role: "reviewer", excludeModels: ["gpt-5"] }); } catch (error) { return error.name; }`;
      yield* serve(
        kit,
        Effect.gen(function* () {
          const first = yield* kit.submit(script);
          expect(yield* finished(first.runId)).toMatchObject({ result: "AgentRoleError" });
          kit.defaults.model = undefined;
          const second = yield* kit.submit(script);
          expect(yield* finished(second.runId)).toMatchObject({ result: "AgentRoleError" });
        }),
      );
      expect(routes.map((request) => request.inherited)).toEqual([
        { instanceId: "codex", model: "gpt-5" },
        null,
      ]);
      expect(kit.agents.starts).toHaveLength(0);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("never retries a failed worker whose step has no thread link yet", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    kit.agents.answer("x", { ending: "failed", detail: "usage limit reached" });
    kit.usage.set("x", [usageTurn(4, 3)]);
    kit.faults.dropStepThreads = true;
    const seen = routedHooks(kit, () => kit.agents.answer("x", {}));
    installScriptHooks({
      ...seen.hooks,
      classify: () => Effect.succeed({ preExecution: true }),
    });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return await agent("x", { label: "x", role: "reviewer" });`,
        );
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: null });
        const name = (yield* callOf(kit, runId)).callName!;
        expect(yield* attemptsOf(kit, runId, name)).toHaveLength(1);
      }),
    );
    expect([...new Set(kit.agents.starts.map((start) => start.model?.model))]).toEqual([
      "claude-opus",
    ]);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "settles a routed call refused before admission after a crash before the settle, never admitting it",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.faults.dieAppendSettle = true;
      let admitted = 0;
      const seen = routedHooks(kit);
      installScriptHooks({
        ...seen.hooks,
        admit: (attempt) =>
          Effect.sync(() =>
            ++admitted === 1
              ? { ok: false, reason: "this subtree is being cancelled." }
              : { ok: true, reservationId: `res:${attempt.attemptKey}` },
          ),
      });
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId } = yield* kit.submit(
            `return await agent("x", { label: "x", role: "reviewer" });`,
          );
          expect(yield* finished(runId)).toMatchObject({ status: "completed", result: null });
          expect(kit.faults.dieAppendSettle).toBe(false);
          const name = (yield* callOf(kit, runId)).callName!;
          const rows = yield* attemptsOf(kit, runId, name);
          expect(rows.map((row) => [row.attemptKey, row.status, row.refusal?.kind])).toEqual([
            [name, "refused", "refused"],
          ]);
          expect(admitted).toBe(1);
        }),
      );
      expect(kit.agents.starts).toHaveLength(0);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

const seedAttempts = (kit: Kit, runId: string, retries: number, delta: number) =>
  kit.sql(
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (let index = 0; index < retries; index++) {
        const call = `sibling-${Math.floor(index / 3)}`;
        const attempt = (index % 3) + 1;
        yield* sql`INSERT INTO fork_wf_attempts (run_id, call_name, attempt_index, attempt_key,
            payload_json, payload_hash, status, token_delta, charged, created_at, updated_at)
          VALUES (${runId}, ${call}, ${attempt}, ${`${call}~a${attempt}`}, '{}', 'h', 'settled',
            ${index === 0 ? delta : 0}, 1, '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')`;
      }
    }),
  );

it.effect.each([
  ["refuses a live call against a sibling's journaled retry charge", 1, 110, "BudgetExceeded"],
  ["counts journaled retries toward the agent() call limit", 999, 0, "at most 1000 times"],
] as const)("%s on a replay", ([, retries, delta, message]) =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const parked = yield* Deferred.make<void>();
    let routed = 0;
    installScriptHooks(
      recordingHooks({
        route: () =>
          ++routed === 1
            ? Deferred.succeed(parked, undefined).pipe(Effect.andThen(Effect.never))
            : Effect.succeed({
                kind: "routed",
                routeJson: jsonText({ entryIndex: 0 }),
                chainLength: 1,
                target: PRIMARY,
              } as const),
      }).hooks,
    );
    const script = `await agent("a", { label: "a" });
      try { return await agent("c", { label: "c", role: "reviewer" }); } catch (error) { return error.message; }`;
    const first = yield* serve(
      kit,
      Effect.gen(function* () {
        const submitted = yield* kit.submit(script, { tokenBudget: 100 });
        yield* Deferred.await(parked);
        return submitted;
      }),
    );
    yield* seedAttempts(kit, first.runId, retries, delta);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const done = yield* finished(first.runId);
        expect(done).toMatchObject({ status: "completed" });
        expect(String(done.result)).toContain(message);
      }),
    );
    expect(kit.agents.countFor("c")).toBe(0);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("pins the target a chainless role validated, whatever the default turns into", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    installScriptHooks(
      recordingHooks({
        route: (request) =>
          Effect.sync(() => {
            expect(request.inherited).toEqual({ instanceId: "codex", model: "gpt-5" });
            kit.defaults.model = PRIMARY;
            return {
              kind: "routed",
              routeJson: jsonText({ via: "unconfigured", target: null }),
              chainLength: 0,
              target: null,
            } as const;
          }),
      }).hooks,
    );
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(
          `return await agent("x", { label: "x", role: "reviewer", excludeModels: ["claude-opus"] });`,
        );
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "PONG" });
      }),
    );
    expect(kit.agents.starts.map((start) => start.model)).toEqual([
      { instanceId: "codex", model: "gpt-5" },
    ]);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

const untilStore = <E>(
  kit: Kit,
  check: (store: Store.WorkflowsJobStore["Service"]) => Effect.Effect<boolean, E>,
) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 1500; attempt++) {
      if (yield* kit.inspect(check).pipe(Effect.orDie)) return;
      yield* real(20);
    }
    return yield* Effect.die("store condition never held");
  });

const attemptsByLabel = (kit: Kit, runId: string) =>
  kit
    .inspect((store) => store.allAttemptsOfRun(runId))
    .pipe(
      Effect.orDie,
      Effect.map((rows) => new Map(rows.map((row) => [row.callName, row] as const))),
    );

const logTexts = (kit: Kit, runId: string) =>
  kit
    .inspect((store) => store.recentLogs(runId, 50))
    .pipe(
      Effect.orDie,
      Effect.map((rows) => rows.map((row) => (row.body as { readonly text: string }).text)),
    );

const pause = (kit: Kit, runId: string) =>
  kit.inspect((store) => store.pauseJob(runId, "owner")).pipe(Effect.orDie);

const resume = (kit: Kit, runId: string) =>
  kit
    .inspect((store) =>
      resumeScriptRun(runId).pipe(Effect.provideService(Store.WorkflowsJobStore, store)),
    )
    .pipe(Effect.orDie);

const keyedHooks = (over: Partial<ScriptHooks> = {}) => {
  const log: Array<string> = [];
  const hooks: ScriptHooks = {
    admit: (attempt) =>
      Effect.sync(() => {
        log.push(`admit:${attempt.attemptKey}`);
        return { ok: true, reservationId: `res:${attempt.attemptKey}` } as const;
      }),
    fence: () => Effect.succeed({ ok: true }),
    bind: (attempt) => Effect.sync(() => void log.push(`bind:${attempt.attemptKey}`)),
    release: (attempt, reason) =>
      Effect.sync(() => void log.push(`release:${attempt.attemptKey}:${reason}`)),
    ...over,
  };
  return { hooks, log };
};

it.effect(
  "holds calls decided after a pause, keeps settles and logs flowing, and resume admits them in order",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      const work = kit.agents.hold("work");
      const seen = keyedHooks();
      const admit = seen.hooks.admit;
      let paused = false;
      installScriptHooks({
        ...seen.hooks,
        admit: (attempt) =>
          !paused && attempt.attemptKey.startsWith("first")
            ? Effect.sync(() => void (paused = true)).pipe(
                Effect.andThen(pause(kit, attempt.scriptRunId)),
                Effect.andThen(admit(attempt)),
              )
            : admit(attempt),
      });
      yield* serve(
        kit,
        Effect.gen(function* () {
          const { runId } = yield* kit.submit(`
            const w = agent("work", { label: "work" });
            const a = agent("first", { label: "first" });
            const b = agent("second", { label: "second" });
            log("issued");
            log("work settled " + (await w));
            return [await a, await b].join(",");
          `);
          yield* untilStore(kit, (store) =>
            store.heldCountsOfRun(runId).pipe(Effect.map((held) => held.paused === 2)),
          );
          const held = yield* attemptsByLabel(kit, runId);
          const first = [...held.values()].find((row) => row.callName.startsWith("first"))!;
          const second = [...held.values()].find((row) => row.callName.startsWith("second"))!;
          expect(first).toMatchObject({
            status: "held",
            holdReason: "paused",
            reservationId: null,
          });
          expect(second).toMatchObject({ status: "held", holdReason: "paused" });
          expect(seen.log).toContain(`release:${first.attemptKey}:held`);
          expect(seen.log).not.toContain(`admit:${second.attemptKey}`);
          yield* work.release({ reply: "W" });
          yield* untilStore(kit, (store) =>
            store
              .recentLogs(runId, 50)
              .pipe(
                Effect.map((rows) =>
                  rows.some((row) => (row.body as { text: string }).text === "work settled W"),
                ),
              ),
          );
          expect(yield* logTexts(kit, runId)).toEqual(["issued", "work settled W"]);
          expect(kit.agents.countFor("first") + kit.agents.countFor("second")).toBe(0);
          const before = seen.log.length;
          expect(yield* resume(kit, runId)).toMatchObject({ paused: false });
          expect(yield* finished(runId)).toMatchObject({
            status: "completed",
            result: "PONG,PONG",
          });
          expect(seen.log.slice(before).filter((line) => line.startsWith("admit:"))).toEqual([
            `admit:${first.attemptKey}`,
            `admit:${second.attemptKey}`,
          ]);
        }),
      );
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("starts an attempt whose decision committed before the pause", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const gate = kit.agents.hold("x");
    installScriptHooks(keyedHooks().hooks);
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return await agent("x", { label: "x" });`);
        yield* until(() => kit.agents.countFor("x") === 1);
        yield* pause(kit, runId);
        const [row] = [...(yield* attemptsByLabel(kit, runId)).values()];
        expect(row).toMatchObject({ status: "admitted", holdReason: null });
        yield* gate.release({ reply: "done" });
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "done" });
      }),
    );
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("holds calls at a full tree and admits them in call order once a slot frees", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const capacity = { free: 0 };
    const seen = keyedHooks();
    installScriptHooks({
      ...seen.hooks,
      admit: (attempt) =>
        Effect.sync(() => {
          seen.log.push(`admit:${attempt.attemptKey}`);
          if (capacity.free === 0) {
            return { ok: false, hold: "capacity", reason: "the tree is full" } as const;
          }
          capacity.free -= 1;
          return { ok: true, reservationId: `res:${attempt.attemptKey}` } as const;
        }),
    });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`
          const a = agent("a", { label: "a" });
          const b = agent("b", { label: "b" });
          log("both issued");
          return [await a, await b].length;
        `);
        yield* untilStore(kit, (store) =>
          store.heldCountsOfRun(runId).pipe(Effect.map((held) => held.capacity === 2)),
        );
        yield* untilStore(kit, (store) =>
          store.recentLogs(runId, 50).pipe(Effect.map((rows) => rows.length === 1)),
        );
        expect(yield* logTexts(kit, runId)).toEqual(["both issued"]);
        expect(seen.log.some((line) => line.startsWith("release:"))).toBe(false);
        const before = seen.log.length;
        capacity.free = 1;
        capacityFreed();
        yield* until(() => kit.agents.countFor("a") === 1);
        expect(kit.agents.countFor("b")).toBe(0);
        capacity.free = 1;
        capacityFreed();
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: 2 });
        const admits = seen.log.slice(before).filter((line) => line.startsWith("admit:"));
        expect(admits[0]).toMatch(/^admit:a/);
        expect(admits.at(-1)).toMatch(/^admit:b/);
      }),
    );
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect(
  "keeps a pause across a restart, starts the admitted call regardless, holds the rest, and a stop settles them",
  () =>
    Effect.gen(function* () {
      const { kit } = yield* setup();
      kit.agents.hold("adm");
      const first = keyedHooks();
      installScriptHooks({
        ...first.hooks,
        fence: (attempt) => pause(kit, attempt.scriptRunId).pipe(Effect.andThen(Effect.never)),
      });
      const script = `
        const a = agent("adm", { label: "adm" });
        const h = agent("held", { label: "held" });
        return [await a, await h].length;
      `;
      const { runId } = yield* serve(
        kit,
        Effect.gen(function* () {
          const submitted = yield* kit.submit(script);
          yield* untilJob(kit, submitted.startKey, (job) => job?.pausedAt != null);
          return submitted;
        }),
      );
      const crashed = yield* attemptsByLabel(kit, runId);
      expect([...crashed.values()]).toMatchObject([
        { status: "admitted", childRunId: null, reservationId: expect.stringMatching(/^res:adm/) },
      ]);
      expect(kit.agents.countFor("adm")).toBe(0);
      const second = keyedHooks();
      installScriptHooks(second.hooks);
      yield* serve(
        kit,
        Effect.gen(function* () {
          const workflows = yield* Workflows.Workflows;
          yield* until(() => kit.agents.countFor("adm") === 1);
          yield* untilStore(kit, (store) =>
            store.heldCountsOfRun(runId).pipe(Effect.map((held) => held.paused === 1)),
          );
          const rows = yield* attemptsByLabel(kit, runId);
          const adm = [...rows.values()].find((row) => row.callName.startsWith("adm"))!;
          const held = [...rows.values()].find((row) => row.callName.startsWith("held"))!;
          expect(adm.childRunId).not.toBeNull();
          expect(yield* workflows.list({ tag: `script:${runId}` })).toHaveLength(1);
          expect(held).toMatchObject({ status: "held", holdReason: "paused" });
          expect(kit.agents.countFor("held")).toBe(0);
          expect(
            (yield* kit.inspect((store) => store.jobByRun(runId)).pipe(Effect.orDie))?.pausedAt,
          ).not.toBeNull();
          yield* workflows.cancel(runId, "stopped by the owner").pipe(Effect.orDie);
          expect((yield* finished(runId)).status).toBe("cancelled");
          yield* untilStore(kit, (store) =>
            store.settleOf(runId, held.callName).pipe(Effect.map((row) => row !== null)),
          );
          const settle = yield* kit
            .inspect((store) => store.settleOf(runId, held.callName))
            .pipe(Effect.orDie);
          expect(settle?.body).toMatchObject({ error: { name: "ScriptStopping" } });
          const after = yield* attemptsByLabel(kit, runId);
          expect(after.get(held.callName)?.status).toBe("stopped");
          expect(
            second.log.filter((line) => line.startsWith(`release:${held.attemptKey}`)),
          ).toEqual([]);
          expect(second.log).not.toContain(`admit:${adm.attemptKey}`);
        }),
      );
      expect(kit.agents.countFor("held")).toBe(0);
    }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("drains a finished script without starting its held call", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const seen = keyedHooks();
    const admit = seen.hooks.admit;
    installScriptHooks({
      ...seen.hooks,
      admit: (attempt) => pause(kit, attempt.scriptRunId).pipe(Effect.andThen(admit(attempt))),
    });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`agent("later", { label: "later" }); return "done";`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "done" });
        const [row] = [...(yield* attemptsByLabel(kit, runId)).values()];
        expect(row?.status).toBe("stopped");
        const settle = yield* kit
          .inspect((store) => store.settleOf(runId, row!.callName))
          .pipe(Effect.orDie);
        expect(settle?.body).toMatchObject({ error: { name: "ScriptStopping" } });
        expect(seen.log.filter((line) => line.startsWith("release:"))).toEqual([
          `release:${row!.attemptKey}:held`,
        ]);
      }),
    );
    expect(kit.agents.countFor("later")).toBe(0);
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("re-decides a call whose last occupied slot freed while it was being held", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const capacity = { free: 0, freedDuringAdmit: false };
    const seen = keyedHooks();
    installScriptHooks({
      ...seen.hooks,
      admit: (attempt) =>
        Effect.sync(() => {
          seen.log.push(`admit:${attempt.attemptKey}`);
          if (capacity.free > 0) {
            capacity.free -= 1;
            return { ok: true, reservationId: `res:${attempt.attemptKey}` } as const;
          }
          if (!capacity.freedDuringAdmit) {
            capacity.freedDuringAdmit = true;
            capacity.free = 1;
            capacityFreed();
          }
          return { ok: false, hold: "capacity", reason: "the tree is full" } as const;
        }),
    });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return await agent("a", { label: "a" });`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "PONG" });
        expect(seen.log.filter((line) => line.startsWith("admit:"))).toHaveLength(2);
        expect(kit.agents.countFor("a")).toBe(1);
      }),
    );
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);

it.effect("re-decides a call held paused when resume commits during its reservation release", () =>
  Effect.gen(function* () {
    const { kit } = yield* setup();
    const seen = keyedHooks();
    const admit = seen.hooks.admit;
    let resumed = false;
    installScriptHooks({
      ...seen.hooks,
      admit: (attempt) =>
        resumed
          ? admit(attempt)
          : pause(kit, attempt.scriptRunId).pipe(Effect.andThen(admit(attempt))),
      release: (attempt, reason) =>
        seen.hooks
          .release(attempt, reason)
          .pipe(
            Effect.andThen(
              reason === "held" && !resumed
                ? Effect.sync(() => void (resumed = true)).pipe(
                    Effect.andThen(resume(kit, attempt.scriptRunId)),
                  )
                : Effect.void,
            ),
          ),
    });
    yield* serve(
      kit,
      Effect.gen(function* () {
        const { runId } = yield* kit.submit(`return await agent("a", { label: "a" });`);
        expect(yield* finished(runId)).toMatchObject({ status: "completed", result: "PONG" });
        expect(resumed).toBe(true);
        expect(seen.log.filter((line) => line.startsWith("admit:"))).toHaveLength(2);
        expect(kit.agents.countFor("a")).toBe(1);
      }),
    );
  }).pipe(ok, Effect.scoped, Effect.ensuring(Effect.sync(() => installScriptHooks(undefined)))),
);
