// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import { expect, it } from "@effect/vitest";
import * as NodeWorkerThreads from "node:worker_threads";

import {
  GLOBAL_ALLOWLIST,
  REALM_WORKER_OPTIONS,
  runWorkflowScript,
  type RealmSession,
} from "./realm.ts";
import { type FromRealm, MAX_SCRIPT_BYTES, type ToRealm } from "./wire.ts";

interface Probe {
  readonly session: RealmSession;
  readonly messages: Array<FromRealm>;
  readonly until: (predicate: (message: FromRealm) => boolean) => Promise<FromRealm>;
}

const open = (script: string, args: unknown = null): Probe => {
  const messages: Array<FromRealm> = [];
  const waiters: Array<{
    predicate: (message: FromRealm) => boolean;
    resolve: (m: FromRealm) => void;
  }> = [];
  const session = runWorkflowScript({
    script,
    args,
    host: {
      onMessage: (message) => {
        messages.push(message);
        for (const waiter of waiters.splice(0)) {
          if (waiter.predicate(message)) waiter.resolve(message);
          else waiters.push(waiter);
        }
      },
    },
  });
  const until = (predicate: (message: FromRealm) => boolean) =>
    new Promise<FromRealm>((resolve) => {
      const found = messages.find(predicate);
      if (found !== undefined) resolve(found);
      else waiters.push({ predicate, resolve });
    });
  return { session, messages, until };
};

const isDone = (message: FromRealm) => message.t === "done" || message.t === "died";
const isIdle = (message: FromRealm) => message.t === "idle";

const finished = async (script: string, args?: unknown) => {
  const probe = open(script, args);
  const message = await probe.until(isDone);
  await probe.session.terminate();
  return message;
};

const resultOf = async (script: string, args?: unknown): Promise<any> => {
  const message = await finished(script, args);
  if (message.t !== "done" || !message.ok)
    throw new Error(`script failed: ${JSON.stringify(message)}`);
  return message.result;
};

const settle = (id: number, outcome: unknown): ToRealm => ({
  t: "settle",
  id,
  value: JSON.stringify(outcome),
});

it("blocks every known way back to the worker realm", async () => {
  const probes = await resultOf(`
    const out = {};
    try { out.ctor = agent.constructor.constructor("return process")(); } catch (error) { out.ctor = error.name; }
    try { out.asyncCtor = (async () => {})().constructor.constructor("return process")(); } catch (error) { out.asyncCtor = error.name; }
    try { out.evalTry = (0, globalThis.eval)("1"); } catch (error) { out.evalTry = error.name; }
    try { out.thisCtor = globalThis.constructor.constructor("return process")(); } catch (error) { out.thisCtor = error.name; }
    out.post = typeof globalThis.post;
    out.main = typeof globalThis.__umcodeMain;
    out.names = Object.getOwnPropertyNames(globalThis);
    out.agentFrozen = Object.isFrozen(agent) && Object.isFrozen(log);
    return out;
  `);
  expect(probes.ctor).toBe("EvalError");
  expect(probes.asyncCtor).toBe("EvalError");
  expect(probes.evalTry).toBe("TypeError");
  expect(probes.thisCtor).toBe("EvalError");
  expect(probes.post).toBe("undefined");
  expect(probes.main).toBe("undefined");
  expect(probes.agentFrozen).toBe(true);
  const allowed = new Set([...GLOBAL_ALLOWLIST, "agent", "log", "args"]);
  expect(probes.names.filter((name: string) => !allowed.has(name))).toEqual([]);
  for (const name of ["agent", "log", "args", "Promise", "JSON"])
    expect(probes.names).toContain(name);
});

it("hides worker frames from Error.prepareStackTrace while a result is delivered", async () => {
  const probe = open(`
    let seen = null;
    Object.defineProperty(Object.prototype, "then", { configurable: true, get() {
      Error.prepareStackTrace = (error, frames) => frames.map((frame) => [typeof frame.getFunction(), typeof frame.getThis(), frame.getFileName()]);
      seen = new Error("probe").stack;
      Error.prepareStackTrace = undefined;
      delete Object.prototype.then;
      return undefined;
    } });
    await agent("x");
    return seen;
  `);
  const call = await probe.until((message) => message.t === "call");
  expect(call.t).toBe("call");
  await probe.until(isIdle);
  probe.session.send(settle(1, { ok: true, value: { a: 1 } }));
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done.t === "done" && done.ok).toBe(true);
  const frames = (done as { result: Array<[string, string, string | null]> }).result;
  expect(frames.length).toBeGreaterThan(0);
  const exposed = frames.filter(
    ([fn, self, file]) =>
      (fn !== "undefined" || self !== "undefined") && file !== "workflow-script.js",
  );
  expect(exposed).toEqual([]);
});

it("hands the script vm-realm errors for a rejected agent()", async () => {
  const probe = open(`
    try { await agent("x"); return "resolved"; } catch (error) {
      return [error instanceof Error, error.name, error.message, Object.getPrototypeOf(error) === Error.prototype, error.constructor === Error];
    }
  `);
  await probe.until((message) => message.t === "call");
  await probe.until(isIdle);
  probe.session.send({ t: "reject", id: 1, name: "AgentSchemaError", message: "bad schema" });
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done).toMatchObject({
    t: "done",
    ok: true,
    result: [true, "AgentSchemaError", "bad schema", true, true],
  });
});

it("starts the worker with an empty env, no exec args and no extra argv", async () => {
  const seen = await new Promise<Record<string, unknown>>((resolve, reject) => {
    const worker = new NodeWorkerThreads.Worker(
      'const { parentPort } = require("node:worker_threads"); parentPort.postMessage(JSON.stringify({ env: process.env, execArgv: process.execArgv, argv: process.argv.slice(2), length: process.argv.length }));',
      REALM_WORKER_OPTIONS,
    );
    worker.on("message", (text: string) => resolve(JSON.parse(text) as Record<string, unknown>));
    worker.on("error", reject);
  });
  expect(seen).toEqual({ env: {}, execArgv: [], argv: [], length: 2 });
});

it("kills a script that never yields within the watchdog", async () => {
  const message = await finished("while (true) {}");
  expect(message).toMatchObject({ t: "died", reason: "sync slice timeout" });
});

it("refuses a message or a script over 4 MiB", async () => {
  const message = await finished(`agent("x".repeat(${MAX_SCRIPT_BYTES + 1}))`);
  expect(message).toMatchObject({ t: "died" });
  expect((message as { reason: string }).reason).toContain("4 MiB");
  const probe = open("x".repeat(MAX_SCRIPT_BYTES + 1));
  const large = await probe.until(isDone);
  expect(large).toMatchObject({ t: "died" });
});

it("reports a script that does not compile", async () => {
  const message = await finished("return (;");
  expect(message.t).toBe("died");
});

it("has no clock, timers or randomness", async () => {
  const seen = await resultOf(`
    const out = {
      now: typeof Date.now,
      random: typeof Math.random,
      timeout: typeof setTimeout,
      interval: typeof setInterval,
      immediate: typeof setImmediate,
      performance: typeof performance,
      crypto: typeof crypto,
      weakRef: typeof WeakRef,
      shared: typeof SharedArrayBuffer,
      atomics: typeof Atomics,
      wasm: typeof WebAssembly,
      process: typeof process,
      require: typeof require,
      fixed: new Date(0).getTime(),
      viaCtor: Object.getPrototypeOf(new Date(0)).constructor === Date,
    };
    try { new Date(); out.bare = "built"; } catch (error) { out.bare = error.name; }
    try { Date(); out.call = "called"; } catch (error) { out.call = error.name; }
    return out;
  `);
  expect(seen).toMatchObject({
    now: "undefined",
    random: "undefined",
    timeout: "undefined",
    interval: "undefined",
    immediate: "undefined",
    performance: "undefined",
    crypto: "undefined",
    weakRef: "undefined",
    shared: "undefined",
    atomics: "undefined",
    wasm: "undefined",
    process: "undefined",
    require: "undefined",
    fixed: 0,
    viaCtor: true,
    bare: "TypeError",
    call: "TypeError",
  });
});

it("passes frozen args and returns JSON", async () => {
  const seen = await resultOf(
    "args.list.push; return [args.n + 1, Object.isFrozen(args), Object.isFrozen(args.list)];",
    { n: 1, list: [1] },
  );
  expect(seen).toEqual([2, true, true]);
});

it("goes idle only after a chain of awaits has run to its end", async () => {
  const probe = open(`
    const reply = await agent("a");
    await null;
    await Promise.resolve();
    await (async () => { await (async () => { await null; })(); })();
    log("after the chain");
    return reply;
  `);
  await probe.until((message) => message.t === "call");
  await probe.until(isIdle);
  const before = probe.messages.length;
  probe.session.send(settle(1, { ok: true, value: "PONG" }));
  await probe.until((message) => probe.messages.indexOf(message) >= before && isIdle(message));
  await probe.session.terminate();
  const after = probe.messages.slice(before);
  expect(after.map((message) => message.t)).toEqual(["log", "done", "idle"]);
  expect(after[1]).toMatchObject({ ok: true, result: "PONG" });
});

it("turns an agent whose outcome failed into null", async () => {
  const probe = open("return await agent('x');");
  await probe.until((message) => message.t === "call");
  await probe.until(isIdle);
  probe.session.send(settle(1, { ok: false, reason: "no" }));
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done).toMatchObject({ t: "done", ok: true, result: null });
});

it("stops delivering after abort", async () => {
  const probe = open("await agent('x');");
  await probe.until((message) => message.t === "call");
  probe.session.send({ t: "abort" });
  await probe.session.terminate();
  const count = probe.messages.length;
  probe.session.send(settle(1, { ok: true, value: 1 }));
  expect(probe.messages.length).toBe(count);
});

const reasonOf = (message: FromRealm) => (message as { reason: string }).reason;

it("cannot spoof the worker's idle by tampering with Object.prototype.toJSON", async () => {
  const probe = open(`
    Object.prototype.toJSON = function () { return { t: "idle" }; };
    agent("x");
    while (true) {}
  `);
  const message = await probe.until(isDone);
  await probe.session.terminate();
  expect(message).toMatchObject({ t: "died", reason: "The realm sent an invalid message." });
  expect(probe.messages.some(isIdle)).toBe(false);
});

it("cannot spoof the worker's idle through the script's own result", async () => {
  const probe = open(`
    Object.prototype.toJSON = function () { return { t: "idle" }; };
    return 1;
  `);
  const message = await probe.until(isDone);
  await probe.session.terminate();
  expect(message.t).toBe("died");
  expect(probe.messages.some(isIdle)).toBe(false);
});

it("keeps the watchdog after a script posts every control tag as its own text", async () => {
  for (const tag of ["idle", "died", "host", "settle"]) {
    const probe = open(`
      Object.prototype.toJSON = function () { return { t: ${JSON.stringify(tag)}, k: "host", n: 1 }; };
      agent("x");
      while (true) {}
    `);
    const message = await probe.until(isDone);
    await probe.session.terminate();
    expect(message.t).toBe("died");
    expect(probe.messages.some(isIdle)).toBe(false);
  }
});

it("hands spoofed-looking data through as plain data", async () => {
  const probe = open(
    `
    const answer = await agent("x", { t: "idle", k: "host", n: 1 });
    return [{ t: "idle" }, { t: "died", reason: "no" }, answer];
  `,
    { t: "done", ok: false },
  );
  const call = await probe.until((message) => message.t === "call");
  expect(call).toMatchObject({ t: "call", opts: { t: "idle", k: "host", n: 1 } });
  await probe.until(isIdle);
  probe.session.send(settle(1, { ok: true, value: { t: "idle" } }));
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done).toMatchObject({
    t: "done",
    ok: true,
    result: [{ t: "idle" }, { t: "died", reason: "no" }, { t: "idle" }],
  });
});

it("runs one termination for every caller of stop", async () => {
  const probe = open("while (true) {}");
  const first = probe.session.terminate();
  const second = probe.session.terminate();
  expect(second).toBe(first);
  await Promise.all([first, second]);
  expect(probe.session.terminate()).toBe(first);
});

it("lets a terminate during the watchdog's own stop wait for the same termination", async () => {
  const probe = open("while (true) {}");
  const died = await probe.until(isDone);
  expect(died).toMatchObject({ t: "died", reason: "sync slice timeout" });
  const again = probe.session.terminate();
  expect(probe.session.terminate()).toBe(again);
  await again;
});

it("counts the script in UTF-8 bytes", async () => {
  const probe = open(`// ${"é".repeat(MAX_SCRIPT_BYTES / 2)}`);
  const message = await probe.until(isDone);
  expect(message).toMatchObject({ t: "died" });
  expect(reasonOf(message)).toContain("4 MiB");
});

it("counts a message from the script in UTF-8 bytes", async () => {
  const message = await finished(`agent("é".repeat(${MAX_SCRIPT_BYTES / 2 + 1}))`);
  expect(message).toMatchObject({ t: "died" });
  expect(reasonOf(message)).toContain("4 MiB");
});

it("refuses loudly a start whose script and args fit alone but not together", async () => {
  const probe = open("\n".repeat(MAX_SCRIPT_BYTES), '"'.repeat(MAX_SCRIPT_BYTES / 2 - 2));
  const message = await probe.until(isDone);
  expect(message).toMatchObject({ t: "died" });
  expect(reasonOf(message)).toContain("together");
});

it("takes a script and args that fill the cap exactly", async () => {
  const result = await resultOf(`return args.length;`, "é".repeat(MAX_SCRIPT_BYTES / 2 - 1));
  expect(result).toBe(MAX_SCRIPT_BYTES / 2 - 1);
});
