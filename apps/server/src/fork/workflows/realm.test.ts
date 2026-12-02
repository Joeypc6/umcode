// @effect-diagnostics effectFnOpportunity:off globalTimers:off globalDate:off globalRandomInEffect:off unnecessaryEffectGen:off
import { expect, it } from "@effect/vitest";
import * as NodeWorkerThreads from "node:worker_threads";

import {
  GLOBAL_ALLOWLIST,
  readScriptMessage,
  REALM_WORKER_OPTIONS,
  runWorkflowScript,
  type RealmSession,
} from "./realm.ts";
import {
  type FromRealm,
  MAX_LOG_CHARS,
  MAX_LOGS,
  MAX_PHASE_CHARS,
  MAX_SCRIPT_BYTES,
  type ToRealm,
} from "./wire.ts";

interface Probe {
  readonly session: RealmSession;
  readonly messages: Array<FromRealm>;
  readonly until: (predicate: (message: FromRealm) => boolean) => Promise<FromRealm>;
}

const open = (
  script: string,
  args: unknown = null,
  settings: { concurrency?: number; budget?: number } = {},
): Probe => {
  const messages: Array<FromRealm> = [];
  const waiters: Array<{
    predicate: (message: FromRealm) => boolean;
    resolve: (m: FromRealm) => void;
  }> = [];
  const session = runWorkflowScript({
    script,
    args,
    ...settings,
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

const settle = (id: number, outcome: unknown, spent?: number): ToRealm => ({
  t: "settle",
  id,
  value: JSON.stringify(outcome),
  ...(spent === undefined ? {} : { spent }),
});

const callsOf = (probe: Probe) =>
  probe.messages.filter(
    (message): message is Extract<FromRealm, { t: "call" }> => message.t === "call",
  );

const quiet = async (probe: Probe) => {
  const before = probe.messages.length;
  await probe.until((message) => probe.messages.indexOf(message) >= before && isIdle(message));
};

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
    out.agentFrozen = [agent, log, parallel, pipeline, phase, budget, budget.spent, budget.remaining, budget.exceeded].every((value) => Object.isFrozen(value));
    out.newCtors = [parallel, pipeline, phase, budget.spent].map((fn) => { try { return fn.constructor.constructor("return process")(); } catch (error) { return error.name; } });
    out.newAsync = (() => { try { return parallel([]).constructor.constructor("return process")(); } catch (error) { return error.name; } })();
    return out;
  `);
  expect(probes.ctor).toBe("EvalError");
  expect(probes.asyncCtor).toBe("EvalError");
  expect(probes.evalTry).toBe("TypeError");
  expect(probes.thisCtor).toBe("EvalError");
  expect(probes.post).toBe("undefined");
  expect(probes.main).toBe("undefined");
  expect(probes.agentFrozen).toBe(true);
  expect(probes.newCtors).toEqual(["EvalError", "EvalError", "EvalError", "EvalError"]);
  expect(probes.newAsync).toBe("EvalError");
  const allowed = new Set([
    ...GLOBAL_ALLOWLIST,
    "agent",
    "log",
    "args",
    "parallel",
    "pipeline",
    "phase",
    "budget",
  ]);
  expect(probes.names.filter((name: string) => !allowed.has(name))).toEqual([]);
  for (const name of ["agent", "log", "args", "parallel", "pipeline", "phase", "budget", "Promise"])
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
  expect(message).toMatchObject({ t: "died", reason: "sync slice timeout" });
  expect(callsOf(probe)).toMatchObject([{ id: 1, prompt: "x" }]);
  expect(probe.messages.some(isIdle)).toBe(false);
});

it("keeps the result's envelope when Object.prototype.toJSON is tampered with", async () => {
  const probe = open(`
    Object.prototype.toJSON = function () { return { t: "idle" }; };
    return 1;
  `);
  const message = await probe.until(isDone);
  await probe.session.terminate();
  expect(message).toMatchObject({ t: "done", ok: true, result: 1 });
  expect(probe.messages.some(isIdle)).toBe(false);
});

it("keeps the call and log envelopes when toJSON, getters or prototypes are tampered with", async () => {
  const probe = open(`
    Object.prototype.toJSON = function () { return { t: "done", ok: true, result: "spoofed" }; };
    Array.prototype.toJSON = function () { return { t: "done", ok: true, result: "spoofed" }; };
    log("hello", 1);
    agent("x", { label: "l", get extra() { return "g"; }, toJSON() { return { label: "swapped" }; } });
    await agent("y");
  `);
  await probe.until((message) => message.t === "call" && message.id === 2);
  await probe.session.terminate();
  const kinds = probe.messages
    .filter((message) => message.t !== "idle")
    .map((message) => message.t);
  expect(kinds).toEqual(["log", "call", "call"]);
  expect(probe.messages[0]).toMatchObject({ t: "log", text: "hello 1" });
  expect(callsOf(probe)).toMatchObject([
    { id: 1, prompt: "x", opts: { label: "swapped" } },
    { id: 2, prompt: "y", opts: {} },
  ]);
});

it("keeps each concurrent phase() to its own work, and none after both end", async () => {
  const probe = open(`
    log("before");
    await Promise.all([
      phase("A", async () => { log("a-start"); await agent("a"); log("a-after"); await agent("a2"); log("a-end"); }),
      phase("B", async () => { log("b-start"); await agent("b"); log("b-after"); }),
    ]);
    log("after");
    await agent("last");
    return "ok";
  `);
  await probe.until((message) => message.t === "call" && message.prompt === "b");
  await quiet(probe);
  const idOf = (prompt: string) => callsOf(probe).find((call) => call.prompt === prompt)!.id;
  probe.session.send(settle(idOf("b"), { ok: true, value: 1 }));
  await quiet(probe);
  probe.session.send(settle(idOf("a"), { ok: true, value: 1 }));
  await probe.until((message) => message.t === "call" && message.prompt === "a2");
  await quiet(probe);
  probe.session.send(settle(idOf("a2"), { ok: true, value: 1 }));
  await probe.until((message) => message.t === "call" && message.prompt === "last");
  await quiet(probe);
  probe.session.send(settle(idOf("last"), { ok: true, value: 1 }));
  await probe.until(isDone);
  await probe.session.terminate();
  const logs = probe.messages.filter((message) => message.t === "log");
  const phases = Object.fromEntries(
    logs.map((message) => [
      (message as { text: string }).text,
      (message as { phase?: string }).phase,
    ]),
  );
  expect(phases).toEqual({
    before: undefined,
    "a-start": "A",
    "b-start": "B",
    "b-after": "B",
    "a-after": "A",
    "a-end": "A",
    after: undefined,
  });
  const tags = Object.fromEntries(callsOf(probe).map((call) => [call.prompt, call.phase]));
  expect(tags).toEqual({ a: "A", a2: "A", b: "B", last: undefined });
});

it("keeps a sequential phase marker to the flow that set it", async () => {
  const probe = open(`
    phase("Plan");
    log("one");
    await Promise.all([
      phase("X", async () => { await null; log("x"); }),
      (async () => { await null; log("plain"); })(),
    ]);
    log("two");
    return 1;
  `);
  await probe.until(isDone);
  await probe.session.terminate();
  const phases = Object.fromEntries(
    probe.messages
      .filter((message) => message.t === "log")
      .map((message) => [
        (message as { text: string }).text,
        (message as { phase?: string }).phase,
      ]),
  );
  expect(phases).toEqual({ one: "Plan", x: "X", plain: "Plan", two: "Plan" });
});

it("refuses an array whose length grows or lies while it is copied", async () => {
  const grown = await resultOf(`
    const items = [1, 2, 3];
    let reads = 0;
    const proxy = new Proxy(items, {
      get(target, key) {
        if (key === "length") { reads += 1; return reads === 1 ? 2 : 1e9; }
        return target[key];
      },
    });
    const seen = await parallel(proxy, (item) => item);
    return [seen, reads];
  `);
  expect(grown).toEqual([[1, 2], 1]);
  const getter = await resultOf(`
    const items = [1, 2];
    Object.defineProperty(items, 0, { get() { items.push(9); return 5; } });
    return await parallel(items, (item) => item);
  `);
  expect(getter).toEqual([5, 2]);
  const huge = await resultOf(`
    const items = new Proxy([], { get(target, key) { return key === "length" ? 1e9 : target[key]; } });
    try { await parallel(items, (item) => item); return "no"; } catch (error) { return [error.name, error.message]; }
  `);
  expect(huge[0]).toBe("LimitError");
});

it("caps the stages of a pipeline, however they are passed", async () => {
  const seen = await resultOf(`
    const stages = new Array(5000).fill((value) => value);
    const exact = new Array(4096).fill((value) => value);
    const out = [];
    try { await pipeline([1], stages); out.push("array"); } catch (error) { out.push(error.name); }
    try { await pipeline([1], ...stages); out.push("spread"); } catch (error) { out.push(error.name); }
    out.push(await pipeline([7], ...exact, { concurrency: 1 }));
    const fine = await pipeline([1, 2], (value) => value + 1, (value) => value * 2);
    out.push(fine);
    return out;
  `);
  expect(seen).toEqual(["LimitError", "LimitError", [7], [4, 6]]);
});

it("keeps phase labels inside a returned thenable and ignores String.prototype.slice overrides", async () => {
  const probe = open(`
    String.prototype.slice = function () { return this; };
    await phase("p-then", () => ({
      then(resolve) {
        log("inside-then", "x".repeat(6000));
        resolve(42);
      },
    }));
    return "ok";
  `);
  await probe.until(isDone);
  await probe.session.terminate();
  const logs = probe.messages.filter((message) => message.t === "log") as Array<{
    text: string;
    phase?: string;
  }>;
  expect(logs).toHaveLength(1);
  expect(logs[0]?.phase).toBe("p-then");
  expect(logs[0]?.text.length).toBeLessThanOrEqual(MAX_LOG_CHARS);
});

it("stops logging in the worker at the cap and cuts each line", async () => {
  const probe = open(`
    for (let index = 0; index < 2500; index++) log("line", index);
    log("x".repeat(10000));
    log("a".repeat(3000), "b".repeat(3000));
    return budget.spent();
  `);
  await probe.until(isDone);
  await probe.session.terminate();
  const logs = probe.messages.filter((message) => message.t === "log") as Array<{ text: string }>;
  expect(logs).toHaveLength(MAX_LOGS);
  expect(logs[0]!.text).toBe("line 0");
  expect(logs.every((line) => line.text.length <= MAX_LOG_CHARS)).toBe(true);
});

it("cuts an oversized log line and phase on the host side too", () => {
  const long = "z".repeat(MAX_LOG_CHARS + 50);
  const read = readScriptMessage(JSON.stringify({ t: "log", text: long, phase: "p".repeat(500) }));
  expect(read).toMatchObject({ t: "log" });
  expect((read as { text: string }).text).toHaveLength(MAX_LOG_CHARS);
  expect((read as { phase: string }).phase.length).toBeLessThanOrEqual(MAX_PHASE_CHARS);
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

it("maps parallel() over items in order, turning a failed item into null", async () => {
  const result = await resultOf(`
    const mapped = await parallel([1, 2, 3], async (n, index) => {
      if (n === 2) throw new Error("no");
      return n * 10 + index;
    });
    const thunks = await parallel([() => "a", async () => "b", () => { throw new Error("x"); }]);
    return [mapped, thunks, await parallel([])];
  `);
  expect(result).toEqual([[10, null, 32], ["a", "b", null], []]);
});

it("bounds the thunks of one parallel() by its concurrency option", async () => {
  const probe = open(
    `return await parallel([1, 2, 3, 4], (n) => agent("p" + n), { concurrency: 2 });`,
  );
  await probe.until(isIdle);
  expect(callsOf(probe).map((call) => call.prompt)).toEqual(["p1", "p2"]);
  probe.session.send(settle(1, { ok: true, value: "r1" }));
  await quiet(probe);
  expect(callsOf(probe).map((call) => call.prompt)).toEqual(["p1", "p2", "p3"]);
  for (const id of [2, 3]) {
    probe.session.send(settle(id, { ok: true, value: `r${id}` }));
    await quiet(probe);
  }
  probe.session.send(settle(4, { ok: true, value: "r4" }));
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done).toMatchObject({ ok: true, result: ["r1", "r2", "r3", "r4"] });
});

it("holds back agent() calls past the script's concurrency", async () => {
  const probe = open(`return await Promise.all([agent("a"), agent("b"), agent("c")]);`, null, {
    concurrency: 1,
  });
  await probe.until(isIdle);
  expect(callsOf(probe).map((call) => call.prompt)).toEqual(["a"]);
  for (const [id, prompt] of [
    [1, "b"],
    [2, "c"],
  ] as const) {
    probe.session.send(settle(id, { ok: true, value: "x" }));
    await quiet(probe);
    expect(callsOf(probe).at(-1)?.prompt).toBe(prompt);
    expect(callsOf(probe)).toHaveLength(id + 1);
  }
  probe.session.send(settle(3, { ok: true, value: "x" }));
  expect(await probe.until(isDone)).toMatchObject({ ok: true, result: ["x", "x", "x"] });
  await probe.session.terminate();
});

it("refuses more than 4096 items with a LimitError", async () => {
  const result = await resultOf(`
    const out = [];
    for (const call of [() => parallel(new Array(4097).fill(1), (n) => n), () => pipeline(new Array(4097).fill(1), (n) => n)]) {
      try { await call(); out.push("ran"); } catch (error) { out.push(error.name); }
    }
    out.push((await parallel(new Array(4096).fill(1), (n) => n)).length);
    return out;
  `);
  expect(result).toEqual(["LimitError", "LimitError", 4096]);
});

it("runs pipeline() stages per item, in steps, and turns a failure into null", async () => {
  const result = await resultOf(`
    const items = await pipeline([1, 2, 3], (n) => n + 1, async (n, item, index) => {
      if (item === 2) throw new Error("no");
      return [n * 2, item, index];
    });
    const steps = await pipeline([() => 1, (previous) => previous + 1, async (previous) => previous * 10]);
    const listed = await pipeline([5], [(n) => n + 1], { concurrency: 1 });
    return [items, steps, listed];
  `);
  expect(result).toEqual([[[4, 1, 0], null, [8, 3, 2]], 20, [6]]);
});

it("lets a LimitError out of parallel() but swallows other failures", async () => {
  const probe = open(`
    try { await parallel([1, 2], (n) => agent("p" + n)); return "ran"; } catch (error) { return [error.name, error.message]; }
  `);
  await probe.until(isIdle);
  probe.session.send({ t: "reject", id: 1, name: "LimitError", message: "BudgetExceeded: no" });
  await quiet(probe);
  probe.session.send({ t: "reject", id: 2, name: "AgentSchemaError", message: "bad" });
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done).toMatchObject({ ok: true, result: ["LimitError", "BudgetExceeded: no"] });
});

it("tags agent() calls and log lines with the active phase, nested and in turn", async () => {
  const probe = open(`
    agent("none");
    await phase("A", async () => {
      agent("in-a");
      await phase("B", async () => { log("in b"); agent("in-b", { phase: "Z" }); });
      log("back in a");
    });
    phase("C");
    log("marked");
    agent("in-c");
    log("a", 1, { b: 2 }, null, undefined);
    return "done";
  `);
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done).toMatchObject({ ok: true, result: "done" });
  const seen = probe.messages.flatMap((message) =>
    message.t === "call"
      ? [`call ${message.prompt} ${message.phase ?? "-"}`]
      : message.t === "log"
        ? [`log ${message.text} ${message.phase ?? "-"}`]
        : [],
  );
  expect(seen).toEqual([
    "call none -",
    "call in-a A",
    "log in b B",
    "call in-b B",
    "log back in a A",
    "log marked C",
    "call in-c C",
    'log a 1 {"b":2} null undefined C',
  ]);
  expect(callsOf(probe).find((call) => call.prompt === "in-b")?.opts).toEqual({ phase: "Z" });
});

it("restores the phase when a phase function throws", async () => {
  const result = await resultOf(`
    const out = [];
    try { await phase("A", () => { throw new Error("x"); }); } catch (error) { out.push(error.message); }
    try { phase("", () => 1); } catch (error) { out.push(error.name); }
    log("plain");
    return out;
  `);
  expect(result).toEqual(["x", "TypeError"]);
});

it("feeds budget from the spent value carried by each settle", async () => {
  const probe = open(
    `
    const seen = [[budget.total, budget.spent(), budget.remaining(), budget.exceeded()]];
    await agent("a");
    seen.push([budget.spent(), budget.remaining(), budget.exceeded()]);
    try { await agent("b"); } catch (error) { seen.push(error.name); }
    seen.push([budget.spent(), budget.remaining(), budget.exceeded()]);
    return seen;
  `,
    null,
    { budget: 100 },
  );
  await probe.until(isIdle);
  probe.session.send(settle(1, { ok: true, value: "x" }, 40));
  await quiet(probe);
  probe.session.send({ t: "reject", id: 2, name: "LimitError", message: "m", spent: 130 });
  const done = await probe.until(isDone);
  await probe.session.terminate();
  expect(done).toMatchObject({
    ok: true,
    result: [[100, 0, 100, false], [40, 60, false], "LimitError", [130, 0, true]],
  });
});

it("has an open budget when none is set", async () => {
  expect(
    await resultOf(
      `return [budget.total, budget.spent(), budget.remaining() === Infinity, budget.exceeded()];`,
    ),
  ).toEqual([null, 0, true, false]);
});

it("reads a leading meta as data, blanks it, and keeps line numbers", async () => {
  expect(
    await resultOf(
      `export const meta = { name: "x", concurrency: 2 }\nreturn new Error("a").stack.includes("workflow-script.js:3");`,
    ),
  ).toBe(true);
  expect(await resultOf(`export const meta = { name: "x" };\nreturn 5;`)).toBe(5);
  const bad = await finished(`export const meta = { name: process.exit() };\nreturn 1;`);
  expect(bad).toMatchObject({ t: "died" });
  expect(reasonOf(bad)).toContain("pure literal");
});
