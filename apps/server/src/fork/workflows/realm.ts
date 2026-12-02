import * as NodeWorkerThreads from "node:worker_threads";

import { parseWorkflowMeta } from "./meta.ts";
import {
  type FromRealm,
  MAX_CALLS,
  MAX_ITEMS,
  MAX_LOG_CHARS,
  MAX_LOGS,
  MAX_PHASE_CHARS,
  MAX_SCRIPT_BYTES,
  MAX_START_BYTES,
  SLICE_WATCHDOG_MS,
  startProblem,
  type ToRealm,
  utf8Bytes,
} from "./wire.ts";

export const GLOBAL_ALLOWLIST: ReadonlyArray<string> = [
  "Object",
  "Function",
  "Array",
  "Number",
  "parseFloat",
  "parseInt",
  "Infinity",
  "NaN",
  "undefined",
  "Boolean",
  "String",
  "Symbol",
  "Date",
  "Promise",
  "RegExp",
  "Error",
  "AggregateError",
  "EvalError",
  "RangeError",
  "ReferenceError",
  "SyntaxError",
  "TypeError",
  "URIError",
  "globalThis",
  "JSON",
  "Math",
  "ArrayBuffer",
  "Uint8Array",
  "Int8Array",
  "Uint16Array",
  "Int16Array",
  "Uint32Array",
  "Int32Array",
  "Float32Array",
  "Float64Array",
  "Uint8ClampedArray",
  "BigUint64Array",
  "BigInt64Array",
  "DataView",
  "Map",
  "BigInt",
  "Set",
  "WeakMap",
  "WeakSet",
  "Proxy",
  "Reflect",
  "decodeURI",
  "decodeURIComponent",
  "encodeURI",
  "encodeURIComponent",
  "escape",
  "unescape",
  "isFinite",
  "isNaN",
];

const SHIM_SOURCE = String.raw`(function () {
  "use strict";
  const post = globalThis.post;
  delete globalThis.post;
  const phaseRun = globalThis.phaseRun;
  delete globalThis.phaseRun;
  const phaseGet = globalThis.phaseGet;
  delete globalThis.phaseGet;
  const P = Promise;
  const parse = JSON.parse;
  const stringify = JSON.stringify;
  const defineProperty = Object.defineProperty;
  const freeze = Object.freeze;
  const isFrozen = Object.isFrozen;
  const keysOf = Object.keys;
  const namesOf = Object.getOwnPropertyNames;
  const construct = Reflect.construct;
  const E = Error;
  const S = String;
  const pending = new Map();
  const gate = [];
  const all = P.all.bind(P);
  const isArray = Array.isArray;
  const min = Math.min;
  const max = Math.max;
  const strSlice = String.prototype.slice;
  const strTrim = String.prototype.trim;
  const MAX_CALLS = ${MAX_CALLS};
  const MAX_ITEMS = ${MAX_ITEMS};
  const MAX_LOGS = ${MAX_LOGS};
  const MAX_LOG_CHARS = ${MAX_LOG_CHARS};
  const MAX_PHASE_CHARS = ${MAX_PHASE_CHARS};
  let nextId = 0;
  let inFlight = 0;
  let concurrency = Infinity;
  let budgetTotal = null;
  let spentNow = 0;
  let logged = 0;
  let seqPhase;
  const currentPhase = () => {
    const box = phaseGet();
    return box === undefined ? seqPhase : box.label;
  };
  const RealDate = Date;
  function SafeDate() {
    if (!new.target) throw new TypeError("Date() is not available in a workflow script");
    if (arguments.length === 0) {
      throw new TypeError("new Date() needs an argument: a workflow script has no clock");
    }
    const given = [];
    for (let index = 0; index < arguments.length; index++) given.push(arguments[index]);
    return construct(RealDate, given);
  }
  SafeDate.prototype = RealDate.prototype;
  SafeDate.parse = RealDate.parse;
  SafeDate.UTC = RealDate.UTC;
  defineProperty(RealDate.prototype, "constructor", { value: SafeDate, writable: true, configurable: true });
  globalThis.Date = SafeDate;
  const drop = (target, name) => {
    try { delete target[name]; } catch (ignored) { target[name] = undefined; }
  };
  drop(Math, "random");
  const allowed = new Set(${JSON.stringify(GLOBAL_ALLOWLIST)});
  for (const name of namesOf(globalThis)) {
    if (!allowed.has(name)) drop(globalThis, name);
  }
  const mkError = (name, message) => {
    const error = new E(S(message));
    error.name = S(name);
    return error;
  };
  const deepFreeze = (value) => {
    if (value !== null && typeof value === "object" && !isFrozen(value)) {
      freeze(value);
      for (const key of keysOf(value)) deepFreeze(value[key]);
    }
    return value;
  };
  const describe = (error) => {
    try {
      return strSlice.call(error instanceof E ? error.name + ": " + error.message : S(error), 0, 4000);
    } catch (ignored) {
      return "The script failed with a value that has no text.";
    }
  };
  const show = (value) => {
    if (typeof value === "string") return value;
    try {
      if (value !== null && typeof value === "object") {
        const text = stringify(value);
        if (text !== undefined) return text;
      }
      return S(value);
    } catch (ignored) {
      return "[unprintable]";
    }
  };
  const release = () => {
    inFlight -= 1;
    while (inFlight < concurrency && gate.length > 0) {
      inFlight += 1;
      gate.shift()();
    }
  };
  const agent = function agent(prompt, opts) {
    return new P((resolve, reject) => {
      if (typeof prompt !== "string") throw new TypeError("agent(prompt, opts): prompt must be a string");
      if (nextId >= MAX_CALLS) {
        return reject(mkError("LimitError", "A script may call agent() at most " + MAX_CALLS + " times."));
      }
      const id = ++nextId;
      let text;
      try {
        text = stringify({ __proto__: null, t: "call", id: id, prompt: prompt, opts: opts === undefined ? {} : opts, phase: currentPhase() });
      } catch (ignored) {
        throw new TypeError("agent(prompt, opts): opts must be JSON");
      }
      const send = () => {
        pending.set(id, { resolve: resolve, reject: reject });
        post(text);
      };
      if (inFlight < concurrency) {
        inFlight += 1;
        send();
      } else gate.push(send);
    });
  };
  const log = function log() {
    if (logged >= MAX_LOGS) return;
    logged += 1;
    let text = "";
    for (let index = 0; index < arguments.length && text.length < MAX_LOG_CHARS; index++) {
      text += (index === 0 ? "" : " ") + strSlice.call(show(arguments[index]), 0, MAX_LOG_CHARS);
    }
    post(stringify({ __proto__: null, t: "log", text: strSlice.call(text, 0, MAX_LOG_CHARS), phase: currentPhase() }));
  };
  const isLimit = (error) => error instanceof E && error.name === "LimitError";
  const lanes = async (count, workers, run) => {
    const results = new Array(count);
    let next = 0;
    let limit = null;
    const lane = async () => {
      while (limit === null) {
        const index = next++;
        if (index >= count) return;
        try {
          results[index] = await run(index);
        } catch (error) {
          if (isLimit(error)) limit = error;
          else results[index] = null;
        }
      }
    };
    const started = [];
    for (let worker = 0; worker < min(workers, count); worker++) started.push(lane());
    await all(started);
    if (limit !== null) throw limit;
    return results;
  };
  const workersOf = (options) => {
    if (options === undefined || options === null || typeof options !== "object") return concurrency;
    const asked = options.concurrency;
    if (asked === undefined) return concurrency;
    if (typeof asked !== "number" || !Number.isInteger(asked) || asked < 1) {
      throw new TypeError("concurrency must be a positive integer");
    }
    return asked;
  };
  const copyItems = (name, items) => {
    if (!isArray(items)) throw new TypeError(name + "() requires an array");
    const len = items.length;
    if (typeof len !== "number" || !(len >= 0) || len > MAX_ITEMS) {
      throw mkError("LimitError", name + "() accepts at most " + MAX_ITEMS + " items");
    }
    const copy = [];
    for (let index = 0; index < len; index++) copy.push(items[index]);
    return copy;
  };
  const parallel = function parallel(items, fn, opts) {
    return (async () => {
      const list = copyItems("parallel", items);
      if (typeof fn === "function") {
        return await lanes(list.length, workersOf(opts), (index) => fn(list[index], index));
      }
      for (let index = 0; index < list.length; index++) {
        if (typeof list[index] !== "function") {
          throw new TypeError("parallel() item at index " + index + " must be a function");
        }
      }
      return await lanes(list.length, workersOf(fn), (index) => list[index]());
    })();
  };
  const pipeline = function pipeline(items) {
    return (async () => {
      const list = copyItems("pipeline", items);
      if (arguments.length > MAX_ITEMS + 2) {
        throw mkError("LimitError", "pipeline() accepts at most " + MAX_ITEMS + " stages");
      }
      const rest = [];
      for (let index = 1; index < arguments.length; index++) rest.push(arguments[index]);
      if (rest.length === 0 && list.length > 0 && list.every((step) => typeof step === "function")) {
        let current;
        for (let index = 0; index < list.length; index++) current = await list[index](current, index);
        return current;
      }
      let options;
      if (rest.length > 0 && typeof rest[rest.length - 1] !== "function" && !isArray(rest[rest.length - 1])) {
        options = rest.pop();
      }
      const stages = rest.length === 1 && isArray(rest[0]) ? copyItems("pipeline stages", rest[0]) : rest;
      if (stages.length > MAX_ITEMS) {
        throw mkError("LimitError", "pipeline() accepts at most " + MAX_ITEMS + " stages");
      }
      if (stages.length === 0) throw new TypeError("pipeline() requires at least one stage function");
      for (let index = 0; index < stages.length; index++) {
        if (typeof stages[index] !== "function") {
          throw new TypeError("pipeline() stage at index " + index + " must be a function");
        }
      }
      return await lanes(list.length, workersOf(options), async (index) => {
        let current = list[index];
        for (let stage = 0; stage < stages.length; stage++) {
          current = await stages[stage](current, list[index], index);
        }
        return current;
      });
    })();
  };
  const phase = function phase(title, fn) {
    if (typeof title !== "string" || strTrim.call(title).length === 0) {
      throw new TypeError("phase(title, fn): title must be a non-empty string");
    }
    const label = strSlice.call(strTrim.call(title), 0, MAX_PHASE_CHARS);
    if (fn === undefined) {
      const open = phaseGet();
      if (open === undefined) seqPhase = label;
      else open.label = label;
      return undefined;
    }
    if (typeof fn !== "function") throw new TypeError("phase(title, fn): fn must be a function");
    return phaseRun({ label: label }, () => P.resolve(fn()));
  };
  const spent = function spent() { return spentNow; };
  const remaining = function remaining() {
    return budgetTotal === null ? Infinity : max(0, budgetTotal - spentNow);
  };
  const exceeded = function exceeded() { return budgetTotal !== null && spentNow >= budgetTotal; };
  const budget = {
    get total() { return budgetTotal; },
    spent: spent,
    remaining: remaining,
    exceeded: exceeded,
  };
  for (const fn of [agent, log, parallel, pipeline, phase, spent, remaining, exceeded]) freeze(fn);
  freeze(budget);
  const finish = (ok, value) => {
    let text;
    try {
      text = ok
        ? stringify({ __proto__: null, t: "done", ok: true, result: value === undefined ? null : value })
        : stringify({ __proto__: null, t: "done", ok: false, error: describe(value) });
    } catch (ignored) {
      text = stringify({ __proto__: null, t: "done", ok: false, error: "The script's result is not JSON." });
    }
    post(text);
  };
  return function deliver(text) {
    const message = parse(text);
    if (message.t === "start") {
      const main = globalThis.__umcodeMain;
      delete globalThis.__umcodeMain;
      if (typeof message.concurrency === "number" && message.concurrency >= 1) concurrency = message.concurrency;
      if (typeof message.budget === "number") budgetTotal = message.budget;
      const frozen = { agent: agent, log: log, parallel: parallel, pipeline: pipeline, phase: phase, budget: budget };
      for (const name of keysOf(frozen)) defineProperty(globalThis, name, { value: frozen[name], enumerable: true });
      defineProperty(globalThis, "args", { value: deepFreeze(parse(message.args)), enumerable: true });
      main().then(
        (value) => finish(true, value),
        (error) => finish(false, error),
      );
      return;
    }
    if (typeof message.spent === "number") spentNow = message.spent;
    const waiter = pending.get(message.id);
    if (waiter === undefined) return;
    pending.delete(message.id);
    if (message.t === "settle") {
      const outcome = parse(message.value);
      waiter.resolve(outcome.ok === true ? outcome.value : null);
    }
    else if (message.t === "reject") waiter.reject(mkError(message.name, message.message));
    release();
  };
})()`;

const REALM_BODY = String.raw`const { parentPort } = require("node:worker_threads");
const { AsyncLocalStorage } = require("node:async_hooks");
const vm = require("node:vm");
const CAP = ${MAX_SCRIPT_BYTES};
const START_CAP = ${MAX_START_BYTES};
const hostPost = parentPort.postMessage.bind(parentPort);
const bytesOf = (text) => Buffer.byteLength(text, "utf8");
const parseJson = JSON.parse;
const phaseStore = new AsyncLocalStorage();
let deliver;
let dead = false;
let begun = false;
let handled = 0;
const fatal = (reason) => {
  if (dead) return;
  dead = true;
  hostPost({ k: "host", t: "died", reason: String(reason) });
};
const post = (text) => {
  if (dead) return undefined;
  if (typeof text !== "string") {
    fatal("The script sent something that is not text.");
    return undefined;
  }
  if (bytesOf(text) > CAP) {
    fatal("The script sent a message larger than the 4 MiB limit.");
    return undefined;
  }
  hostPost({ k: "script", text: text });
  return undefined;
};
const compileProblem = (error) => {
  try {
    const message = error && error.message;
    return typeof message === "string" ? message.slice(0, 500) : "The script did not compile.";
  } catch (ignored) {
    return "The script did not compile.";
  }
};
const handle = (text) => {
  if (begun) {
    deliver(text);
    return;
  }
  begun = true;
  const message = parseJson(text);
  if (message.t !== "start" || typeof message.script !== "string" || typeof message.args !== "string") {
    fatal("The realm was started wrongly.");
    return;
  }
  const sandbox = Object.create(null);
  sandbox.post = post;
  sandbox.phaseRun = (box, fn) => phaseStore.run(box, fn);
  sandbox.phaseGet = () => phaseStore.getStore();
  const context = vm.createContext(sandbox, { codeGeneration: { strings: false, wasm: false } });
  try {
    deliver = new vm.Script(SHIM, { filename: "umcode-realm-shim.js" }).runInContext(context, { timeout: 5000 });
    new vm.Script("globalThis.__umcodeMain = async function () {\"use strict\";\n" + message.script + "\n};", { filename: "workflow-script.js" }).runInContext(context, { timeout: 5000 });
  } catch (error) {
    fatal(compileProblem(error));
    return;
  }
  deliver(JSON.stringify({ t: "start", args: message.args, concurrency: message.concurrency, budget: message.budget }));
};
process.on("unhandledRejection", () => fatal("A rejected agent() call was not handled by the script."));
parentPort.on("message", (text) => {
  if (dead) return;
  if (typeof text !== "string" || bytesOf(text) > START_CAP) {
    fatal("The realm was sent a message larger than its limit.");
    return;
  }
  const n = ++handled;
  try {
    handle(text);
  } catch (ignored) {
    fatal("The realm failed.");
  }
  setImmediate(() => {
    if (!dead) hostPost({ k: "host", t: "idle", n: n });
  });
});
`;

const REALM_SOURCE = `"use strict";\nconst SHIM = ${JSON.stringify(SHIM_SOURCE)};\n${REALM_BODY}`;

export const REALM_WORKER_OPTIONS = {
  eval: true,
  env: {},
  argv: [],
  execArgv: [],
  stdout: true,
  stderr: true,
  workerData: null,
  resourceLimits: { maxOldGenerationSizeMb: 256, maxYoungGenerationSizeMb: 32, stackSizeMb: 4 },
} as const satisfies NodeWorkerThreads.WorkerOptions;

export interface RealmHost {
  readonly onMessage: (message: FromRealm) => void;
}

export interface RealmSession {
  readonly send: (message: ToRealm) => void;
  readonly terminate: () => Promise<void>;
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

type ScriptMessage = Extract<FromRealm, { readonly t: "call" | "log" | "done" }>;

export const readScriptMessage = (text: string): ScriptMessage | undefined => {
  if (utf8Bytes(text) > MAX_SCRIPT_BYTES) return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (!isRecord(parsed)) return undefined;
  if (parsed.t === "call") {
    const { id, prompt, opts } = parsed;
    if (
      typeof id !== "number" ||
      !Number.isSafeInteger(id) ||
      id < 1 ||
      typeof prompt !== "string"
    ) {
      return undefined;
    }
    return typeof parsed.phase === "string"
      ? { t: "call", id, prompt, opts, phase: parsed.phase.slice(0, MAX_PHASE_CHARS) }
      : { t: "call", id, prompt, opts };
  }
  if (parsed.t === "log") {
    if (typeof parsed.text !== "string") return undefined;
    const text = parsed.text.slice(0, MAX_LOG_CHARS);
    return typeof parsed.phase === "string"
      ? { t: "log", text, phase: parsed.phase.slice(0, MAX_PHASE_CHARS) }
      : { t: "log", text };
  }
  if (parsed.t === "done") {
    if (parsed.ok === true && "result" in parsed)
      return { t: "done", ok: true, result: parsed.result };
    if (parsed.ok === false && typeof parsed.error === "string") {
      return { t: "done", ok: false, error: parsed.error };
    }
  }
  return undefined;
};

export const runWorkflowScript = (input: {
  readonly script: string;
  readonly args: unknown;
  readonly concurrency?: number | undefined;
  readonly budget?: number | undefined;
  readonly host: RealmHost;
  readonly signal?: AbortSignal | undefined;
}): RealmSession => {
  let closed = false;
  let sent = 0;
  let worker: NodeWorkerThreads.Worker | undefined;
  let watchdog: ReturnType<typeof setTimeout> | undefined;
  let stopped: Promise<void> | undefined;
  const clear = () => {
    if (watchdog !== undefined) clearTimeout(watchdog);
    watchdog = undefined;
  };
  const stop = (): Promise<void> => {
    closed = true;
    clear();
    stopped ??= worker === undefined ? Promise.resolve() : worker.terminate().then(() => undefined);
    return stopped;
  };
  const died = (reason: string) => {
    if (closed) return;
    const host = input.host;
    void stop().then(() => host.onMessage({ t: "died", reason }));
  };
  const send = (message: ToRealm) => {
    if (closed || worker === undefined) return;
    if (message.t === "abort") {
      void stop();
      return;
    }
    clear();
    sent += 1;
    // @effect-diagnostics-next-line globalTimers:off -- the watchdog counts real time, never a test clock.
    watchdog = setTimeout(() => died("sync slice timeout"), SLICE_WATCHDOG_MS);
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
    worker.postMessage(JSON.stringify(message));
  };
  const refuseStart = (reason: string): RealmSession => {
    queueMicrotask(() => input.host.onMessage({ t: "died", reason }));
    closed = true;
    return { send: () => undefined, terminate: () => Promise.resolve() };
  };
  let argsText: string;
  try {
    argsText = JSON.stringify(input.args ?? null) ?? "null";
  } catch {
    return refuseStart("The script's args are not JSON.");
  }
  const scanned = parseWorkflowMeta(input.script);
  if (!scanned.ok) return refuseStart(scanned.message);
  const script = scanned.body;
  const problem = startProblem(script, argsText);
  if (problem !== undefined) return refuseStart(problem);
  const created = new NodeWorkerThreads.Worker(REALM_SOURCE, REALM_WORKER_OPTIONS);
  worker = created;
  created.stdout.on("data", () => undefined);
  created.stderr.on("data", () => undefined);
  created.on("message", (raw: unknown) => {
    if (closed) return;
    const invalid = () => died("The realm sent an invalid message.");
    if (!isRecord(raw)) return invalid();
    if (raw.k === "host") {
      if (raw.t === "died" && typeof raw.reason === "string") return died(raw.reason);
      if (raw.t === "idle" && typeof raw.n === "number" && Number.isSafeInteger(raw.n)) {
        if (raw.n < 1 || raw.n > sent) return invalid();
        if (raw.n === sent) {
          clear();
          input.host.onMessage({ t: "idle" });
        }
        return;
      }
      return invalid();
    }
    if (raw.k !== "script" || typeof raw.text !== "string") return invalid();
    const message = readScriptMessage(raw.text);
    if (message === undefined) return invalid();
    input.host.onMessage(message);
  });
  created.on("error", (error) => died(`The realm failed: ${error.message}`));
  created.on("exit", () => died("The realm exited."));
  input.signal?.addEventListener("abort", () => void stop(), { once: true });
  send({
    t: "start",
    script,
    args: argsText,
    concurrency: input.concurrency,
    budget: input.budget,
  });
  return { send, terminate: stop };
};
