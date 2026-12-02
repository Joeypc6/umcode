import * as NodeWorkerThreads from "node:worker_threads";

import {
  type FromRealm,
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
  let nextId = 0;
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
      return (error instanceof E ? error.name + ": " + error.message : S(error)).slice(0, 4000);
    } catch (ignored) {
      return "The script failed with a value that has no text.";
    }
  };
  const agent = function agent(prompt, opts) {
    return new P((resolve, reject) => {
      if (typeof prompt !== "string") throw new TypeError("agent(prompt, opts): prompt must be a string");
      const id = ++nextId;
      let text;
      try {
        text = stringify({ t: "call", id: id, prompt: prompt, opts: opts === undefined ? {} : opts });
      } catch (ignored) {
        throw new TypeError("agent(prompt, opts): opts must be JSON");
      }
      pending.set(id, { resolve: resolve, reject: reject });
      post(text);
    });
  };
  const log = function log() {
    const parts = [];
    for (let index = 0; index < arguments.length; index++) parts.push(S(arguments[index]));
    post(stringify({ t: "log", text: parts.join(" ").slice(0, 4000) }));
  };
  freeze(agent);
  freeze(log);
  const finish = (ok, value) => {
    let text;
    try {
      text = ok
        ? stringify({ t: "done", ok: true, result: value === undefined ? null : value })
        : stringify({ t: "done", ok: false, error: describe(value) });
    } catch (ignored) {
      text = stringify({ t: "done", ok: false, error: "The script's result is not JSON." });
    }
    post(text);
  };
  return function deliver(text) {
    const message = parse(text);
    if (message.t === "start") {
      const main = globalThis.__umcodeMain;
      delete globalThis.__umcodeMain;
      defineProperty(globalThis, "agent", { value: agent, enumerable: true });
      defineProperty(globalThis, "log", { value: log, enumerable: true });
      defineProperty(globalThis, "args", { value: deepFreeze(parse(message.args)), enumerable: true });
      main().then(
        (value) => finish(true, value),
        (error) => finish(false, error),
      );
      return;
    }
    const waiter = pending.get(message.id);
    if (waiter === undefined) return;
    pending.delete(message.id);
    if (message.t === "settle") {
      const outcome = parse(message.value);
      waiter.resolve(outcome.ok === true ? outcome.value : null);
    }
    else if (message.t === "reject") waiter.reject(mkError(message.name, message.message));
  };
})()`;

const REALM_BODY = String.raw`const { parentPort } = require("node:worker_threads");
const vm = require("node:vm");
const CAP = ${MAX_SCRIPT_BYTES};
const START_CAP = ${MAX_START_BYTES};
const hostPost = parentPort.postMessage.bind(parentPort);
const bytesOf = (text) => Buffer.byteLength(text, "utf8");
const parseJson = JSON.parse;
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
  const context = vm.createContext(sandbox, { codeGeneration: { strings: false, wasm: false } });
  try {
    deliver = new vm.Script(SHIM, { filename: "umcode-realm-shim.js" }).runInContext(context, { timeout: 5000 });
    new vm.Script("globalThis.__umcodeMain = async function () {\"use strict\";\n" + message.script + "\n};", { filename: "workflow-script.js" }).runInContext(context, { timeout: 5000 });
  } catch (error) {
    fatal(compileProblem(error));
    return;
  }
  deliver(JSON.stringify({ t: "start", args: message.args }));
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

const readScriptMessage = (text: string): ScriptMessage | undefined => {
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
    return typeof id === "number" &&
      Number.isSafeInteger(id) &&
      id > 0 &&
      typeof prompt === "string"
      ? { t: "call", id, prompt, opts }
      : undefined;
  }
  if (parsed.t === "log")
    return typeof parsed.text === "string" ? { t: "log", text: parsed.text } : undefined;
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
  const problem = startProblem(input.script, argsText);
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
  send({ t: "start", script: input.script, args: argsText });
  return { send, terminate: stop };
};
