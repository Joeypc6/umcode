import * as NodeWorkerThreads from "node:worker_threads";

import { type FromRealm, MAX_SCRIPT_BYTES, SLICE_WATCHDOG_MS, type ToRealm } from "./wire.ts";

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
let deliver;
let dead = false;
let begun = false;
const fatal = (reason) => {
  if (dead) return;
  dead = true;
  parentPort.postMessage(JSON.stringify({ t: "died", reason: reason }));
};
const post = (text) => {
  if (dead) return undefined;
  if (typeof text !== "string") {
    fatal("The script sent something that is not text.");
    return undefined;
  }
  if (text.length > CAP) {
    fatal("The script sent a message larger than the 4 MiB limit.");
    return undefined;
  }
  parentPort.postMessage(text);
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
  const message = JSON.parse(text);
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
  if (dead || typeof text !== "string" || text.length > 2 * CAP + 65536) return;
  try {
    handle(text);
  } catch (ignored) {
    fatal("The realm failed.");
  }
  setImmediate(() => {
    if (!dead) parentPort.postMessage('{"t":"idle"}');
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

const KINDS: ReadonlySet<string> = new Set(["call", "log", "idle", "done", "died"]);

export const runWorkflowScript = (input: {
  readonly script: string;
  readonly args: unknown;
  readonly host: RealmHost;
  readonly signal?: AbortSignal | undefined;
}): RealmSession => {
  let closed = false;
  let worker: NodeWorkerThreads.Worker | undefined;
  let watchdog: ReturnType<typeof setTimeout> | undefined;
  const clear = () => {
    if (watchdog !== undefined) clearTimeout(watchdog);
    watchdog = undefined;
  };
  const stop = async () => {
    closed = true;
    clear();
    const current = worker;
    worker = undefined;
    if (current !== undefined) await current.terminate();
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
    // @effect-diagnostics-next-line globalTimers:off -- the watchdog counts real time, never a test clock.
    watchdog = setTimeout(() => died("sync slice timeout"), SLICE_WATCHDOG_MS);
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
    worker.postMessage(JSON.stringify(message));
  };
  const argsText = JSON.stringify(input.args ?? null) ?? "null";
  if (input.script.length > MAX_SCRIPT_BYTES || argsText.length > MAX_SCRIPT_BYTES) {
    queueMicrotask(() =>
      input.host.onMessage({ t: "died", reason: "The script or its args are larger than 4 MiB." }),
    );
    closed = true;
    return { send: () => undefined, terminate: () => Promise.resolve() };
  }
  const created = new NodeWorkerThreads.Worker(REALM_SOURCE, REALM_WORKER_OPTIONS);
  worker = created;
  created.stdout.on("data", () => undefined);
  created.stderr.on("data", () => undefined);
  created.on("message", (text: unknown) => {
    if (closed) return;
    if (typeof text !== "string" || text.length > MAX_SCRIPT_BYTES + 65536) {
      died("The realm sent an invalid message.");
      return;
    }
    let parsed: FromRealm;
    try {
      parsed = JSON.parse(text) as FromRealm;
    } catch {
      died("The realm sent an invalid message.");
      return;
    }
    if (typeof parsed !== "object" || parsed === null || !KINDS.has(parsed.t)) {
      died("The realm sent an invalid message.");
      return;
    }
    if (parsed.t === "idle") clear();
    if (parsed.t === "died") {
      died(parsed.reason);
      return;
    }
    input.host.onMessage(parsed);
  });
  created.on("error", (error) => died(`The realm failed: ${error.message}`));
  created.on("exit", () => died("The realm exited."));
  input.signal?.addEventListener("abort", () => void stop(), { once: true });
  send({ t: "start", script: input.script, args: argsText });
  return { send, terminate: stop };
};
