#!/usr/bin/env node
// @effect-diagnostics nodeBuiltinImport:off globalTimers:off
import * as NodeFS from "node:fs";
import * as NodeReadline from "node:readline";

// Hand-written JSON-RPC: agy answers initialize in the v1 shape, so the client sends concurrent prompts.
const logPath = process.env.WEDGE_LOG;
const sessionId = process.env.WEDGE_SESSION_ID ?? "wedge-session-1";
const askEnabled = process.env.WEDGE_ASK_ON_FIRST_PROMPT === "1";
const rejectWhileAsking = process.env.WEDGE_REJECT_WHILE_ASKING === "1";
const onCancel = process.env.WEDGE_ON_CANCEL ?? "settle";
const settleDelayMs = Number(process.env.WEDGE_SETTLE_DELAY_MS ?? "0");
const holdRejectUntilCancel = process.env.WEDGE_HOLD_REJECT_UNTIL_CANCEL === "1";
const holdOrphan = process.env.WEDGE_HOLD_ORPHAN === "1";
const parseOrdinals = (value: string | undefined): ReadonlySet<number> =>
  new Set(
    (value ?? "")
      .split(",")
      .map((part) => Number(part.trim()))
      .filter((ordinal) => Number.isInteger(ordinal) && ordinal > 0),
  );

const commandOnFirstPrompt = process.env.WEDGE_COMMAND_ON_FIRST_PROMPT === "1";
const commandPrompts = parseOrdinals(process.env.WEDGE_COMMAND_ON_PROMPTS);
const holdPrompts = new Set([
  ...(process.env.WEDGE_HOLD_FIRST_PROMPT === "1" ? [1] : []),
  ...parseOrdinals(process.env.WEDGE_HOLD_PROMPTS),
]);
const commandPendingFirst = process.env.WEDGE_COMMAND_PENDING_FIRST === "1";
const scheduleOnFirstPrompt = process.env.WEDGE_SCHEDULE_ON_FIRST_PROMPT === "1";

const COMMAND_TOOL_CALL = {
  toolCallId: "call_wedge_command",
  title: "node wedge.mjs",
  kind: "execute",
  rawInput: { CommandLine: "node wedge.mjs", WaitMsBeforeAsync: 10000 },
} as const;

const commandToolCallFor = (ordinal: number | undefined) =>
  ordinal === undefined
    ? COMMAND_TOOL_CALL
    : {
        toolCallId: `call_wedge_command_${ordinal}`,
        title: `node wedge-${ordinal}.mjs`,
        kind: "execute",
        rawInput: { CommandLine: `node wedge-${ordinal}.mjs`, WaitMsBeforeAsync: 10000 },
      };

const SCHEDULE_TOOL_CALL = {
  toolCallId: "call_wedge_schedule_1",
  title: "Run schedule",
  kind: "other",
  rawInput: { DurationSeconds: 60, Prompt: "check status" },
} as const;

type Json = Record<string, unknown>;

const record = (entry: Json) => {
  if (logPath !== undefined) NodeFS.appendFileSync(logPath, `${JSON.stringify(entry)}\n`, "utf8");
};

record({ event: "spawn", pid: process.pid });
// A replacement process after a retirement must not ask or reject again.
const firstSpawn =
  logPath === undefined ||
  NodeFS.readFileSync(logPath, "utf8")
    .split("\n")
    .filter((line) => line.includes('"event":"spawn"')).length === 1;
const askOnFirstPrompt = askEnabled && firstSpawn;

process.once("SIGTERM", () => {
  record({ event: "sigterm", pid: process.pid });
  process.exit(0);
});

const write = (message: Json) => {
  const line = JSON.stringify({ jsonrpc: "2.0", ...message });
  record({ direction: "outgoing", line });
  process.stdout.write(`${line}\n`);
};
const respond = (id: unknown, result: Json) => write({ id, result });
const fail = (id: unknown, code: number, message: string) =>
  write({ id, error: { code, message } });
const notify = (update: Json, target = sessionId) =>
  write({ method: "session/update", params: { sessionId: target, update } });
const sleep = (millis: number) => new Promise<void>((resolve) => setTimeout(resolve, millis));

const configOptions = () => [
  {
    id: "model",
    name: "Model",
    category: "model",
    type: "select",
    currentValue: "gemini-test-low",
    options: [{ value: "gemini-test-low", name: "Gemini Test Low" }],
  },
  {
    id: "mode",
    name: "Mode",
    category: "mode",
    type: "select",
    currentValue: "default",
    options: [
      { value: "default", name: "Default" },
      { value: "auto_edit", name: "Auto edit" },
      { value: "yolo", name: "YOLO" },
    ],
  },
];

const sessionSetup = () => ({
  modes: {
    currentModeId: "default",
    availableModes: [{ id: "default", name: "Default" }],
  },
  models: {
    currentModelId: "gemini-test-low",
    availableModels: [{ modelId: "gemini-test-low", name: "Gemini Test Low" }],
  },
  configOptions: configOptions(),
});

let promptCount = 0;
let asking = false;
let cancelRequested = false;
const cancelSeen = Promise.withResolvers<void>();
const orphanReleased = Promise.withResolvers<void>();
const promptGates = new Map<number, ReturnType<typeof Promise.withResolvers<void>>>();
const gateFor = (ordinal: number) => {
  let gate = promptGates.get(ordinal);
  if (gate === undefined) {
    gate = Promise.withResolvers<void>();
    promptGates.set(ordinal, gate);
  }
  return gate;
};
let askCount = 0;
const answers = new Map<string, (result: Json) => void>();

const ask = (target: string) =>
  new Promise<Json>((resolve) => {
    askCount += 1;
    const id = `wedge-ask-${askCount}`;
    answers.set(id, resolve);
    write({
      id,
      method: "session/request_permission",
      params: {
        sessionId: target,
        toolCall: { toolCallId: "interaction_wedge_1", title: "Which branch?" },
        options: [
          { optionId: "main", name: "main", kind: "allow_once" },
          { optionId: "dev", name: "dev", kind: "allow_once" },
        ],
      },
    });
  });

const onPrompt = async (id: unknown, params: Json) => {
  const target = String(params.sessionId ?? sessionId);
  promptCount += 1;
  const ordinal = promptCount;
  if (rejectWhileAsking && asking) {
    if (holdRejectUntilCancel) await cancelSeen.promise;
    return fail(id, -32603, "busy waiting for user input");
  }
  if (askOnFirstPrompt && ordinal === 1) {
    asking = true;
    const answer = await ask(target);
    asking = false;
    const outcome = (answer.outcome as Json | undefined)?.outcome;
    if (cancelRequested || outcome === "cancelled") {
      if (onCancel === "ignore") return;
      if (settleDelayMs > 0) await sleep(settleDelayMs);
      if (holdOrphan) await orphanReleased.promise;
      return respond(id, { stopReason: "cancelled" });
    }
  }
  const commandTool = commandPrompts.has(ordinal)
    ? commandToolCallFor(ordinal)
    : ordinal === 1 && commandOnFirstPrompt
      ? COMMAND_TOOL_CALL
      : undefined;
  if (commandTool !== undefined) {
    notify(
      {
        sessionUpdate: "tool_call",
        status: commandPendingFirst ? "pending" : "in_progress",
        ...commandTool,
      },
      target,
    );
  }
  if (ordinal === 1 && scheduleOnFirstPrompt) {
    notify({ sessionUpdate: "tool_call", status: "in_progress", ...SCHEDULE_TOOL_CALL }, target);
  }
  if (holdPrompts.has(ordinal)) {
    await gateFor(ordinal).promise;
  }
  notify({ sessionUpdate: "agent_message_chunk", content: { type: "text", text: "ok" } }, target);
  notify({ sessionUpdate: "usage_update", used: 9000, size: 1048576 }, target);
  return respond(id, { stopReason: "end_turn" });
};

const onRequest = async (id: unknown, method: string, params: Json) => {
  switch (method) {
    case "initialize":
      return respond(id, {
        protocolVersion: 2,
        agentInfo: { name: "t3-wedge-agent", version: "1.5.14" },
        agentCapabilities: { loadSession: false, sessionCapabilities: { resume: {} } },
        authMethods: [{ id: "oauth-personal", name: "Google" }],
      });
    case "authenticate":
      return respond(id, {});
    case "session/new":
      return respond(id, { sessionId, ...sessionSetup() });
    case "session/resume":
      return respond(id, sessionSetup());
    case "session/set_config_option":
      return respond(id, { configOptions: configOptions() });
    case "session/set_mode":
    case "session/set_model":
      return respond(id, {});
    case "session/prompt":
      return onPrompt(id, params);
    case "_wedge/release-orphan":
      orphanReleased.resolve();
      return respond(id, {});
    case "_wedge/settle-prompt":
      gateFor(typeof params.n === "number" ? params.n : 1).resolve();
      return respond(id, {});
    case "_wedge/start-command":
      notify({
        sessionUpdate: "tool_call_update",
        status: "in_progress",
        ...commandToolCallFor(typeof params.n === "number" ? params.n : undefined),
      });
      return respond(id, {});
    case "_wedge/progress":
      notify({
        sessionUpdate: "tool_call_update",
        status: "in_progress",
        ...COMMAND_TOOL_CALL,
        rawOutput: { output: "still running" },
      });
      return respond(id, {});
    case "_wedge/complete-command":
      notify({
        sessionUpdate: "tool_call_update",
        status: "completed",
        ...commandToolCallFor(typeof params.n === "number" ? params.n : undefined),
        rawOutput: { output: "Command exited with code 0.", exit_code: 0 },
      });
      if (params.endReply === true) {
        notify({ sessionUpdate: "usage_update", used: 9000, size: 1048576 });
      }
      return respond(id, {});
    case "_wedge/end-reply":
      notify({ sessionUpdate: "usage_update", used: 9000, size: 1048576 });
      return respond(id, {});
    default:
      return fail(id, -32601, `Method not found: ${method}`);
  }
};

NodeReadline.createInterface({ input: process.stdin }).on("line", (line) => {
  if (line.trim() === "") return;
  record({ direction: "incoming", line });
  const message = JSON.parse(line) as {
    id?: unknown;
    method?: string;
    params?: Json;
    result?: Json;
  };
  if (message.method === undefined) {
    const resolve = answers.get(String(message.id));
    if (resolve !== undefined) resolve(message.result ?? {});
    return;
  }
  if (message.id === undefined) {
    if (message.method === "session/cancel") {
      cancelRequested = true;
      cancelSeen.resolve();
    }
    return;
  }
  void onRequest(message.id, message.method, message.params ?? {});
});
