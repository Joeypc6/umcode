import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ORCHESTRATOR_MCP_RUNNING_TASK_NEXT,
  type OrchestratorMcpDelegateTaskResult,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { withOpenFronts } from "./delegateNote.ts";
import * as Store from "./store.ts";

const threadId = ThreadId.make("thread:note");
const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("environment:note"),
  requestNamespace: "provider:note",
  thread: {
    threadId,
    providerSessionId: "provider:note",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration" as const]),
  issuedAt: 0,
};
const running = { taskId: "task", next: ORCHESTRATOR_MCP_RUNNING_TASK_NEXT } as never;
const finished = { taskId: "task" } as OrchestratorMcpDelegateTaskResult;

const threads = (records: Effect.Effect<never, Store.FrontsStoreError>) =>
  Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadRecords: () => records as never,
    getThreadShell: () => Effect.succeed(null),
  });
const idle = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadRecords: () => Effect.succeed({ subagents: [] }) as never,
  getThreadShell: () => Effect.succeed(null),
});
const parked = {
  id: "spec-07",
  title: "Spec 07",
  state: "parked",
  why: "w",
  unparkCondition: "c",
  ref: undefined,
} as const;

it.effect("returns the same object when no store is provided", () =>
  Effect.gen(function* () {
    expect(yield* withOpenFronts(scope, running)).toBe(running);
  }).pipe(Effect.provide(idle)),
);

it.effect("returns the result unchanged when nothing is open", () =>
  Effect.gen(function* () {
    expect(yield* withOpenFronts(scope, running)).toBe(running);
  }).pipe(Effect.provide(Layer.mergeAll(idle, Store.layerMemory))),
);

it.effect("appends the note to an existing next, or sets it", () =>
  Effect.gen(function* () {
    const store = yield* Store.FrontsStore;
    yield* store.upsert(threadId, parked);
    const appended = yield* withOpenFronts(scope, running);
    expect(appended.next).toMatch(
      new RegExp(`^${ORCHESTRATOR_MCP_RUNNING_TASK_NEXT} Open fronts here: 1 .*Parked: "Spec 07"`),
    );
    expect((yield* withOpenFronts(scope, finished)).next).toMatch(/^Open fronts here: 1 /);
  }).pipe(Effect.provide(Layer.mergeAll(idle, Store.layerMemory))),
);

it.effect("keeps the delegation successful when a read fails", () =>
  Effect.gen(function* () {
    const result = yield* withOpenFronts(scope, running);
    expect(result.next).toContain("Open fronts: could not be read (boom).");
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        threads(Effect.fail(new Store.FrontsStoreError({ message: "boom" }))),
        Store.layerMemory,
      ),
    ),
  ),
);
