import { OrchestratorMcpFailure, ThreadId } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { IntraTreeSendGuard } from "../../orchestration-v2/IntraTreeSendGuard.ts";
import { applyMode } from "./membership.ts";
import { resetForTests } from "./membershipCache.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import { refuseIntraTreeSend, sendGuardLayer } from "./sendGuard.ts";
import { OrchStore, OrchStoreError } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:sg-root";
const LEAD = "thread:sg-lead";
const CHILD = "thread:sg-child";
const OTHER_ROOT = "thread:sg-other-root";
const OTHER_CHILD = "thread:sg-other-child";
const OUTSIDE = "thread:sg-outside";

const lineage = (root: string, parent: string) =>
  ({
    lineage: {
      rootThreadId: ThreadId.make(root),
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: "subagent",
    },
  }) as never;

const world = () =>
  new Phase3World()
    .thread(ROOT)
    .thread(LEAD, lineage(ROOT, ROOT))
    .thread(CHILD, lineage(ROOT, LEAD))
    .thread(OTHER_ROOT)
    .thread(OTHER_CHILD, lineage(OTHER_ROOT, OTHER_ROOT))
    .thread(OUTSIDE);

const layerFor = (phase3: Phase3World) =>
  Layer.mergeAll(phase3.layer, layerWithRoots([ROOT, OTHER_ROOT]));

const seedTrees = Effect.gen(function* () {
  yield* member(LEAD, ROOT, ROOT, { roleSlug: "lead", roleSource: "orch_delegate" });
  yield* member(CHILD, LEAD, ROOT);
  yield* member(OTHER_CHILD, OTHER_ROOT, OTHER_ROOT);
});

const modeOff = (threadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = yield* store.getMode(threadId);
    applyMode(
      yield* store.putMode(threadId, { enabled: false, source: "owner" }, row?.revision ?? 0),
    );
  });

const refusal = (caller: string, target: string, tool = "t3_thread_send") =>
  refuseIntraTreeSend(tool, caller, target).pipe(Effect.flip);

const allowed = (caller: string, target: string) =>
  refuseIntraTreeSend("t3_thread_send", caller, target);

it.effect("refuses root to its own descendant with the t3_orch_send redirect on a cold cache", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    resetForTests();
    const failure = yield* refusal(ROOT, CHILD);
    expect(failure).toBeInstanceOf(OrchestratorMcpFailure);
    expect(failure).toMatchObject({ code: "invalid_request" });
    expect(failure.message).toContain("t3_thread_send does not message agents in your own");
    expect(failure.message).toContain("t3_orch_send");
    expect(failure.message).toContain("t3_orch_ask_parent");
  }).pipe(Effect.provide(layerFor(world()))),
);

it.effect("names the tool it guards", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    const failure = yield* refusal(ROOT, LEAD, "t3_thread_send_attachments");
    expect(failure.message).toContain("t3_thread_send_attachments does not message agents");
  }).pipe(Effect.provide(layerFor(world()))),
);

it.effect("refuses on a stale miss where the root is cached but the member is not", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    resetForTests();
    const store = yield* OrchStore;
    applyMode((yield* store.getMode(ROOT))!);
    expect(yield* refusal(ROOT, CHILD)).toMatchObject({ code: "invalid_request" });
    expect(yield* refusal(LEAD, CHILD)).toMatchObject({ code: "invalid_request" });
  }).pipe(Effect.provide(layerFor(world()))),
);

it.effect("allows when the cache still says tree but the live mode is off (stale hit)", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    expect(yield* refusal(ROOT, CHILD)).toMatchObject({ code: "invalid_request" });
    const store = yield* OrchStore;
    yield* store.putMode(
      ROOT,
      { enabled: false, source: "owner" },
      (yield* store.getMode(ROOT))!.revision,
    );
    yield* allowed(ROOT, CHILD);
    yield* allowed(LEAD, CHILD);
  }).pipe(Effect.provide(layerFor(world()))),
);

it.effect("allows when the caller's own mode is off", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    yield* modeOff(ROOT);
    yield* allowed(LEAD, CHILD);
    yield* allowed(ROOT, LEAD);
  }).pipe(Effect.provide(layerFor(world()))),
);

it.effect("allows a target in another tree, outside any tree, and from outside any tree", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    yield* allowed(ROOT, OTHER_CHILD);
    yield* allowed(ROOT, OTHER_ROOT);
    yield* allowed(ROOT, OUTSIDE);
    yield* allowed(OUTSIDE, LEAD);
    yield* allowed(OUTSIDE, ROOT);
  }).pipe(Effect.provide(layerFor(world()))),
);

it.effect("allows a root self-send and a member self-send", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    yield* allowed(ROOT, ROOT);
    yield* allowed(CHILD, CHILD);
  }).pipe(Effect.provide(layerFor(world()))),
);

it.effect("keeps invalid_request unchanged and maps store errors to orchestration_error", () =>
  Effect.gen(function* () {
    yield* seedTrees;
    const guard = yield* IntraTreeSendGuard.pipe(Effect.provide(sendGuardLayer));
    const refused = yield* guard
      .check("t3_thread_send", ThreadId.make(ROOT), ThreadId.make(CHILD))
      .pipe(Effect.flip);
    expect(refused).toMatchObject({ code: "invalid_request" });
    expect(refused.message).toContain("t3_orch_send");
    yield* guard.check("t3_thread_send", ThreadId.make(ROOT), ThreadId.make(OUTSIDE));

    const store = yield* OrchStore;
    const broken = {
      ...store,
      getMode: () => Effect.fail(new OrchStoreError({ message: "db down" })),
    } as typeof store;
    const failing = yield* IntraTreeSendGuard.pipe(
      Effect.provide(sendGuardLayer),
      Effect.provideService(OrchStore, broken),
    );
    const mapped = yield* failing
      .check("t3_thread_send", ThreadId.make(ROOT), ThreadId.make(CHILD))
      .pipe(Effect.flip);
    expect(mapped).toBeInstanceOf(OrchestratorMcpFailure);
    expect(mapped).toMatchObject({ code: "orchestration_error" });
    expect(mapped.message).toContain("db down");
  }).pipe(Effect.provide(layerFor(world()))),
);
