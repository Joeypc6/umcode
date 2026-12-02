import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import type { OrchestrationV2ProviderFailure } from "@t3tools/contracts";
import type { AcpHeldTurn } from "@t3tools/provider-acp/server/adapter";

import { ROOT } from "../../provider/acp/AntigravityChildWork.testkit.ts";
import {
  antigravitySettleHeldTurn,
  formatPendingBackgroundTaskFailure,
} from "./antigravityHeldTurnOutcome.ts";

interface Calls {
  readonly order: Array<string>;
  readonly finalized: Array<{
    readonly status: string;
    readonly failure: OrchestrationV2ProviderFailure | undefined;
  }>;
}

const heldTurn = (
  overrides: Partial<Pick<AcpHeldTurn, "reason" | "delegatedChild" | "sessionId">>,
  failed: ReadonlyArray<string> = [],
) => {
  const calls: Calls = { order: [], finalized: [] };
  const turn: AcpHeldTurn = {
    reason: "command_hold_expired",
    sessionId: ROOT,
    delegatedChild: true,
    ...overrides,
    failRunningCommands: () =>
      Effect.sync(() => {
        calls.order.push("failRunningCommands");
        return failed;
      }),
    finalize: (status, failure) =>
      Effect.sync(() => {
        calls.order.push("finalize");
        calls.finalized.push({ status, failure });
      }),
  };
  return { turn, calls };
};

const layer = NodeServices.layer;

const writeProfile = Effect.fn("writeProfile")(function* (body: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const profile = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-held-" });
  const file = path.join(
    profile,
    "antigravity-acp",
    "brain",
    ROOT,
    ".system_generated",
    "messages",
    "wake.json",
  );
  yield* fs.makeDirectory(path.dirname(file), { recursive: true });
  yield* fs.writeFileString(file, body);
  return profile;
});

describe("antigravity held turn outcome", () => {
  it.effect.each(["command_hold_expired", "open_reply_quiet"] as const)(
    "leaves a non-delegated turn to upstream for %s",
    (reason) =>
      Effect.gen(function* () {
        const { turn } = heldTurn({ reason, delegatedChild: false });
        assert.isUndefined(yield* antigravitySettleHeldTurn("/profile")(turn));
      }),
  );

  it.effect("fails the running commands before it fails a delegated child whose hold expired", () =>
    Effect.gen(function* () {
      const { turn, calls } = heldTurn({}, ["call_a", "call_b"]);
      const settle = yield* antigravitySettleHeldTurn(undefined)(turn);
      assert.isDefined(settle);
      assert.lengthOf(calls.order, 0, "nothing runs until the adapter runs the settlement");
      yield* settle!;
      assert.deepEqual(calls.order, ["failRunningCommands", "finalize"]);
      assert.equal(calls.finalized[0]?.status, "failed");
      assert.equal(
        calls.finalized[0]?.failure?.message,
        "Child ended its turn with a background task still running: call_a, call_b",
      );
      assert.equal(calls.finalized[0]?.failure?.class, "provider_error");
    }),
  );

  it("words the failure without ids when no command was running any more", () => {
    assert.equal(
      formatPendingBackgroundTaskFailure([]),
      "Child ended its turn with a background task still running.",
    );
  });

  it.effect("leaves an expired open reply to upstream when there is no profile directory", () =>
    Effect.gen(function* () {
      const { turn } = heldTurn({ reason: "open_reply_quiet" });
      assert.isUndefined(yield* antigravitySettleHeldTurn(undefined)(turn));
    }),
  );

  it.effect("fails a delegated child whose wake never replied, and leaves it otherwise", () =>
    Effect.gen(function* () {
      const pending = yield* writeProfile(
        JSON.stringify({
          id: "high-1",
          priority: "MESSAGE_PRIORITY_HIGH",
          sender: `${ROOT}/task-1`,
        }),
      );
      const quiet = yield* writeProfile(
        JSON.stringify({ id: "low-1", priority: "MESSAGE_PRIORITY_LOW", sender: "system" }),
      );

      const waiting = heldTurn({ reason: "open_reply_quiet" });
      const settle = yield* antigravitySettleHeldTurn(pending)(waiting.turn);
      assert.isDefined(settle);
      yield* settle!;
      assert.deepEqual(waiting.calls.order, ["finalize"]);
      assert.equal(waiting.calls.finalized[0]?.status, "failed");
      assert.equal(
        waiting.calls.finalized[0]?.failure?.message,
        "Child ended its turn with a pending background task wake that never replied.",
      );

      const idle = heldTurn({ reason: "open_reply_quiet" });
      assert.isUndefined(yield* antigravitySettleHeldTurn(quiet)(idle.turn));
      assert.lengthOf(idle.calls.order, 0);
    }).pipe(Effect.provide(layer)),
  );
});
