import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as EffectAcpErrors from "effect-acp/errors";

import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

import { makeAntigravityHardening } from "./antigravityHardening.ts";
import { makeAntigravityRuntimeRecord } from "./antigravityRuntimeRecord.ts";

describe("antigravity prompt failure", () => {
  it("shows the agent's own message and code for a request error", () => {
    const failure = makeAntigravityHardening().antigravityPromptFailure(
      new EffectAcpErrors.AcpRequestError({ code: -32603, errorMessage: "x" }),
    );
    assert.equal(failure.message, "x");
    assert.equal(failure.code, "-32603");
    assert.equal(failure.class, "provider_error");
  });

  it("treats any other cause like the generic provider failure", () => {
    const cause = new EffectAcpErrors.AcpTransportError({ detail: "closed", cause: undefined });
    assert.deepEqual(
      makeAntigravityHardening().antigravityPromptFailure(cause),
      makeProviderFailure({ cause, class: "provider_error" }),
    );
  });

  it("marks the recovery of a tracked orphan error as reported", () => {
    const { registry, antigravityPromptFailure: failure } = makeAntigravityHardening();
    const record = makeAntigravityRuntimeRecord();
    const error = new EffectAcpErrors.AcpRequestError({ code: -32603, errorMessage: "busy" });
    const other = new EffectAcpErrors.AcpRequestError({ code: -32603, errorMessage: "busy" });
    record.recovery = { error, done: Deferred.makeUnsafe<void>(), reported: false };
    registry.orphanErrors.set(error, record);

    failure(other);
    assert.isFalse(record.recovery.reported);
    failure(error);
    assert.isTrue(record.recovery.reported);
  });
});
