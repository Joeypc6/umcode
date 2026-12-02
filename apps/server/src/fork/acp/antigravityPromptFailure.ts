import * as Schema from "effect/Schema";
import * as EffectAcpErrors from "effect-acp/errors";

import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

import type { AntigravityRegistry } from "./antigravityRuntimeRecord.ts";

const isAcpRequestError = Schema.is(EffectAcpErrors.AcpRequestError);

export const makeAntigravityPromptFailure = (registry: AntigravityRegistry) => (cause: unknown) => {
  if (isAcpRequestError(cause)) {
    const recovery = registry.orphanErrors.get(cause)?.recovery;
    if (recovery?.error === cause) recovery.reported = true;
  }
  return makeProviderFailure({
    cause,
    ...(isAcpRequestError(cause) ? { message: cause.errorMessage, code: String(cause.code) } : {}),
    class: "provider_error",
  });
};
