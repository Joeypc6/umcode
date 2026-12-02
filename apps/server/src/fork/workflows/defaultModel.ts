import { ProjectId } from "@t3tools/contracts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { resolveNewThreadModelSelection } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { ProjectService } from "../../project/ProjectService.ts";
import { ProviderRegistry } from "../../provider/ProviderRegistry.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { isProjectPath } from "../../workflows/WorkflowAgents.ts";
import type { DefaultModel } from "./wire.ts";

// The model an agent step without a `model` would start on, found the way WorkflowAgentThreads finds it.
export const liveDefaultModel = Effect.gen(function* () {
  const projects = yield* ProjectService;
  const settings = yield* ServerSettingsService;
  const providers = yield* ProviderRegistry;
  const resolve: DefaultModel = Effect.fn("forkWorkflows.defaultModel")(
    function* (project: string) {
      const found = isProjectPath(project)
        ? yield* projects.getByWorkspaceRoot(project)
        : yield* projects.getById(ProjectId.make(project));
      if (Option.isNone(found)) return undefined;
      const current = yield* settings.getSettings;
      const defaults = resolveProjectSettings(current, found.value.id, found.value).settings;
      const picked = resolveNewThreadModelSelection({
        defaultSelection: defaults.defaultModelSelection,
        fallbackSelection: defaults.fallbackModelSelection,
        providers: yield* providers.getProviders,
        settings: defaults,
        projectId: found.value.id,
        now: DateTime.toEpochMillis(yield* DateTime.now),
      }).selection;
      return picked === null || picked === undefined
        ? undefined
        : {
            instanceId: picked.instanceId,
            model: picked.model,
            ...(picked.options === undefined ? {} : { options: picked.options }),
          };
    },
    Effect.catchCause(() => Effect.undefined),
  );
  return resolve;
});
