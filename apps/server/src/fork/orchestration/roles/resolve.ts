import {
  isProviderAvailable,
  type ProviderOptionSelection,
  type RuntimeMode,
  resolveProjectProviderInstanceEnabled,
  type ProjectId,
  type ProviderInstanceId,
  type ServerProvider,
  type ServerSettings,
} from "@t3tools/contracts";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";

import {
  providerOptionDescriptors,
  withoutAgentModePicks,
} from "../../../mcp/delegatedTaskModes.ts";
import {
  modelCatalogSwitchedByOptions,
  requireAdvertisedModel,
  validateModelOptions,
  withWorkspaceModels,
} from "../../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../../serverSettings.ts";
import { OrchStore, type CooldownRow } from "../store.ts";
import type {
  EffectiveChainEntry,
  RoleOption,
  RoleRoute,
  RoleSkip,
  RoleTarget,
  SkipReason,
} from "../wire.ts";
import { advertisedModel, antigravitySuffixedModel, canonicalModel } from "./modelMatch.ts";
import { effectiveChain } from "./store.ts";

export interface FailedTarget {
  readonly providerInstanceId: string;
  readonly model: string;
  readonly reason: SkipReason;
  readonly until?: string | undefined;
  readonly detail?: string | undefined;
}

export interface PickInput {
  readonly roleSlug: string;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly capable: ReadonlySet<string>;
  readonly settings: Pick<ServerSettings, "providerInstances" | "projectSettingsOverrides">;
  readonly projectId: string | null;
  readonly cooldowns: ReadonlyArray<Pick<CooldownRow, "providerInstanceId" | "model" | "untilAt">>;
  readonly callerRuntimeMode: RuntimeMode;
  readonly callerOptions?: ReadonlyArray<ProviderOptionSelection> | undefined;
  readonly excludeModels?: ReadonlyArray<string> | undefined;
  readonly failed?: ReadonlyArray<FailedTarget> | undefined;
  readonly now: number;
}

const selectionOf = (option: RoleOption): ProviderOptionSelection => ({
  id: option.id,
  value: typeof option.value === "number" ? String(option.value) : option.value,
});

const overlay = (
  base: ReadonlyArray<ProviderOptionSelection>,
  top: ReadonlyArray<ProviderOptionSelection>,
): ReadonlyArray<ProviderOptionSelection> => {
  const merged = new Map(base.map((selection) => [selection.id, selection] as const));
  for (const selection of top) merged.set(selection.id, selection);
  return [...merged.values()];
};

const passes = <E>(effect: Effect.Effect<unknown, E>) => Exit.isSuccess(Effect.runSyncExit(effect));

const effortOf = (
  provider: ServerProvider,
  model: string,
  options: ReadonlyArray<ProviderOptionSelection> | undefined,
): string | null => {
  const descriptor = advertisedModel(provider, model)?.capabilities?.optionDescriptors?.find(
    (candidate) => candidate.type === "select" && candidate.role === "reasoning",
  );
  if (descriptor === undefined) return null;
  const picked = options?.find((selection) => selection.id === descriptor.id)?.value;
  return typeof picked === "string" ? picked : null;
};

const excludedBy = (
  exclude: ReadonlyArray<string>,
  instanceId: string,
  models: ReadonlyArray<string>,
): boolean =>
  exclude.some((excluded) =>
    models.some((model) => excluded === model || excluded === `${instanceId}/${model}`),
  );

const isoOf = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

/** The §3.13 walk: the first entry that passes every check wins; same inputs, same route. */
export const pickTarget = (
  chain: ReadonlyArray<EffectiveChainEntry>,
  input: PickInput,
): RoleRoute => {
  if (chain.length === 0) {
    return {
      roleSlug: input.roleSlug,
      via: "unconfigured",
      entryIndex: -1,
      target: null,
      skipped: [],
    };
  }
  const skipped: Array<RoleSkip> = [];
  const exclude = input.excludeModels ?? [];
  for (const [index, { entry, from }] of chain.entries()) {
    const shown: RoleTarget = {
      providerInstanceId: entry.providerInstanceId,
      model: entry.model,
      ...(entry.options === undefined ? {} : { options: entry.options }),
    };
    const skip = (reason: SkipReason, extra: { until?: string; detail?: string } = {}) =>
      void skipped.push({ entry: shown, from, reason, ...extra });
    if (entry.disabled === true) {
      skip("disabled_entry");
      continue;
    }
    if (excludedBy(exclude, entry.providerInstanceId, [entry.model])) {
      skip("excluded_by_caller");
      continue;
    }
    const provider = input.providers.find(
      (candidate) => candidate.instanceId === entry.providerInstanceId,
    );
    if (provider === undefined) {
      skip("instance_missing");
      continue;
    }
    if (!input.capable.has(provider.instanceId)) {
      skip("not_orchestration_capable");
      continue;
    }
    if (!provider.enabled) {
      skip("instance_disabled");
      continue;
    }
    if (
      !resolveProjectProviderInstanceEnabled(
        input.settings,
        input.projectId as ProjectId | null,
        provider.instanceId,
      )
    ) {
      skip("project_disabled");
      continue;
    }
    if (
      !provider.installed ||
      provider.auth.status === "unauthenticated" ||
      provider.status === "error" ||
      !isProviderAvailable(provider)
    ) {
      skip("not_ready", provider.message === undefined ? {} : { detail: provider.message });
      continue;
    }
    const entryOptions = (entry.options ?? []).map(selectionOf);
    const ownOptions =
      input.callerRuntimeMode === "full-access"
        ? entryOptions
        : (withoutAgentModePicks(entryOptions, providerOptionDescriptors(provider)) ?? []);
    const antigravity = antigravitySuffixedModel(provider, entry.model);
    const model = antigravity?.model ?? entry.model;
    const merged = overlay(
      antigravity === undefined ? ownOptions : overlay(ownOptions, [antigravity.thinking]),
      input.callerOptions ?? [],
    );
    const optionCatalog =
      antigravity === undefined
        ? modelCatalogSwitchedByOptions(provider, model, merged)
        : undefined;
    if (optionCatalog === undefined && !passes(requireAdvertisedModel(provider, model))) {
      skip("model_missing");
      continue;
    }
    const canonical = canonicalModel(provider, model);
    if (excludedBy(exclude, provider.instanceId, [canonical])) {
      skip("excluded_by_caller");
      continue;
    }
    const checked = Effect.runSyncExit(
      validateModelOptions(
        provider,
        model,
        merged.length === 0 ? undefined : merged,
        optionCatalog,
      ),
    );
    if (Exit.isFailure(checked)) {
      const failure = Option.getOrUndefined(Exit.findErrorOption(checked));
      skip("options_invalid", failure === undefined ? {} : { detail: failure.message });
      continue;
    }
    const failed = input.failed?.find(
      (candidate) =>
        candidate.providerInstanceId === provider.instanceId &&
        (candidate.model === canonical || candidate.model === entry.model),
    );
    if (failed !== undefined) {
      skip(failed.reason, {
        ...(failed.until === undefined ? {} : { until: failed.until }),
        ...(failed.detail === undefined ? {} : { detail: failed.detail }),
      });
      continue;
    }
    const window = exhaustedUsageWindow(provider, input.now, canonical);
    if (window !== undefined) {
      skip("usage_exhausted", window.resetsAt ? { until: window.resetsAt } : {});
      continue;
    }
    const cooled = input.cooldowns
      .filter(
        (row) =>
          row.providerInstanceId === provider.instanceId &&
          (row.model === canonical || row.model === "*") &&
          Date.parse(row.untilAt) > input.now,
      )
      .map((row) => Date.parse(row.untilAt));
    if (cooled.length > 0) {
      skip("cooldown", { until: isoOf(Math.max(...cooled)) });
      continue;
    }
    const options = checked.value;
    return {
      roleSlug: input.roleSlug,
      via: from,
      entryIndex: index,
      target: {
        providerInstanceId: provider.instanceId,
        model: canonical,
        ...(options === undefined || options.length === 0 ? {} : { options }),
        effort: antigravity?.thinking.value ?? effortOf(provider, canonical, options),
      },
      skipped,
    };
  }
  return { roleSlug: input.roleSlug, via: input.roleSlug, entryIndex: -1, target: null, skipped };
};

/** `"No usable target for role reviewer: codex/gpt-5 → cooldown (until …); …"` */
export const noTargetText = (route: RoleRoute): string =>
  `No usable target for role ${route.roleSlug}: ${route.skipped
    .map(
      (skip) =>
        `${skip.entry.providerInstanceId}/${skip.entry.model} → ${skip.reason}${skip.until === undefined ? "" : ` (until ${skip.until})`}`,
    )
    .join("; ")}.`;

export interface RouteLaunch {
  readonly projectId: string | null;
  readonly cwd: string | null;
  readonly callerRuntimeMode: RuntimeMode;
  readonly callerOptions?: ReadonlyArray<ProviderOptionSelection> | undefined;
  readonly excludeModels?: ReadonlyArray<string> | undefined;
  readonly failed?: ReadonlyArray<FailedTarget> | undefined;
  /** A displayed preview reads snapshots only; a launch refreshes before a final skip. */
  readonly refresh: boolean;
}

const REFRESHED_REASONS: ReadonlySet<SkipReason> = new Set(["model_missing", "not_ready"]);

/** Resolves a role for a launch in `launch.projectId`, refreshing each skipped instance once before its skip is final. */
export const resolveRoleTarget = Effect.fn("OrchRoles.resolve")(function* (
  rootThreadId: string | null,
  roleSlug: string,
  launch: RouteLaunch,
) {
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const adapters = yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2;
  const projects = yield* ProjectService.ProjectService;
  const settingsService = yield* ServerSettingsService.ServerSettingsService;
  const store = yield* OrchStore;
  const chain = yield* effectiveChain(rootThreadId, roleSlug);
  const cwd = launch.cwd ?? undefined;
  const capable = new Set<string>(yield* adapters.list());
  const settings = yield* settingsService.getSettings.pipe(Effect.orDie);
  const now = (yield* DateTime.now).epochMilliseconds;
  const cooldowns = yield* store.listCooldowns(isoOf(now));
  let providers = withWorkspaceModels(yield* registry.getProviders, cwd);
  const refreshed = new Set<string>();
  for (;;) {
    const route = pickTarget(chain, {
      roleSlug,
      providers,
      capable,
      settings,
      projectId: launch.projectId,
      cooldowns,
      callerRuntimeMode: launch.callerRuntimeMode,
      callerOptions: launch.callerOptions,
      excludeModels: launch.excludeModels,
      failed: launch.failed,
      now,
    });
    if (!launch.refresh) return route;
    const stale = [
      ...new Set(
        route.skipped
          .filter(
            (skip) =>
              REFRESHED_REASONS.has(skip.reason) && !refreshed.has(skip.entry.providerInstanceId),
          )
          .map((skip) => skip.entry.providerInstanceId),
      ),
    ];
    if (stale.length === 0) return route;
    for (const instanceId of stale) {
      refreshed.add(instanceId);
      const id = instanceId as ProviderInstanceId;
      let latest = yield* registry.refreshInstance(id);
      if (cwd !== undefined) {
        const scanCwd = yield* projects.workspaceScanDirectory(cwd);
        latest = yield* registry.refreshWorkspaceSnapshot({ instanceId: id, cwd, scanCwd });
      }
      providers = withWorkspaceModels(latest, cwd);
    }
  }
});
