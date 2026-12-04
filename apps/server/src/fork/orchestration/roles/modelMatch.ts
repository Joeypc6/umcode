import type { ServerProvider } from "@t3tools/contracts";

// Mirrors the module-private `advertisedModel` and `antigravitySuffixedModel` in OrchestratorMcpService.ts; mcp.test.ts pins routing to upstream's own launch.
export const advertisedModel = (provider: ServerProvider, model: string) =>
  provider.models.find((candidate) => candidate.slug === model) ??
  provider.models.find((candidate) =>
    candidate.aliases?.some((alias) => alias.toLowerCase() === model.toLowerCase()),
  );

export const antigravitySuffixedModel = (provider: ServerProvider, model: string) => {
  if (provider.driver !== "antigravity" || advertisedModel(provider, model)) return undefined;
  const separator = model.lastIndexOf("-");
  if (separator === -1) return undefined;
  const family = model.slice(0, separator);
  const value = model.slice(separator + 1);
  const thinking = provider.models
    .find((candidate) => candidate.slug === family)
    ?.capabilities?.optionDescriptors?.find(
      (descriptor) => descriptor.type === "select" && descriptor.role === "reasoning",
    );
  if (thinking?.type === "select" && thinking.options.some((choice) => choice.id === value)) {
    return { model: family, thinking: { id: thinking.id, value } };
  }
  return undefined;
};

/** The slug a cooldown, a usage window and a route record match on. */
export const canonicalModel = (provider: ServerProvider, model: string): string =>
  antigravitySuffixedModel(provider, model)?.model ??
  advertisedModel(provider, model)?.slug ??
  model;

/** Failed targets and cooldowns match a candidate by catalog slug, however either was spelled. */
export const sameModel = (provider: ServerProvider, recorded: string, canonical: string): boolean =>
  recorded === canonical || canonicalModel(provider, recorded) === canonical;
