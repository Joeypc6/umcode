import type { ServerProvider } from "@t3tools/contracts";

import type { RootRoles } from "../wire.ts";

// Service-free on purpose: upstream seams reach this through context.ts, so it must not import provider or MCP services.
let providers: ReadonlyArray<ServerProvider> = [];
const rootRolesCache = new Map<string, RootRoles>();

export const providerSnapshot = (instanceId: string): ServerProvider | undefined =>
  providers.find((provider) => provider.instanceId === instanceId);

export const setProviders = (next: ReadonlyArray<ServerProvider>): void => {
  providers = next;
};

/** The last displayed roles of an enabled root, for readers that cannot run services. */
export const cachedRootRoles = (rootThreadId: string): RootRoles | undefined =>
  rootRolesCache.get(rootThreadId);

/** Stores a root's roles and says whether they changed. */
export const cacheRootRoles = (rootThreadId: string, roles: RootRoles): boolean => {
  const before = rootRolesCache.get(rootThreadId);
  rootRolesCache.set(rootThreadId, roles);
  return before === undefined || JSON.stringify(before) !== JSON.stringify(roles);
};

export const keepRoots = (live: ReadonlySet<string>): void => {
  for (const root of rootRolesCache.keys()) if (!live.has(root)) rootRolesCache.delete(root);
};

export const resetLiveRolesForTests = (): void => {
  providers = [];
  rootRolesCache.clear();
};
