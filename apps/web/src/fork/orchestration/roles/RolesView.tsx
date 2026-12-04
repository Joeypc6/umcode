/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet } from "@effect/atom-react";
import {
  AuthOrchestrationOperateScope,
  AuthSettingsWriteScope,
  type EnvironmentId,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import type * as Exit from "effect/Exit";
import { ChevronRightIcon, LockIcon, PlusIcon } from "lucide-react";
import { useState } from "react";

import { Button } from "~/components/ui/button";
import { useNowMinute } from "~/hooks/useNowMinute";
import { usePrimarySettings } from "~/hooks/useSettings";
import { getCustomModelOptionsByInstance } from "~/modelSelection";
import { providerInstanceEntriesFor } from "~/providerInstances";
import { useEnvironmentProviders } from "~/state/environments";
import { useEnvironmentScope } from "~/state/session";
import { cn } from "~/lib/utils";
import {
  cooldownClearAtom,
  cooldownSetAtom,
  roleDeleteAtom,
  roleOrderAtom,
  roleSaveAtom,
  rootRoleOverrideAtom,
} from "../clientAtoms";
import type { Mutated } from "../client";
import type { RoleChainEntry, RoleConfigView, RootRoles } from "../wire";
import { AddRoleForm, type NewRole } from "./AddRoleForm";
import { RoleCard, type RoleCardActions } from "./RoleCard";
import { type ChainScope, splitRoles } from "./rolesLogic";

const NO_PROVIDERS: ReadonlyArray<never> = [];
const CHANGED_ELSEWHERE = "Changed elsewhere; reloaded.";

const SCOPES: ReadonlyArray<{ readonly id: ChainScope; readonly label: string }> = [
  { id: "global", label: "Global defaults" },
  { id: "root", label: "This root" },
];

export function RolesView({
  environmentId,
  root,
  data,
  onChanged,
}: {
  readonly environmentId: EnvironmentId;
  readonly root: ScopedThreadRef;
  readonly data: RootRoles;
  readonly onChanged: () => void;
}) {
  const [scope, setScope] = useState<ChainScope>("global");
  const [otherOpen, setOtherOpen] = useState(false);
  const [adding, setAdding] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const providers = useEnvironmentProviders().get(environmentId) ?? NO_PROVIDERS;
  const settings = usePrimarySettings();
  const canGlobal = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const nowMinute = useNowMinute();
  const now = Date.parse(`${nowMinute}:00Z`);

  const saveRole = useAtomSet(roleSaveAtom, { mode: "promiseExit" });
  const deleteRole = useAtomSet(roleDeleteAtom, { mode: "promiseExit" });
  const orderRoles = useAtomSet(roleOrderAtom, { mode: "promiseExit" });
  const overrideRole = useAtomSet(rootRoleOverrideAtom, { mode: "promiseExit" });
  const setCooldown = useAtomSet(cooldownSetAtom, { mode: "promiseExit" });
  const clearCooldown = useAtomSet(cooldownClearAtom, { mode: "promiseExit" });

  const entries = providerInstanceEntriesFor(providers, settings, null);
  const modelOptions = getCustomModelOptionsByInstance(settings, providers);
  const canEdit = scope === "global" ? canGlobal : canOperate;
  const { core, other } = splitRoles(data.roles);

  const settle = (exit: Exit.Exit<Mutated<unknown>, unknown>): boolean => {
    if (exit._tag !== "Success") {
      setMessage("Could not reach the server.");
      return false;
    }
    const result = exit.value;
    if (result._tag !== "Failed") onChanged();
    if (result._tag === "Done") {
      setMessage(result.retried === true ? CHANGED_ELSEWHERE : null);
      return true;
    }
    setMessage(result._tag === "Stale" ? CHANGED_ELSEWHERE : result.message);
    return false;
  };

  const actions: RoleCardActions = {
    setChain: async (role, chain) =>
      settle(
        scope === "global"
          ? await saveRole({
              slug: role.slug,
              expectedRevision: role.revision,
              request: { chain },
            })
          : await overrideRole({
              threadId: root.threadId,
              slug: role.slug,
              chain,
              expectedRevision: role.rootRevision,
            }),
      ),
    setOverride: async (role, on) =>
      settle(
        await overrideRole({
          threadId: root.threadId,
          slug: role.slug,
          chain: on ? role.chain : null,
          expectedRevision: role.rootRevision,
        }),
      ),
    setLimits: async (role, limits) =>
      settle(
        await saveRole({
          slug: role.slug,
          expectedRevision: role.revision,
          request: { chain: role.chain, ...limits },
        }),
      ),
    remove: async (role) => settle(await deleteRole(role.slug)),
    move: (role, direction) => {
      const slugs = other.map((candidate) => candidate.slug);
      const from = slugs.indexOf(role.slug);
      const to = from + direction;
      if (from < 0 || to < 0 || to >= slugs.length) return;
      const next = [...slugs];
      next.splice(to, 0, ...next.splice(from, 1));
      void orderRoles(next).then(settle);
    },
    cooldown: (entry: RoleChainEntry, duration) =>
      void setCooldown({
        providerInstanceId: entry.providerInstanceId,
        model: entry.model,
        for: duration,
      }).then(settle),
    clearCooldown: (entry: RoleChainEntry) =>
      void clearCooldown({
        providerInstanceId: entry.providerInstanceId,
        model: entry.model,
      }).then(settle),
  };

  const create = async ({ slug, request }: NewRole) =>
    settle(await saveRole({ slug, request, expectedRevision: 0 }));

  const card = (role: RoleConfigView) => (
    <RoleCard
      key={role.slug}
      role={role}
      roles={data.roles}
      scope={scope}
      route={data.routes[role.slug]}
      cooldowns={data.cooldowns}
      now={now}
      environmentId={environmentId}
      providers={providers}
      entries={entries}
      modelOptions={modelOptions}
      canEdit={canEdit}
      canCool={canOperate}
      actions={actions}
    />
  );

  return (
    <div className="flex flex-col gap-3">
      <div role="group" aria-label="Role scope" className="flex gap-1">
        {SCOPES.map((option) => (
          <button
            key={option.id}
            type="button"
            aria-pressed={scope === option.id}
            className={cn(
              "rounded-md px-2 py-0.5 text-xs",
              scope === option.id
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-accent/50",
            )}
            onClick={() => setScope(option.id)}
          >
            {option.label}
          </button>
        ))}
      </div>
      {canEdit ? null : (
        <p role="note" className="flex items-center gap-1.5 text-muted-foreground text-xs">
          <LockIcon aria-hidden className="size-3" />
          {scope === "global"
            ? "Read-only: editing global defaults needs settings access."
            : "Read-only: editing this root's roles needs operate access."}
        </p>
      )}
      {message === null ? null : (
        <p role="status" className="text-warning-foreground text-xs">
          {message}
        </p>
      )}
      <div className="flex flex-col gap-2">{core.map(card)}</div>
      <div className="flex flex-col gap-2">
        <button
          type="button"
          aria-expanded={otherOpen}
          className="flex items-center gap-1 text-muted-foreground text-xs"
          onClick={() => setOtherOpen((open) => !open)}
        >
          <ChevronRightIcon
            aria-hidden
            className={cn("size-3.5 transition-transform", otherOpen && "rotate-90")}
          />
          Specialized & custom roles ({other.length})
        </button>
        {otherOpen ? (
          <>
            {other.map(card)}
            {scope === "global" && canGlobal ? (
              adding ? (
                <AddRoleForm
                  existing={data.roles.map((role) => role.slug)}
                  onCreate={create}
                  onCancel={() => setAdding(false)}
                />
              ) : (
                <Button
                  size="compact"
                  variant="outline"
                  className="self-start"
                  onClick={() => setAdding(true)}
                >
                  <PlusIcon aria-hidden />
                  Add role
                </Button>
              )
            ) : null}
          </>
        ) : null}
      </div>
    </div>
  );
}
