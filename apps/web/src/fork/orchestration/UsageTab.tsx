/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef } from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { AsyncResult } from "effect/reactivity";
import { useState } from "react";

import { getLocalStorageItem, setLocalStorageItem } from "~/hooks/useLocalStorage";
import { cn } from "~/lib/utils";
import { opsAtomFamily } from "./clientAtoms";
import { BurnView } from "./usage/BurnView";
import { LimitsView } from "./usage/LimitsView";
import { RolesView } from "./roles/RolesView";

const USAGE_VIEWS = ["limits", "burn", "roles"] as const;
type UsageView = (typeof USAGE_VIEWS)[number];

const VIEW_LABEL: Record<UsageView, string> = { limits: "Limits", burn: "Burn", roles: "Roles" };
const VIEW_STORAGE_KEY = "umcode:orch:usage-view";
const ViewSchema = Schema.Literals(USAGE_VIEWS);

function readView(): UsageView {
  try {
    return getLocalStorageItem(VIEW_STORAGE_KEY, ViewSchema) ?? "limits";
  } catch {
    return "limits";
  }
}

function writeView(view: UsageView) {
  try {
    setLocalStorageItem(VIEW_STORAGE_KEY, view, ViewSchema);
  } catch {
    // Storage may be blocked; the choice then lasts for the session only.
  }
}

export function UsageTab({
  shown,
  root,
}: {
  readonly shown: ScopedThreadRef;
  readonly root: ScopedThreadRef;
}) {
  const [view, setView] = useState<UsageView>(readView);
  const opsAtom = opsAtomFamily(threadKey(shown));
  const ops = Option.getOrUndefined(AsyncResult.value(useAtomValue(opsAtom)));
  const refresh = useAtomRefresh(opsAtom);
  const select = (next: UsageView) => {
    setView(next);
    writeView(next);
  };
  const roles = ops?._tag === "Ok" ? ops.data.roles : undefined;
  return (
    <div className="flex min-h-0 min-w-0 flex-col gap-3 overflow-x-hidden">
      <div role="group" aria-label="Usage view" className="flex flex-wrap gap-1">
        {USAGE_VIEWS.map((option) => (
          <button
            key={option}
            type="button"
            aria-pressed={view === option}
            className={cn(
              "rounded-md px-2 py-0.5 text-xs",
              view === option
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-accent/50",
            )}
            onClick={() => select(option)}
          >
            {VIEW_LABEL[option]}
          </button>
        ))}
      </div>
      {view === "burn" ? (
        <BurnView shown={shown} roles={roles?.roles ?? []} />
      ) : ops === undefined ? (
        <p className="text-sm text-muted-foreground">Loading…</p>
      ) : ops._tag !== "Ok" ? (
        <p className="text-sm text-muted-foreground">
          {ops._tag === "NotFound"
            ? "This thread is not part of an orchestration."
            : "Orchestration is not available on this server."}
        </p>
      ) : roles === undefined ? (
        <p className="text-sm text-muted-foreground">Roles are not available on this server.</p>
      ) : view === "limits" ? (
        <LimitsView environmentId={root.environmentId} data={roles} onChanged={refresh} />
      ) : (
        <RolesView
          environmentId={root.environmentId}
          root={root}
          data={roles}
          onChanged={refresh}
        />
      )}
    </div>
  );
}
