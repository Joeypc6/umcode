/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { BotIcon, ChevronRightIcon, ScrollTextIcon } from "lucide-react";
import { useState } from "react";

import { Button } from "~/components/ui/button";
import { cn } from "~/lib/utils";
import { ALL_ROLES_SLUG } from "../clientAtoms";
import type { RoleConfigView } from "../wire";
import {
  GuidelinesPanel,
  type GuidelinesSaveInput,
  type GuidelinesSaveOutcome,
} from "./GuidelinesPanel";
import { type ChainScope, type SharedGuidelines, sharedBadge, sharedStamp } from "./rolesLogic";

export function AllRolesCard({
  threadId,
  scope,
  canEdit,
  shared,
  roles,
  onSave,
}: {
  readonly threadId: string;
  readonly scope: ChainScope;
  readonly canEdit: boolean;
  readonly shared: SharedGuidelines;
  readonly roles: ReadonlyArray<RoleConfigView>;
  readonly onSave: (input: GuidelinesSaveInput) => Promise<GuidelinesSaveOutcome>;
}) {
  const [open, setOpen] = useState(false);
  const badge = sharedBadge(shared);
  return (
    <article
      aria-label="All roles"
      data-umcode-role="all"
      className="flex min-w-0 flex-col gap-2 overflow-x-hidden rounded-lg border bg-background p-3"
    >
      <header className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1">
        <BotIcon aria-hidden className="size-4 shrink-0 text-muted-foreground" />
        <h3 className="min-w-0 truncate font-medium text-sm">All roles</h3>
        <p className="min-w-0 flex-1 truncate text-muted-foreground text-xs">
          Applies to every delegated agent
        </p>
      </header>
      <div className="flex min-w-0 flex-wrap items-center gap-2">
        <Button
          size="compact"
          variant="ghost-muted"
          className="min-w-0"
          aria-expanded={open}
          aria-label="Guidelines for All roles"
          onClick={() => setOpen((value) => !value)}
        >
          <ScrollTextIcon aria-hidden />
          Guidelines
          <span className="min-w-0 truncate font-normal text-muted-foreground">
            · {badge ?? "None"}
          </span>
          <ChevronRightIcon
            aria-hidden
            className={cn("size-3 shrink-0 transition-transform", open && "rotate-90")}
          />
        </Button>
      </div>
      {open ? (
        <GuidelinesPanel
          key={scope}
          slug={ALL_ROLES_SLUG}
          label="All roles"
          threadId={threadId}
          scope={scope}
          canEdit={canEdit}
          stamp={sharedStamp(shared)}
          roles={roles}
          onSave={onSave}
        />
      ) : null}
    </article>
  );
}
