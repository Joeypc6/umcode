/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useState } from "react";

import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import { Switch } from "~/components/ui/switch";
import { cn } from "~/lib/utils";
import {
  BASE_ROLE_SLUGS,
  type BaseRoleSlug,
  type RoleSaveRequest,
  type UpstreamRole,
} from "../wire";
import { ROLE_GLYPH_KEYS, ROLE_TINT_KEYS, type RoleGlyphKey, type RoleTintKey } from "./catalog";
import { ROLE_GLYPH_ICON, ROLE_TINT_COLOR } from "./RoleGlyph";
import { parseConcurrency, POOL_PATTERN, validateSlug } from "./rolesLogic";

const BASE_LABEL: Record<BaseRoleSlug, string> = {
  implementer: "Implementer",
  speccer: "Speccer",
  reviewer: "Reviewer",
};

const UPSTREAM_FOR_BASE: Record<BaseRoleSlug | "none", UpstreamRole> = {
  implementer: "implementation",
  speccer: "design",
  reviewer: "review",
  none: "general",
};

export interface NewRole {
  readonly slug: string;
  readonly request: Omit<RoleSaveRequest, "expectedRevision">;
}

export function AddRoleForm({
  existing,
  canDelegateSupported,
  onCreate,
  onCancel,
}: {
  readonly existing: ReadonlyArray<string>;
  readonly canDelegateSupported: boolean;
  readonly onCreate: (role: NewRole) => Promise<boolean>;
  readonly onCancel: () => void;
}) {
  const [slug, setSlug] = useState("");
  const [label, setLabel] = useState("");
  const [glyph, setGlyph] = useState<RoleGlyphKey>("bot");
  const [tint, setTint] = useState<RoleTintKey>("slate");
  const [base, setBase] = useState<BaseRoleSlug | "none">("none");
  const [cap, setCap] = useState("");
  const [pool, setPool] = useState("");
  const [canDelegate, setCanDelegate] = useState(false);
  const [busy, setBusy] = useState(false);

  const slugError = validateSlug(slug, existing);
  const parsedCap = parseConcurrency(cap);
  const poolValid = pool === "" || POOL_PATTERN.test(pool);
  const valid =
    slug !== "" && slugError === null && label.trim() !== "" && parsedCap.ok && poolValid;

  const submit = async () => {
    if (!valid || !parsedCap.ok) return;
    setBusy(true);
    const created = await onCreate({
      slug,
      request: {
        label: label.trim(),
        glyph,
        tint,
        inheritsFrom: base === "none" ? null : base,
        upstreamRole: UPSTREAM_FOR_BASE[base],
        chain: [],
        ...(parsedCap.value === null ? {} : { maxConcurrent: parsedCap.value }),
        ...(pool === "" ? {} : { poolName: pool }),
        ...(canDelegateSupported && canDelegate ? { canDelegate } : {}),
      },
    });
    setBusy(false);
    if (created) onCancel();
  };

  return (
    <form
      aria-label="Add role"
      className="flex flex-col gap-3 rounded-lg border bg-background p-3 text-xs"
      onSubmit={(event) => {
        event.preventDefault();
        void submit();
      }}
    >
      <div className="flex flex-col gap-0.5">
        <label className="flex flex-col gap-0.5">
          Slug
          <Input
            size="compact"
            value={slug}
            aria-invalid={slugError !== null}
            aria-describedby="umcode-role-slug-error"
            autoComplete="off"
            onChange={(event) => setSlug(event.target.value)}
          />
        </label>
        <span id="umcode-role-slug-error" role="status" className="text-destructive-foreground">
          {slugError}
        </span>
      </div>
      <label className="flex flex-col gap-0.5">
        Label
        <Input
          size="compact"
          value={label}
          maxLength={40}
          onChange={(event) => setLabel(event.target.value)}
        />
      </label>
      <div role="radiogroup" aria-label="Glyph" className="grid grid-cols-4 gap-1">
        {ROLE_GLYPH_KEYS.map((key) => {
          const Icon = ROLE_GLYPH_ICON[key];
          return (
            <button
              key={key}
              type="button"
              role="radio"
              aria-checked={glyph === key}
              aria-label={key}
              className={cn(
                "inline-flex h-8 items-center justify-center rounded-md border",
                glyph === key ? "border-primary bg-accent" : "hover:bg-accent/50",
              )}
              onClick={() => setGlyph(key)}
            >
              <Icon aria-hidden className="size-4" style={{ color: ROLE_TINT_COLOR[tint] }} />
            </button>
          );
        })}
      </div>
      <div role="radiogroup" aria-label="Tint" className="flex flex-wrap gap-1.5">
        {ROLE_TINT_KEYS.map((key) => (
          <button
            key={key}
            type="button"
            role="radio"
            aria-checked={tint === key}
            aria-label={key}
            className={cn(
              "size-6 rounded-full border-2",
              tint === key ? "border-foreground" : "border-transparent",
            )}
            style={{ backgroundColor: ROLE_TINT_COLOR[key] }}
            onClick={() => setTint(key)}
          />
        ))}
      </div>
      <div role="radiogroup" aria-label="Based on" className="flex flex-wrap items-center gap-1">
        <span className="me-1">Based on</span>
        {[...BASE_ROLE_SLUGS, "none" as const].map((option) => (
          <button
            key={option}
            type="button"
            role="radio"
            aria-checked={base === option}
            className={cn(
              "rounded-md px-2 py-0.5",
              base === option ? "bg-accent text-accent-foreground" : "hover:bg-accent/50",
            )}
            onClick={() => setBase(option)}
          >
            {option === "none" ? "None" : BASE_LABEL[option]}
          </button>
        ))}
      </div>
      <div className="flex flex-wrap gap-2">
        <label className="flex flex-col gap-0.5">
          Max concurrent
          <Input
            size="compact"
            type="number"
            min={1}
            max={64}
            placeholder="Unlimited"
            className="w-24"
            aria-invalid={!parsedCap.ok}
            value={cap}
            onChange={(event) => setCap(event.target.value)}
          />
        </label>
        <label className="flex flex-col gap-0.5">
          Pool name
          <Input
            size="compact"
            className="w-28"
            placeholder="None"
            maxLength={32}
            aria-invalid={!poolValid}
            value={pool}
            onChange={(event) => setPool(event.target.value)}
          />
        </label>
      </div>
      <label className="flex flex-col gap-0.5">
        <span className="flex items-center gap-2">
          <Switch
            size="sm"
            checked={canDelegateSupported && canDelegate}
            disabled={!canDelegateSupported}
            aria-label="Can delegate"
            onCheckedChange={setCanDelegate}
          />
          Can delegate
        </span>
        <span className="text-muted-foreground">
          {canDelegateSupported
            ? "Roles that can delegate may start their own subagents; others do the work themselves."
            : "This server is too old to set this. Update it to change who can delegate."}
        </span>
      </label>
      <div className="flex gap-2">
        <Button type="submit" size="compact" disabled={!valid || busy}>
          Create role
        </Button>
        <Button type="button" size="compact" variant="ghost" onClick={onCancel}>
          Cancel
        </Button>
      </div>
    </form>
  );
}
