/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import * as Option from "effect/Option";
import { AsyncResult } from "effect/reactivity";
import { useState } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Textarea } from "~/components/ui/textarea";
import { cn } from "~/lib/utils";
import {
  ALL_ROLES_SLUG,
  guidelinesPreviewKey,
  roleGuidelinesPreviewAtomFamily,
} from "../clientAtoms";
import type { RoleConfigView, RoleGuidelinesPreview } from "../wire";
import {
  approxTokens,
  checkGuidelineDraft,
  CHIP_VARIANT,
  type ChainScope,
  GUIDELINE_ROW_MAX_BYTES,
  hasNothingToShow,
  sectionStatus,
  sectionTarget,
  showUseDefault,
} from "./rolesLogic";

export type GuidelinesSaveOutcome = "done" | "stale" | "failed";

export interface GuidelinesSaveInput {
  readonly slug: string;
  readonly text: string;
  readonly expectedRevision: number;
}

const number = (value: number) => value.toLocaleString("en-US");

function Preview({
  preview,
  roles,
  slug,
}: {
  readonly preview: RoleGuidelinesPreview;
  readonly roles: ReadonlyArray<RoleConfigView>;
  readonly slug: string;
}) {
  const percent = Math.min(100, Math.round((preview.bytes / preview.budget) * 100));
  if (hasNothingToShow(preview.sections)) {
    return (
      <p data-umcode-guidelines-empty className="min-w-0 break-words text-muted-foreground text-xs">
        {slug === ALL_ROLES_SLUG
          ? "No guidelines. Add text above to attach it to every delegated agent."
          : `No guidelines. Children of this role get only your task. Add text above, or commit .umcode/roles/${slug}.md in the repo.`}
      </p>
    );
  }
  return (
    <div className="flex min-w-0 flex-col gap-1.5">
      <h4 className="font-medium text-xs">Resolved preview</h4>
      <ol className="flex min-w-0 flex-col gap-1">
        {preview.sections.map((section) => {
          const status = sectionStatus(section.status);
          const target = sectionTarget(section, roles);
          return (
            <li
              key={`${section.layer}:${section.applies}`}
              data-guideline-layer={section.layer}
              data-guideline-status={section.status}
              className={cn(
                "flex min-w-0 flex-col gap-0.5 rounded-md border px-1.5 py-1 text-xs",
                section.status === "missing" && "opacity-60",
              )}
            >
              <div className="flex min-w-0 flex-wrap items-center gap-1.5">
                <Badge size="sm" variant="secondary">
                  {section.layer}
                </Badge>
                <span className="min-w-0 truncate">{target}</span>
                {section.inherited ? (
                  <Badge size="sm" variant="outline">
                    from {target}
                  </Badge>
                ) : null}
                <span className="flex-1" />
                {section.bytes === 0 ? null : (
                  <span className="shrink-0 text-2xs text-muted-foreground">
                    {number(section.bytes)} B · ~{approxTokens(section.bytes)} tok
                  </span>
                )}
                <Badge size="sm" variant={CHIP_VARIANT[status.tone]}>
                  {status.label}
                </Badge>
              </div>
              {section.path === null ? null : (
                <code className="min-w-0 break-all text-2xs text-muted-foreground">
                  {section.path}
                </code>
              )}
              {status.reason === null ? null : (
                <p className="min-w-0 break-words text-2xs text-muted-foreground">
                  {status.reason}
                </p>
              )}
            </li>
          );
        })}
      </ol>
      <div
        role="meter"
        aria-label="Guidelines budget used"
        aria-valuemin={0}
        aria-valuemax={preview.budget}
        aria-valuenow={Math.min(preview.bytes, preview.budget)}
        className="h-1.5 overflow-hidden rounded-full bg-muted"
      >
        <div
          className={cn("h-full", percent >= 90 ? "bg-warning" : "bg-primary")}
          style={{ width: `${percent}%` }}
        />
      </div>
      <p data-umcode-guidelines-total className="text-2xs text-muted-foreground">
        ≈ {number(preview.approxTokens)} tokens · {number(preview.bytes)} / {number(preview.budget)}{" "}
        bytes
      </p>
      {preview.rendered === "" ? null : (
        <details className="min-w-0 text-xs">
          <summary className="cursor-pointer text-muted-foreground">Rendered block</summary>
          <pre className="mt-1 max-h-64 min-w-0 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-1.5 text-2xs">
            {preview.rendered}
          </pre>
        </details>
      )}
    </div>
  );
}

/** Fetches on mount, so a collapsed card costs nothing; the draft keeps the revision it started from, so a refetch never rebases it. */
export function GuidelinesPanel({
  slug,
  label,
  threadId,
  scope,
  canEdit,
  stamp,
  roles,
  onSave,
}: {
  readonly slug: string;
  readonly label: string;
  readonly threadId: string;
  readonly scope: ChainScope;
  readonly canEdit: boolean;
  readonly stamp: string;
  readonly roles: ReadonlyArray<RoleConfigView>;
  readonly onSave: (input: GuidelinesSaveInput) => Promise<GuidelinesSaveOutcome>;
}) {
  const [draft, setDraft] = useState<{
    readonly text: string;
    readonly baseRevision: number;
  } | null>(null);
  const [reload, setReload] = useState(0);
  const [saving, setSaving] = useState(false);
  const result = useAtomValue(
    roleGuidelinesPreviewAtomFamily(
      guidelinesPreviewKey({ threadId, slug, stamp: `${stamp}|${reload}` }),
    ),
  );
  const fetched = Option.getOrUndefined(AsyncResult.value(result));

  if (fetched === undefined) {
    return <p className="text-muted-foreground text-xs">Loading guidelines…</p>;
  }
  if (fetched._tag !== "Ok") {
    return (
      <p role="status" className="text-muted-foreground text-xs">
        {fetched._tag === "Failed"
          ? fetched.message
          : fetched._tag === "NotFound"
            ? "This role no longer exists."
            : "Guidelines are not available on this server."}
      </p>
    );
  }

  const { preview } = fetched.data;
  const layer = scope === "global" ? "global" : "root";
  const applies = slug === ALL_ROLES_SLUG ? "*" : slug;
  const own = preview.sections.find(
    (section) => section.layer === layer && section.applies === applies,
  );
  const saved = own?.text ?? "";
  const value = draft?.text ?? saved;
  const check = checkGuidelineDraft(value);
  const dirty = value !== saved;
  const scopeLabel = scope === "global" ? "global defaults" : "this root";

  const submit = async (text: string) => {
    setSaving(true);
    const outcome = await onSave({
      slug,
      text,
      expectedRevision: draft?.baseRevision ?? own?.revision ?? 0,
    });
    setSaving(false);
    if (outcome === "failed") return;
    setDraft(null);
    setReload((count) => count + 1);
  };

  return (
    <div data-umcode-guidelines={slug} className="flex min-w-0 flex-col gap-2 overflow-x-hidden">
      <label className="flex min-w-0 flex-col gap-1 text-xs">
        <span className="text-muted-foreground">
          Editing {scopeLabel} · applies to {label}
        </span>
        <Textarea
          size="sm"
          rows={5}
          className="min-w-0"
          aria-label={`${label} guidelines, ${scopeLabel}`}
          placeholder="Standing rules for children of this role…"
          disabled={!canEdit || saving}
          aria-invalid={!check.ok}
          value={value}
          onChange={(event) =>
            setDraft({
              text: event.target.value,
              baseRevision: draft?.baseRevision ?? own?.revision ?? 0,
            })
          }
        />
      </label>
      <div className="flex min-w-0 flex-wrap items-center gap-2 text-xs">
        <span
          data-umcode-guideline-bytes
          className={cn(
            "tabular-nums",
            check.ok ? "text-muted-foreground" : "text-destructive-foreground",
          )}
        >
          {number(check.bytes)} / {number(GUIDELINE_ROW_MAX_BYTES)} B
        </span>
        {check.ok ? null : <span className="text-destructive-foreground">{check.reason}</span>}
        <span className="flex-1" />
        {preview.defaultText != null && showUseDefault(scope, preview.defaultText, value) ? (
          <Button
            size="compact"
            variant="ghost-muted"
            disabled={!canEdit || saving}
            onClick={() =>
              setDraft({
                text: preview.defaultText ?? "",
                baseRevision: draft?.baseRevision ?? own?.revision ?? 0,
              })
            }
          >
            Use default
          </Button>
        ) : null}
        <Button
          size="compact"
          variant="ghost-muted"
          disabled={!canEdit || saving || saved === ""}
          onClick={() => void submit("")}
        >
          Clear
        </Button>
        <Button
          size="compact"
          disabled={!canEdit || saving || !dirty || !check.ok}
          onClick={() => void submit(value)}
        >
          Save
        </Button>
      </div>
      <Preview preview={preview} roles={roles} slug={slug} />
    </div>
  );
}
