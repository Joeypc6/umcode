/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import type { ScopedThreadRef } from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";
import { ChevronRightIcon, NetworkIcon, PlayIcon } from "lucide-react";

import { ProviderInstanceIcon } from "~/components/chat/ProviderInstanceIcon";
import { Badge } from "~/components/ui/badge";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { useSideThreadTrigger } from "~/hooks/useSideThreadTrigger";
import { openSideThread } from "~/lib/sideChatPane";
import { cn } from "~/lib/utils";
import { useEnvironmentProviders } from "~/state/environments";
import { buildThreadRouteParams } from "~/threadRoutes";
import { flagLabel, findFlag } from "./holds";
import { statusDotClass, RoleGlyph } from "./roles/RoleGlyph";
import { routeDetail } from "./roles/rolesLogic";
import {
  filterFocus,
  formatTokens,
  type ForestNode,
  subtreeOf,
  TREE_FOCUSES,
  type TreeFocus,
} from "./tree";
import { FlagDismissButton } from "./TodosHoldsTab";
import type { FlagView, TreeNode } from "./wire";

const FOCUS_LABEL: Record<TreeFocus, string> = { root: "Root", leads: "Leads", all: "All" };

const STATUS_LABEL: Record<TreeNode["status"], string> = {
  starting: "starting",
  working: "working",
  waiting: "waiting",
  input: "needs input",
  idle: "idle",
  completed: "done",
  failed: "failed",
  cancelled: "stopped",
  interrupted: "interrupted",
};

function NodeTooltip({
  node,
  shown,
}: {
  readonly node: TreeNode;
  readonly shown: ScopedThreadRef;
}) {
  const providers = useEnvironmentProviders().get(shown.environmentId);
  const provider = providers?.find((candidate) => candidate.instanceId === node.providerInstanceId);
  const route = routeDetail(
    node.route,
    (instanceId) =>
      providers?.find((candidate) => candidate.instanceId === instanceId)?.displayName ??
      instanceId,
  );
  return (
    <div className="flex max-w-64 flex-col gap-1 text-xs">
      <span className="font-medium">{node.title}</span>
      <span className="flex items-center gap-1.5">
        {provider === undefined ? null : (
          <ProviderInstanceIcon
            driverKind={provider.driver}
            displayName={provider.displayName ?? provider.driver}
            size="compact"
          />
        )}
        {provider?.displayName ?? node.providerInstanceId}
      </span>
      {node.model === null ? null : (
        <span>
          {node.model}
          {node.effort === null ? "" : ` · ${node.effort}`}
        </span>
      )}
      <span>
        {node.role?.label ?? "Unassigned"} · {STATUS_LABEL[node.status]}
      </span>
      {route === null ? null : (
        <span data-umcode-route-detail>
          {node.role === null ? "" : `${node.role.label} `}
          {route}
        </span>
      )}
    </div>
  );
}

function ThreadRow({
  entry,
  shown,
  panelRef,
  collapsed,
  onToggle,
  onOpenScripts,
  flags,
}: {
  readonly entry: Extract<ForestNode, { kind: "thread" }>;
  readonly shown: ScopedThreadRef;
  readonly panelRef: ScopedThreadRef;
  readonly collapsed: ReadonlySet<string>;
  readonly onToggle: (threadId: string) => void;
  readonly onOpenScripts?: () => void;
  readonly flags: ReadonlyArray<FlagView>;
}) {
  const { node } = entry;
  const trigger = useSideThreadTrigger();
  const navigate = useNavigate();
  const open = (intent: SideThreadOpenIntent) =>
    openSideThread({
      threadRef: scopeThreadRef(shown.environmentId, node.threadId),
      panelRef,
      intent,
      navigate: (target) =>
        void navigate({ to: "/$environmentId/$threadId", params: buildThreadRouteParams(target) }),
    });
  const isRoot = node.kind === "root";
  const hasChildren = entry.children.length > 0;
  const isCollapsed = collapsed.has(node.threadId);
  return (
    <li
      role="treeitem"
      aria-level={node.depth + 1}
      aria-expanded={hasChildren ? !isCollapsed : undefined}
      aria-selected={node.threadId === shown.threadId}
      data-umcode-tree-node={node.threadId}
    >
      <div
        className={cn(
          "flex items-center gap-1.5 rounded-md py-1 pr-1 text-sm",
          node.threadId === shown.threadId && "bg-accent/50",
        )}
        style={{ paddingLeft: `${Math.min(node.depth, 6) * 12 + 4}px` }}
      >
        {hasChildren ? (
          <button
            type="button"
            className="inline-flex size-4 shrink-0 items-center justify-center text-muted-foreground"
            aria-label={isCollapsed ? `Expand ${node.title}` : `Collapse ${node.title}`}
            onClick={() => onToggle(node.threadId)}
          >
            <ChevronRightIcon
              aria-hidden
              className={cn("size-3.5 transition-transform", !isCollapsed && "rotate-90")}
            />
          </button>
        ) : (
          <span className="size-4 shrink-0" aria-hidden />
        )}
        {isRoot ? (
          <span
            className="relative inline-flex size-4 shrink-0 items-center justify-center"
            role="img"
            aria-label={`Coordinator, ${STATUS_LABEL[node.status]}`}
          >
            <NetworkIcon
              aria-hidden
              className="size-4"
              style={{ color: "var(--umcode-orch-accent)" }}
            />
            <span
              className={cn(
                "absolute -right-1 -bottom-1 size-2 rounded-full border-2 border-card",
                statusDotClass(node.status),
              )}
              aria-hidden="true"
            />
          </span>
        ) : (
          <RoleGlyph role={node.role} status={node.status} />
        )}
        <SharedTooltipTrigger
          render={
            <button
              type="button"
              className="flex min-w-0 flex-1 items-baseline gap-1 text-left"
              {...trigger(open)}
            />
          }
          side="left"
          label={<NodeTooltip node={node} shown={shown} />}
        >
          <span className="truncate font-medium">{node.title}</span>
          {node.model === null ? null : (
            <span className="min-w-0 shrink truncate text-2xs text-muted-foreground">
              · {node.model}
            </span>
          )}
        </SharedTooltipTrigger>
        <span className="shrink-0 text-2xs text-muted-foreground tabular-nums">
          {formatTokens(node.tokens)}
        </span>
      </div>
      {node.failedOver || node.flags.length > 0 || node.pendingQuestion || node.todo !== null ? (
        <div
          className="flex flex-wrap items-center gap-1 pb-1"
          style={{ paddingLeft: `${Math.min(node.depth, 6) * 12 + 4 + 40}px` }}
        >
          {node.failedOver ? (
            <Badge size="sm" variant="info">
              Failed over
            </Badge>
          ) : null}
          {node.flags.map((flag) => {
            const open = findFlag(flags, { threadId: node.threadId, kind: flag.kind });
            return (
              <span key={flag.kind} className="inline-flex items-center gap-0.5">
                <Badge size="sm" variant="warning">
                  {flagLabel(flag)}
                </Badge>
                {open === undefined ? null : (
                  <FlagDismissButton
                    environmentId={shown.environmentId}
                    flag={open}
                    label={`Dismiss ${flagLabel(flag)} on ${node.title}`}
                  />
                )}
              </span>
            );
          })}
          {node.pendingQuestion ? (
            <Badge size="sm" variant="warning" aria-label="Pending question">
              ?
            </Badge>
          ) : null}
          {node.todo === null ? null : (
            <span className="min-w-0 truncate text-2xs text-muted-foreground">
              {node.todo.title}
            </span>
          )}
        </div>
      ) : null}
      {hasChildren && !isCollapsed ? (
        <Forest
          entries={entry.children}
          shown={shown}
          panelRef={panelRef}
          collapsed={collapsed}
          onToggle={onToggle}
          flags={flags}
          {...(onOpenScripts === undefined ? {} : { onOpenScripts })}
        />
      ) : null}
    </li>
  );
}

function Forest({
  entries,
  shown,
  panelRef,
  collapsed,
  onToggle,
  onOpenScripts,
  flags,
}: {
  readonly entries: ReadonlyArray<ForestNode>;
  readonly shown: ScopedThreadRef;
  readonly panelRef: ScopedThreadRef;
  readonly collapsed: ReadonlySet<string>;
  readonly onToggle: (threadId: string) => void;
  readonly onOpenScripts?: () => void;
  readonly flags: ReadonlyArray<FlagView>;
}) {
  return (
    <ul role="group" className="flex flex-col">
      {entries.map((entry) =>
        entry.kind === "thread" ? (
          <ThreadRow
            key={entry.node.threadId}
            entry={entry}
            shown={shown}
            panelRef={panelRef}
            collapsed={collapsed}
            onToggle={onToggle}
            flags={flags}
            {...(onOpenScripts === undefined ? {} : { onOpenScripts })}
          />
        ) : (
          <li key={entry.key} role="treeitem" aria-level={1}>
            <button
              type="button"
              className="flex items-center gap-1.5 py-1 pl-6 text-xs text-muted-foreground"
              onClick={onOpenScripts}
            >
              <PlayIcon aria-hidden className="size-3" />
              Script {entry.scriptRunId.slice(0, 8)}
            </button>
            <Forest
              entries={entry.children}
              shown={shown}
              panelRef={panelRef}
              collapsed={collapsed}
              onToggle={onToggle}
              flags={flags}
              {...(onOpenScripts === undefined ? {} : { onOpenScripts })}
            />
          </li>
        ),
      )}
    </ul>
  );
}

export function TreeTab({
  forest,
  shown,
  panelRef,
  focusThreadId,
  focus,
  onFocusChange,
  collapsed,
  onToggle,
  onOpenScripts,
  flags,
}: {
  readonly forest: ReadonlyArray<ForestNode>;
  readonly shown: ScopedThreadRef;
  readonly panelRef: ScopedThreadRef;
  /** A member's dock focuses the tree on the shown thread's subtree. */
  readonly focusThreadId: string | null;
  readonly focus: TreeFocus;
  readonly onFocusChange: (focus: TreeFocus) => void;
  readonly collapsed: ReadonlySet<string>;
  readonly onToggle: (threadId: string) => void;
  readonly onOpenScripts: () => void;
  readonly flags: ReadonlyArray<FlagView>;
}) {
  const scoped = focusThreadId === null ? forest : subtreeOf(forest, focusThreadId);
  const visible = filterFocus(scoped, focus);
  return (
    <div className="flex min-h-0 flex-col gap-2">
      <div role="group" aria-label="Tree focus" className="flex gap-1">
        {TREE_FOCUSES.map((option) => (
          <button
            key={option}
            type="button"
            aria-pressed={focus === option}
            className={cn(
              "rounded-md px-2 py-0.5 text-xs",
              focus === option
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-accent/50",
            )}
            onClick={() => onFocusChange(option)}
          >
            {FOCUS_LABEL[option]}
          </button>
        ))}
      </div>
      {visible.length === 0 ? (
        <p className="text-sm text-muted-foreground">No agents yet.</p>
      ) : (
        <Forest
          entries={visible}
          shown={shown}
          panelRef={panelRef}
          collapsed={collapsed}
          onToggle={onToggle}
          onOpenScripts={onOpenScripts}
          flags={flags}
        />
      )}
    </div>
  );
}
