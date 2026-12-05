/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import {
  AlertTriangleIcon,
  ChevronDownIcon,
  ChevronRightIcon,
  ListIcon,
  ListTreeIcon,
  PlayIcon,
  PlusIcon,
  SearchIcon,
} from "lucide-react";
import { useState } from "react";

import { Input } from "~/components/ui/input";
import { cn } from "~/lib/utils";
import { compareNodesNewest, formatRelativeTime, isActiveTreeNode } from "./deckState";
import { QuestionsFromChildrenChip, WaitingOnParentMark } from "./QuestionMarks";
import { ROLE_TINT_COLOR, RoleGlyph, statusDotClass } from "./roles/RoleGlyph";
import { buildForest, type ForestNode, formatTokens } from "./tree";
import type { OpsResponse, TreeNode } from "./wire";

interface QuestionContext {
  readonly tree: ReadonlyArray<TreeNode>;
  readonly titleOf: (threadId: string) => string;
  readonly onFocusAsker: (threadId: string) => void;
}

type CrewFilter = "recent" | "active" | "failed" | "all";
type CrewView = "tree" | "flat";

const FILTERS: ReadonlyArray<{ readonly id: CrewFilter; readonly label: string }> = [
  { id: "recent", label: "Recent" },
  { id: "active", label: "Live" },
  { id: "failed", label: "Failed" },
  { id: "all", label: "All" },
];

const RECENT_CAP = 32;
const ALL_PAGE_SIZE = 60;

function countDescendants(entries: ReadonlyArray<ForestNode>): { total: number; active: number } {
  let total = 0;
  let active = 0;
  for (const entry of entries) {
    if (entry.kind === "thread") {
      total += 1;
      if (isActiveTreeNode(entry.node)) active += 1;
    }
    const sub = countDescendants(entry.children);
    total += sub.total;
    active += sub.active;
  }
  return { total, active };
}

function sortForestNewest(entries: ReadonlyArray<ForestNode>): ReadonlyArray<ForestNode> {
  const mapped = entries.map((entry) => ({
    ...entry,
    children: sortForestNewest(entry.children),
  }));
  const repOf = (entry: ForestNode): TreeNode | undefined =>
    entry.kind === "thread"
      ? entry.node
      : entry.children.find(
          (child): child is Extract<ForestNode, { kind: "thread" }> => child.kind === "thread",
        )?.node;
  return mapped.toSorted((a, b) => {
    const aLive =
      (a.kind === "thread" && isActiveTreeNode(a.node)) || countDescendants(a.children).active > 0;
    const bLive =
      (b.kind === "thread" && isActiveTreeNode(b.node)) || countDescendants(b.children).active > 0;
    if (aLive !== bLive) return aLive ? -1 : 1;
    const aNode = repOf(a);
    const bNode = repOf(b);
    if (aNode !== undefined && bNode !== undefined) return compareNodesNewest(aNode, bNode);
    return 0;
  });
}

function filterForest(
  entries: ReadonlyArray<ForestNode>,
  predicate: (node: TreeNode) => boolean,
): ReadonlyArray<ForestNode> {
  const out: Array<ForestNode> = [];
  for (const entry of entries) {
    const children = filterForest(entry.children, predicate);
    if (entry.kind === "script") {
      if (children.length > 0) out.push({ ...entry, children });
      continue;
    }
    if (predicate(entry.node) || children.length > 0) {
      out.push({ ...entry, children });
    }
  }
  return out;
}

export function CrewRail({
  rootThreadId,
  tree,
  members,
  openPaneIds,
  ops,
  onSelectAgent,
  onAddSplitAgent,
  onFocusAsker,
  onOpenScripts,
  onOpenRoles,
}: {
  readonly rootThreadId: string;
  readonly tree: ReadonlyArray<TreeNode>;
  readonly members: ReadonlyArray<TreeNode>;
  readonly openPaneIds: ReadonlySet<string>;
  readonly ops: OpsResponse | undefined;
  readonly onSelectAgent: (threadId: string) => void;
  readonly onAddSplitAgent: (threadId: string) => void;
  readonly onFocusAsker: (threadId: string) => void;
  readonly onOpenScripts: () => void;
  readonly onOpenRoles: () => void;
}) {
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState<CrewFilter>("recent");
  const [view, setView] = useState<CrewView>("tree");
  const [collapsed, setCollapsed] = useState<ReadonlySet<string>>(() => new Set());
  const [pageLimit, setPageLimit] = useState(ALL_PAGE_SIZE);

  const toggleCollapsed = (id: string) =>
    setCollapsed((current) => {
      const next = new Set(current);
      if (!next.delete(id)) next.add(id);
      return next;
    });

  const needle = query.trim().toLowerCase();
  const matches = (node: TreeNode) => {
    const queryHit =
      needle.length === 0 ||
      node.title.toLowerCase().includes(needle) ||
      (node.role?.label.toLowerCase().includes(needle) ?? false) ||
      (node.model?.toLowerCase().includes(needle) ?? false);
    if (!queryHit) return false;
    if (filter === "active") return isActiveTreeNode(node);
    if (filter === "failed") return node.status === "failed" || node.flags.length > 0;
    return true;
  };

  const liveAgents = members.filter(isActiveTreeNode);
  const fullForest = sortForestNewest(buildForest(tree));
  const rootEntry = fullForest.find(
    (entry): entry is Extract<ForestNode, { kind: "thread" }> =>
      entry.kind === "thread" && entry.node.threadId === rootThreadId,
  );
  const topLevelForest =
    rootEntry !== undefined
      ? [
          ...rootEntry.children,
          ...fullForest.filter(
            (entry) => !(entry.kind === "thread" && entry.node.threadId === rootThreadId),
          ),
        ]
      : fullForest;
  const filteredForest = filterForest(topLevelForest, matches);
  const filteredFlat = members.filter(matches);

  const cap = needle.length > 0 || filter === "all" ? pageLimit : RECENT_CAP;
  const visibleTree = filteredForest.slice(0, cap);
  const visibleFlat = filteredFlat.slice(0, cap);
  const totalFiltered = view === "tree" ? filteredForest.length : filteredFlat.length;
  const visibleCount = view === "tree" ? visibleTree.length : visibleFlat.length;

  const titles = new Map(tree.map((node) => [node.threadId as string, node.title]));
  const questions: QuestionContext = {
    tree,
    titleOf: (threadId) => titles.get(threadId) ?? "Agent",
    onFocusAsker,
  };

  const roles = ops?.roles?.roles ?? [];
  const cooldowns = ops?.roles?.cooldowns ?? [];

  return (
    <aside
      aria-label="Crew hierarchy and roles"
      className="flex w-72 shrink-0 flex-col border-r border-border/70 bg-background xl:w-76"
    >
      <div className="flex flex-col gap-2 border-b border-border/60 p-2.5">
        <div className="flex items-center gap-1.5">
          <div className="flex min-w-0 flex-1 items-center gap-1.5 rounded-md border border-border/70 bg-secondary/20 px-2">
            <SearchIcon aria-hidden className="size-3.5 shrink-0 text-muted-foreground" />
            <Input
              size="sm"
              unstyled
              placeholder={`Search ${members.length} agents…`}
              value={query}
              onChange={(event) => setQuery(event.target.value)}
            />
          </div>
          <div
            role="group"
            aria-label="Crew view mode"
            className="flex shrink-0 items-center rounded-md border border-border/70 p-0.5"
          >
            <button
              type="button"
              aria-label="Hierarchy tree view"
              aria-pressed={view === "tree"}
              onClick={() => setView("tree")}
              className={cn(
                "inline-flex size-6 items-center justify-center rounded",
                view === "tree"
                  ? "bg-secondary text-foreground"
                  : "text-muted-foreground hover:text-foreground",
              )}
            >
              <ListTreeIcon className="size-3.5" />
            </button>
            <button
              type="button"
              aria-label="Flat list view"
              aria-pressed={view === "flat"}
              onClick={() => setView("flat")}
              className={cn(
                "inline-flex size-6 items-center justify-center rounded",
                view === "flat"
                  ? "bg-secondary text-foreground"
                  : "text-muted-foreground hover:text-foreground",
              )}
            >
              <ListIcon className="size-3.5" />
            </button>
          </div>
        </div>

        <div role="group" aria-label="Filter crew" className="grid grid-cols-4 gap-1">
          {FILTERS.map((option) => (
            <button
              key={option.id}
              type="button"
              aria-pressed={filter === option.id}
              className={cn(
                "rounded-md py-1 text-2xs font-medium transition-colors",
                filter === option.id
                  ? "bg-secondary text-foreground"
                  : "text-muted-foreground hover:bg-secondary/40 hover:text-foreground",
              )}
              onClick={() => setFilter(option.id)}
            >
              {option.label}
              {option.id === "active" && liveAgents.length > 0 ? ` ${liveAgents.length}` : ""}
            </button>
          ))}
        </div>
      </div>

      <div className="flex min-h-0 flex-1 flex-col gap-0.5 overflow-y-auto p-1.5">
        {visibleCount === 0 ? (
          <p className="px-3 py-6 text-center text-xs text-muted-foreground">
            {members.length === 0 ? "No delegated agents yet." : "No matching agents."}
          </p>
        ) : view === "tree" ? (
          <ul role="tree" aria-label="Agent delegation tree" className="flex flex-col gap-0.5">
            {visibleTree.map((entry) => (
              <TreeBranch
                key={entry.kind === "thread" ? entry.node.threadId : entry.key}
                entry={entry}
                depth={0}
                openPaneIds={openPaneIds}
                collapsed={collapsed}
                questions={questions}
                onToggle={toggleCollapsed}
                onSelect={onSelectAgent}
                onAddSplit={onAddSplitAgent}
                onOpenScripts={onOpenScripts}
              />
            ))}
          </ul>
        ) : (
          visibleFlat.map((node) => (
            <CrewRow
              key={node.threadId}
              node={node}
              isOpen={openPaneIds.has(node.threadId)}
              descendants={null}
              isCollapsed={false}
              questions={questions}
              onToggle={null}
              onSelect={() => onSelectAgent(node.threadId)}
              onAddSplit={() => onAddSplitAgent(node.threadId)}
            />
          ))
        )}

        {totalFiltered > visibleCount ? (
          <button
            type="button"
            onClick={() => {
              setFilter("all");
              setPageLimit((current) => current + ALL_PAGE_SIZE);
            }}
            className="mx-1.5 my-1 rounded-md border border-border/60 py-1.5 text-center text-2xs text-muted-foreground transition-colors hover:bg-secondary/50 hover:text-foreground"
          >
            Load more ({totalFiltered - visibleCount} remaining)
          </button>
        ) : null}
      </div>

      <div className="flex shrink-0 flex-col gap-2 border-t border-border/70 p-2.5">
        <div className="flex items-center justify-between">
          <span className="text-3xs font-semibold uppercase tracking-wider text-muted-foreground">
            Roles &amp; Limits ({roles.length})
          </span>
          <button
            type="button"
            onClick={onOpenRoles}
            className="text-2xs text-muted-foreground transition-colors hover:text-foreground"
          >
            Configure
          </button>
        </div>

        {cooldowns.length > 0 ? (
          <button
            type="button"
            onClick={onOpenRoles}
            className="flex items-center justify-between gap-2 rounded-md border border-warning/40 bg-warning/10 px-2 py-1 text-left text-2xs text-warning transition-colors hover:bg-warning/15"
          >
            <span className="inline-flex items-center gap-1.5 truncate font-medium">
              <AlertTriangleIcon className="size-3 shrink-0" />
              {cooldowns[0]?.model} cooldown
            </span>
            {cooldowns.length > 1 ? (
              <span className="font-mono">+{cooldowns.length - 1}</span>
            ) : null}
          </button>
        ) : null}

        {roles.length === 0 ? null : (
          <div className="flex flex-wrap gap-1">
            {roles.slice(0, 6).map((role) => (
              <button
                key={role.slug}
                type="button"
                onClick={onOpenRoles}
                className="inline-flex items-center gap-1 rounded-md border border-border/60 bg-secondary/35 px-1.5 py-0.5 text-2xs text-foreground/90 transition-colors hover:bg-secondary"
              >
                <span
                  aria-hidden
                  className="size-1.5 rounded-full"
                  style={{ background: ROLE_TINT_COLOR[role.tint] }}
                />
                {role.label}
              </button>
            ))}
            {roles.length > 6 ? (
              <button
                type="button"
                onClick={onOpenRoles}
                className="rounded-md px-1.5 py-0.5 font-mono text-2xs text-muted-foreground hover:text-foreground"
              >
                +{roles.length - 6}
              </button>
            ) : null}
          </div>
        )}
      </div>
    </aside>
  );
}

function TreeBranch({
  entry,
  depth,
  openPaneIds,
  collapsed,
  questions,
  onToggle,
  onSelect,
  onAddSplit,
  onOpenScripts,
}: {
  readonly entry: ForestNode;
  readonly depth: number;
  readonly openPaneIds: ReadonlySet<string>;
  readonly collapsed: ReadonlySet<string>;
  readonly questions: QuestionContext;
  readonly onToggle: (id: string) => void;
  readonly onSelect: (threadId: string) => void;
  readonly onAddSplit: (threadId: string) => void;
  readonly onOpenScripts: () => void;
}) {
  if (entry.kind === "script") {
    const isCollapsed = collapsed.has(entry.key);
    const stats = countDescendants(entry.children);
    return (
      <li role="treeitem" aria-level={depth + 1} aria-expanded={!isCollapsed}>
        <div className="flex items-center gap-1 rounded-md px-1.5 py-1 text-2xs text-muted-foreground hover:bg-secondary/40">
          <button
            type="button"
            aria-label={isCollapsed ? "Expand script workers" : "Collapse script workers"}
            onClick={() => onToggle(entry.key)}
            className="inline-flex size-4 shrink-0 items-center justify-center"
          >
            {isCollapsed ? (
              <ChevronRightIcon className="size-3" />
            ) : (
              <ChevronDownIcon className="size-3" />
            )}
          </button>
          <button
            type="button"
            onClick={onOpenScripts}
            className="inline-flex min-w-0 flex-1 items-center gap-1.5 text-left hover:text-foreground"
          >
            <PlayIcon className="size-3 shrink-0" />
            <span className="truncate font-mono">script {entry.scriptRunId.slice(0, 8)}</span>
            <span className="ml-auto shrink-0 font-mono text-3xs">
              {stats.active > 0 ? `${stats.active} live` : `${stats.total}`}
            </span>
          </button>
        </div>
        {isCollapsed ? null : (
          <ul role="group" className="ml-3 flex flex-col gap-0.5 border-l border-border/60 pl-1.5">
            {entry.children.map((child) => (
              <TreeBranch
                key={child.kind === "thread" ? child.node.threadId : child.key}
                entry={child}
                depth={depth + 1}
                openPaneIds={openPaneIds}
                collapsed={collapsed}
                questions={questions}
                onToggle={onToggle}
                onSelect={onSelect}
                onAddSplit={onAddSplit}
                onOpenScripts={onOpenScripts}
              />
            ))}
          </ul>
        )}
      </li>
    );
  }

  const hasChildren = entry.children.length > 0;
  const isCollapsed = collapsed.has(entry.node.threadId);
  const stats = hasChildren ? countDescendants(entry.children) : null;

  return (
    <li
      role="treeitem"
      aria-level={depth + 1}
      aria-expanded={hasChildren ? !isCollapsed : undefined}
      aria-selected={openPaneIds.has(entry.node.threadId)}
    >
      <CrewRow
        node={entry.node}
        isOpen={openPaneIds.has(entry.node.threadId)}
        descendants={stats}
        isCollapsed={isCollapsed}
        questions={questions}
        onToggle={hasChildren ? () => onToggle(entry.node.threadId) : null}
        onSelect={() => onSelect(entry.node.threadId)}
        onAddSplit={() => onAddSplit(entry.node.threadId)}
      />
      {hasChildren && !isCollapsed ? (
        <ul role="group" className="ml-3 flex flex-col gap-0.5 border-l border-border/60 pl-1.5">
          {entry.children.map((child) => (
            <TreeBranch
              key={child.kind === "thread" ? child.node.threadId : child.key}
              entry={child}
              depth={depth + 1}
              openPaneIds={openPaneIds}
              collapsed={collapsed}
              questions={questions}
              onToggle={onToggle}
              onSelect={onSelect}
              onAddSplit={onAddSplit}
              onOpenScripts={onOpenScripts}
            />
          ))}
        </ul>
      ) : null}
    </li>
  );
}

function CrewRow({
  node,
  isOpen,
  descendants,
  isCollapsed,
  questions,
  onToggle,
  onSelect,
  onAddSplit,
}: {
  readonly node: TreeNode;
  readonly isOpen: boolean;
  readonly descendants: { readonly total: number; readonly active: number } | null;
  readonly isCollapsed: boolean;
  readonly questions: QuestionContext;
  readonly onToggle: (() => void) | null;
  readonly onSelect: () => void;
  readonly onAddSplit: () => void;
}) {
  const rel = formatRelativeTime(node.startedAt ?? node.endedAt);
  const accent = node.role === null ? "var(--umcode-orch-accent)" : ROLE_TINT_COLOR[node.role.tint];
  return (
    <div
      className={cn(
        "group relative flex items-start gap-0.5 rounded-md pr-1 transition-colors",
        isOpen ? "bg-secondary/80 text-foreground" : "hover:bg-secondary/45",
      )}
    >
      {isOpen ? (
        <span
          aria-hidden
          className="absolute inset-y-1.5 left-0 w-0.5 rounded-full"
          style={{ background: accent }}
        />
      ) : null}
      {onToggle !== null ? (
        <button
          type="button"
          aria-label={isCollapsed ? `Expand ${node.title}` : `Collapse ${node.title}`}
          onClick={onToggle}
          className="mt-2 ml-1 inline-flex size-4 shrink-0 items-center justify-center rounded text-muted-foreground hover:text-foreground"
        >
          {isCollapsed ? (
            <ChevronRightIcon className="size-3" />
          ) : (
            <ChevronDownIcon className="size-3" />
          )}
        </button>
      ) : null}
      <div className="flex min-w-0 flex-1 flex-col">
        <button
          type="button"
          onClick={onSelect}
          className={cn(
            "flex min-w-0 flex-1 items-start gap-2 py-1.5 text-left",
            onToggle !== null ? "pl-1 pr-1" : "px-2",
          )}
        >
          <span className="mt-0.5 shrink-0">
            <RoleGlyph role={node.role} status={node.status} />
          </span>
          <div className="flex min-w-0 flex-1 flex-col gap-0.5">
            <div className="flex items-center gap-1.5">
              <span className="min-w-0 flex-1 truncate text-xs font-medium leading-snug">
                {node.title}
              </span>
              <WaitingOnParentMark node={node} titleOf={questions.titleOf} />
              {descendants !== null && descendants.total > 0 ? (
                <span
                  className={cn(
                    "shrink-0 rounded-full px-1.5 py-0.5 font-mono text-3xs leading-none tabular-nums",
                    descendants.active > 0
                      ? "bg-success/20 text-success"
                      : "bg-secondary text-muted-foreground",
                  )}
                >
                  {descendants.active > 0
                    ? `${descendants.active}/${descendants.total}`
                    : `+${descendants.total}`}
                </span>
              ) : null}
            </div>
            <div className="flex items-center gap-1.5 font-mono text-3xs text-muted-foreground tabular-nums">
              <span className={cn("size-1.5 shrink-0 rounded-full", statusDotClass(node.status))} />
              <span className="truncate">{node.model ?? "agent"}</span>
              {node.tokens.total > 0 ? <span>· {formatTokens(node.tokens)}</span> : null}
              {rel === null ? null : <span className="ml-auto shrink-0">{rel}</span>}
            </div>
          </div>
        </button>
        {(node.questionsToAnswer ?? 0) > 0 ? (
          <div className={cn("pb-1.5", onToggle !== null ? "pl-7" : "pl-8")}>
            <QuestionsFromChildrenChip
              node={node}
              tree={questions.tree}
              onFocusAsker={questions.onFocusAsker}
            />
          </div>
        ) : null}
      </div>
      {isOpen ? null : (
        <button
          type="button"
          aria-label={`Add ${node.title} to multi-pane split`}
          onClick={onAddSplit}
          className="mt-1.5 inline-flex size-6 shrink-0 items-center justify-center rounded text-muted-foreground opacity-0 transition-opacity hover:bg-accent hover:text-foreground group-hover:opacity-100 focus-visible:opacity-100"
        >
          <PlusIcon className="size-3.5" />
        </button>
      )}
    </div>
  );
}
