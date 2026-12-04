import type { TreeNode } from "./wire";

export type TreeFocus = "root" | "leads" | "all";

export const TREE_FOCUSES: ReadonlyArray<TreeFocus> = ["root", "leads", "all"];

export type ForestNode =
  | {
      readonly kind: "thread";
      readonly node: TreeNode;
      readonly children: ReadonlyArray<ForestNode>;
    }
  | {
      readonly kind: "script";
      readonly key: string;
      readonly scriptRunId: string;
      readonly children: ReadonlyArray<ForestNode>;
    };

const startedKey = (node: TreeNode) => node.startedAt ?? "9999";

const byStart = (a: TreeNode, b: TreeNode) =>
  startedKey(a).localeCompare(startedKey(b)) || a.threadId.localeCompare(b.threadId);

/** Children ordered by start; workers of one script share a group node; a node whose parent is absent becomes top level. */
export function buildForest(nodes: ReadonlyArray<TreeNode>): ReadonlyArray<ForestNode> {
  const present = new Set(nodes.map((node) => node.threadId));
  const childrenOf = new Map<string | null, Array<TreeNode>>();
  for (const node of nodes) {
    const parent =
      node.parentThreadId !== null && present.has(node.parentThreadId) ? node.parentThreadId : null;
    const siblings = childrenOf.get(parent);
    if (siblings === undefined) childrenOf.set(parent, [node]);
    else siblings.push(node);
  }
  const build = (parent: string | null, seen: ReadonlySet<string>): ReadonlyArray<ForestNode> => {
    const out: Array<ForestNode> = [];
    const groups = new Map<string, Array<ForestNode>>();
    for (const node of [...(childrenOf.get(parent) ?? [])].sort(byStart)) {
      if (seen.has(node.threadId)) continue;
      const entry: ForestNode = {
        kind: "thread",
        node,
        children: build(node.threadId, new Set(seen).add(node.threadId)),
      };
      if (node.kind !== "script_worker" || node.scriptRunId === undefined) {
        out.push(entry);
        continue;
      }
      const key = `${parent ?? "top"}:${node.scriptRunId}`;
      const group = groups.get(key);
      if (group === undefined) {
        const members = [entry];
        groups.set(key, members);
        out.push({ kind: "script", key, scriptRunId: node.scriptRunId, children: members });
      } else group.push(entry);
    }
    return out;
  };
  return build(null, new Set());
}

// A node that leads others stays even when every one of them is a hidden leaf.
function leads(entries: ReadonlyArray<ForestNode>): ReadonlyArray<ForestNode> {
  const out: Array<ForestNode> = [];
  for (const entry of entries) {
    const children = leads(entry.children);
    const keep =
      entry.kind === "script"
        ? children.length > 0
        : entry.node.depth <= 1 || entry.children.length > 0;
    if (keep) out.push({ ...entry, children });
  }
  return out;
}

// A script group sits between a thread and its workers, so it spends no level.
function limit(entries: ReadonlyArray<ForestNode>, levels: number): ReadonlyArray<ForestNode> {
  return entries.map((entry) =>
    entry.kind === "script"
      ? { ...entry, children: limit(entry.children, levels) }
      : { ...entry, children: levels > 1 ? limit(entry.children, levels - 1) : [] },
  );
}

/** root: the root and its direct children; leads: depth 1 and up, plus any node with children; all: everything. */
export function filterFocus(
  forest: ReadonlyArray<ForestNode>,
  focus: TreeFocus,
): ReadonlyArray<ForestNode> {
  if (focus === "all") return forest;
  return focus === "leads" ? leads(forest) : limit(forest, 2);
}

/** The shown thread's subtree, or the whole forest when the thread is not in it. */
export function subtreeOf(
  forest: ReadonlyArray<ForestNode>,
  threadId: string,
): ReadonlyArray<ForestNode> {
  const find = (entries: ReadonlyArray<ForestNode>): ForestNode | undefined => {
    for (const entry of entries) {
      if (entry.kind === "thread" && entry.node.threadId === threadId) return entry;
      const inner = find(entry.children);
      if (inner !== undefined) return inner;
    }
    return undefined;
  };
  const found = find(forest);
  return found === undefined ? forest : [found];
}

export function formatTokens(tokens: {
  readonly total: number;
  readonly unknown: boolean;
}): string {
  // oxlint-disable-next-line t3code/no-em-dash-copy -- SPEC H §7.2 unknown-token marker
  if (tokens.unknown && tokens.total === 0) return "—";
  const { total } = tokens;
  if (total < 1000) return `${total}`;
  if (total < 1_000_000) return `${(total / 1000).toFixed(1).replace(/\.0$/, "")}k`;
  return `${(total / 1_000_000).toFixed(1).replace(/\.0$/, "")}M`;
}
