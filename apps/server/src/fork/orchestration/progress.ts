import { MAX_WALK_HOPS } from "./membershipCache.ts";
import type { TodoUnits, UnitCount } from "./treeCache.ts";
import type { TreeProgress } from "./wire.ts";

export const PROGRESS_RECENT_MS = 60_000;
export const PROGRESS_FUTURE_SKEW_MS = 5_000;

export interface ProgressMember {
  readonly threadId: string;
  readonly parentThreadId: string | null;
  readonly includeInParent?: boolean;
}

interface MutableUnitCount {
  done: number;
  total: number;
}

interface WalkFrame {
  readonly id: string;
  readonly depth: number;
  expanded: boolean;
  directChildren: ReadonlyArray<string>;
}

/** D3 precedence + D4 subtree rollup; omits threads whose total is 0. */
export const rollupProgress = (input: {
  readonly rootThreadId: string;
  readonly members: ReadonlyArray<ProgressMember>;
  readonly todoUnits: ReadonlyArray<TodoUnits>;
  readonly native: ReadonlyMap<string, UnitCount | null>;
}): ReadonlyMap<string, TreeProgress> => {
  const nodes = new Map<string, string | null>([[input.rootThreadId, null]]);
  const excludedFromParent = new Set<string>();
  for (const member of input.members) {
    if (member.threadId === input.rootThreadId || nodes.has(member.threadId)) continue;
    nodes.set(member.threadId, member.parentThreadId);
    if (member.includeInParent === false) {
      excludedFromParent.add(member.threadId);
    }
  }

  const childrenByParent = new Map<string, Array<string>>();
  for (const [threadId, parentThreadId] of nodes) {
    if (parentThreadId === null || parentThreadId === threadId || !nodes.has(parentThreadId)) {
      continue;
    }
    const list = childrenByParent.get(parentThreadId);
    if (list !== undefined) {
      list.push(threadId);
    } else {
      childrenByParent.set(parentThreadId, [threadId]);
    }
  }

  const todoUnitsByThread = new Map<string, Map<string | null, MutableUnitCount>>();
  const hasTodos = new Set<string>();
  for (const row of input.todoUnits) {
    if (row.total > 0) hasTodos.add(row.threadId);
    let byOwner = todoUnitsByThread.get(row.threadId);
    if (byOwner === undefined) {
      byOwner = new Map();
      todoUnitsByThread.set(row.threadId, byOwner);
    }
    const existing = byOwner.get(row.ownerThreadId);
    if (existing !== undefined) {
      existing.done += row.done;
      existing.total += row.total;
    } else {
      byOwner.set(row.ownerThreadId, { done: row.done, total: row.total });
    }
  }

  const result = new Map<string, TreeProgress>();
  const visited = new Set<string>();

  const computeNode = (id: string, directChildren: ReadonlyArray<string>): void => {
    let childrenDone = 0;
    let childrenTotal = 0;
    let activeDirectChildren: Set<string> | undefined;
    for (const childId of directChildren) {
      if (excludedFromParent.has(childId)) continue;
      const childProgress = result.get(childId);
      if (childProgress !== undefined) {
        childrenDone += childProgress.done;
        childrenTotal += childProgress.total;
        activeDirectChildren ??= new Set();
        activeDirectChildren.add(childId);
      }
    }

    let ownDone = 0;
    let ownTotal = 0;
    if (hasTodos.has(id)) {
      const byOwner = todoUnitsByThread.get(id);
      if (byOwner !== undefined) {
        for (const [ownerThreadId, counts] of byOwner) {
          if (ownerThreadId !== null && activeDirectChildren?.has(ownerThreadId) === true) {
            continue;
          }
          ownDone += counts.done;
          ownTotal += counts.total;
        }
      }
    } else {
      const native = input.native.get(id);
      if (native !== undefined && native !== null && native.total > 0) {
        ownDone = native.done;
        ownTotal = native.total;
      }
    }

    const done = ownDone + childrenDone;
    const total = ownTotal + childrenTotal;
    if (total > 0) {
      result.set(id, {
        done,
        total,
        ownDone,
        ownTotal,
        childrenDone,
        childrenTotal,
      });
    }
  };

  const walkFrom = (startId: string): void => {
    if (visited.has(startId)) return;
    visited.add(startId);
    const stack: Array<WalkFrame> = [
      { id: startId, depth: 0, expanded: false, directChildren: [] },
    ];
    while (stack.length > 0) {
      const frame = stack[stack.length - 1]!;
      if (!frame.expanded) {
        frame.expanded = true;
        if (frame.depth < MAX_WALK_HOPS) {
          const rawChildren = childrenByParent.get(frame.id);
          if (rawChildren !== undefined && rawChildren.length > 0) {
            const accepted: Array<string> = [];
            for (const childId of rawChildren) {
              if (visited.has(childId)) continue;
              visited.add(childId);
              accepted.push(childId);
            }
            frame.directChildren = accepted;
            for (let i = accepted.length - 1; i >= 0; i--) {
              stack.push({
                id: accepted[i]!,
                depth: frame.depth + 1,
                expanded: false,
                directChildren: [],
              });
            }
            continue;
          }
        }
      }
      stack.pop();
      computeNode(frame.id, frame.directChildren);
    }
  };

  walkFrom(input.rootThreadId);

  for (const [threadId, parentThreadId] of nodes) {
    if (visited.has(threadId)) continue;
    if (parentThreadId === null || !nodes.has(parentThreadId)) {
      walkFrom(threadId);
    }
  }

  for (const threadId of nodes.keys()) {
    if (visited.has(threadId)) continue;
    let entry = threadId;
    const seen = new Set<string>();
    while (!seen.has(entry)) {
      seen.add(entry);
      const parent = nodes.get(entry);
      if (parent === undefined || parent === null || !nodes.has(parent) || visited.has(parent)) {
        break;
      }
      entry = parent;
    }
    walkFrom(entry);
  }

  return result;
};
