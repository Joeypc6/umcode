import type {
  EnvironmentThreadShell,
  EnvironmentThreadStructure,
} from "@t3tools/client-runtime/state/models";
import { parseThreadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef } from "@t3tools/contracts";
import type {
  NodeId,
  OrchestrationV2Subagent,
  ThreadIssueLink,
  ThreadPullRequestLink,
  ThreadId,
} from "@t3tools/contracts";
import { visibleThreadPullRequests } from "@t3tools/shared/threadPullRequests";
import { Atom } from "effect/reactivity";

const ACTIVE_STATUSES = new Set<OrchestrationV2Subagent["status"]>([
  "pending",
  "running",
  "waiting",
]);

export interface LiveDelegate {
  readonly id: NodeId;
  readonly title: string;
  readonly status: OrchestrationV2Subagent["status"];
  readonly childThreadId: ThreadId | null;
  readonly remoteChild: OrchestrationV2Subagent["remoteChild"];
}

export interface LiveFronts {
  readonly runningDelegates: ReadonlyArray<LiveDelegate>;
  readonly watchedPullRequests: ReadonlyArray<ThreadPullRequestLink>;
  readonly linkedIssues: ReadonlyArray<ThreadIssueLink>;
}

const firstLine = (text: string) => text.split("\n", 1)[0]?.trim() ?? "";

export const selectLiveFronts = (
  structure: EnvironmentThreadStructure | null,
  shell: Pick<EnvironmentThreadShell, "pullRequests" | "issues"> | null,
): LiveFronts => ({
  runningDelegates: (structure?.projection.subagents ?? [])
    .filter(
      (subagent) =>
        subagent.origin === "app_owned" &&
        subagent.completedAt === null &&
        ACTIVE_STATUSES.has(subagent.status),
    )
    .map((subagent) => ({
      id: subagent.id,
      title: subagent.title ?? firstLine(subagent.prompt),
      status: subagent.status,
      childThreadId: subagent.childThreadId,
      remoteChild: subagent.remoteChild,
    })),
  watchedPullRequests: visibleThreadPullRequests(shell?.pullRequests ?? []).filter(
    (link) => link.watch !== undefined,
  ),
  linkedIssues: shell?.issues ?? [],
});

const sameList = <A>(
  left: ReadonlyArray<A>,
  right: ReadonlyArray<A>,
  same: (a: A, b: A) => boolean,
) => left.length === right.length && left.every((item, index) => same(item, right[index]!));

/** Compares only what the drawer renders, so streamed thread data never re-renders it. */
const sameLiveFronts = (left: LiveFronts, right: LiveFronts) =>
  sameList(
    left.runningDelegates,
    right.runningDelegates,
    (a, b) =>
      a.id === b.id &&
      a.status === b.status &&
      a.title === b.title &&
      a.childThreadId === b.childThreadId &&
      a.remoteChild?.environmentId === b.remoteChild?.environmentId &&
      a.remoteChild?.threadId === b.remoteChild?.threadId,
  ) &&
  sameList(
    left.watchedPullRequests,
    right.watchedPullRequests,
    (a, b) =>
      a.url === b.url &&
      a.snapshot?.title === b.snapshot?.title &&
      (a.watch === undefined) === (b.watch === undefined),
  ) &&
  sameList(
    left.linkedIssues,
    right.linkedIssues,
    (a, b) => a.displayKey === b.displayKey && a.title === b.title && a.url === b.url,
  );

export interface QuietSources {
  readonly details: (ref: ScopedThreadRef) => Atom.Atom<EnvironmentThreadStructure | null>;
  readonly shells: (
    ref: ScopedThreadRef,
  ) => Atom.Atom<Pick<EnvironmentThreadShell, "pullRequests" | "issues"> | null>;
}

/** Reads only the quiet thread atoms, and keeps the previous value while the rendered tuples hold. */
export const makeFrontsLiveAtomFamily = (sources: QuietSources) =>
  Atom.family((key: string) => {
    const ref = parseThreadKey(key);
    let previous: LiveFronts | null = null;
    return Atom.make((get) => {
      const next = selectLiveFronts(get(sources.details(ref)), get(sources.shells(ref)));
      if (previous !== null && sameLiveFronts(previous, next)) return previous;
      previous = next;
      return next;
    }).pipe(Atom.withLabel(`fork-fronts-live:${key}`));
  });
