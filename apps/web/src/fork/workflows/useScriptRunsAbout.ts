import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import type { EnvironmentId, WorkflowRunsAbout } from "@t3tools/contracts";
import * as Option from "effect/Option";
import { AsyncResult, Atom } from "effect/reactivity";
import { useEffect, useRef } from "react";

import { useWorkflowEnvironmentIds } from "~/components/workflows/useWorkflowEnvironmentIds";
import { useEnvironmentQuery } from "~/state/query";
import { serverEnvironment } from "~/state/server";
import type { ThreadRunsFetch } from "./client";
import { scriptThreadRunsAtomFamily } from "./clientAtoms";
import type { ScriptThreadRun } from "./wire";

const NOTHING = Atom.make("").pipe(Atom.withLabel("fork-script-runs:off"));

const NO_PARENTS = Atom.make(AsyncResult.initial<ThreadRunsFetch, never>()).pipe(
  Atom.withLabel("fork-script-thread-runs:off"),
);

// What the live list says of this thread's runs, so a change in them reads the about list again.
const liveKeyAtom = Atom.family((key: string) => {
  const { environmentId, threadId } = JSON.parse(key) as {
    environmentId: EnvironmentId;
    threadId: string;
  };
  const live = serverEnvironment.workflowsLive({ environmentId, input: {} });
  return Atom.make((get) => {
    const snapshot = Option.getOrUndefined(AsyncResult.value(get(live)));
    return (snapshot?.runs ?? [])
      .filter((run) => run.subject?.key === threadId)
      .map((run) => `${run.runId}:${run.status}:${run.updatedAt}`)
      .join("|");
  }).pipe(Atom.withLabel(`fork-script-runs:live:${key}`));
});

export interface ScriptRunsSource {
  /** Upstream's runs about the thread, or null while workflows are off or it has not answered. */
  readonly about: WorkflowRunsAbout | null;
  /** The fork's list of the thread's scripts, or null on a server without it. */
  readonly parents: ReadonlyArray<ScriptThreadRun> | null;
  readonly refreshParents: () => void;
}

/** What the thread's script runs are read from: upstream's capped list and the fork's own list of scripts. */
export function useScriptRunsAbout(
  environmentId: EnvironmentId,
  threadId: string,
): ScriptRunsSource {
  const enabled = useWorkflowEnvironmentIds().includes(environmentId);
  const about = useEnvironmentQuery(
    enabled
      ? serverEnvironment.workflowRunsAbout({ environmentId, input: { subject: threadId } })
      : null,
  );
  const parentsAtom = enabled ? scriptThreadRunsAtomFamily(threadId) : NO_PARENTS;
  const fetched = Option.getOrUndefined(AsyncResult.value(useAtomValue(parentsAtom)));
  const refreshParents = useAtomRefresh(parentsAtom);
  const liveKey = useAtomValue(
    enabled ? liveKeyAtom(JSON.stringify({ environmentId, threadId })) : NOTHING,
  );
  const lastKey = useRef(liveKey);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- both lists are point-in-time reads, so a change in the live list reads them again
  useEffect(() => {
    if (lastKey.current === liveKey) return;
    lastKey.current = liveKey;
    about.refresh();
    refreshParents();
  }, [liveKey, about, refreshParents]);
  return {
    about: enabled ? about.data : null,
    parents: enabled && fetched?._tag === "Ok" ? fetched.data : null,
    refreshParents,
  };
}
