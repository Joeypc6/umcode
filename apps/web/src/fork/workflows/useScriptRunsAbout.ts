import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId, WorkflowRunsAbout } from "@t3tools/contracts";
import * as Option from "effect/Option";
import { AsyncResult, Atom } from "effect/reactivity";
import { useEffect, useRef } from "react";

import { useWorkflowEnvironmentIds } from "~/components/workflows/useWorkflowEnvironmentIds";
import { useEnvironmentQuery } from "~/state/query";
import { serverEnvironment } from "~/state/server";

const NOTHING = Atom.make("").pipe(Atom.withLabel("fork-script-runs:off"));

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

/** The runs about a thread, or null while workflows are off in its environment. */
export function useScriptRunsAbout(
  environmentId: EnvironmentId,
  threadId: string,
): WorkflowRunsAbout | null {
  const enabled = useWorkflowEnvironmentIds().includes(environmentId);
  const about = useEnvironmentQuery(
    enabled
      ? serverEnvironment.workflowRunsAbout({ environmentId, input: { subject: threadId } })
      : null,
  );
  const liveKey = useAtomValue(
    enabled ? liveKeyAtom(JSON.stringify({ environmentId, threadId })) : NOTHING,
  );
  const lastKey = useRef(liveKey);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- the about query is a point-in-time read, so a change in the live list reads it again
  useEffect(() => {
    if (lastKey.current === liveKey) return;
    lastKey.current = liveKey;
    about.refresh();
  }, [liveKey, about]);
  return enabled ? about.data : null;
}
