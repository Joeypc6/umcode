import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef } from "@t3tools/contracts";
import type { ReactNode } from "react";

import { useOpenThreadFamily } from "~/components/ThreadRouteView";
import {
  useAnyEnvironmentHiding,
  useHiddenThreadKeys,
  useQuietThreadShell,
} from "~/state/entities";
import { usePrimaryEnvironmentId } from "~/state/environments";
import type { ThreadRouteTarget } from "~/threadRoutes";
import {
  memberRoleAtomFamily,
  NO_MEMBER_ATOM,
  NO_ROOT_ATOM,
  rootEntryAtomFamily,
} from "./clientAtoms";
import { OrchestratorWorkspace } from "./OrchestratorWorkspace";

export function ForkThreadChrome({
  target,
  hidden,
  children,
}: {
  readonly target: ThreadRouteTarget | null;
  readonly hidden: boolean;
  readonly children?: ReactNode;
}) {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const shown =
    target?.kind === "server" && target.threadRef.environmentId === primaryEnvironmentId
      ? target.threadRef
      : null;
  return (
    <ChromeForThread shown={shown} background={hidden}>
      {children}
    </ChromeForThread>
  );
}

// Children stay in one tree position so standard-to-standard navigation and draft promotion never remount them.
function ChromeForThread({
  shown,
  background,
  children,
}: {
  readonly shown: ScopedThreadRef | null;
  readonly background: boolean;
  readonly children?: ReactNode;
}) {
  const root = useAtomValue(shown === null ? NO_ROOT_ATOM : rootEntryAtomFamily(shown.threadId));
  const member = useAtomValue(
    shown === null ? NO_MEMBER_ATOM : memberRoleAtomFamily(threadKey(shown)),
  );
  const shell = useQuietThreadShell(shown);
  const hiddenKeys = useHiddenThreadKeys();
  const hidingAnywhere = useAnyEnvironmentHiding();
  const orchestrationRoot =
    shown === null
      ? null
      : root !== undefined
        ? shown
        : member !== undefined
          ? scopeThreadRef(shown.environmentId, member.rootThreadId)
          : null;
  // Held by orchestration root here so fallback hand-off and sibling navigation never release the family.
  useOpenThreadFamily(orchestrationRoot, orchestrationRoot !== null && shell === null);
  // ThreadRouteView owns redirects for hidden, deleted and off-shell threads, so those get its children.
  const unavailable =
    shown !== null &&
    (hiddenKeys.has(threadKey(shown)) ||
      shell?.deletedAt != null ||
      (shell === null && hidingAnywhere));
  if (unavailable) return <>{children}</>;
  if (shown !== null && root !== undefined) {
    return (
      <OrchestratorWorkspace
        key={shown.threadId}
        shown={shown}
        root={shown}
        initialFocusThreadId={null}
        background={background}
      />
    );
  }
  if (shown !== null && member !== undefined) {
    return (
      <OrchestratorWorkspace
        key={member.rootThreadId}
        shown={shown}
        root={scopeThreadRef(shown.environmentId, member.rootThreadId)}
        initialFocusThreadId={shown.threadId}
        background={background}
      />
    );
  }
  return <>{children}</>;
}
