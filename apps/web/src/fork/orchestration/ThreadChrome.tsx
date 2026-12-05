import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef } from "@t3tools/contracts";
import type { ReactNode } from "react";

import { usePrimaryEnvironmentId } from "~/state/environments";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { memberRoleAtomFamily, rootEntryAtomFamily } from "./clientAtoms";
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
  if (target?.kind !== "server") return <>{children}</>;
  if (target.threadRef.environmentId !== primaryEnvironmentId) return <>{children}</>;
  return (
    <ChromeForThread key={threadKey(target.threadRef)} shown={target.threadRef} background={hidden}>
      {children}
    </ChromeForThread>
  );
}

function ChromeForThread({
  shown,
  background,
  children,
}: {
  readonly shown: ScopedThreadRef;
  readonly background: boolean;
  readonly children?: ReactNode;
}) {
  const root = useAtomValue(rootEntryAtomFamily(shown.threadId));
  const member = useAtomValue(memberRoleAtomFamily(threadKey(shown)));
  if (root !== undefined) {
    return (
      <OrchestratorWorkspace
        shown={shown}
        root={shown}
        initialFocusThreadId={null}
        background={background}
      />
    );
  }
  if (member !== undefined) {
    return (
      <OrchestratorWorkspace
        shown={shown}
        root={scopeThreadRef(shown.environmentId, member.rootThreadId)}
        initialFocusThreadId={shown.threadId}
        background={background}
      />
    );
  }
  return <>{children}</>;
}
