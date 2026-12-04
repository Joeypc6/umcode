import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef } from "@t3tools/contracts";

import { usePrimaryEnvironmentId } from "~/state/environments";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { memberRoleAtomFamily, rootEntryAtomFamily } from "./clientAtoms";
import { OrchestrationDock } from "./OrchestrationDock";

/** The dock for a coordinator root or one of its members; nothing, and no button, on any other thread. */
export function ForkThreadChrome({
  target,
  hidden,
}: {
  readonly target: ThreadRouteTarget | null;
  readonly hidden: boolean;
}) {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  if (hidden || target?.kind !== "server") return null;
  if (target.threadRef.environmentId !== primaryEnvironmentId) return null;
  return <ChromeForThread key={threadKey(target.threadRef)} shown={target.threadRef} />;
}

function ChromeForThread({ shown }: { readonly shown: ScopedThreadRef }) {
  const root = useAtomValue(rootEntryAtomFamily(shown.threadId));
  const member = useAtomValue(memberRoleAtomFamily(threadKey(shown)));
  if (root !== undefined) return <OrchestrationDock variant="root" shown={shown} root={shown} />;
  if (member === undefined) return null;
  return (
    <OrchestrationDock
      variant="member"
      shown={shown}
      root={scopeThreadRef(shown.environmentId, member.rootThreadId)}
    />
  );
}
