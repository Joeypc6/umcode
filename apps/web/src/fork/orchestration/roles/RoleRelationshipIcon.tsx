import { useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef } from "@t3tools/contracts";
import type { ComponentProps } from "react";

import { ThreadRelationshipIcon } from "~/components/chat/ThreadRelationshipIcon";
import { usePrimaryEnvironmentId } from "~/state/environments";
import { memberRoleAtomFamily, NO_MEMBER_ATOM } from "../clientAtoms";
import { roleIconFor } from "./RoleGlyph";

/** Upstream's icon, except for a member of an orchestration tree, which shows its role instead of a provider logo. */
export function ForkRoleRelationshipIcon({
  threadRef,
  ...props
}: ComponentProps<typeof ThreadRelationshipIcon> & { readonly threadRef: ScopedThreadRef }) {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const member = useAtomValue(
    threadRef.environmentId === primaryEnvironmentId
      ? memberRoleAtomFamily(threadKey(threadRef))
      : NO_MEMBER_ATOM,
  );
  if (member === undefined) return <ThreadRelationshipIcon {...props} />;
  return (
    <ThreadRelationshipIcon {...props} driver={undefined} fallbackIcon={roleIconFor(member.role)} />
  );
}
