/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { OrchestrationV2ThreadShell, ScopedThreadRef } from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";

import { useThreadRelationshipShells } from "~/state/entities";
import { sideChatFrontsAtomFamily } from "./clientAtoms";

const STATE_LABEL = { needs_owner: "Needs owner", parked: "Parked" } as const;

const parentOf = (shell: OrchestrationV2ThreadShell) =>
  shell.forkedFrom?.type === "run" ? shell.forkedFrom.threadId : shell.lineage.parentThreadId;

/** The root's side chats among the shells upstream already keeps for it. */
const sideChatShellsOf = (
  shells: ReadonlyArray<OrchestrationV2ThreadShell>,
  rootThreadId: string,
) => shells.filter((shell) => shell.lineage.sideChat === true && parentOf(shell) === rootThreadId);

/** A read-only list of the open fronts left in the root's side chats; nothing when there are none. */
export function SideChatFronts({
  root,
  onNavigate,
}: {
  readonly root: ScopedThreadRef;
  readonly onNavigate?: () => void;
}) {
  const sideChats = sideChatShellsOf(useThreadRelationshipShells(root), root.threadId);
  const key = JSON.stringify(
    sideChats.map((shell) => threadKey({ environmentId: root.environmentId, threadId: shell.id })),
  );
  const groups = useAtomValue(sideChatFrontsAtomFamily(key));
  if (groups.length === 0) return null;
  return (
    <section className="flex flex-col gap-2" aria-label="From side chats">
      <h3 className="font-medium text-sm">From side chats</h3>
      {groups.map((group) => {
        const title = sideChats.find((shell) => shell.id === group.threadId)?.title ?? "Side chat";
        return (
          <div
            key={group.threadId}
            data-umcode-side-chat={group.threadId}
            className="flex flex-col gap-1 rounded-md border p-2 text-sm"
          >
            <Link
              className="font-medium underline"
              aria-label={`Open side chat ${title}`}
              to="/$environmentId/$threadId"
              params={{ environmentId: root.environmentId, threadId: group.threadId }}
              {...(onNavigate ? { onClick: onNavigate } : {})}
            >
              {title}
            </Link>
            <ul className="flex flex-col gap-0.5">
              {group.items.map((item) => (
                <li key={item.id} className="flex items-baseline justify-between gap-2">
                  <span>{item.title}</span>
                  <span className="text-muted-foreground">{STATE_LABEL[item.state]}</span>
                </li>
              ))}
            </ul>
          </div>
        );
      })}
    </section>
  );
}
