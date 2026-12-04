import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { BotIcon, NetworkIcon } from "lucide-react";

import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { usePrimaryEnvironmentId } from "~/state/environments";
import { NO_ROOT_ATOM, rootEntryAtomFamily } from "./clientAtoms";
import { OrchestrationAccent } from "./OrchestrationAccent";

const plural = (count: number, one: string, many: string) => `${count} ${count === 1 ? one : many}`;

/** Nothing on a standard row; on a root, the coordinator glyph and what it has running. */
export function OrchestrationRowMark({
  thread,
}: {
  readonly thread: { readonly environmentId: EnvironmentId; readonly id: ThreadId };
}) {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const root = useAtomValue(
    thread.environmentId === primaryEnvironmentId ? rootEntryAtomFamily(thread.id) : NO_ROOT_ATOM,
  );
  if (root === undefined) return null;
  const { active, activeScripts, holds = 0 } = root.summary;
  const label = [
    "Orchestration mode",
    ...(active > 0 ? [plural(active, "agent running", "agents running")] : []),
    ...(holds > 0 ? [plural(holds, "hold", "holds")] : []),
    ...(activeScripts > 0 ? [plural(activeScripts, "script running", "scripts running")] : []),
  ].join(", ");
  return (
    <SharedTooltipTrigger
      render={
        <span
          role="img"
          aria-label={label}
          data-umcode-orch-mark=""
          className="inline-flex shrink-0 items-center gap-1 text-secondary-label text-xs"
        />
      }
      side="top"
      label={label}
    >
      <OrchestrationAccent />
      <NetworkIcon
        aria-hidden
        className="size-3.5 shrink-0"
        style={{ color: "var(--umcode-orch-accent)" }}
      />
      {active > 0 ? (
        <span className="inline-flex items-center gap-0.5">
          <BotIcon aria-hidden className="size-3.5 shrink-0 text-icon-muted" />
          {active}
        </span>
      ) : null}
      {holds > 0 ? <span>{holds} holds</span> : null}
      {activeScripts > 0 ? <span>{activeScripts}▶</span> : null}
    </SharedTooltipTrigger>
  );
}
