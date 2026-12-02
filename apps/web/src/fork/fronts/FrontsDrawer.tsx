/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef } from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import { AsyncResult } from "effect/reactivity";
import { useEffect, useState } from "react";

import { Button } from "~/components/ui/button";
import { Sheet, SheetHeader, SheetPopup, SheetTitle } from "~/components/ui/sheet";
import { isEditableFocused } from "~/lib/editableFocus";
import { useOpenPrLink } from "~/lib/openPullRequestLink";
import { usePrimaryEnvironmentId } from "~/state/environments";
import type { ThreadRouteTarget } from "~/threadRoutes";
import type { FrontsMutation } from "./client";
import { frontsAtomFamily, retireFrontAtom, unparkFrontAtom } from "./clientAtoms";
import { frontsLiveAtomFamily } from "./liveAtom";
import type { LiveFronts } from "./liveItems";
import { countOpen, type FrontItem } from "./wire";

const STALE_MESSAGE = "This front changed since you opened it.";

export function ForkFrontsDrawer({
  target,
  hidden,
}: {
  readonly target: ThreadRouteTarget | null;
  readonly hidden: boolean;
}) {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  if (hidden || target?.kind !== "server") return null;
  if (target.threadRef.environmentId !== primaryEnvironmentId) return null;
  return <FrontsWithLive key={threadKey(target.threadRef)} threadRef={target.threadRef} />;
}

function FrontsWithLive({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const live = useAtomValue(frontsLiveAtomFamily(threadKey(threadRef)));
  return <FrontsForThread threadRef={threadRef} live={live} />;
}

export function FrontsForThread({
  threadRef,
  live,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly live: LiveFronts;
}) {
  const fetched = AsyncResult.value(useAtomValue(frontsAtomFamily(threadKey(threadRef))));
  const retire = useAtomSet(retireFrontAtom, { mode: "promiseExit" });
  const unpark = useAtomSet(unparkFrontAtom, { mode: "promiseExit" });
  const openPrLink = useOpenPrLink(threadRef);
  const [open, setOpen] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const data = Option.getOrUndefined(fetched);
  const total =
    data === undefined
      ? 0
      : countOpen(data.items, {
          runningDelegates: live.runningDelegates.length,
          watchedPullRequests: live.watchedPullRequests.length,
        }).total;
  const unsent = data?.undelivered.length ?? 0;
  const available = data !== undefined && (total > 0 || unsent > 0 || open);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- window keydown listener held while the drawer is available
  useEffect(() => {
    if (!available) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.defaultPrevented || event.repeat || event.isComposing || event.keyCode === 229) {
        return;
      }
      if (!(event.metaKey || event.ctrlKey) || !event.shiftKey || event.altKey) return;
      if (event.key.toLowerCase() !== "y") return;
      if (isEditableFocused(event.target)) return;
      if (
        event.target instanceof HTMLElement &&
        event.target.closest("[data-keybinding-capture]")
      ) {
        return;
      }
      event.preventDefault();
      setOpen((current) => !current);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [available]);

  if (data === undefined) return null;
  const { items, undelivered, threadId } = data;

  const settle = async (request: Promise<Exit.Exit<FrontsMutation, never>>) => {
    setBusy(true);
    setMessage(null);
    const exit = await request;
    setBusy(false);
    if (Exit.isFailure(exit)) return setMessage("Could not reach the server.");
    if (exit.value._tag === "Stale") return setMessage(STALE_MESSAGE);
    if (exit.value._tag === "Failed") return setMessage(exit.value.message);
    const notify = exit.value.response.notify;
    if (notify?.state === "pending") setMessage(notify.error ?? "The agent was not told yet.");
  };

  const retireItem = (item: FrontItem) =>
    settle(retire({ threadId, id: item.id, revision: item.revision }));
  const unparkItem = (id: string, revision: number) =>
    settle(unpark({ threadId, id, revision, notifyAgent: true }));

  const stored = (heading: string, state: FrontItem["state"]) => {
    const rows = items.filter((item) => item.state === state);
    if (rows.length === 0) return null;
    return (
      <section className="flex flex-col gap-2" aria-label={heading}>
        <h3 className="font-medium text-sm">{heading}</h3>
        {rows.map((item) => (
          <div key={item.id} className="flex flex-col gap-1 rounded-md border p-2 text-sm">
            <span className="font-medium">{item.title}</span>
            <span className="text-muted-foreground">{item.why}</span>
            <span className="text-muted-foreground">Unpark when: {item.unparkCondition}</span>
            {item.ref === undefined ? null : (
              <span className="text-muted-foreground break-all">{item.ref}</span>
            )}
            <div className="flex gap-2">
              <Button
                size="xs"
                disabled={busy}
                onClick={() => void unparkItem(item.id, item.revision)}
              >
                Unpark & tell agent
              </Button>
              <Button
                size="xs"
                variant="outline"
                disabled={busy}
                onClick={() => void retireItem(item)}
              >
                Retire
              </Button>
            </div>
          </div>
        ))}
      </section>
    );
  };

  return (
    <>
      {available ? (
        <div className="fixed right-0 top-1/2 z-30 -translate-y-1/2">
          <Button variant="outline" size="sm" onClick={() => setOpen(true)}>
            Fronts {total + unsent}
          </Button>
        </div>
      ) : null}
      <Sheet open={open} onOpenChange={setOpen}>
        <SheetPopup>
          <SheetHeader>
            <SheetTitle>Fronts</SheetTitle>
          </SheetHeader>
          <div className="flex min-h-0 flex-col gap-4 overflow-y-auto px-6 pb-6">
            {message === null ? null : (
              <p role="status" className="text-sm">
                {message}
              </p>
            )}
            {stored("Needs owner", "needs_owner")}
            {stored("Parked", "parked")}
            {undelivered.length === 0 ? null : (
              <section className="flex flex-col gap-2" aria-label="Not yet told the agent">
                <h3 className="font-medium text-sm">Not yet told the agent</h3>
                {undelivered.map((note) => (
                  <div key={note.id} className="flex flex-col gap-1 rounded-md border p-2 text-sm">
                    <span className="font-medium">{note.title}</span>
                    {note.error === null ? null : (
                      <span className="text-muted-foreground">{note.error}</span>
                    )}
                    <div>
                      <Button
                        size="xs"
                        disabled={busy}
                        onClick={() => void unparkItem(note.id, note.fromRevision)}
                      >
                        Retry
                      </Button>
                    </div>
                  </div>
                ))}
              </section>
            )}
            {live.runningDelegates.length === 0 ? null : (
              <section className="flex flex-col gap-2" aria-label="Running delegates">
                <h3 className="font-medium text-sm">Running delegates</h3>
                {live.runningDelegates.map((delegate) => {
                  const child =
                    delegate.remoteChild ??
                    (delegate.childThreadId === null
                      ? null
                      : scopeThreadRef(threadRef.environmentId, delegate.childThreadId));
                  return child === null ? (
                    <span key={delegate.id} className="text-sm">
                      {delegate.title} ({delegate.status})
                    </span>
                  ) : (
                    <Link
                      key={delegate.id}
                      className="text-sm underline"
                      to="/$environmentId/$threadId"
                      params={{ environmentId: child.environmentId, threadId: child.threadId }}
                    >
                      {delegate.title} ({delegate.status})
                    </Link>
                  );
                })}
              </section>
            )}
            {live.watchedPullRequests.length === 0 ? null : (
              <section className="flex flex-col gap-2" aria-label="Watched PRs">
                <h3 className="font-medium text-sm">Watched PRs</h3>
                {live.watchedPullRequests.map((link) => (
                  <a
                    key={link.url}
                    className="text-sm underline"
                    href={link.url}
                    onClick={(event) => openPrLink(event, link.url)}
                  >
                    {link.repository}#{link.number} {link.snapshot?.title ?? ""}
                  </a>
                ))}
              </section>
            )}
            {live.linkedIssues.length === 0 ? null : (
              <section className="flex flex-col gap-2" aria-label="Linked issues">
                <h3 className="font-medium text-sm">Linked issues</h3>
                {live.linkedIssues.map((issue) => (
                  <a key={issue.url} className="text-sm underline" href={issue.url}>
                    {issue.displayKey} {issue.title}
                  </a>
                ))}
              </section>
            )}
          </div>
        </SheetPopup>
      </Sheet>
    </>
  );
}
