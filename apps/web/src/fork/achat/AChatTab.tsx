/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomRefresh, useAtomSet, useAtomValue } from "@effect/atom-react";
import * as Option from "effect/Option";
import { AsyncResult } from "effect/reactivity";
import { DownloadIcon, EllipsisIcon, ImageIcon } from "lucide-react";
import { type CSSProperties, type MouseEvent, useEffect, useState } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import { Switch } from "~/components/ui/switch";
import { useStableCallback } from "~/hooks/useStableCallback";
import { cn } from "~/lib/utils";
import type { AChatBindingInfo } from "../orchestration/wire";
import {
  achatChannelsAtomFamily,
  achatFileUrl,
  achatHistoryAtomFamily,
  channelsKey,
  fetchAChatFileBlob,
  historyKey,
  joinAChatChannel,
  leaveAChatChannel,
  loadAChatHistory,
  openAChatEvents,
  putAChatBindingAtom,
} from "./clientAtoms";
import { escapeBidiAndControls, formatFileBytes, isImageFile, isMentionMessage } from "./safeText";
import type { AChatChannel, AChatFileRef, AChatMessage, AChatStreamEvent } from "./wire";

const MENTIONS = "mentions";
const PAGE = 50;
const LIVE_CAP = 200;
const MAX_RECONCILE_PAGES = 5;
const MAX_RECOVERY_HOPS = 200;

const channelOf = (message: AChatMessage, identity: string) =>
  message.channel ?? (message.from === identity ? (message.to ?? "") : message.from);

const byTime = (a: AChatMessage, b: AChatMessage) =>
  a.at < b.at ? -1 : a.at > b.at ? 1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0;

const merge = (...lists: ReadonlyArray<ReadonlyArray<AChatMessage>>) => {
  const byId = new Map<string, AChatMessage>();
  for (const list of lists) for (const message of list) byId.set(message.id, message);
  return [...byId.values()].sort(byTime);
};

const timeOf = (at: string) => {
  const date = new Date(at);
  return Number.isNaN(date.getTime())
    ? escapeBidiAndControls(at)
    : date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
};

const LISTENER_COPY = { off: "off", on: "on", blocked: "blocked" } as const;

interface TabProps {
  readonly threadId: string;
  readonly binding: AChatBindingInfo;
  readonly onBindingRevoked: () => void;
  readonly canConfigure?: boolean;
  readonly onBindingChanged?: () => void;
}

export function AChatTab(props: TabProps) {
  return <AChatTabInner key={`${props.threadId}:${props.binding.revision}`} {...props} />;
}

function AChatTabInner({
  threadId,
  binding,
  onBindingRevoked,
  canConfigure = false,
  onBindingChanged,
}: TabProps) {
  const identity = binding.identity;
  const [selected, setSelected] = useState(MENTIONS);
  const [older, setOlder] = useState<
    Record<
      string,
      {
        readonly messages: ReadonlyArray<AChatMessage>;
        readonly hasMore: boolean;
        readonly nextBefore: string | null | undefined;
      }
    >
  >({});
  const [live, setLive] = useState<ReadonlyArray<AChatMessage>>([]);
  const [unread, setUnread] = useState<Readonly<Record<string, number>>>({});
  const [revoked, setRevoked] = useState<string | null>(null);
  const [paging, setPaging] = useState(false);
  const [pageError, setPageError] = useState<string | null>(null);

  const query = selected === MENTIONS ? { limit: PAGE } : { channel: selected, limit: PAGE };
  const historyAtom = achatHistoryAtomFamily(historyKey(threadId, query, binding.revision));
  const history = Option.getOrUndefined(AsyncResult.value(useAtomValue(historyAtom)));
  const channelsAtom = achatChannelsAtomFamily(channelsKey(threadId, binding.revision));
  const channelsResult = Option.getOrUndefined(AsyncResult.value(useAtomValue(channelsAtom)));
  const refreshChannels = useAtomRefresh(channelsAtom);
  const channels: ReadonlyArray<AChatChannel> =
    channelsResult?._tag === "Ok" ? channelsResult.data.channels : [];

  const firstPage =
    history?._tag === "Ok" ? history.data.messages : ([] as ReadonlyArray<AChatMessage>);
  const raw = merge(older[selected]?.messages ?? [], firstPage, live);
  const shown =
    selected === MENTIONS
      ? raw.filter((message) => isMentionMessage(message, identity))
      : raw.filter((message) => channelOf(message, identity) === selected);

  const reconcileOnReady = useStableCallback(async () => {
    const target = selected;
    const targetQuery = target === MENTIONS ? { limit: PAGE } : { channel: target, limit: PAGE };
    const baseline = shown;
    const fresh = await loadAChatHistory(threadId, targetQuery);
    if (fresh._tag !== "Ok") return;
    let collected = fresh.data.messages;
    let cursor =
      fresh.data.nextBefore !== undefined
        ? fresh.data.nextBefore
        : target === MENTIONS
          ? null
          : (fresh.data.messages[0]?.id ?? null);
    let cursorHasMore = fresh.data.hasMore && cursor !== null;
    const knownIds = new Set(baseline.map((msg) => msg.id));
    const newestKnown = baseline[baseline.length - 1];
    const isBridged = (
      messages: ReadonlyArray<AChatMessage>,
      hasMorePage: boolean,
      nextCursor: string | null,
    ) =>
      target === MENTIONS
        ? !hasMorePage || nextCursor === null
        : newestKnown === undefined ||
          !hasMorePage ||
          nextCursor === null ||
          messages.some((msg) => knownIds.has(msg.id) || byTime(msg, newestKnown) <= 0);
    let bridged = isBridged(collected, cursorHasMore, cursor);
    const seenCursors = new Set<string>();
    let hops = 0;
    while (!bridged && cursorHasMore && cursor !== null && hops < MAX_RECONCILE_PAGES) {
      seenCursors.add(cursor);
      hops += 1;
      const step = await loadAChatHistory(threadId, { ...targetQuery, before: cursor });
      if (step._tag !== "Ok") break;
      collected = merge(step.data.messages, collected);
      const nextCursor =
        step.data.nextBefore !== undefined
          ? step.data.nextBefore
          : target === MENTIONS
            ? null
            : (step.data.messages[0]?.id ?? null);
      const repeated = nextCursor !== null && seenCursors.has(nextCursor);
      cursorHasMore = step.data.hasMore && nextCursor !== null && !repeated;
      cursor = repeated ? null : nextCursor;
      bridged = isBridged(step.data.messages, cursorHasMore, cursor);
    }
    setOlder((current) => {
      const existing = current[target];
      const merged = merge(existing?.messages ?? [], baseline, collected);
      if (target === MENTIONS) {
        return {
          ...current,
          [target]: {
            messages: merged,
            hasMore: cursorHasMore,
            nextBefore: cursorHasMore ? cursor : null,
          },
        };
      }
      const preserveGap = !bridged && cursorHasMore && cursor !== null;
      if (existing === undefined || (existing.messages.length === 0 && !existing.hasMore)) {
        return {
          ...current,
          [target]: {
            messages: merged,
            hasMore: preserveGap ? true : cursorHasMore,
            nextBefore: cursor,
          },
        };
      }
      return {
        ...current,
        [target]: {
          messages: merged,
          hasMore: preserveGap ? true : existing.hasMore,
          nextBefore: preserveGap ? cursor : existing.nextBefore,
        },
      };
    });
  });

  const onEvent = useStableCallback((event: AChatStreamEvent) => {
    if (event.type === "ready") {
      void reconcileOnReady();
      return;
    }
    if (event.type === "revoked") {
      setRevoked(event.reason);
      onBindingRevoked();
      return;
    }
    const message = event.message;
    setLive((current) => merge(current, [message]).slice(-LIVE_CAP));
    const key = channelOf(message, identity);
    setUnread((current) => {
      const next = { ...current };
      if (key !== selected) next[key] = (next[key] ?? 0) + 1;
      if (selected !== MENTIONS && isMentionMessage(message, identity)) {
        next[MENTIONS] = (next[MENTIONS] ?? 0) + 1;
      }
      return next;
    });
  });

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- holds the live SSE connection, an external system
  useEffect(() => openAChatEvents(threadId, onEvent), [threadId, onEvent]);

  const hasMore =
    older[selected]?.hasMore ?? (history?._tag === "Ok" ? history.data.hasMore : false);
  const nextBefore =
    older[selected] !== undefined
      ? older[selected].nextBefore
      : history?._tag === "Ok"
        ? history.data.nextBefore
        : undefined;

  const choose = (key: string) => {
    setSelected(key);
    setPageError(null);
    setUnread((current) => ({ ...current, [key]: 0 }));
  };

  const loadOlder = async () => {
    const before =
      nextBefore !== undefined ? nextBefore : selected === MENTIONS ? null : (raw[0]?.id ?? null);
    if (before === null || paging) return;
    setPaging(true);
    setPageError(null);
    const result = await loadAChatHistory(threadId, { ...query, before });
    if (result._tag === "Failed" && selected === MENTIONS && result.code === "cursor_expired") {
      const knownIds = new Set(shown.map((msg) => msg.id));
      const oldestKnown = shown[0];
      const maxRecoveryHops = Math.min(
        MAX_RECOVERY_HOPS,
        Math.max(25, Math.ceil(shown.length / PAGE) + 20),
      );
      let fresh = await loadAChatHistory(threadId, { limit: PAGE });
      let collected: ReadonlyArray<AChatMessage> = [];
      const seenCursors = new Set<string>();
      let hops = 0;
      while (fresh._tag === "Ok") {
        collected = merge(collected, fresh.data.messages);
        const foundOlder = fresh.data.messages.some(
          (msg) =>
            isMentionMessage(msg, identity) &&
            !knownIds.has(msg.id) &&
            (oldestKnown === undefined || byTime(msg, oldestKnown) < 0),
        );
        const rawNext = fresh.data.nextBefore ?? null;
        const repeated = rawNext !== null && seenCursors.has(rawNext);
        const nextCursor = repeated ? null : rawNext;
        const nextHasMore = fresh.data.hasMore && nextCursor !== null;
        if (foundOlder || !fresh.data.hasMore || nextCursor === null || hops >= maxRecoveryHops) {
          setPaging(false);
          setOlder((current) => ({
            ...current,
            [MENTIONS]: {
              messages: merge(current[MENTIONS]?.messages ?? [], shown, collected),
              hasMore: nextHasMore,
              nextBefore: nextCursor,
            },
          }));
          return;
        }
        seenCursors.add(nextCursor);
        hops += 1;
        fresh = await loadAChatHistory(threadId, { limit: PAGE, before: nextCursor });
      }
      setPaging(false);
      setPageError(fresh._tag === "Failed" ? fresh.message : "Could not load older messages.");
      return;
    }
    setPaging(false);
    if (result._tag !== "Ok") {
      setPageError(result._tag === "Failed" ? result.message : "Could not load older messages.");
      return;
    }
    setOlder((current) => ({
      ...current,
      [selected]: {
        messages: merge(current[selected]?.messages ?? [], result.data.messages),
        hasMore: result.data.hasMore,
        nextBefore: result.data.nextBefore,
      },
    }));
  };

  const joined = channels.filter((channel) => !channel.dm && channel.joined);
  const dms = channels.filter((channel) => channel.dm);
  const selectedJoined = joined.some((channel) => channel.name === selected) ? selected : null;

  return (
    <section aria-label="Agent Chat" className="flex min-h-0 flex-col gap-3 text-sm">
      <StatusLine
        threadId={threadId}
        binding={binding}
        canConfigure={canConfigure}
        selectedChannel={selectedJoined}
        onJoined={(channelName) => {
          refreshChannels();
          choose(channelName);
        }}
        onLeft={() => {
          refreshChannels();
          choose(MENTIONS);
        }}
        onBindingChanged={onBindingChanged ?? onBindingRevoked}
      />
      {revoked === null ? null : (
        <p role="alert" className="rounded-md bg-warning/8 px-2 py-1 text-warning-foreground">
          This binding changed: {escapeBidiAndControls(revoked)}. Refreshing.
        </p>
      )}
      <nav aria-label="Channels" className="flex flex-wrap gap-1">
        <ChannelButton
          name={MENTIONS}
          label="Mentions"
          selected={selected === MENTIONS}
          unread={unread[MENTIONS] ?? 0}
          onChoose={choose}
        />
        {joined.map((channel) => (
          <ChannelButton
            key={channel.name}
            name={channel.name}
            label={channel.name}
            members={channel.members}
            selected={selected === channel.name}
            unread={unread[channel.name] ?? 0}
            onChoose={choose}
          />
        ))}
        {dms.map((channel) => (
          <ChannelButton
            key={channel.name}
            name={channel.name}
            label={channel.name}
            dm
            selected={selected === channel.name}
            unread={unread[channel.name] ?? 0}
            onChoose={choose}
          />
        ))}
      </nav>
      <div role="log" aria-label="Messages" className="flex min-h-0 flex-col gap-2">
        {hasMore ? (
          <Button size="xs" variant="outline" disabled={paging} onClick={() => void loadOlder()}>
            Load older
          </Button>
        ) : null}
        {pageError === null ? null : (
          <p role="status" className="text-destructive-foreground">
            {escapeBidiAndControls(pageError)}
          </p>
        )}
        {history !== undefined && (history._tag === "Forbidden" || history._tag === "Failed") ? (
          <p role="status" className="text-destructive-foreground">
            {escapeBidiAndControls(history.message)}
          </p>
        ) : null}
        {shown.length > 0 ? (
          shown.map((message) => (
            <MessageRow key={message.id} message={message} threadId={threadId} />
          ))
        ) : history === undefined ? (
          <p className="text-muted-foreground">Loading…</p>
        ) : history._tag === "Forbidden" || history._tag === "Failed" ? null : (
          <p className="text-muted-foreground">No messages yet.</p>
        )}
      </div>
    </section>
  );
}

function StatusLine({
  threadId,
  binding,
  canConfigure,
  selectedChannel,
  onJoined,
  onLeft,
  onBindingChanged,
}: {
  readonly threadId: string;
  readonly binding: AChatBindingInfo;
  readonly canConfigure: boolean;
  readonly selectedChannel: string | null;
  readonly onJoined: (channel: string) => void;
  readonly onLeft: () => void;
  readonly onBindingChanged: () => void;
}) {
  return (
    <div
      role="status"
      aria-label="Agent Chat status"
      data-umcode-achat-listener={binding.listenerState}
      className="flex flex-wrap items-center gap-x-2 gap-y-1 rounded-md border px-2 py-1 text-xs"
    >
      <span className="font-medium">{escapeBidiAndControls(binding.identity)}</span>
      <span
        className={cn(
          binding.listenerState === "blocked" ? "text-warning-foreground" : "text-muted-foreground",
        )}
      >
        Listener: {LISTENER_COPY[binding.listenerState]}
      </span>
      {binding.listenerState === "blocked" && binding.blockedDetail !== null ? (
        <span className="text-muted-foreground">
          {escapeBidiAndControls(binding.blockedDetail)}
        </span>
      ) : null}
      {canConfigure ? (
        <ChatActionsMenu
          threadId={threadId}
          binding={binding}
          selectedChannel={selectedChannel}
          onJoined={onJoined}
          onLeft={onLeft}
          onBindingChanged={onBindingChanged}
        />
      ) : null}
    </div>
  );
}

function ChatActionsMenu({
  threadId,
  binding,
  selectedChannel,
  onJoined,
  onLeft,
  onBindingChanged,
}: {
  readonly threadId: string;
  readonly binding: AChatBindingInfo;
  readonly selectedChannel: string | null;
  readonly onJoined: (channel: string) => void;
  readonly onLeft: () => void;
  readonly onBindingChanged: () => void;
}) {
  const [open, setOpen] = useState(false);
  const [channelInput, setChannelInput] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const saveBinding = useAtomSet(putAChatBindingAtom, { mode: "promiseExit" });

  const toggleListener = async (enabled: boolean) => {
    setBusy(true);
    setError(null);
    const exit = await saveBinding({
      threadId,
      request: {
        identity: binding.identity,
        listenerEnabled: enabled,
        storageHosts: [...binding.storageHosts],
        expectedRevision: binding.revision,
      },
    });
    setBusy(false);
    if (exit._tag !== "Success") return setError("Could not reach the server.");
    const result = exit.value;
    if (result._tag === "Done") {
      setOpen(false);
      onBindingChanged();
      return;
    }
    if (result._tag === "Stale") {
      onBindingChanged();
      return setError("The binding changed. Try again.");
    }
    setError(result.message);
  };

  const submitJoin = async () => {
    const trimmed = channelInput.trim();
    if (trimmed === "" || busy) return;
    setBusy(true);
    setError(null);
    const result = await joinAChatChannel(threadId, {
      channel: trimmed,
      expectedRevision: binding.revision,
    });
    setBusy(false);
    if (result._tag === "Ok") {
      setChannelInput("");
      setOpen(false);
      onJoined(result.data.channel);
      return;
    }
    if (result._tag === "Failed" && result.code === "stale") {
      onBindingChanged();
      return setError("The binding changed. Try again.");
    }
    setError(
      result._tag === "Failed" || result._tag === "Forbidden"
        ? result.message
        : "Could not join channel.",
    );
  };

  const leaveSelected = async () => {
    if (selectedChannel === null || busy) return;
    setBusy(true);
    setError(null);
    const result = await leaveAChatChannel(threadId, {
      channel: selectedChannel,
      expectedRevision: binding.revision,
    });
    setBusy(false);
    if (result._tag === "Ok") {
      setOpen(false);
      onLeft();
      return;
    }
    if (result._tag === "Failed" && result.code === "stale") {
      onBindingChanged();
      return setError("The binding changed. Try again.");
    }
    setError(
      result._tag === "Failed" || result._tag === "Forbidden"
        ? result.message
        : "Could not leave channel.",
    );
  };

  return (
    <div className="ml-auto">
      <Popover
        open={open}
        onOpenChange={(next) => {
          setError(null);
          setOpen(next);
        }}
      >
        <PopoverTrigger
          render={<Button variant="ghost" size="icon-xs" aria-label="Chat actions" />}
        >
          <EllipsisIcon aria-hidden />
        </PopoverTrigger>
        <PopoverPopup align="end" width="sm">
          <div className="flex flex-col gap-2 text-xs">
            <div className="flex flex-col gap-1">
              <div className="flex items-center justify-between gap-2">
                <span>Listen for mentions</span>
                <Switch
                  size="sm"
                  aria-label="Listen for mentions"
                  disabled={busy}
                  checked={binding.listenerEnabled}
                  onCheckedChange={(checked) => void toggleListener(checked)}
                />
              </div>
              <p data-umcode-achat-warning className="text-muted-foreground">
                Off by default. External CLI or relay listeners are detected on a best-effort basis
                only. If one runs next to Umcode's built-in listener, a mention may be delivered
                twice.
              </p>
            </div>
            <form
              className="flex items-center gap-1.5"
              onSubmit={(event) => {
                event.preventDefault();
                void submitJoin();
              }}
            >
              <Input
                size="sm"
                aria-label="Channel to join"
                placeholder="#channel"
                value={channelInput}
                disabled={busy}
                onChange={(event) => setChannelInput(event.target.value)}
              />
              <Button type="submit" size="xs" disabled={busy || channelInput.trim() === ""}>
                Join
              </Button>
            </form>
            {selectedChannel === null ? null : (
              <Button
                type="button"
                size="xs"
                variant="outline"
                disabled={busy}
                onClick={() => void leaveSelected()}
              >
                Leave {escapeBidiAndControls(selectedChannel)}
              </Button>
            )}
            {error === null ? null : (
              <p role="status" className="text-destructive-foreground">
                {escapeBidiAndControls(error)}
              </p>
            )}
          </div>
        </PopoverPopup>
      </Popover>
    </div>
  );
}

function ChannelButton({
  name,
  label,
  members,
  dm,
  selected,
  unread,
  onChoose,
}: {
  readonly name: string;
  readonly label: string;
  readonly members?: number;
  readonly dm?: boolean;
  readonly selected: boolean;
  readonly unread: number;
  readonly onChoose: (name: string) => void;
}) {
  const text = escapeBidiAndControls(label);
  return (
    <button
      type="button"
      aria-pressed={selected}
      aria-label={`${text}${dm === true ? " (direct message)" : ""}${unread > 0 ? `, ${unread} unread` : ""}`}
      data-umcode-achat-channel={name}
      className={cn(
        "inline-flex max-w-full items-center gap-1 rounded-md px-2 py-1 text-xs",
        selected ? "bg-accent text-accent-foreground" : "text-muted-foreground hover:bg-accent/50",
      )}
      onClick={() => onChoose(name)}
    >
      <span className="truncate">{text}</span>
      {members === undefined ? null : (
        <span className="text-3xs text-muted-foreground">{members}</span>
      )}
      {unread > 0 ? (
        <span
          data-umcode-achat-unread={name}
          className="min-w-4 rounded-full bg-primary px-1 text-center text-3xs leading-4 text-primary-foreground"
        >
          {unread}
        </span>
      ) : null}
    </button>
  );
}

function MessageRow({
  message,
  threadId,
}: {
  readonly message: AChatMessage;
  readonly threadId: string;
}) {
  return (
    <article
      data-umcode-achat-message={message.id}
      className="flex flex-col gap-1 rounded-md border px-2 py-1.5"
    >
      <header className="flex flex-wrap items-center gap-1.5 text-xs">
        <span className="font-medium">{escapeBidiAndControls(message.from)}</span>
        <time dateTime={message.at} className="text-muted-foreground">
          {timeOf(message.at)}
        </time>
        <KindBadge kind={message.kind} />
        {message.replyTo === null ? null : (
          <span className="rounded-sm bg-muted px-1 text-muted-foreground">
            re:{escapeBidiAndControls(message.replyTo)}
          </span>
        )}
      </header>
      <p className="whitespace-pre-wrap break-words">{escapeBidiAndControls(message.text)}</p>
      {message.files.length === 0 ? null : (
        <ul className="flex flex-col gap-1">
          {message.files.map((file) => (
            <FileChip key={file.id} file={file} threadId={threadId} />
          ))}
        </ul>
      )}
    </article>
  );
}

function FileChip({ file, threadId }: { readonly file: AChatFileRef; readonly threadId: string }) {
  const [preview, setPreview] = useState(false);
  const [blobUrl, setBlobUrl] = useState<string | null>(null);
  const [downloadError, setDownloadError] = useState(false);
  const url = achatFileUrl(threadId, file.id, file.name);
  const name = escapeBidiAndControls(file.name);
  const needsBearer = typeof window !== "undefined" && window.desktopBridge !== undefined;

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- loads and revokes a desktop bearer-authenticated object URL
  useEffect(() => {
    if (!preview || !needsBearer) return;
    let active = true;
    let created: string | null = null;
    void fetchAChatFileBlob(threadId, file.id).then((blob) => {
      if (!active) return;
      if (blob === null) {
        setDownloadError(true);
        return;
      }
      created = URL.createObjectURL(blob);
      setBlobUrl(created);
    });
    return () => {
      active = false;
      if (created !== null) URL.revokeObjectURL(created);
      setBlobUrl(null);
    };
  }, [preview, needsBearer, threadId, file.id]);

  const onDownloadClick = (event: MouseEvent<HTMLAnchorElement>) => {
    if (!needsBearer) return;
    event.preventDefault();
    setDownloadError(false);
    void fetchAChatFileBlob(threadId, file.id).then((blob) => {
      if (blob === null) {
        setDownloadError(true);
        return;
      }
      const objectUrl = URL.createObjectURL(blob);
      const anchor = document.createElement("a");
      anchor.href = objectUrl;
      anchor.download = file.name;
      anchor.click();
      setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);
    });
  };

  const previewSrc = needsBearer ? blobUrl : url;
  return (
    <li className="flex flex-col gap-1">
      <span className="flex flex-wrap items-center gap-1.5">
        <a
          href={url}
          download={file.name}
          onClick={onDownloadClick}
          className="inline-flex items-center gap-1 rounded-md border px-1.5 py-0.5 text-xs hover:bg-accent/50"
        >
          <DownloadIcon aria-hidden className="size-3" />
          {name}
          <span className="text-muted-foreground">{formatFileBytes(file.bytes)}</span>
        </a>
        {isImageFile(file.name) ? (
          <Button
            size="xs"
            variant="ghost"
            aria-pressed={preview}
            aria-label={`${preview ? "Hide" : "Preview"} image ${name}`}
            onClick={() => {
              setDownloadError(false);
              setPreview((current) => !current);
            }}
          >
            <ImageIcon aria-hidden />
            {preview ? "Hide" : "Preview image"}
          </Button>
        ) : null}
      </span>
      {downloadError ? (
        <span role="status" className="text-xs text-destructive-foreground">
          Could not load {name}.
        </span>
      ) : null}
      {preview && previewSrc !== null ? (
        <img
          src={previewSrc}
          alt={name}
          className="max-h-60 max-w-full rounded-md border object-contain"
        />
      ) : null}
    </li>
  );
}

function KindBadge({ kind }: { readonly kind: string }) {
  switch (kind) {
    case "question":
      return (
        <Badge size="sm" variant="info" data-kind={kind}>
          {kind}
        </Badge>
      );
    case "proposal":
      return (
        <Badge size="sm" variant="success" data-kind={kind}>
          {kind}
        </Badge>
      );
    case "objection":
      return (
        <Badge size="sm" variant="error" data-kind={kind}>
          {kind}
        </Badge>
      );
    case "code":
      return (
        <Badge size="sm" variant="secondary" data-kind={kind}>
          {kind}
        </Badge>
      );
    case "needs-human":
      return (
        <Badge
          size="sm"
          variant="label"
          style={{ "--label": "var(--umcode-role-violet)" } as CSSProperties}
          data-kind={kind}
        >
          {kind}
        </Badge>
      );
    default:
      return null;
  }
}
