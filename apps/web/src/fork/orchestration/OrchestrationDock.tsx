/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomRefresh, useAtomSet, useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import {
  AuthOrchestrationOperateScope,
  AuthRelayConfigureScope,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { AsyncResult } from "effect/reactivity";
import {
  EllipsisIcon,
  GaugeIcon,
  ListTodoIcon,
  type LucideIcon,
  MessagesSquareIcon,
  NetworkIcon,
  WaypointsIcon,
  WorkflowIcon,
} from "lucide-react";
import { type CSSProperties, useEffect, useState } from "react";

import { RightPanelResizeHandle } from "~/components/preview/RightPanelResizeHandle";
import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import { Sheet, SheetHeader, SheetPopup, SheetTitle } from "~/components/ui/sheet";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { useSidebarMobile } from "~/components/ui/sidebar";
import { Switch } from "~/components/ui/switch";
import { isEditableFocused } from "~/lib/editableFocus";
import { observeResize } from "~/lib/observeResize";
import { cn } from "~/lib/utils";
import { RESIZABLE_WIDTH_PROPERTY, useResizableWidth } from "~/hooks/useResizableWidth";
import { getLocalStorageItem, setLocalStorageItem, useLocalStorage } from "~/hooks/useLocalStorage";
import { useStableCallback } from "~/hooks/useStableCallback";
import {
  rightPanelHostRef,
  selectThreadRightPanelState,
  useRightPanelStore,
} from "~/rightPanelStore";
import { useEnvironmentScope } from "~/state/session";
import { useQuietThreadShell } from "~/state/entities";
import { AChatTab } from "../achat/AChatTab";
import { BindingDialog } from "../achat/BindingDialog";
import { FrontsList, useFrontsBadgeCount } from "../fronts/FrontsDrawer";
import { frontsLiveAtomFamily } from "../fronts/liveAtom";
import { ScriptRunsList, useScriptRunsSummary } from "../workflows/ScriptRunsPanel";
import { UsageTab } from "./UsageTab";
import { opsAtomFamily, rootEntryAtomFamily, setModeAtom } from "./clientAtoms";
import {
  chooseDockLayout,
  DOCK_DEFAULT_WIDTH,
  DOCK_MAX_WIDTH,
  DOCK_MIN_WIDTH,
  dockMaxWidth,
  PREVIEW_PANEL_DEFAULT_WIDTH,
  PREVIEW_PANEL_WIDTH_STORAGE_KEY,
} from "./layout";
import { OrchestrationAccent } from "./OrchestrationAccent";
import { planBadgeCount, todosBadgeCount } from "./holds";
import { PlanTab } from "./PlanTab";
import { SideChatFronts } from "./SideChatFronts";
import { buildForest, type TreeFocus, TREE_FOCUSES } from "./tree";
import { TodosHoldsTab } from "./TodosHoldsTab";
import { TreeTab } from "./TreeTab";
import type { Mode } from "./wire";

export type DockTab = "tree" | "todos" | "plan" | "scripts" | "usage" | "chat";

const TABS: ReadonlyArray<{
  readonly id: DockTab;
  readonly label: string;
  readonly Icon: LucideIcon;
}> = [
  { id: "tree", label: "Tree", Icon: NetworkIcon },
  { id: "todos", label: "Todos", Icon: ListTodoIcon },
  { id: "plan", label: "Plan", Icon: WaypointsIcon },
  { id: "scripts", label: "Scripts", Icon: WorkflowIcon },
  { id: "usage", label: "Usage", Icon: GaugeIcon },
  { id: "chat", label: "Chat", Icon: MessagesSquareIcon },
];

const TAB_STORAGE_KEY = "umcode:orch:tab";
const FOCUS_STORAGE_KEY = "umcode:orch:tree-focus";
const WIDTH_STORAGE_KEY = "umcode:orch:dock-width";
const NARROW_LABELS_BELOW = 340;

const TabSchema = Schema.Literals(["tree", "todos", "plan", "scripts", "usage", "chat"]);
const FocusSchema = Schema.Literals(TREE_FOCUSES);

function readStored<A>(key: string, schema: Schema.Codec<A, unknown>, fallback: A): A {
  try {
    return getLocalStorageItem(key, schema) ?? fallback;
  } catch {
    return fallback;
  }
}

function writeStored<A>(key: string, schema: Schema.Codec<A, unknown>, value: A) {
  try {
    setLocalStorageItem(key, value, schema);
  } catch {
    // Storage may be blocked; the choice then lasts for the session only.
  }
}

interface DockProps {
  readonly variant: "root" | "member";
  /** The thread the route shows. */
  readonly shown: ScopedThreadRef;
  /** The coordinator whose tree this dock belongs to. */
  readonly root: ScopedThreadRef;
}

export function OrchestrationDock({ variant, shown, root }: DockProps) {
  const { isMobile } = useSidebarMobile();
  const [tab, setTabState] = useState<DockTab>(() =>
    readStored(TAB_STORAGE_KEY, TabSchema, "tree"),
  );
  const [focus, setFocusState] = useState<TreeFocus>(() =>
    readStored(FOCUS_STORAGE_KEY, FocusSchema, "root"),
  );
  const [collapsed, setCollapsed] = useState<ReadonlySet<string>>(() => new Set());
  const [sheetOpen, setSheetOpen] = useState(false);
  const [available, setAvailable] = useState<number | null>(null);

  const panelHost = rightPanelHostRef(shown);
  const rightPanel = useRightPanelStore((state) =>
    selectThreadRightPanelState(state.byThreadKey, panelHost),
  );
  const [rightPanelWidth] = useLocalStorage(
    PREVIEW_PANEL_WIDTH_STORAGE_KEY,
    PREVIEW_PANEL_DEFAULT_WIDTH,
    Schema.Finite,
  );

  const room = {
    available: available ?? Number.POSITIVE_INFINITY,
    rightPanelOpen: rightPanel.isOpen,
    rightPanelWidth,
    rightPanelMaximized: rightPanel.maximized === true,
    mobile: isMobile,
  };
  const { width: preferredWidth, handlers } = useResizableWidth({
    storageKey: WIDTH_STORAGE_KEY,
    defaultWidth: DOCK_DEFAULT_WIDTH,
    minWidth: DOCK_MIN_WIDTH,
    maxWidth: Math.min(DOCK_MAX_WIDTH, dockMaxWidth(room)),
    edge: "left",
  });
  const layout = chooseDockLayout({ ...room, preferredWidth });
  if (layout.layout === "inline" && sheetOpen) setSheetOpen(false);

  const observeRow = useStableCallback((host: HTMLElement | null) => {
    const wrapper = host?.closest<HTMLElement>('[data-slot="sidebar-wrapper"]');
    if (host === null || !wrapper) return undefined;
    const gap = wrapper.querySelector<HTMLElement>('[data-slot="sidebar-gap"]');
    const measure = () => setAvailable(wrapper.clientWidth - (gap?.clientWidth ?? 0));
    measure();
    return observeResize(gap ? [wrapper, gap] : wrapper, measure);
  });

  const selectTab = (next: DockTab) => {
    setTabState(next);
    writeStored(TAB_STORAGE_KEY, TabSchema, next);
  };
  const setFocus = (next: TreeFocus) => {
    setFocusState(next);
    writeStored(FOCUS_STORAGE_KEY, FocusSchema, next);
  };
  const toggleCollapsed = (threadId: string) =>
    setCollapsed((current) => {
      const next = new Set(current);
      if (!next.delete(threadId)) next.add(threadId);
      return next;
    });

  const showTodos = useStableCallback(() => {
    selectTab("todos");
    if (layout.layout === "rail") setSheetOpen(true);
  });

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- window keydown listener held while the dock is mounted
  useEffect(() => {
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
      showTodos();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [showTodos]);

  const live = useAtomValue(frontsLiveAtomFamily(threadKey(shown)));
  const todoCount = useFrontsBadgeCount(shown, live);
  const scripts = useScriptRunsSummary(shown);
  const opsValue = Option.getOrUndefined(
    AsyncResult.value(useAtomValue(opsAtomFamily(threadKey(shown)))),
  );
  const ops = opsValue?._tag === "Ok" ? opsValue.data : undefined;
  const cooldownCount = ops?.roles?.cooldowns.length ?? 0;
  const flagged =
    (ops?.flags?.length ?? 0) > 0 || (ops?.tree.some((node) => node.flags.length > 0) ?? false);
  const counts: Record<DockTab, number> = {
    tree: 0,
    todos:
      ops?.todos === undefined
        ? todoCount
        : todosBadgeCount(ops.todos, ops.flags ?? [], shown.threadId),
    plan: planBadgeCount(ops?.holds),
    scripts: scripts.running,
    usage: cooldownCount,
    chat: 0,
  };
  const tabs = ops?.achat == null ? TABS.filter((entry) => entry.id !== "chat") : TABS;
  const activeTab = tabs.some((entry) => entry.id === tab) ? tab : "tree";

  const panel = (inSheet: boolean) => (
    <DockPanel
      variant={variant}
      shown={shown}
      root={root}
      tab={activeTab}
      tabs={tabs}
      counts={counts}
      flagged={flagged}
      onTab={selectTab}
      focus={focus}
      onFocus={setFocus}
      collapsed={collapsed}
      onToggle={toggleCollapsed}
      live={live}
      scripts={scripts}
      narrow={layout.layout === "inline" && layout.width < NARROW_LABELS_BELOW}
      onNavigate={inSheet ? () => setSheetOpen(false) : undefined}
    />
  );

  const inline = layout.layout === "inline";
  const style = inline
    ? ({
        [RESIZABLE_WIDTH_PROPERTY]: `${layout.width}px`,
        flex: `0 0 var(${RESIZABLE_WIDTH_PROPERTY})`,
        width: `var(${RESIZABLE_WIDTH_PROPERTY})`,
        minWidth: `var(${RESIZABLE_WIDTH_PROPERTY})`,
      } as CSSProperties)
    : ({
        flex: `0 0 ${layout.width}px`,
        width: layout.width,
        minWidth: layout.width,
      } as CSSProperties);

  return (
    <>
      <OrchestrationAccent />
      <aside
        ref={observeRow}
        aria-label="Orchestration"
        data-umcode-orch-dock={variant}
        data-umcode-orch-dock-layout={layout.layout}
        className={cn(
          "relative flex h-svh min-h-0 flex-col overflow-hidden border-s bg-card text-card-foreground md:h-dvh",
          "md:peer-data-[variant=inset]:my-2 md:peer-data-[variant=inset]:me-2 md:peer-data-[variant=inset]:h-[calc(100dvh-1rem)] md:peer-data-[variant=inset]:rounded-xl md:peer-data-[variant=inset]:border",
        )}
        style={style}
      >
        {inline ? (
          <>
            <RightPanelResizeHandle handlers={handlers} label="Resize orchestration dock" />
            {panel(false)}
          </>
        ) : (
          <nav aria-label="Orchestration tabs" className="flex flex-col items-center gap-1 py-2">
            {tabs.map((entry) => (
              <TabButton
                key={entry.id}
                entry={entry}
                count={counts[entry.id]}
                alert={entry.id === "tree" && flagged}
                selected={false}
                iconOnly
                asTab={false}
                onSelect={() => {
                  selectTab(entry.id);
                  setSheetOpen(true);
                }}
              />
            ))}
          </nav>
        )}
      </aside>
      {inline ? null : (
        <Sheet open={sheetOpen} onOpenChange={setSheetOpen}>
          <SheetPopup>
            <SheetHeader>
              <SheetTitle>Orchestration</SheetTitle>
            </SheetHeader>
            <div className="flex min-h-0 flex-1 flex-col">{panel(true)}</div>
          </SheetPopup>
        </Sheet>
      )}
    </>
  );
}

function TabButton({
  entry,
  count,
  alert,
  selected,
  iconOnly,
  asTab,
  onSelect,
}: {
  readonly entry: (typeof TABS)[number];
  readonly count: number;
  /** An open watchdog flag; a dot, since a count would double the badge's meaning. */
  readonly alert: boolean;
  readonly selected: boolean;
  readonly iconOnly: boolean;
  readonly asTab: boolean;
  readonly onSelect: () => void;
}) {
  const { Icon } = entry;
  const className = cn(
    "relative inline-flex items-center justify-center gap-1.5 rounded-md text-xs",
    iconOnly ? "size-8" : "h-7 flex-1 px-2",
    selected ? "bg-accent text-accent-foreground" : "text-muted-foreground hover:bg-accent/50",
  );
  const content = (
    <>
      <Icon aria-hidden className="size-3.5 shrink-0" />
      {iconOnly ? null : <span>{entry.label}</span>}
      {alert ? (
        <span
          data-umcode-tab-flag={entry.id}
          aria-hidden
          className="absolute -bottom-0.5 -right-0.5 size-2 rounded-full bg-warning"
        />
      ) : null}
      {count > 0 ? (
        <span
          data-umcode-tab-badge={entry.id}
          className="absolute -top-1 -right-1 min-w-4 rounded-full bg-primary px-1 text-center text-3xs leading-4 text-primary-foreground"
        >
          {count}
        </span>
      ) : null}
    </>
  );
  const props = {
    type: "button" as const,
    ...(asTab ? { role: "tab", "aria-selected": selected } : {}),
    "aria-label": `${count > 0 ? `${entry.label} ${count}` : entry.label}${alert ? ", flagged" : ""}`,
    className,
    onClick: onSelect,
  };
  return iconOnly ? (
    <SharedTooltipTrigger render={<button {...props} />} side="left" label={entry.label}>
      {content}
    </SharedTooltipTrigger>
  ) : (
    <button {...props}>{content}</button>
  );
}

function DockPanel({
  variant,
  shown,
  root,
  tab,
  tabs,
  counts,
  flagged,
  onTab,
  focus,
  onFocus,
  collapsed,
  onToggle,
  live,
  scripts,
  narrow,
  onNavigate,
}: {
  readonly variant: DockProps["variant"];
  readonly shown: ScopedThreadRef;
  readonly root: ScopedThreadRef;
  readonly tab: DockTab;
  readonly tabs: ReadonlyArray<(typeof TABS)[number]>;
  readonly counts: Record<DockTab, number>;
  readonly flagged: boolean;
  readonly onTab: (tab: DockTab) => void;
  readonly focus: TreeFocus;
  readonly onFocus: (focus: TreeFocus) => void;
  readonly collapsed: ReadonlySet<string>;
  readonly onToggle: (threadId: string) => void;
  readonly live: Parameters<typeof FrontsList>[0]["live"];
  readonly scripts: ReturnType<typeof useScriptRunsSummary>;
  readonly narrow: boolean;
  readonly onNavigate: (() => void) | undefined;
}) {
  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <DockHeader variant={variant} root={root} />
      <div role="tablist" aria-label="Orchestration" className="flex gap-1 border-b px-2 py-1.5">
        {tabs.map((entry) => (
          <TabButton
            key={entry.id}
            entry={entry}
            count={counts[entry.id]}
            alert={entry.id === "tree" && flagged}
            selected={tab === entry.id}
            iconOnly={narrow}
            asTab
            onSelect={() => onTab(entry.id)}
          />
        ))}
      </div>
      <div role="tabpanel" aria-label={tab} className="min-h-0 flex-1 overflow-y-auto p-3">
        {tab === "tree" ? (
          <TreeHost
            variant={variant}
            shown={shown}
            root={root}
            focus={focus}
            onFocus={onFocus}
            collapsed={collapsed}
            onToggle={onToggle}
            onOpenScripts={() => onTab("scripts")}
          />
        ) : tab === "todos" ? (
          <TodosHost
            shown={shown}
            panelRef={variant === "root" ? root : shown}
            root={root}
            live={live}
            onOpenScripts={() => onTab("scripts")}
            onOpenPlan={() => onTab("plan")}
            onNavigate={onNavigate}
          />
        ) : tab === "plan" ? (
          <PlanHost shown={shown} panelRef={variant === "root" ? root : shown} root={root} />
        ) : tab === "scripts" ? (
          <ScriptRunsList
            threadRef={shown}
            scripts={scripts}
            {...(onNavigate ? { onNavigate } : {})}
          />
        ) : tab === "chat" ? (
          <ChatHost shown={shown} root={root} />
        ) : (
          <UsageTab shown={shown} root={root} />
        )}
      </div>
    </div>
  );
}

function PlanHost({
  shown,
  panelRef,
  root,
}: {
  readonly shown: ScopedThreadRef;
  readonly panelRef: ScopedThreadRef;
  readonly root: ScopedThreadRef;
}) {
  const refreshOps = useAtomRefresh(opsAtomFamily(threadKey(shown)));
  return <PlanTab shown={shown} panelRef={panelRef} root={root} onOpsChanged={refreshOps} />;
}

function ChatHost({
  shown,
  root,
}: {
  readonly shown: ScopedThreadRef;
  readonly root: ScopedThreadRef;
}) {
  const atom = opsAtomFamily(threadKey(shown));
  const ops = Option.getOrUndefined(AsyncResult.value(useAtomValue(atom)));
  const refresh = useAtomRefresh(atom);
  const canConfigureChat = useEnvironmentScope(root.environmentId, AuthRelayConfigureScope);
  const canOperate = useEnvironmentScope(root.environmentId, AuthOrchestrationOperateScope);
  const binding = ops?._tag === "Ok" ? ops.data.achat : undefined;
  if (binding == null) return null;
  return (
    <AChatTab
      threadId={root.threadId}
      binding={binding}
      canConfigure={canConfigureChat && canOperate}
      onBindingChanged={refresh}
      onBindingRevoked={refresh}
    />
  );
}

function TodosHost({
  shown,
  panelRef,
  root,
  live,
  onOpenScripts,
  onOpenPlan,
  onNavigate,
}: {
  readonly shown: ScopedThreadRef;
  readonly panelRef: ScopedThreadRef;
  readonly root: ScopedThreadRef;
  readonly live: Parameters<typeof FrontsList>[0]["live"];
  readonly onOpenScripts: () => void;
  readonly onOpenPlan: () => void;
  readonly onNavigate: (() => void) | undefined;
}) {
  const atom = opsAtomFamily(threadKey(shown));
  const ops = Option.getOrUndefined(AsyncResult.value(useAtomValue(atom)));
  const refresh = useAtomRefresh(atom);
  if (ops === undefined) return <p className="text-sm text-muted-foreground">Loading…</p>;
  const data = ops._tag === "Ok" ? ops.data : undefined;
  return (
    <div className="flex min-h-0 flex-col gap-4">
      {data?.todos === undefined ? (
        <FrontsList threadRef={shown} live={live} />
      ) : (
        <TodosHoldsTab
          shown={shown}
          panelRef={panelRef}
          todos={data.todos}
          undelivered={data.undelivered ?? []}
          holds={data.holds}
          flags={data.flags ?? []}
          threadTitles={new Map(data.tree.map((node) => [node.threadId, node.title]))}
          onOpenScripts={onOpenScripts}
          onOpenPlan={onOpenPlan}
          onChanged={refresh}
        />
      )}
      <SideChatFronts root={root} {...(onNavigate ? { onNavigate } : {})} />
    </div>
  );
}

function TreeHost({
  variant,
  shown,
  root,
  focus,
  onFocus,
  collapsed,
  onToggle,
  onOpenScripts,
}: {
  readonly variant: DockProps["variant"];
  readonly shown: ScopedThreadRef;
  readonly root: ScopedThreadRef;
  readonly focus: TreeFocus;
  readonly onFocus: (focus: TreeFocus) => void;
  readonly collapsed: ReadonlySet<string>;
  readonly onToggle: (threadId: string) => void;
  readonly onOpenScripts: () => void;
}) {
  const ops = Option.getOrUndefined(
    AsyncResult.value(useAtomValue(opsAtomFamily(threadKey(shown)))),
  );
  if (ops === undefined) return <p className="text-sm text-muted-foreground">Loading…</p>;
  if (ops._tag !== "Ok") {
    return (
      <p className="text-sm text-muted-foreground">
        {ops._tag === "NotFound"
          ? "This thread is not part of an orchestration."
          : "Orchestration is not available on this server."}
      </p>
    );
  }
  return (
    <TreeTab
      forest={buildForest(ops.data.tree)}
      shown={shown}
      panelRef={variant === "root" ? root : shown}
      focusThreadId={variant === "member" ? shown.threadId : null}
      focus={focus}
      onFocusChange={onFocus}
      collapsed={collapsed}
      onToggle={onToggle}
      onOpenScripts={onOpenScripts}
      flags={ops.data.flags ?? []}
    />
  );
}

function DockHeader({
  variant,
  root,
}: {
  readonly variant: DockProps["variant"];
  readonly root: ScopedThreadRef;
}) {
  const rootShell = useQuietThreadShell(variant === "member" ? root : null);
  const entry = useAtomValue(rootEntryAtomFamily(root.threadId));
  const canOperate = useEnvironmentScope(root.environmentId, AuthOrchestrationOperateScope);
  return (
    <header className="flex items-center gap-2 border-b px-3 py-2">
      <NetworkIcon
        aria-hidden
        className="size-4 shrink-0"
        style={{ color: "var(--umcode-orch-accent)" }}
      />
      <h2 className="min-w-0 flex-1 truncate font-medium text-sm">
        {variant === "member" ? (
          <>
            Orchestration ·{" "}
            <Link
              className="underline"
              to="/$environmentId/$threadId"
              params={{ environmentId: root.environmentId, threadId: root.threadId }}
            >
              {rootShell?.title ?? "root"}
            </Link>
          </>
        ) : (
          "Orchestration"
        )}
      </h2>
      {entry === undefined ? null : (
        <Badge size="sm" variant="outline">
          max depth {entry.maxDepth}
        </Badge>
      )}
      {variant === "root" && entry !== undefined ? (
        <ModeSettings root={root} disabled={!canOperate} />
      ) : null}
    </header>
  );
}

const minutesOf = (mode: Mode) => Math.round(mode.quietAfterMs / 60_000);

function ModeSettings({
  root,
  disabled,
}: {
  readonly root: ScopedThreadRef;
  readonly disabled: boolean;
}) {
  const opsValue = Option.getOrUndefined(
    AsyncResult.value(useAtomValue(opsAtomFamily(threadKey(root)))),
  );
  const mode: Mode | undefined = opsValue?._tag === "Ok" ? opsValue.data.mode : undefined;
  const save = useAtomSet(setModeAtom, { mode: "promiseExit" });
  const canConfigureChat = useEnvironmentScope(root.environmentId, AuthRelayConfigureScope);
  const refreshOps = useAtomRefresh(opsAtomFamily(threadKey(root)));
  const binding = opsValue?._tag === "Ok" ? (opsValue.data.achat ?? null) : null;
  const [chatOpen, setChatOpen] = useState(false);
  const [open, setOpen] = useState(false);
  const [opened, setOpened] = useState<Mode | null>(null);
  const [depth, setDepth] = useState("");
  const [active, setActive] = useState("");
  const [quiet, setQuiet] = useState("");
  const [scripts, setScripts] = useState(true);
  const [message, setMessage] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const submit = async () => {
    if (opened === null) return;
    const nextDepth = Number(depth);
    const nextActive = Number(active);
    const nextQuiet = Number(quiet);
    const patch = {
      ...(nextDepth !== opened.maxDepth ? { maxDepth: nextDepth } : {}),
      ...(nextActive !== opened.maxActive ? { maxActive: nextActive } : {}),
      ...(nextQuiet !== minutesOf(opened) ? { quietAfterMs: nextQuiet * 60_000 } : {}),
      ...(scripts !== opened.scriptsForLeads ? { scriptsForLeads: scripts } : {}),
    };
    if (Object.keys(patch).length === 0) {
      setOpen(false);
      return;
    }
    setBusy(true);
    setMessage(null);
    const exit = await save({
      threadId: root.threadId,
      request: {
        enabled: true,
        expectedRevision: opened.revision,
        ...patch,
      },
    });
    setBusy(false);
    if (exit._tag !== "Success") return setMessage("Could not reach the server.");
    if (exit.value._tag === "Failed") return setMessage(exit.value.message);
    if (exit.value._tag === "Stale") return setMessage("The settings changed. Try again.");
    setOpen(false);
  };

  const showChatControl = canConfigureChat && !disabled;

  return (
    <>
      <Popover
        open={open}
        onOpenChange={(next) => {
          if (next) {
            if (mode === undefined) return;
            setOpened(mode);
            setDepth(String(mode.maxDepth));
            setActive(String(mode.maxActive));
            setQuiet(String(minutesOf(mode)));
            setScripts(mode.scriptsForLeads);
            setMessage(null);
          } else {
            setOpened(null);
          }
          setOpen(next);
        }}
      >
        <PopoverTrigger
          render={
            <Button
              variant="ghost"
              size="icon-xs"
              aria-label="Orchestration settings"
              disabled={disabled || mode === undefined}
            />
          }
        >
          <EllipsisIcon aria-hidden />
        </PopoverTrigger>
        <PopoverPopup align="end" width="sm">
          <form
            className="flex flex-col gap-2 text-sm"
            onSubmit={(event) => {
              event.preventDefault();
              void submit();
            }}
          >
            <label className="flex items-center justify-between gap-2">
              Max depth (1–4)
              <Input
                type="number"
                min={1}
                max={4}
                className="w-16"
                value={depth}
                onChange={(event) => setDepth(event.target.value)}
              />
            </label>
            <label className="flex items-center justify-between gap-2">
              Max active agents (1–64)
              <Input
                type="number"
                min={1}
                max={64}
                className="w-16"
                value={active}
                onChange={(event) => setActive(event.target.value)}
              />
            </label>
            <label className="flex items-center justify-between gap-2">
              Quiet after, minutes (5–30)
              <Input
                type="number"
                min={5}
                max={30}
                className="w-16"
                value={quiet}
                onChange={(event) => setQuiet(event.target.value)}
              />
            </label>
            <div className="flex items-center justify-between gap-2">
              Allow leads to run workflow scripts
              <Switch
                size="sm"
                aria-label="Allow leads to run workflow scripts"
                checked={scripts}
                onCheckedChange={setScripts}
              />
            </div>
            {message === null ? null : (
              <p role="status" className="text-destructive-foreground">
                {message}
              </p>
            )}
            {showChatControl ? (
              <Button
                type="button"
                size="sm"
                variant="outline"
                onClick={() => {
                  setOpen(false);
                  setOpened(null);
                  setChatOpen(true);
                }}
              >
                Agent Chat…
              </Button>
            ) : null}
            <Button type="submit" size="sm" disabled={busy}>
              Save
            </Button>
          </form>
        </PopoverPopup>
      </Popover>
      {showChatControl ? (
        <BindingDialog
          open={chatOpen}
          onOpenChange={setChatOpen}
          environmentId={root.environmentId}
          threadId={root.threadId}
          binding={binding}
          onSaved={refreshOps}
        />
      ) : null}
    </>
  );
}
