import { act, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vite-plus/test";
import { EnvironmentId } from "@t3tools/contracts";
import { resolveSidebarRowLayout } from "@t3tools/client-runtime/thread-row-layout";

vi.mock("react-native", () => ({
  Platform: { OS: "ios" },
  Pressable: () => null,
  Text: () => null,
  View: ({
    children,
    accessibilityLabel,
  }: {
    children?: ReactNode;
    accessibilityLabel?: string;
  }) => <div aria-label={accessibilityLabel}>{children}</div>,
  useWindowDimensions: () => ({ fontScale: 1, width: 390 }),
}));
vi.mock("../../components/ui/AppSymbol", () => ({
  SymbolView: ({ name }: { name: string }) => <i data-symbol={name} />,
}));
vi.mock("../../components/ui/AppText", () => ({
  AppText: ({ children }: { children?: ReactNode }) => <span>{children}</span>,
}));
vi.mock("@react-navigation/native", () => ({ useNavigation: () => ({ navigate: vi.fn() }) }));
vi.mock("@effect/atom-react", () => ({ useAtomValue: vi.fn() }));
vi.mock("@react-native-menu/menu", () => ({}));
vi.mock("react-native-gesture-handler/ReanimatedSwipeable", () => ({}));
vi.mock("expo", () => ({ requireNativeModule: vi.fn() }));
vi.mock("../../components/ui/Dialog", () => ({}));
vi.mock("../../components/ui/RowPressable", () => ({}));
vi.mock("../../components/ui/Menu", () => ({}));
vi.mock("../../components/EnvironmentMachineSymbol", () => ({}));
vi.mock("../../components/ProjectFavicon", () => ({}));
vi.mock("../../components/ProviderIcon", () => ({}));
vi.mock("../../lib/clock", () => ({}));
vi.mock("../../lib/copyTextWithHaptic", () => ({}));
vi.mock("../../lib/copyThreadReference", () => ({}));
vi.mock("../../lib/useUniwindTheme", () => ({}));
vi.mock("../../state/atom-registry", () => ({}));
vi.mock("../../state/thread-order", () => ({}));
vi.mock("../../state/threads", () => ({}));
vi.mock("../../state/use-atom-command", () => ({}));
vi.mock("../../state/queries", () => ({}));
vi.mock("../../state/use-thread-pr", () => ({}));
vi.mock("../../state/pending-new-tasks-model", () => ({}));
vi.mock("../../state/use-pending-new-tasks", () => ({}));
vi.mock("../home/swipe-row-activation", () => ({}));
vi.mock("../home/thread-swipe-actions", () => ({}));
vi.mock("../home/threadArchive", () => ({}));
vi.mock("./CustomSnoozeSheet", () => ({}));
vi.mock("./use-visible-second-clock", () => ({}));
vi.mock("./use-new-task-project-defaults", () => ({}));
vi.mock("./thread-title-regeneration-menu", () => ({}));
vi.mock("./useThreadWorkspace", () => ({}));
vi.mock("./turnThreadIntoProject", () => ({}));
vi.mock("./queued-message-icon", () => ({}));
vi.mock("./ThreadHostPressureIcon", () => ({}));
vi.mock("./thread-search-match", () => ({}));
vi.mock("../settings/appearance/useScaledTextRole", () => ({
  useScaledTextRole: () => ({ lineHeight: 20, fontSize: 14 }),
}));
vi.mock("../pull-requests/pullRequestGlyphs", () => ({}));
vi.mock("../pull-requests/pullRequestStatus", () => ({}));

import { ThreadRowLines, type ThreadRowItemContent } from "./thread-list-v2-items";

const layout = resolveSidebarRowLayout({
  top: ["title"],
  middle: [],
  bottom: ["subagents"],
  hidden: [],
});

const content = (backgroundWork: ThreadRowItemContent["backgroundWork"]): ThreadRowItemContent => ({
  environmentId: EnvironmentId.make("environment"),
  title: "Thread",
  titleClassName: "",
  project: null,
  branch: null,
  issues: undefined,
  pr: null,
  environmentLabel: null,
  agents: null,
  backgroundWork,
  timeLabel: "",
  metrics: {
    titleLineHeight: 20,
    metadataLineHeight: 16,
    projectIconSize: 16,
    machineIconSize: 12,
    onTitleTextLayout: undefined,
  },
  tone: { text: "", icon: "", mutedIcon: "", time: "", providerSurfaceColor: undefined },
});

const renderLines = async (backgroundWork: ThreadRowItemContent["backgroundWork"]) => {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
  const container = document.createElement("div");
  const root = createRoot(container);
  await act(async () =>
    root.render(<ThreadRowLines content={content(backgroundWork)} layout={layout} />),
  );
  return { container, unmount: () => act(async () => root.unmount()) };
};

it("shows the count, kind symbol and label of a thread's background work", async () => {
  const view = await renderLines({ count: 1, kind: "command", label: "Running · npm test" });
  const badge = view.container.querySelector('[aria-label="Running · npm test"]');
  expect(badge?.textContent).toBe("1");
  expect(badge?.querySelector("[data-symbol]")?.getAttribute("data-symbol")).toBe("terminal");
  await view.unmount();
});

it("uses the subagent and monitor symbols for their kinds", async () => {
  const subagents = await renderLines({ count: 2, kind: "subagent", label: "Running 2 subagents" });
  expect(subagents.container.querySelector("[data-symbol]")?.getAttribute("data-symbol")).toBe(
    "person.2",
  );
  await subagents.unmount();
  const monitor = await renderLines({ count: 1, kind: "monitor", label: "Running a monitor" });
  expect(monitor.container.querySelector("[data-symbol]")?.getAttribute("data-symbol")).toBe(
    "clock",
  );
  await monitor.unmount();
});

it("renders nothing for a thread without background work", async () => {
  const view = await renderLines(null);
  expect(view.container.querySelector("[data-symbol]")).toBeNull();
  expect(view.container.querySelector("[aria-label]")).toBeNull();
  await view.unmount();
});
