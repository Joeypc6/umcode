import { describe, expect, it } from "vite-plus/test";

import {
  chatNeeds,
  chooseDockLayout,
  DOCK_MAX_WIDTH,
  DOCK_MIN_WIDTH,
  DOCK_RAIL_WIDTH,
  dockMaxWidth,
} from "./layout";

const base = {
  available: 1440,
  preferredWidth: 360,
  rightPanelOpen: false,
  rightPanelWidth: 540,
  rightPanelMaximized: false,
  mobile: false,
};

describe("chatNeeds", () => {
  it("is the chat's own minimum without the right panel", () => {
    expect(chatNeeds(base)).toBe(640);
  });

  it("adds the right panel and the column beside it when it is open", () => {
    expect(chatNeeds({ ...base, rightPanelOpen: true })).toBe(360 + 540);
    expect(chatNeeds({ ...base, rightPanelOpen: true, rightPanelWidth: 200 })).toBe(360 + 360);
  });
});

describe("chooseDockLayout", () => {
  it("is inline at the preferred width at 1440 with the right panel closed", () => {
    expect(chooseDockLayout(base)).toEqual({ layout: "inline", width: 360 });
  });

  it("stays inline with the right panel open while the chat keeps its minimum", () => {
    expect(chooseDockLayout({ ...base, rightPanelOpen: true })).toEqual({
      layout: "inline",
      width: 360,
    });
  });

  it("narrows toward the minimum before it gives up the column", () => {
    expect(chooseDockLayout({ ...base, available: 640 + 320 })).toEqual({
      layout: "inline",
      width: 320,
    });
    expect(chooseDockLayout({ ...base, available: 640 + DOCK_MIN_WIDTH - 1 })).toEqual({
      layout: "rail",
      width: DOCK_RAIL_WIDTH,
    });
  });

  it("falls back to the rail when an open right panel needs the room", () => {
    expect(chooseDockLayout({ ...base, available: 1100, rightPanelOpen: true })).toEqual({
      layout: "rail",
      width: DOCK_RAIL_WIDTH,
    });
  });

  it("is the rail when the right panel is maximized or on mobile, whatever the room", () => {
    expect(chooseDockLayout({ ...base, rightPanelMaximized: true }).layout).toBe("rail");
    expect(chooseDockLayout({ ...base, mobile: true }).layout).toBe("rail");
  });

  it("clamps a stored width to the dock's bounds", () => {
    expect(chooseDockLayout({ ...base, preferredWidth: 100 })).toEqual({
      layout: "inline",
      width: DOCK_MIN_WIDTH,
    });
    expect(chooseDockLayout({ ...base, preferredWidth: 900 })).toEqual({
      layout: "inline",
      width: DOCK_MAX_WIDTH,
    });
  });
});

describe("dockMaxWidth", () => {
  it("is what the chat leaves, within the dock's bounds", () => {
    expect(dockMaxWidth(base)).toBe(DOCK_MAX_WIDTH);
    expect(dockMaxWidth({ ...base, available: 640 + 400 })).toBe(400);
    expect(dockMaxWidth({ ...base, available: 100 })).toBe(DOCK_MIN_WIDTH);
  });
});
