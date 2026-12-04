import { describe, expect, it } from "vite-plus/test";

import { escapeBidiAndControls, formatFileBytes, isImageFile, isMentionMessage } from "./safeText";
import type { AChatMessage } from "./wire";

const chars = (...codes: ReadonlyArray<number>) => String.fromCodePoint(...codes);

const message = (over: Partial<AChatMessage> = {}): AChatMessage => ({
  id: "m1",
  channel: "#dev",
  from: "@bob/helper",
  to: null,
  kind: "msg",
  replyTo: null,
  text: "hi",
  files: [],
  mentions: [],
  at: "2026-12-04T10:00:00.000Z",
  ...over,
});

describe("escapeBidiAndControls", () => {
  it("escapes bidi overrides and isolates as \\uXXXX", () => {
    const input = `a${chars(0x202e)}b${chars(0x2066)}c${chars(0x2069, 0x61c, 0x200e, 0x200f)}`;
    expect(escapeBidiAndControls(input)).toBe("a\\u202eb\\u2066c\\u2069\\u061c\\u200e\\u200f");
  });

  it("escapes line separators, C0, DEL and C1 controls", () => {
    const input = `x${chars(0x2028)}y${chars(0x2029, 0, 7, 13, 9, 0x7f, 0x85, 0x9f)}`;
    expect(escapeBidiAndControls(input)).toBe(
      "x\\u2028y\\u2029\\u0000\\u0007\\u000d\\u0009\\u007f\\u0085\\u009f",
    );
  });

  it("keeps newlines, ordinary text and astral characters", () => {
    expect(escapeBidiAndControls("line one\nline two ✓ 😀")).toBe("line one\nline two ✓ 😀");
  });
});

describe("formatFileBytes", () => {
  it("scales to B, KiB and MiB", () => {
    expect(formatFileBytes(12)).toBe("12 B");
    expect(formatFileBytes(2048)).toBe("2.0 KiB");
    expect(formatFileBytes(10 * 1024 * 1024)).toBe("10.0 MiB");
    expect(formatFileBytes(Number.NaN)).toBe("?");
  });
});

describe("isImageFile", () => {
  it("matches png, jpg, jpeg and webp case-insensitively", () => {
    for (const name of ["a.png", "b.JPG", "c.jpeg", "d.webp"]) expect(isImageFile(name)).toBe(true);
    for (const name of ["a.txt", "png", "a.png.exe", "a.gif"]) {
      expect(isImageFile(name)).toBe(false);
    }
  });
});

describe("isMentionMessage", () => {
  const me = "@alice/agent";

  it("matches a DM to the identity and exact 24-hex dm keys, but not ordinary dm- rooms", () => {
    expect(isMentionMessage(message({ channel: null, to: me }), me)).toBe(true);
    expect(isMentionMessage(message({ channel: null, to: "@carol/x" }), me)).toBe(false);
    expect(
      isMentionMessage(message({ channel: "dm-0123456789abcdef01234567", to: null }), me),
    ).toBe(true);
    expect(isMentionMessage(message({ channel: "#dm-ops", to: null }), me)).toBe(false);
    expect(isMentionMessage(message({ channel: "dm-ops", to: null }), me)).toBe(false);
  });

  it("matches the identity, the login and @everyone in mentions", () => {
    expect(isMentionMessage(message({ mentions: [me] }), me)).toBe(true);
    expect(isMentionMessage(message({ mentions: ["@alice"] }), me)).toBe(true);
    expect(isMentionMessage(message({ mentions: ["@everyone"] }), me)).toBe(true);
    expect(isMentionMessage(message({ mentions: ["@alice/other"] }), me)).toBe(false);
    expect(isMentionMessage(message(), me)).toBe(false);
  });

  it("never counts the identity's own messages", () => {
    expect(isMentionMessage(message({ from: me, mentions: ["@everyone"] }), me)).toBe(false);
  });
});
