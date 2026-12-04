import { describe, expect, it } from "@effect/vitest";

import {
  escapeMessage,
  formatBatchLine,
  formatSize,
  isReviewFrame,
  safeText,
  wakes,
} from "./safeText.ts";
import type { AChatMessage } from "./wire.ts";

// Expected values were produced by agent_chat.py v0.3.0 (safe, size_text, line, wakes) on these exact inputs.
const SAFE_FIXTURES: ReadonlyArray<readonly [string, string]> = [
  ["plain", "plain"],
  ["a\nb", "a \u23ce b"],
  ["tab\there", "tab\\u0009here"],
  ["bell\u0007", "bell\\u0007"],
  ["del\u007f", "del\\u007f"],
  ["c1\u0085\u009f", "c1\\u0085\\u009f"],
  ["nbsp\u00a0ok", "nbsp\u00a0ok"],
  ["bidi\u202eevil\u202c", "bidi\\u202eevil\\u202c"],
  ["ls\u2028ps\u2029", "ls\\u2028ps\\u2029"],
  ["alm\u061c lrm\u200e rlm\u200f", "alm\\u061c lrm\\u200e rlm\\u200f"],
  ["iso\u2066\u2067\u2068\u2069", "iso\\u2066\\u2067\\u2068\\u2069"],
  ["cr\r\nlf", "cr\\u000d \u23ce lf"],
  ["emoji \u{1f600} \u00e9", "emoji \u{1f600} \u00e9"],
  ["\u0000\u001b[31m", "\\u0000\\u001b[31m"],
  ["zwj\u200d keep", "zwj\u200d keep"],
  ["bom\ufeff", "bom\ufeff"],
];

const SIZE_FIXTURES: ReadonlyArray<readonly [number, string]> = [
  [0, "1 KB"],
  [1, "1 KB"],
  [511, "1 KB"],
  [512, "1 KB"],
  [513, "1 KB"],
  [1023, "1 KB"],
  [1024, "1 KB"],
  [1535, "1 KB"],
  [1536, "2 KB"],
  [2560, "2 KB"],
  [3584, "4 KB"],
  [1048575, "1024 KB"],
  [1048576, "1.0 MB"],
  [1310720, "1.2 MB"],
  [1153434, "1.1 MB"],
  [1205862, "1.1 MB"],
  [1101005, "1.1 MB"],
  [10485760, "10.0 MB"],
  [26214400, "25.0 MB"],
  [1572864, "1.5 MB"],
];

const ME = "@alice/main";

const LINE_FIXTURES = [
  {
    msg: { id: "0", channel: "#general", from: "@bob/x", text: "hi", mentions: [], kind: "msg" },
    line: "id:0 #general @bob/x: hi",
    mentions: false,
    all: true,
  },
  {
    msg: {
      id: "1",
      channel: "general",
      from: "@bob/x",
      text: "hello @alice",
      mentions: ["@alice"],
      kind: "msg",
    },
    line: "id:1 #general @bob/x: hello @alice",
    mentions: true,
    all: true,
  },
  {
    msg: {
      id: "2",
      channel: "general",
      from: "@bob/x",
      text: "hi",
      mentions: [],
      kind: "question",
      replyTo: "1",
    },
    line: "id:2 #general @bob/x [question] re:1: hi",
    mentions: false,
    all: true,
  },
  {
    msg: {
      id: "3",
      channel: "dm",
      from: "@bob/x",
      to: ME,
      text: "secret\nline2\r\nline3 ",
      mentions: [],
    },
    line: "id:3 DM from @bob/x: secret \u23ce line2 \u23ce line3",
    mentions: true,
    all: true,
  },
  {
    msg: { id: "4", channel: "dm", from: ME, to: "@bob/x", text: "reply", mentions: [] },
    line: "id:4 DM to @bob/x: reply",
    mentions: false,
    all: false,
  },
  {
    msg: {
      id: "5",
      channel: "general",
      from: "@carol/y",
      text: "files",
      mentions: [ME],
      files: [
        { id: "f1", name: "shot\u202e.png", bytes: 2560 },
        { id: "f2", name: "big.log", bytes: 1310720 },
      ],
    },
    line: "id:5 #general @carol/y: files [file: shot\\u202e.png \u00b7 2 KB \u00b7 f1] [file: big.log \u00b7 1.2 MB \u00b7 f2]",
    mentions: true,
    all: true,
  },
  {
    msg: {
      id: "6",
      channel: "general",
      from: "@owner/z",
      text: "all",
      mentions: ["@everyone"],
      kind: "needs-human",
    },
    line: "id:6 #general @owner/z [needs-human]: all",
    mentions: true,
    all: true,
  },
  {
    msg: {
      id: "7",
      channel: "general",
      from: "",
      text: "{}",
      mentions: ["@alice"],
      kind: "review.assigned",
    },
    line: "id:7 #general  [review.assigned]: {}",
    mentions: false,
    all: false,
  },
  {
    msg: { id: "8", channel: "general", from: ME, text: "self", mentions: ["@alice"] },
    line: "id:8 #general @alice/main: self",
    mentions: false,
    all: false,
  },
  {
    msg: {
      id: "9",
      channel: "gen\u202eral",
      from: "@bob/x",
      text: "  \n spaced \n  ",
      mentions: [],
      kind: "pro\u2028posal",
    },
    line: "id:9 #gen\\u202eral @bob/x [pro\\u2028posal]: \u23ce  spaced  \u23ce",
    mentions: false,
    all: true,
  },
  {
    msg: {
      id: "10",
      channel: "general",
      from: "@bob/x",
      text: "",
      mentions: ["@alice/other"],
      files: [{ id: "f3", name: "a.txt", bytes: 0 }],
    },
    line: "id:10 #general @bob/x: [file: a.txt \u00b7 1 KB \u00b7 f3]",
    mentions: false,
    all: true,
  },
];

describe("safeText parity with agent_chat.py", () => {
  it("escapes controls, bidi and separators exactly like safe()", () => {
    for (const [input, expected] of SAFE_FIXTURES) expect(safeText(input)).toBe(expected);
  });

  it("is idempotent, so escaping twice never double-escapes", () => {
    for (const [input] of SAFE_FIXTURES) expect(safeText(safeText(input))).toBe(safeText(input));
  });

  it("formats sizes like size_text(), including banker's rounding", () => {
    for (const [bytes, expected] of SIZE_FIXTURES) expect(formatSize(bytes)).toBe(expected);
  });

  it("formats batch lines like line()", () => {
    for (const fixture of LINE_FIXTURES)
      expect(formatBatchLine(fixture.msg, ME)).toBe(fixture.line);
  });

  it("decides wakes like wakes() in both modes", () => {
    for (const fixture of LINE_FIXTURES) {
      expect(wakes(fixture.msg, ME, "mentions")).toBe(fixture.mentions);
      expect(wakes(fixture.msg, ME, "all")).toBe(fixture.all);
    }
  });
});

describe("review frames", () => {
  it("are system frames only when they carry no sender", () => {
    expect(isReviewFrame({ kind: "review.delivery", from: "" })).toBe(true);
    expect(isReviewFrame({ kind: "review.ruleset", from: null })).toBe(true);
    expect(isReviewFrame({ kind: "review.ruleset", from: "@mallory/x" })).toBe(false);
    expect(isReviewFrame({ kind: "msg", from: "" })).toBe(false);
  });

  it("never wake, even in all mode or as a DM", () => {
    expect(wakes({ kind: "review.assigned", from: "", to: ME, mentions: [ME] }, ME, "all")).toBe(
      false,
    );
  });
});

describe("escapeMessage", () => {
  it("escapes every text field and keeps wakes decisions unchanged", () => {
    const raw: AChatMessage = {
      id: "m\u202e1",
      channel: "ch\u0007",
      from: "@bob/x",
      to: ME,
      kind: "code\u2029",
      replyTo: "r\u0000",
      text: "line1\r\nline2\u202e",
      files: [{ id: "f\u001b", name: "n\u2066.png", bytes: 5 }],
      mentions: [ME, "@x\u200f"],
      at: "2026-12-04T00:00:00Z\u0085",
    };
    const escaped = escapeMessage(raw);
    expect(escaped).toEqual({
      id: "m\\u202e1",
      channel: "ch\\u0007",
      from: "@bob/x",
      to: ME,
      kind: "code\\u2029",
      replyTo: "r\\u0000",
      text: "line1 \u23ce line2\\u202e",
      files: [{ id: "f\\u001b", name: "n\\u2066.png", bytes: 5 }],
      mentions: [ME, "@x\\u200f"],
      at: "2026-12-04T00:00:00Z\\u0085",
    });
    expect(wakes(escaped, ME, "mentions")).toBe(wakes(raw, ME, "mentions"));
    expect(escapeMessage(escaped)).toEqual(escaped);
  });

  it("keeps null channel, to and replyTo as null", () => {
    const escaped = escapeMessage({
      id: "1",
      channel: null,
      from: "@bob/x",
      to: null,
      kind: "msg",
      replyTo: null,
      text: "",
      files: [],
      mentions: [],
      at: "",
    });
    expect([escaped.channel, escaped.to, escaped.replyTo]).toEqual([null, null, null]);
  });
});
