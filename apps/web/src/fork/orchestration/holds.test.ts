import { describe, expect, it } from "vite-plus/test";

import {
  checklistProgress,
  dismissibleFlag,
  findFlag,
  flagLabel,
  holdBadgeLabel,
  holdSections,
  holdTarget,
  planBadgeCount,
  recentJournal,
  todosBadgeCount,
  todosForThread,
} from "./holds";
import type { FlagView, HoldItem, HoldsView, TodoItem } from "./wire";

const todo = (over: Partial<TodoItem> = {}): TodoItem =>
  ({
    threadId: "root",
    id: "a",
    title: "A",
    status: "pending",
    front: null,
    doneCondition: null,
    ref: null,
    ownerThreadId: null,
    originThreadId: "root",
    checklist: [],
    journal: [],
    sortKey: 0,
    revision: 1,
    createdAt: "2026-12-04T10:00:00.000Z",
    updatedAt: "2026-12-04T10:00:00.000Z",
    closedAt: null,
    closedBy: null,
    handedUpFrom: null,
    ...over,
  }) as TodoItem;

const hold = (over: Partial<HoldItem> = {}): HoldItem =>
  ({
    id: "h",
    section: "waiting",
    kind: "todo",
    title: "T",
    detail: null,
    threadId: null,
    ...over,
  }) as HoldItem;

const flag = (over: Partial<FlagView> = {}): FlagView =>
  ({
    threadId: "root",
    kind: "needs_recheck",
    episode: "e1",
    detail: {},
    raisedAt: "2026-12-04T10:00:00.000Z",
    ...over,
  }) as FlagView;

describe("todosForThread", () => {
  it("keeps only the shown thread's todos, open ones by sort key, closed ones newest first", () => {
    const todos = [
      todo({ id: "late", sortKey: 5 }),
      todo({ id: "early", sortKey: 1, status: "in_progress" }),
      todo({ id: "old", status: "done", closedAt: "2026-12-01T00:00:00.000Z" }),
      todo({ id: "new", status: "dropped", closedAt: "2026-12-03T00:00:00.000Z" }),
      todo({ id: "member", threadId: "member" as never }),
    ];
    const { open, closed } = todosForThread(todos, "root");
    expect(open.map((item) => item.id)).toEqual(["early", "late"]);
    expect(closed.map((item) => item.id)).toEqual(["new", "old"]);
    expect(todosForThread(todos, "member").open.map((item) => item.id)).toEqual(["member"]);
    expect(todosForThread(todos, "nobody")).toEqual({ open: [], closed: [] });
  });

  it("does not reorder the input", () => {
    const todos = [todo({ id: "b", sortKey: 2 }), todo({ id: "a", sortKey: 1 })];
    todosForThread(todos, "root");
    expect(todos.map((item) => item.id)).toEqual(["b", "a"]);
  });
});

describe("todo detail", () => {
  it("reads checklist progress, and nothing without a checklist", () => {
    expect(checklistProgress(todo())).toBeNull();
    const checklist = [
      { id: "1", text: "x", done: true },
      { id: "2", text: "y", done: false },
      { id: "3", text: "z", done: true },
    ];
    expect(checklistProgress(todo({ checklist }))).toBe("2/3");
  });

  it("keeps the last five journal lines in order", () => {
    const journal = Array.from({ length: 7 }, (_, index) => ({
      at: `2026-12-04T10:0${index}:00.000Z`,
      by: "agent" as const,
      text: `line ${index}`,
    }));
    expect(recentJournal(todo({ journal })).map((entry) => entry.text)).toEqual([
      "line 2",
      "line 3",
      "line 4",
      "line 5",
      "line 6",
    ]);
  });
});

describe("todosBadgeCount", () => {
  it("counts the shown thread's open todos and every open flag", () => {
    const todos = [
      todo({ id: "a" }),
      todo({ id: "b", status: "done" }),
      todo({ id: "c", threadId: "member" as never }),
    ];
    expect(todosBadgeCount(todos, [flag(), flag({ episode: "e2" })], "root")).toBe(3);
    expect(todosBadgeCount([], [], "root")).toBe(0);
  });
});

describe("flag labels", () => {
  it("names each kind, with minutes and the background caveat for quiet", () => {
    expect(flagLabel({ kind: "silent_exit" })).toBe("Silent exit");
    expect(flagLabel({ kind: "needs_recheck" })).toBe("Needs recheck");
    expect(flagLabel({ kind: "quiet", sinceMs: 720_000 })).toBe("Quiet 12m");
    expect(flagLabel({ kind: "quiet", sinceMs: 1_920_000, bgUnknown: true })).toBe(
      "Quiet 32m · background unknown",
    );
    expect(flagLabel({ kind: "quiet" })).toBe("Quiet");
  });

  it("rounds to whole minutes with a one minute floor", () => {
    expect(flagLabel({ kind: "quiet", sinceMs: 20_000 })).toBe("Quiet 1m");
    expect(flagLabel({ kind: "quiet", sinceMs: 89_000 })).toBe("Quiet 1m");
    expect(flagLabel({ kind: "quiet", sinceMs: 91_000 })).toBe("Quiet 2m");
  });
});

describe("holdSections", () => {
  it("returns the running and waiting sections in that order, with their titles", () => {
    const holds: HoldsView = {
      total: 2,
      running: [hold({ id: "r", section: "running" })],
      waiting: [hold({ id: "w" })],
    };
    expect(holdSections(holds).map((section) => [section.id, section.title])).toEqual([
      ["running", "Actively running"],
      ["waiting", "Waiting / owes work"],
    ]);
    expect(holdSections(holds).map((section) => section.items.map((item) => item.id))).toEqual([
      ["r"],
      ["w"],
    ]);
  });

  it("puts plan_decision holds first in waiting while keeping relative order", () => {
    const holds: HoldsView = {
      total: 4,
      running: [],
      waiting: [
        hold({ id: "t1", kind: "todo" }),
        hold({ id: "d1", kind: "plan_decision", planDecisionId: "D1" }),
        hold({ id: "t2", kind: "front" }),
        hold({ id: "d2", kind: "plan_decision", planDecisionId: "D2" }),
      ],
    };
    expect(holdSections(holds)[1]!.items.map((item) => item.id)).toEqual(["d1", "d2", "t1", "t2"]);
  });
});

describe("plan decision holds", () => {
  it("counts plan_decision holds for the Plan tab badge and labels them", () => {
    expect(planBadgeCount(undefined)).toBe(0);
    const holds: HoldsView = {
      total: 3,
      running: [hold({ id: "r", section: "running", kind: "descendant_working" })],
      waiting: [
        hold({ id: "t", kind: "todo" }),
        hold({ id: "d1", kind: "plan_decision", planDecisionId: "D1" }),
        hold({ id: "d2", kind: "plan_decision", planDecisionId: "D2" }),
      ],
    };
    expect(planBadgeCount(holds)).toBe(2);
    expect(holdBadgeLabel(hold({ kind: "plan_decision" }))).toBe("Plan decision");
    expect(holdBadgeLabel(hold({ kind: "todo" }))).toBeNull();
  });
});

describe("holdTarget", () => {
  it("opens a PR's link before the watching thread", () => {
    expect(
      holdTarget(hold({ kind: "watched_pr", url: "https://x/pull/1", threadId: "t" as never })),
    ).toEqual({ _tag: "link", url: "https://x/pull/1" });
  });

  it("goes to the Scripts tab for a script run, paused or held script", () => {
    for (const kind of ["script_run", "script_paused", "script_held"] as const) {
      expect(holdTarget(hold({ kind, scriptRunId: "run-1" }))).toEqual({ _tag: "scripts" });
    }
  });

  it("goes to the Plan tab for a plan_decision hold even when threadId is set", () => {
    expect(
      holdTarget(
        hold({
          kind: "plan_decision",
          planDecisionId: "D1",
          threadId: "root" as never,
        }),
      ),
    ).toEqual({ _tag: "plan" });
  });

  it("opens the thread of anything else, and nothing for a row without one", () => {
    expect(holdTarget(hold({ kind: "descendant_working", threadId: "child" as never }))).toEqual({
      _tag: "thread",
      threadId: "child",
    });
    expect(holdTarget(hold())).toEqual({ _tag: "none" });
  });
});

describe("flags", () => {
  it("offers a dismiss only for a flag row that names its kind and episode", () => {
    expect(
      dismissibleFlag(hold({ kind: "flag", flagKind: "silent_exit", flagEpisode: "e1" })),
    ).toEqual({ kind: "silent_exit", episode: "e1" });
    expect(dismissibleFlag(hold({ kind: "flag", flagKind: "silent_exit" }))).toBeNull();
    expect(dismissibleFlag(hold({ kind: "todo", flagKind: "quiet", flagEpisode: "e" }))).toBeNull();
  });

  it("finds the open flag for a thread, kind and todo", () => {
    const flags = [
      flag({ episode: "e1", detail: { todoId: "a" } }),
      flag({ episode: "e2", detail: { todoId: "b" } }),
      flag({ episode: "e3", threadId: "member" as never }),
    ];
    expect(findFlag(flags, { threadId: "root", kind: "needs_recheck", todoId: "b" })?.episode).toBe(
      "e2",
    );
    expect(findFlag(flags, { threadId: "member", kind: "needs_recheck" })?.episode).toBe("e3");
    expect(findFlag(flags, { threadId: "root", kind: "quiet" })).toBeUndefined();
    expect(
      findFlag(flags, { threadId: "root", kind: "needs_recheck", todoId: "z" }),
    ).toBeUndefined();
  });
});
