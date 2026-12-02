import { expect, it } from "@effect/vitest";

import { formatNote, formatUnparkText } from "./summary.ts";
import { countOpen, type FrontItem } from "./wire.ts";

const item = (id: string, state: FrontItem["state"], title = `Title ${id}`): FrontItem => ({
  id,
  title,
  state,
  why: "why",
  unparkCondition: "when",
  revision: 1,
  createdAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
});

it("counts live work and stored items into one total", () => {
  expect(
    countOpen([item("a", "parked"), item("b", "needs_owner"), item("c", "parked")], {
      runningDelegates: 2,
      watchedPullRequests: 1,
    }),
  ).toEqual({ total: 6, runningDelegates: 2, watchedPullRequests: 1, parked: 2, needsOwner: 1 });
});

it("writes nothing when nothing is open", () => {
  expect(formatNote(countOpen([], { runningDelegates: 0, watchedPullRequests: 0 }), [])).toBe("");
});

it("writes the spec sentence with plural and singular forms", () => {
  const items = [item("a", "parked", "Bench rerun"), item("b", "needs_owner", "Licence wording")];
  expect(formatNote(countOpen(items, { runningDelegates: 1, watchedPullRequests: 2 }), items)).toBe(
    'Open fronts here: 5 (1 delegate running, 2 watched PRs, 1 parked, 1 needs owner). Parked: "Bench rerun". Needs owner: "Licence wording".',
  );
  expect(formatNote(countOpen([], { runningDelegates: 2, watchedPullRequests: 1 }), [])).toContain(
    "2 delegates running, 1 watched PR",
  );
});

it("caps titles at five per state, cuts long ones and never uses an em dash", () => {
  const items = [
    ...Array.from({ length: 7 }, (_, index) => item(`p${index}`, "parked", `P${index}`)),
    item("long", "needs_owner", "x".repeat(100)),
  ];
  const note = formatNote(countOpen(items, { runningDelegates: 0, watchedPullRequests: 0 }), items);
  expect(note).toContain('"P4", +2 more.');
  expect(note).not.toContain('"P5"');
  expect(note).toContain(`"${"x".repeat(59)}…"`);
  expect(note).not.toContain("—");
  expect(formatUnparkText("T", "C")).not.toContain("—");
});
