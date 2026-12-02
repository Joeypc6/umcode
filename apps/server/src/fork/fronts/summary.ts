import type { FrontItem, FrontState, OpenCount } from "./wire.ts";

const MAX_TITLES = 5;
const MAX_TITLE_CHARS = 60;

const plural = (count: number, one: string, many: string) => `${count} ${count === 1 ? one : many}`;

const cut = (title: string) =>
  title.length > MAX_TITLE_CHARS ? `${title.slice(0, MAX_TITLE_CHARS - 1)}…` : title;

const titlesOf = (label: string, state: FrontState, items: ReadonlyArray<FrontItem>) => {
  const titles = items.filter((item) => item.state === state).map((item) => item.title);
  if (titles.length === 0) return [];
  const shown = titles.slice(0, MAX_TITLES).map((title) => `"${cut(title)}"`);
  const more = titles.length - shown.length;
  return [`${label}: ${[...shown, ...(more > 0 ? [`+${more} more`] : [])].join(", ")}.`];
};

export const formatNote = (open: OpenCount, items: ReadonlyArray<FrontItem>): string => {
  if (open.total === 0) return "";
  const counts = [
    plural(open.runningDelegates, "delegate running", "delegates running"),
    plural(open.watchedPullRequests, "watched PR", "watched PRs"),
    `${open.parked} parked`,
    `${open.needsOwner} needs owner`,
  ].join(", ");
  return [
    `Open fronts here: ${open.total} (${counts}).`,
    ...titlesOf("Parked", "parked", items),
    ...titlesOf("Needs owner", "needs_owner", items),
  ].join(" ");
};

export const formatUnparkText = (title: string, unparkCondition: string): string =>
  `Unparked by the owner: "${title}". Its condition was: ${unparkCondition}. Pick it up again; it is off your fronts list.`;
