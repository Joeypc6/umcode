import { describe, expect, it } from "vite-plus/test";

import { progressView, type ProgressView } from "./nodeProgress.logic";
import type { TreeProgress } from "./wire";

const makeProgress = (over: Partial<TreeProgress> = {}): TreeProgress => ({
  done: 0,
  total: 0,
  ownDone: 0,
  ownTotal: 0,
  childrenDone: 0,
  childrenTotal: 0,
  ...over,
});

describe("progressView", () => {
  it.each<{
    readonly name: string;
    readonly input: TreeProgress | null | undefined;
  }>([
    { name: "null", input: null },
    { name: "undefined", input: undefined },
    { name: "zero total", input: makeProgress({ done: 0, total: 0 }) },
    { name: "negative total", input: makeProgress({ done: 1, total: -3 }) },
  ])("returns null for $name", ({ input }) => {
    expect(progressView(input)).toBeNull();
  });

  it.each<{
    readonly name: string;
    readonly input: TreeProgress;
    readonly expected: ProgressView;
  }>([
    {
      name: "0/4 rounds to 0% and is incomplete",
      input: makeProgress({ done: 0, total: 4, ownDone: 0, ownTotal: 4 }),
      expected: {
        done: 0,
        total: 4,
        percent: 0,
        label: "0/4",
        complete: false,
        breakdown: null,
        ariaLabel: "Todo progress: 0 of 4",
      },
    },
    {
      name: "1/3 rounds down to 33%",
      input: makeProgress({ done: 1, total: 3, ownDone: 1, ownTotal: 3 }),
      expected: {
        done: 1,
        total: 3,
        percent: 33,
        label: "1/3",
        complete: false,
        breakdown: null,
        ariaLabel: "Todo progress: 1 of 3",
      },
    },
    {
      name: "2/3 rounds up to 67%",
      input: makeProgress({ done: 2, total: 3, ownDone: 2, ownTotal: 3 }),
      expected: {
        done: 2,
        total: 3,
        percent: 67,
        label: "2/3",
        complete: false,
        breakdown: null,
        ariaLabel: "Todo progress: 2 of 3",
      },
    },
    {
      name: "exact completion (4/4) is 100% and complete",
      input: makeProgress({ done: 4, total: 4, ownDone: 4, ownTotal: 4 }),
      expected: {
        done: 4,
        total: 4,
        percent: 100,
        label: "4/4",
        complete: true,
        breakdown: null,
        ariaLabel: "Todo progress: 4 of 4",
      },
    },
    {
      name: "over-completion (5/4) clamps percent to 100 and is complete",
      input: makeProgress({ done: 5, total: 4, ownDone: 5, ownTotal: 4 }),
      expected: {
        done: 5,
        total: 4,
        percent: 100,
        label: "5/4",
        complete: true,
        breakdown: null,
        ariaLabel: "Todo progress: 5 of 4",
      },
    },
    {
      name: "negative done clamps done and percent to 0",
      input: makeProgress({ done: -2, total: 4, ownDone: -2, ownTotal: 4 }),
      expected: {
        done: 0,
        total: 4,
        percent: 0,
        label: "0/4",
        complete: false,
        breakdown: null,
        ariaLabel: "Todo progress: 0 of 4",
      },
    },
    {
      name: "breakdown with own and child todos",
      input: makeProgress({
        done: 3,
        total: 8,
        ownDone: 1,
        ownTotal: 2,
        childrenDone: 2,
        childrenTotal: 6,
      }),
      expected: {
        done: 3,
        total: 8,
        percent: 38,
        label: "3/8",
        complete: false,
        breakdown: "Own 1/2 · Subtree 3/8",
        ariaLabel: "Todo progress: 3 of 8",
      },
    },
    {
      name: "breakdown with child todos only (ownTotal === 0)",
      input: makeProgress({
        done: 2,
        total: 6,
        ownDone: 0,
        ownTotal: 0,
        childrenDone: 2,
        childrenTotal: 6,
      }),
      expected: {
        done: 2,
        total: 6,
        percent: 33,
        label: "2/6",
        complete: false,
        breakdown: "Subtree 2/6",
        ariaLabel: "Todo progress: 2 of 6",
      },
    },
  ])("computes view for $name", ({ input, expected }) => {
    expect(progressView(input)).toEqual(expected);
  });
});
