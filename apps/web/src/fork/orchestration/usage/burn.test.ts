import { describe, expect, it } from "vite-plus/test";

import type { RoleConfigView, TreeBurn } from "../wire";
import { burnTotalLine, formatBurnTokens, orderRoleBurn, unknownNote } from "./burn";

const burn = (over: Partial<TreeBurn> = {}): TreeBurn => ({
  version: 1,
  computedAt: "2026-12-04T10:00:00.000Z",
  total: { tokens: 1_240_000, unknownThreads: 0, threads: 18 },
  byModel: [],
  byRole: [],
  scripts: { tokens: 0, unknown: false, threads: 3 },
  ...over,
});

describe("burn text", () => {
  it("formats token counts compactly", () => {
    expect(formatBurnTokens(812)).toBe("812");
    expect(formatBurnTokens(12_400)).toBe("12.4k");
    expect(formatBurnTokens(800_000)).toBe("800k");
    expect(formatBurnTokens(1_240_000)).toBe("1.24M");
    expect(formatBurnTokens(2_000_000)).toBe("2M");
  });

  it("writes the total line and the unknown note with singular forms", () => {
    expect(burnTotalLine(burn())).toBe("1.24M tokens · 18 agents · 3 scripts");
    expect(
      burnTotalLine(
        burn({
          total: { tokens: 5, unknownThreads: 0, threads: 1 },
          scripts: { tokens: 0, unknown: false, threads: 1 },
        }),
      ),
    ).toBe("5 tokens · 1 agent · 1 script");
    expect(unknownNote(burn())).toBeNull();
    expect(unknownNote(burn({ total: { tokens: 0, unknownThreads: 1, threads: 2 } }))).toBe(
      "(1 agent reports no usage)",
    );
    expect(unknownNote(burn({ total: { tokens: 0, unknownThreads: 2, threads: 2 } }))).toBe(
      "(2 agents report no usage)",
    );
  });
});

describe("orderRoleBurn", () => {
  const roles = [
    { slug: "implementer" },
    { slug: "reviewer" },
    { slug: "tester" },
  ] as unknown as ReadonlyArray<RoleConfigView>;
  const row = (roleSlug: string | null, isRoot = false) => ({
    roleSlug,
    isRoot,
    tokens: 1,
    threads: 1,
    unknown: false,
  });

  it("leads with the root, follows catalog order, keeps unknown slugs before Unassigned", () => {
    const ordered = orderRoleBurn(
      [row(null), row("gone"), row("tester"), row(null, true), row("implementer")],
      roles,
    );
    expect(ordered.map((entry) => entry.key)).toEqual([
      "root",
      "implementer",
      "tester",
      "gone",
      "unassigned",
    ]);
  });
});
