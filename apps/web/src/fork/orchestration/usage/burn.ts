import type { RoleConfigView, TreeBurn } from "../wire";

/** `812`, `12.4k`, `1.24M`. */
export function formatBurnTokens(tokens: number): string {
  if (tokens < 1000) return `${Math.round(tokens)}`;
  if (tokens < 1_000_000) return `${(tokens / 1000).toFixed(1).replace(/\.0$/, "")}k`;
  return `${(tokens / 1_000_000).toFixed(2).replace(/0$/, "").replace(/\.0$/, "")}M`;
}

const plural = (count: number, one: string, many: string) => `${count} ${count === 1 ? one : many}`;

export function burnTotalLine(burn: TreeBurn): string {
  const parts = [
    `${formatBurnTokens(burn.total.tokens)} tokens`,
    plural(burn.total.threads, "agent", "agents"),
    plural(burn.scripts.threads, "script", "scripts"),
  ];
  return parts.join(" · ");
}

export function unknownNote(burn: TreeBurn): string | null {
  const { unknownThreads } = burn.total;
  if (unknownThreads <= 0) return null;
  return `(${unknownThreads} ${unknownThreads === 1 ? "agent reports" : "agents report"} no usage)`;
}

export interface RoleBurnRow {
  readonly key: string;
  readonly kind: "root" | "role" | "unassigned";
  readonly roleSlug: string | null;
  readonly tokens: number;
  readonly threads: number;
  readonly unknown: boolean;
}

/** Root coordinator first, then roles in catalog order (unknown slugs after), then unassigned. */
export function orderRoleBurn(
  byRole: TreeBurn["byRole"],
  roles: ReadonlyArray<RoleConfigView>,
): ReadonlyArray<RoleBurnRow> {
  const rank = new Map(roles.map((role, index) => [role.slug, index]));
  const rows = byRole.map((row): RoleBurnRow => ({
    key: row.isRoot ? "root" : (row.roleSlug ?? "unassigned"),
    kind: row.isRoot ? "root" : row.roleSlug === null ? "unassigned" : "role",
    roleSlug: row.roleSlug,
    tokens: row.tokens,
    threads: row.threads,
    unknown: row.unknown,
  }));
  const order = (row: RoleBurnRow) =>
    row.kind === "root"
      ? -1
      : row.kind === "unassigned"
        ? Number.MAX_SAFE_INTEGER
        : (rank.get(row.roleSlug ?? "") ?? Number.MAX_SAFE_INTEGER - 1);
  return rows.toSorted((a, b) => order(a) - order(b));
}

export const UNKNOWN_USAGE_TOOLTIP = (driver: string | null) =>
  `${driver ?? "This provider"} does not report token counts for these turns`;
