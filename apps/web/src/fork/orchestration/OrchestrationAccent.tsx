import { ROLE_TINT_KEYS, type RoleTintKey } from "./roles/catalog";

const TINT_HUE = {
  blue: 255,
  violet: 295,
  amber: 75,
  indigo: 275,
  orange: 50,
  cyan: 210,
  emerald: 160,
  slate: 255,
  rose: 15,
  lime: 125,
} as const satisfies Record<RoleTintKey, number>;

const tint = (key: RoleTintKey, light: boolean) => {
  const hue = TINT_HUE[key];
  if (key === "slate") return light ? `oklch(0.5 0.03 ${hue})` : `oklch(0.75 0.03 ${hue})`;
  const warm = key === "amber" || key === "lime" || key === "orange";
  return light
    ? `oklch(${warm ? 0.6 : 0.55} 0.16 ${hue})`
    : `oklch(${warm ? 0.8 : 0.74} 0.14 ${hue})`;
};

const props = (light: boolean) =>
  ROLE_TINT_KEYS.map((key) => `--umcode-role-${key}:${tint(key, light)};`).join("");

const CSS = [
  `:root{--umcode-orch-accent:oklch(0.55 0.2 295);${props(true)}}`,
  `.dark{--umcode-orch-accent:oklch(0.72 0.16 295);${props(false)}}`,
  `[data-slot="sidebar-inset"]:has(~ [data-umcode-orch-dock="root"])::before{content:"";position:absolute;inset:0 0 auto 0;height:2px;background:var(--umcode-orch-accent);z-index:1;pointer-events:none}`,
].join("\n");

/** Tokens for every fork surface, plus a 2px edge on the inset that a root's dock follows. React hoists and dedupes it by href. */
export function OrchestrationAccent() {
  return (
    <style href="umcode-orch" precedence="default">
      {CSS}
    </style>
  );
}
