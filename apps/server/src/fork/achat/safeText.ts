import type { AChatFileRef, AChatMessage } from "./wire.ts";

const REVIEW_KINDS = ["review.ruleset", "review.assigned", "review.delivery"] as const;

const BIDI_AND_SEPARATORS = new Set(
  "\u061c\u2028\u2029\u200e\u200f\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069",
);

export const safeText = (text: string): string => {
  let out = "";
  for (const ch of text) {
    const code = ch.codePointAt(0) ?? 0;
    if (ch === "\n") {
      out += " \u23ce ";
    } else if (
      code < 0x20 ||
      code === 0x7f ||
      (code >= 0x80 && code < 0xa0) ||
      BIDI_AND_SEPARATORS.has(ch)
    ) {
      out += `\\u${code.toString(16).padStart(4, "0")}`;
    } else {
      out += ch;
    }
  }
  return out;
};

export interface WakeCandidate {
  readonly from?: string | null;
  readonly to?: string | null;
  readonly kind?: string | null;
  readonly mentions?: ReadonlyArray<string> | null;
}

export const isReviewFrame = (msg: WakeCandidate): boolean => {
  const kind = msg.kind ?? "";
  return (
    (kind.startsWith("review.") || (REVIEW_KINDS as ReadonlyArray<string>).includes(kind)) &&
    !msg.from
  );
};

export const wakes = (msg: WakeCandidate, me: string, mode: "mentions" | "all"): boolean => {
  if (isReviewFrame(msg) || msg.from === me) return false;
  if (mode === "all" || msg.to === me) return true;
  const login = me.split("/")[0];
  const mentions = new Set(msg.mentions ?? []);
  return mentions.has(me) || mentions.has(login ?? me) || mentions.has("@everyone");
};

const roundHalfEvenDiv = (numerator: number, denominator: number): number => {
  const quotient = Math.floor(numerator / denominator);
  const twiceRemainder = 2 * (numerator - quotient * denominator);
  if (twiceRemainder > denominator) return quotient + 1;
  if (twiceRemainder < denominator) return quotient;
  return quotient % 2 === 0 ? quotient : quotient + 1;
};

const MIB = 1024 * 1024;

export const formatSize = (bytes: number): string => {
  const n = Math.trunc(Number.isFinite(bytes) ? bytes : 0);
  if (n >= MIB) {
    const tenths = roundHalfEvenDiv(n * 10, MIB);
    return `${Math.floor(tenths / 10)}.${tenths % 10} MB`;
  }
  if (n <= 0) return "1 KB";
  return `${Math.max(1, roundHalfEvenDiv(n, 1024))} KB`;
};

const PY_WHITESPACE =
  "\t\n\u000b\u000c\r\u001c\u001d\u001e\u001f \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000";
const PY_STRIP = new RegExp(`^[${PY_WHITESPACE}]+|[${PY_WHITESPACE}]+$`, "gu");

export interface BatchLineMessage {
  readonly id: string;
  readonly channel?: string | null;
  readonly from?: string | null;
  readonly to?: string | null;
  readonly kind?: string | null;
  readonly replyTo?: string | null;
  readonly text?: string | null;
  readonly files?: ReadonlyArray<Partial<AChatFileRef>> | null;
}

export const formatBatchLine = (msg: BatchLineMessage, me: string): string => {
  let where = `#${(msg.channel ?? "").replace(/^#/, "")} ${msg.from ?? ""}`;
  if (msg.to) where = msg.from === me ? `DM to ${msg.to}` : `DM from ${msg.from ?? ""}`;
  const kind = msg.kind || "msg";
  let tags = kind === "msg" ? "" : ` [${kind}]`;
  if (msg.replyTo) tags += ` re:${msg.replyTo}`;
  let text = safeText((msg.text ?? "").replaceAll("\r\n", "\n"));
  for (const file of msg.files ?? []) {
    text += ` [file: ${safeText(file.name ?? "")} \u00b7 ${formatSize(Number(file.bytes ?? 0))} \u00b7 ${safeText(file.id ?? "")}]`;
  }
  return `id:${safeText(msg.id)} ${safeText(where)}${safeText(tags)}: ${text.replace(PY_STRIP, "")}`;
};

const safeOrNull = (value: string | null): string | null =>
  value === null ? null : safeText(value);

export const escapeMessage = (msg: AChatMessage): AChatMessage => ({
  id: safeText(msg.id),
  channel: safeOrNull(msg.channel),
  from: safeText(msg.from),
  to: safeOrNull(msg.to),
  kind: safeText(msg.kind),
  replyTo: safeOrNull(msg.replyTo),
  text: safeText(msg.text.replaceAll("\r\n", "\n")),
  files: msg.files.map((file) => ({
    id: safeText(file.id),
    name: safeText(file.name),
    bytes: file.bytes,
  })),
  mentions: msg.mentions.map(safeText),
  at: safeText(msg.at),
});
