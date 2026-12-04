import type { AChatMessage } from "./wire";

const BIDI = new Set([
  0x061c, 0x2028, 0x2029, 0x200e, 0x200f, 0x202a, 0x202b, 0x202c, 0x202d, 0x202e, 0x2066, 0x2067,
  0x2068, 0x2069,
]);

const escapesAt = (code: number) =>
  (code <= 0x1f && code !== 0x0a) || (code >= 0x7f && code <= 0x9f) || BIDI.has(code);

/** Same escapes as the server's `safeText`; newlines stay so React can show them as lines. */
export function escapeBidiAndControls(text: string): string {
  let out = "";
  for (const char of text) {
    const code = char.codePointAt(0) ?? 0;
    out += escapesAt(code) ? `\\u${code.toString(16).padStart(4, "0")}` : char;
  }
  return out;
}

export function formatFileBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return "?";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
}

export const isImageFile = (name: string): boolean => /\.(png|jpe?g|webp)$/i.test(name);

const DM_CHANNEL_KEY = /^dm-[0-9a-f]{24}$/;

/** The `Mentions` feed: a DM to the identity, or a mention of it, its login or everyone. */
export function isMentionMessage(message: AChatMessage, identity: string): boolean {
  if (message.from === identity) return false;
  if (message.to === identity) return true;
  if (message.channel !== null && DM_CHANNEL_KEY.test(message.channel) && message.to === null) {
    return true;
  }
  const login = `@${identity.slice(1).split("/")[0] ?? ""}`;
  return message.mentions.some(
    (mention) => mention === identity || mention === login || mention === "@everyone",
  );
}
