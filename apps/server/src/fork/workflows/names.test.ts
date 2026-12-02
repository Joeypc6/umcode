import { expect, it } from "@effect/vitest";

import { callName, canonicalJson, hashOf, sha256 } from "./names.ts";

it("writes the same text for objects with the same keys in any order", () => {
  expect(canonicalJson({ b: 1, a: [2, { d: 4, c: 3 }] })).toBe('{"a":[2,{"c":3,"d":4}],"b":1}');
  expect(canonicalJson({ a: 1, b: undefined })).toBe(canonicalJson({ a: 1 }));
  expect(hashOf({ x: 1, y: 2 })).toBe(hashOf({ y: 2, x: 1 }));
  expect(canonicalJson(undefined)).toBe("null");
});

it("names a call by its label and a hash of what it asks", () => {
  const first = callName("ping", "say PONG", { label: "ping" }, 1);
  expect(first).toMatch(/^ping·[0-9a-f]{10}$/);
  expect(callName("ping", "say PONG", { label: "ping" }, 1)).toBe(first);
  expect(callName("ping", "say PING", { label: "ping" }, 1)).not.toBe(first);
});

it("numbers a repeated identical call and slugs a prompt without a label", () => {
  const second = callName(undefined, "Do the Thing, please!", {}, 2);
  expect(second).toMatch(/^do-the-thing-please·[0-9a-f]{10}#2$/);
  expect(callName(undefined, "???", {}, 1)).toMatch(/^agent·/);
  expect(callName(undefined, "x".repeat(100), {}, 1).split("·")[0]).toHaveLength(32);
});

it("hashes text with sha256", () => {
  expect(sha256("abc")).toBe("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
});
