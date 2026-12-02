import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { expect, it } from "@effect/vitest";

it("keeps the server and web wire copies byte-identical", () => {
  const read = (...segments: string[]) =>
    NodeFS.readFileSync(NodePath.join(import.meta.dirname, ...segments), "utf8");
  expect(read("wire.ts")).toBe(read("../../../../web/src/fork/fronts/wire.ts"));
});
