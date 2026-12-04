// @effect-diagnostics nodeBuiltinImport:off -- reads two repo files directly for byte equality.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { expect, it } from "@effect/vitest";

const root = NodePath.resolve(import.meta.dirname, "../../../../..");

it("keeps server and web a-chat wire schemas byte-identical", () => {
  const server = NodeFS.readFileSync(
    NodePath.join(root, "apps/server/src/fork/achat/wire.ts"),
    "utf8",
  );
  const web = NodeFS.readFileSync(NodePath.join(root, "apps/web/src/fork/achat/wire.ts"), "utf8");
  expect(web).toBe(server);
});
