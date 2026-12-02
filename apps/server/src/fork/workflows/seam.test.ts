// @effect-diagnostics nodeBuiltinImport:off
import { expect, it } from "@effect/vitest";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import { hosted } from "./host.ts";
import { WorkflowScriptTool } from "./mcp.ts";
import { HOST_AGENT, HOST_SCRIPT, RESERVED } from "./wire.ts";

const here = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const server = NodePath.join(here, "..", "..");

const sources = (directory: string): Array<string> =>
  NodeFS.readdirSync(directory).flatMap((entry) => {
    const path = NodePath.join(directory, entry);
    if (path.includes(`${NodePath.join("src", "fork")}`)) return [];
    if (NodeFS.statSync(path).isDirectory()) return sources(path);
    return /\.ts$/.test(entry) && !/\.test\.ts$/.test(entry) ? [path] : [];
  });

it("is the only definition of t3_workflow_script and of the reserved workflow names", () => {
  const files = sources(server);
  expect(files.length).toBeGreaterThan(100);
  const defining = files.filter((file) =>
    NodeFS.readFileSync(file, "utf8").includes('"t3_workflow_script"'),
  );
  expect(defining).toEqual([]);
  const claiming = files.filter((file) =>
    /workflow\(\s*["'`]umcode-/.test(NodeFS.readFileSync(file, "utf8")),
  );
  expect(claiming).toEqual([]);
  expect(WorkflowScriptTool.name).toBe("t3_workflow_script");
  expect([...RESERVED].sort()).toEqual([HOST_AGENT, HOST_SCRIPT].sort());
});

it("keeps make's signature, so the one-line seam stays a drop-in", async () => {
  const { make } = await import("../../workflows/WorkflowRuntime.ts");
  const wrapped = hosted(make);
  expect(typeof wrapped).toBe("function");
  expect(wrapped.length).toBe(3);
  expect(make.length).toBe(3);
  const source = NodeFS.readFileSync(
    NodePath.join(server, "workflows", "WorkflowRuntime.ts"),
    "utf8",
  );
  expect(source).toContain("ForkScripts.hosted(make)(");
});
