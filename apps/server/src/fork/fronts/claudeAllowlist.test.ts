import { expect, it } from "@effect/vitest";
import { Tool } from "effect/ai";
import * as Context from "effect/Context";

import { CLAUDE_READ_ONLY_T3_MCP_ALLOWED_TOOLS } from "../../orchestration-v2/Adapters/ClaudeAdapterV2.ts";
import { FrontsTool } from "./mcp.ts";

it("t3_fronts writes, so Claude read-only sandboxes ask before it", () => {
  expect(Context.get(FrontsTool.annotations, Tool.Readonly)).toBe(false);
  expect(CLAUDE_READ_ONLY_T3_MCP_ALLOWED_TOOLS).not.toContain("mcp__t3-code__t3_fronts");
});
