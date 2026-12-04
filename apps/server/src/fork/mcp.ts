import * as Layer from "effect/Layer";

import type * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as AChat from "./achat/mcp.ts";
import * as Fronts from "./fronts/mcp.ts";
import * as Orchestration from "./orchestration/mcp.ts";
import * as Workflows from "./workflows/mcp.ts";

export const withForkTools =
  (register: typeof McpHttpServer.toolkitRegistration) =>
  <A, E, R>(upstream: Layer.Layer<A, E, R>) =>
    AChat.withForkTools(register)(
      Orchestration.withForkTools(register)(
        Workflows.withForkTools(register)(Fronts.withForkTools(register)(upstream)),
      ),
    );
