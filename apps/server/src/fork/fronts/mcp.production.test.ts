import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../../config.ts";
import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpSessionRegistry from "../../mcp/McpSessionRegistry.ts";
import * as MilestoneHub from "../../milestones/MilestoneHub.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { routeLayer } from "./http.ts";
import { handlerServices, scopeFor, threads } from "./testkit.ts";

const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: () =>
    Effect.succeed({
      scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    } as never),
});

const sessions = (tokens: ReadonlyArray<string>) =>
  Layer.mock(McpSessionRegistry.McpSessionRegistry)({
    resolve: (token) => Effect.succeed(tokens.includes(token) ? scopeFor(token) : undefined),
  });

const jsonLines = (text: string) =>
  text
    .split("\n")
    .filter((line) => line.startsWith("data: ") || line.startsWith("{"))
    .map((line) => JSON.parse(line.replace(/^data: /u, "")) as { id?: number });

it.live(
  "t3_fronts works through the production MCP layer and shares one store with the routes",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              threads,
              auth,
              sessions(["direct", "deferred", "proxy"]),
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        const session = (token: string, exposure?: "deferred" | "deferred-proxy") =>
          Effect.gen(function* () {
            const headers = {
              accept: "application/json, text/event-stream",
              authorization: `Bearer ${token}`,
              ...(exposure === undefined ? {} : { "t3-tool-exposure": exposure }),
            };
            const initialize = yield* httpClient.post("/mcp", {
              headers,
              body: HttpBody.text(
                `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
                "application/json",
              ),
            });
            const rpc = (method: string, params: object) =>
              httpClient
                .post("/mcp", {
                  headers: {
                    ...headers,
                    "mcp-session-id": initialize.headers["mcp-session-id"]!,
                    "mcp-protocol-version": "2025-06-18",
                  },
                  body: HttpBody.text(
                    JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
                    "application/json",
                  ),
                })
                .pipe(
                  Effect.flatMap((response) => response.text),
                  Effect.map((text): any => jsonLines(text).find((message) => message.id === 2)),
                );
            return {
              tools: rpc("tools/list", {}).pipe(
                Effect.map((body) => body.result.tools as ReadonlyArray<Record<string, any>>),
              ),
              call: (name: string, args: object) => rpc("tools/call", { name, arguments: args }),
            };
          });

        const direct = yield* session("direct");
        const listed = (yield* direct.tools).find((tool) => tool.name === "t3_fronts");
        expect(listed?.annotations).toMatchObject({ readOnlyHint: false, destructiveHint: false });

        const upsert = {
          action: "upsert",
          title: "Spec 07",
          state: "parked",
          why: "Waits for the review",
          unparkCondition: "Review done",
        };
        const firstEvent = yield* Deferred.make<void>();
        const events = yield* httpClient.get("/api/fork/fronts/events?threadId=thread-direct").pipe(
          Effect.flatMap((response) =>
            response.stream.pipe(
              Stream.decodeText,
              Stream.splitLines,
              Stream.filter((chunk) => chunk.startsWith("data: ")),
              Stream.tap(() => Deferred.succeed(firstEvent, undefined)),
              Stream.take(2),
              Stream.runCollect,
            ),
          ),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(firstEvent);
        const written = yield* direct.call("t3_fronts", upsert);
        expect(written.result.structuredContent.changed).toMatchObject({
          id: "spec-07",
          revision: 1,
        });
        const revisions = (yield* Fiber.join(events)).map(
          (chunk) => JSON.parse(chunk.slice("data: ".length)).revision as number,
        );
        expect(revisions).toEqual([0, 1]);
        const route = yield* httpClient
          .get("/api/fork/fronts?threadId=thread-direct")
          .pipe(Effect.flatMap((response) => response.json));
        expect(route).toMatchObject({ revision: 1, items: [{ id: "spec-07" }] });
        const listedResult = yield* direct.call("t3_fronts", { action: "list" });
        expect(listedResult.result.structuredContent.open).toMatchObject({
          runningDelegates: 1,
          parked: 1,
        });

        const deferring = yield* session("deferred", "deferred");
        expect((yield* deferring.tools).map((tool) => tool.name)).not.toContain("t3_fronts");
        const found = yield* deferring.call("tool_search", { query: "parked needs owner fronts" });
        expect(found.result.structuredContent.tools.map((tool: any) => tool.name)).toContain(
          "t3_fronts",
        );
        expect((yield* deferring.tools).map((tool) => tool.name)).toContain("t3_fronts");
        expect(
          (yield* deferring.call("t3_fronts", { action: "list" })).result.structuredContent.items,
        ).toEqual([]);

        const proxying = yield* session("proxy", "deferred-proxy");
        const proxied = yield* proxying.call("tool_search", { query: "parked needs owner fronts" });
        expect(proxied.result.structuredContent.tools.map((tool: any) => tool.name)).toContain(
          "t3_fronts",
        );
        const viaProxy = yield* proxying.call("tool_call", {
          name: "t3_fronts",
          arguments: { action: "list" },
        });
        expect(viaProxy.result.structuredContent.items).toEqual([]);
        const badArgs = yield* proxying.call("tool_call", {
          name: "t3_fronts",
          arguments: { action: 123 },
        });
        expect(badArgs.result.isError).toBe(true);
        expect(badArgs.result.content[0].text).toContain("Expected inputSchema:");

        const fileSystem = yield* FileSystem.FileSystem;
        expect(yield* fileSystem.exists(`${config.stateDir}/fork/fronts.sqlite`)).toBe(true);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            NodeHttpServer.layerTest,
            ServerConfig.layerTest(process.cwd(), { prefix: "fronts-prod-" }).pipe(
              Layer.provide(NodeServices.layer),
            ),
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    ),
);
