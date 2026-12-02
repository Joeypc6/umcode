import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

it.effect("keeps the server and web wire copies byte-identical", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const read = (...segments: string[]) =>
      fileSystem.readFileString(path.join(import.meta.dirname, ...segments));
    expect(yield* read("httpWire.ts")).toBe(
      yield* read("../../../../web/src/fork/workflows/wire.ts"),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
