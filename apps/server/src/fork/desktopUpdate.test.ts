// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test hashes fixtures synchronously.
import * as NodeCrypto from "node:crypto";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test packs a CLI archive fixture with tar.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test reads the packed archive to hash it.
import * as NodeFS from "node:fs";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  managedNightlyDeniedMessage,
  managedUpdatesMessage,
  type ManagedUpdatesPolicy,
} from "@t3tools/contracts";
import {
  CLI_RELEASE_BASE_URL_ENV,
  CLI_RELEASES_PAGE_URL,
  cliArchiveFileName,
} from "@t3tools/shared/cliRelease";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as TestConsole from "effect/testing/TestConsole";
import { HttpClient, HttpClientResponse } from "effect/http";

import { pinnedRuntimePaths } from "../cloud/pinnedRuntime.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ProcessRunner from "../processRunner.ts";
import {
  forkUpdate,
  FORK_INSTALL_RECEIPT_FILE,
  FORK_UPDATE_LOCK_FILE,
  isAppImageRunning,
  isSafeAssetName,
  isSafeVersion,
  readInstallReceipt,
  runForkUpdate as runForkUpdateWith,
  writeInstallReceipt,
  type ForkUpdateDeps,
  type ForkUpdateInput,
  type InstallReceipt,
} from "./desktopUpdate.ts";

const sha256 = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");

const OLD_BODY = "old appimage";
const NEW_BODY = "new appimage";
const APPIMAGE_NAME = "Umcode-Nightly-x86_64.AppImage";

const setup = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "umcode-fork-update-" });
  const appImagePath = path.join(baseDir, "install", "Umcode.AppImage");
  yield* fs.makeDirectory(path.dirname(appImagePath), { recursive: true });
  yield* fs.writeFileString(appImagePath, OLD_BODY);
  yield* fs.chmod(appImagePath, 0o755);
  return { fs, path, baseDir, appImagePath };
});

const releaseReceipt = (appImagePath: string, installedVersion: string): InstallReceipt => ({
  source: { kind: "release", repository: "UMCEKO/umcode", channel: "nightly" },
  appImagePath,
  installedVersion,
  updatedAt: "2026-12-01T00:00:00.000Z",
});

const localReceipt = (appImagePath: string, dir: string): InstallReceipt => ({
  source: { kind: "local", dir },
  appImagePath,
  installedVersion: "local-old",
  updatedAt: "2026-12-01T00:00:00.000Z",
});

const makeLocalDir = (opts: { readonly sums?: string | undefined; readonly body?: string }) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "umcode-fork-build-" });
    yield* fs.writeFileString(path.join(dir, APPIMAGE_NAME), opts.body ?? NEW_BODY);
    if (opts.sums !== undefined) {
      yield* fs.writeFileString(path.join(dir, "SHA256SUMS"), opts.sums);
    }
    return dir;
  });

const NEW_TAG = "v0.1.14-nightly.20261203.9";
const NEW_VERSION = "0.1.14-nightly.20261203.9";

const makeReleaseClient = (opts: {
  readonly versions: ReadonlyArray<string>;
  readonly appImageBody?: string;
  readonly sums?: string;
  readonly requests?: Array<string>;
  readonly repository?: string;
}) =>
  HttpClient.make((request) => {
    opts.requests?.push(request.url);
    const url = new URL(request.url);
    const respond = (body: string, status = 200) =>
      Effect.succeed(HttpClientResponse.fromWeb(request, new Response(body, { status })));
    if (url.origin === "https://api.github.com") {
      assert.equal(url.pathname, `/repos/${opts.repository ?? "UMCEKO/umcode"}/releases`);
      return respond(JSON.stringify(opts.versions.map((tag_name) => ({ tag_name }))));
    }
    assert.equal(url.origin, "https://github.com");
    if (url.pathname.endsWith("/SHA256SUMS")) {
      return respond(opts.sums ?? `${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n`);
    }
    if (url.pathname.endsWith(`/${APPIMAGE_NAME}`)) {
      return respond(opts.appImageBody ?? NEW_BODY);
    }
    return respond("not found", 404);
  });

const provideClient = (client: HttpClient.HttpClient) =>
  Effect.provideService(HttpClient.HttpClient, client);

const noNetwork = HttpClient.make(() => Effect.die("unexpected network request"));

const noNetworkAfterIndex = HttpClient.make((request) =>
  new URL(request.url).origin === "https://api.github.com"
    ? Effect.succeed(
        HttpClientResponse.fromWeb(request, new Response(JSON.stringify([{ tag_name: NEW_TAG }]))),
      )
    : Effect.die(`unexpected download ${request.url}`),
);

const services = (updates?: ManagedUpdatesPolicy) =>
  Layer.mergeAll(
    ManagedPolicy.layerTest(
      updates === undefined
        ? undefined
        : { schemaVersion: 1, organization: "Example Corp", limits: { updates } },
    ),
    ProcessRunner.layer,
  );

const runForkUpdateVersioned = <A, E, R>(
  input: ForkUpdateInput,
  upstream: (requestedVersion: string | undefined) => Effect.Effect<A, E, R>,
  deps: ForkUpdateDeps = {},
  updates?: ManagedUpdatesPolicy,
) => runForkUpdateWith(input, upstream, deps).pipe(Effect.provide(services(updates)));

const runForkUpdate = <A, E, R>(
  input: ForkUpdateInput,
  upstream: Effect.Effect<A, E, R>,
  deps: ForkUpdateDeps = {},
  updates?: ManagedUpdatesPolicy,
) => runForkUpdateVersioned(input, () => upstream, deps, updates);

const notRunning: ForkUpdateDeps["isRunning"] = () => Effect.succeed(false);
const running: ForkUpdateDeps["isRunning"] = () => Effect.succeed(true);

const leftovers = (dir: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    return (yield* fs.readDirectory(dir)).sort();
  });

it.layer(NodeServices.layer)("fork install receipt", (it) => {
  it.effect("round-trips a release receipt and a local receipt", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        assert.isTrue(Option.isNone(yield* readInstallReceipt(baseDir)));

        const release = releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1");
        yield* writeInstallReceipt(baseDir, release);
        assert.deepStrictEqual(Option.getOrUndefined(yield* readInstallReceipt(baseDir)), release);
        assert.isFalse(yield* fs.exists(path.join(baseDir, `${FORK_INSTALL_RECEIPT_FILE}.tmp`)));

        const local = localReceipt(appImagePath, "/tmp/umcode-build");
        yield* writeInstallReceipt(baseDir, local);
        assert.deepStrictEqual(Option.getOrUndefined(yield* readInstallReceipt(baseDir)), local);
      }),
    ),
  );

  it.effect("reads the receipt shape that install-linux.sh writes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir } = yield* setup;
        yield* fs.writeFileString(
          path.join(baseDir, FORK_INSTALL_RECEIPT_FILE),
          '{"source":{"kind":"release","repository":"UMCEKO/umcode","channel":"nightly","baseUrl":"https://m.example/x"},"appImagePath":"/home/u/.local/share/umcode/Umcode.AppImage","installedVersion":"0.1.14-nightly.20261203.9","updatedAt":"2026-12-02T15:00:35.000Z"}\n',
        );
        const receipt = Option.getOrThrow(yield* readInstallReceipt(baseDir));
        assert.equal(receipt.installedVersion, "0.1.14-nightly.20261203.9");
        assert.deepStrictEqual(receipt.source, {
          kind: "release",
          repository: "UMCEKO/umcode",
          channel: "nightly",
          baseUrl: "https://m.example/x",
        });
        yield* fs.writeFileString(
          path.join(baseDir, FORK_INSTALL_RECEIPT_FILE),
          '{"source":{"kind":"local","dir":"/b"},"appImagePath":"/a","installedVersion":"local-306c6ca74075","updatedAt":"2026-12-02T15:00:36.000Z"}\n',
        );
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)).source, {
          kind: "local",
          dir: "/b",
        });
      }),
    ),
  );

  it.effect("keeps the optional baseUrl of a release source", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { baseDir, appImagePath } = yield* setup;
        const receipt: InstallReceipt = {
          ...releaseReceipt(appImagePath, "0.1.13"),
          source: {
            kind: "release",
            repository: "UMCEKO/umcode",
            channel: "stable",
            baseUrl: "https://mirror.example/download",
          },
        };
        yield* writeInstallReceipt(baseDir, receipt);
        assert.deepStrictEqual(Option.getOrUndefined(yield* readInstallReceipt(baseDir)), receipt);
      }),
    ),
  );

  it.effect("rejects receipts that break the schema", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        const receiptPath = path.join(baseDir, FORK_INSTALL_RECEIPT_FILE);
        const bad = [
          "not json",
          JSON.stringify({
            source: { kind: "ftp", host: "x" },
            appImagePath,
            installedVersion: "1",
            updatedAt: "x",
          }),
          JSON.stringify({
            ...releaseReceipt(appImagePath, "1"),
            source: { kind: "release", repository: "no-slash", channel: "nightly" },
          }),
          JSON.stringify({
            ...releaseReceipt(appImagePath, "1"),
            source: { kind: "release", repository: "a/b", channel: "preview" },
          }),
          JSON.stringify({ source: { kind: "local", dir: "/x" }, appImagePath }),
        ];
        for (const text of bad) {
          yield* fs.writeFileString(receiptPath, text);
          const error = yield* readInstallReceipt(baseDir).pipe(Effect.flip);
          assert.equal(error._tag, "ForkUpdateError");
          assert.include(error.message, "is not valid");
        }
      }),
    ),
  );
});

it.layer(NodeServices.layer)("umcode update without a receipt", (it) => {
  it.effect("runs upstream untouched and returns its result", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { baseDir } = yield* setup;
        let runs = 0;
        const result = yield* runForkUpdate(
          { baseDir, assumeYes: false },
          Effect.sync(() => {
            runs += 1;
            return "upstream-result";
          }),
        );
        assert.equal(result, "upstream-result");
        assert.equal(runs, 1);
      }).pipe(provideClient(noNetwork)),
    ),
  );

  it.effect("runs upstream and warns when the receipt is unreadable", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir } = yield* setup;
        yield* fs.writeFileString(path.join(baseDir, FORK_INSTALL_RECEIPT_FILE), "{}");
        let runs = 0;
        yield* runForkUpdate(
          { baseDir, assumeYes: false },
          Effect.sync(() => {
            runs += 1;
          }),
        );
        assert.equal(runs, 1);
        const errors = yield* TestConsole.errorLines;
        assert.include(errors.join("\n"), "The desktop app will not be updated");
      }).pipe(provideClient(noNetwork), Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("forkUpdate wraps a runner that takes the command input", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { baseDir } = yield* setup;
        const seen: Array<string> = [];
        const wrapped = forkUpdate((input: { baseDir: string; assumeYes: boolean; tag: string }) =>
          Effect.sync(() => {
            seen.push(input.tag);
            return input.tag.toUpperCase();
          }),
        );
        assert.equal(
          yield* wrapped({ baseDir, assumeYes: true, tag: "abc" }).pipe(Effect.provide(services())),
          "ABC",
        );
        assert.deepStrictEqual(seen, ["abc"]);
      }).pipe(provideClient(noNetwork)),
    ),
  );
});

it.layer(NodeServices.layer)("umcode update from a local build folder", (it) => {
  it.effect(
    "replaces the installed AppImage after verifying SHA256SUMS, without network or upstream",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, baseDir, appImagePath } = yield* setup;
          const dir = yield* makeLocalDir({ sums: `${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n` });
          yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
          let upstreamRuns = 0;
          yield* runForkUpdate(
            { baseDir, assumeYes: false },
            Effect.sync(() => {
              upstreamRuns += 1;
            }),
            { isRunning: notRunning },
          );
          assert.equal(upstreamRuns, 0);
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
          assert.equal((yield* fs.stat(appImagePath)).mode & 0o777, 0o755);
          assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
          const receipt = Option.getOrThrow(yield* readInstallReceipt(baseDir));
          assert.equal(receipt.installedVersion, `local-${sha256(NEW_BODY).slice(0, 12)}`);
          assert.notEqual(receipt.updatedAt, "2026-12-01T00:00:00.000Z");
          assert.deepStrictEqual(receipt.source, { kind: "local", dir });
        }).pipe(provideClient(noNetwork)),
      ),
  );

  it.effect("accepts a folder without SHA256SUMS", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const dir = yield* makeLocalDir({});
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, { isRunning: notRunning });
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
      }).pipe(provideClient(noNetwork)),
    ),
  );

  it.effect("rejects a tampered AppImage and leaves the install and receipt untouched", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const dir = yield* makeLocalDir({
          sums: `${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n`,
          body: "tampered appimage",
        });
        const receipt = localReceipt(appImagePath, dir);
        yield* writeInstallReceipt(baseDir, receipt);
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(Effect.flip);
        assert.equal(error._tag, "ForkUpdateError");
        assert.include(error.message, "does not match its SHA256SUMS checksum");
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
      }).pipe(provideClient(noNetwork)),
    ),
  );

  it.effect("rejects a SHA256SUMS that does not list the AppImage", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const dir = yield* makeLocalDir({ sums: `${sha256(NEW_BODY)}  Other.AppImage\n` });
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(Effect.flip);
        assert.include(error.message, "does not list");
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
      }).pipe(provideClient(noNetwork)),
    ),
  );

  it.effect("fails when the folder holds no AppImage", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "umcode-fork-empty-" });
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(Effect.flip);
        assert.include(error.message, "No Umcode*.AppImage found");
      }).pipe(provideClient(noNetwork)),
    ),
  );

  it.effect("does nothing when the installed AppImage already matches the folder", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const dir = yield* makeLocalDir({ body: OLD_BODY });
        const receipt = localReceipt(appImagePath, dir);
        yield* writeInstallReceipt(baseDir, receipt);
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, { isRunning: running });
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
        const lines = (yield* TestConsole.logLines).join("\n");
        assert.include(lines, "already matches");
        assert.notInclude(lines, "is running");
      }).pipe(provideClient(noNetwork), Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );
});

it.layer(NodeServices.layer)("umcode update from a release", (it) => {
  it.effect("updates the CLI first, then verifies and installs the newer AppImage atomically", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        const requests: Array<string> = [];
        const order: Array<string> = [];
        const result = yield* runForkUpdate(
          { baseDir, assumeYes: false },
          Effect.sync(() => {
            order.push(`upstream after ${requests.length} requests`);
            return "cli-updated";
          }),
          { isRunning: notRunning },
        ).pipe(
          provideClient(
            makeReleaseClient({
              versions: [NEW_TAG, "v0.1.13-nightly.20261202.1"],
              requests,
            }),
          ),
        );
        assert.equal(result, "cli-updated");
        assert.deepStrictEqual(order, ["upstream after 1 requests"]);
        assert.deepStrictEqual(requests.slice(1), [
          `https://github.com/UMCEKO/umcode/releases/download/${NEW_TAG}/SHA256SUMS`,
          `https://github.com/UMCEKO/umcode/releases/download/${NEW_TAG}/${APPIMAGE_NAME}`,
        ]);
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        assert.equal((yield* fs.stat(appImagePath)).mode & 0o777, 0o755);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        const receipt = Option.getOrThrow(yield* readInstallReceipt(baseDir));
        assert.equal(receipt.installedVersion, NEW_VERSION);
        assert.notEqual(receipt.updatedAt, "2026-12-01T00:00:00.000Z");
      }),
    ),
  );

  it.effect("downloads from the receipt's baseUrl override", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(baseDir, {
          ...releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
          source: {
            kind: "release",
            repository: "UMCEKO/umcode",
            channel: "nightly",
            baseUrl: "https://mirror.example/umcode",
          },
        });
        const requests: Array<string> = [];
        const client = HttpClient.make((request) => {
          requests.push(request.url);
          const url = new URL(request.url);
          const reply = (body: string) =>
            Effect.succeed(HttpClientResponse.fromWeb(request, new Response(body)));
          if (url.origin === "https://api.github.com") {
            return reply(JSON.stringify([{ tag_name: NEW_TAG }]));
          }
          assert.equal(url.origin, "https://mirror.example");
          return reply(
            url.pathname.endsWith("SHA256SUMS")
              ? `${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n`
              : NEW_BODY,
          );
        });
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: notRunning,
        }).pipe(provideClient(client));
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        assert.include(requests[1], `/umcode/${NEW_TAG}/SHA256SUMS`);
      }),
    ),
  );

  it.effect("rejects a download that fails its checksum and keeps the old AppImage", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const receipt = releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1");
        yield* writeInstallReceipt(baseDir, receipt);
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(
          provideClient(makeReleaseClient({ versions: [NEW_TAG], appImageBody: "evil appimage" })),
          Effect.flip,
        );
        assert.include(error.message, "does not match its SHA256SUMS checksum");
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
      }),
    ),
  );

  it.effect("fails when SHA256SUMS lists no Umcode AppImage", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(
          provideClient(
            makeReleaseClient({
              versions: [NEW_TAG],
              sums: `${sha256("cli")}  umcode-${NEW_VERSION}-linux-x64.tar.gz\n`,
            }),
          ),
          Effect.flip,
        );
        assert.include(error.message, "lists 0 Umcode AppImages");
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
      }),
    ),
  );

  it.effect("leaves the AppImage alone when it is already on the newest release", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const receipt = releaseReceipt(appImagePath, NEW_VERSION);
        yield* writeInstallReceipt(baseDir, receipt);
        const requests: Array<string> = [];
        let upstreamRuns = 0;
        yield* runForkUpdate(
          { baseDir, assumeYes: false },
          Effect.sync(() => {
            upstreamRuns += 1;
          }),
          { isRunning: running },
        ).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG], requests })));
        assert.equal(upstreamRuns, 1);
        assert.equal(requests.length, 1);
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("ignores releases from the other channel", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(provideClient(makeReleaseClient({ versions: ["v0.2.0"] })), Effect.flip);
        assert.include(error.message, "No published nightly release was found on UMCEKO/umcode");
      }),
    ),
  );

  it.effect("does not touch the AppImage when the upstream update fails", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        const requests: Array<string> = [];
        const error = yield* runForkUpdate(
          { baseDir, assumeYes: true },
          Effect.fail("upstream failed" as const),
          { isRunning: notRunning },
        ).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG], requests })), Effect.flip);
        assert.equal(error, "upstream failed");
        assert.equal(requests.length, 1);
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
      }),
    ),
  );
});

it.layer(NodeServices.layer)("umcode update with the desktop app running", (it) => {
  const runRelease = (baseDir: string, assumeYes: boolean, deps: ForkUpdateDeps) =>
    runForkUpdate({ baseDir, assumeYes }, Effect.void, deps).pipe(
      provideClient(makeReleaseClient({ versions: [NEW_TAG] })),
    );

  it.effect(
    "without a terminal and without --yes it stages <AppImage>.pending and replaces nothing",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, baseDir, appImagePath } = yield* setup;
          const receipt = releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1");
          yield* writeInstallReceipt(baseDir, receipt);
          let prompts = 0;
          yield* runRelease(baseDir, false, {
            isRunning: running,
            isTty: () => false,
            confirm: () => Effect.sync(() => (prompts += 1) > 0),
          });
          assert.equal(prompts, 0);
          assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
          assert.equal(yield* fs.readFileString(`${appImagePath}.pending`), NEW_BODY);
          assert.equal((yield* fs.stat(`${appImagePath}.pending`)).mode & 0o777, 0o755);
          assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), [
            "Umcode.AppImage",
            "Umcode.AppImage.pending",
            "Umcode.AppImage.pending.json",
          ]);
          assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
          const lines = (yield* TestConsole.logLines).join("\n");
          assert.include(lines, "stops running turns and delegates");
          assert.include(lines, `staged at ${appImagePath}.pending`);
          assert.include(lines, "run `umcode update` again");
          assert.notInclude(lines, "mv ");
        }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
      ),
  );

  it.effect("in a terminal it asks (default No) and leaves the app when declined", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const receipt = releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1");
        yield* writeInstallReceipt(baseDir, receipt);
        const questions: Array<string> = [];
        yield* runRelease(baseDir, false, {
          isRunning: running,
          isTty: () => true,
          confirm: (message) => Effect.sync(() => (questions.push(message), false)),
        });
        assert.deepStrictEqual(questions, ["Replace the running Umcode AppImage?"]);
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("in a terminal it replaces the app when confirmed", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        yield* runRelease(baseDir, false, {
          isRunning: running,
          isTty: () => true,
          confirm: () => Effect.succeed(true),
        });
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        assert.equal(
          Option.getOrThrow(yield* readInstallReceipt(baseDir)).installedVersion,
          NEW_VERSION,
        );
        assert.include((yield* TestConsole.logLines).join("\n"), "Restart Umcode");
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("--yes replaces the app without asking, even without a terminal", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        yield* fs.writeFileString(`${appImagePath}.pending`, "stale pending");
        yield* runRelease(baseDir, true, {
          isRunning: running,
          isTty: () => false,
          confirm: () => Effect.die("must not prompt"),
        });
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("a stopped app is replaced silently, with no warning or prompt", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        yield* runRelease(baseDir, false, {
          isRunning: notRunning,
          isTty: () => true,
          confirm: () => Effect.die("must not prompt"),
        });
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        assert.notInclude((yield* TestConsole.logLines).join("\n"), "is running");
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("detects a running AppImage from the APPIMAGE variable of other processes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        const proc = path.join(baseDir, "proc");
        yield* fs.makeDirectory(path.join(proc, "101"), { recursive: true });
        yield* fs.makeDirectory(path.join(proc, "102"), { recursive: true });
        yield* fs.makeDirectory(path.join(proc, "self"), { recursive: true });
        yield* fs.writeFileString(
          path.join(proc, "101", "environ"),
          "HOME=/root\0APPIMAGE=/other/Umcode.AppImage\0",
        );
        yield* fs.writeFileString(path.join(proc, "self", "environ"), `APPIMAGE=${appImagePath}\0`);
        const check = isAppImageRunning(proc);
        assert.isFalse(yield* check(appImagePath));
        yield* fs.writeFileString(
          path.join(proc, "102", "environ"),
          `PATH=/bin\0APPIMAGE=${appImagePath}\0`,
        );
        assert.isTrue(yield* check(appImagePath));
        assert.isTrue(yield* isAppImageRunning(path.join(baseDir, "missing-proc"))(appImagePath));
      }),
    ),
  );
});

it.layer(NodeServices.layer)(
  "umcode update resolves one target for the CLI and the desktop",
  (it) => {
    const OLD_VERSION = "0.1.13-nightly.20261202.1";
    const asLinux = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.provideService(HostProcess.Platform, "linux"),
        Effect.provideService(HostProcess.Architecture, "x64"),
      );

    it.effect(
      "passes the exact resolved version to the CLI update, then installs that version",
      () =>
        Effect.scoped(
          Effect.gen(function* () {
            const { fs, baseDir, appImagePath } = yield* setup;
            yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
            const seen: Array<string | undefined> = [];
            yield* runForkUpdateVersioned(
              { baseDir, assumeYes: false },
              (requestedVersion) => Effect.sync(() => void seen.push(requestedVersion)),
              { isRunning: notRunning },
            ).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG] })));
            assert.deepStrictEqual(seen, [NEW_VERSION]);
            assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
          }),
        ),
    );

    it.effect("an explicit version skips the release list and keeps both on that version", () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, baseDir, appImagePath } = yield* setup;
          yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
          const seen: Array<string | undefined> = [];
          const requests: Array<string> = [];
          yield* runForkUpdateVersioned(
            { baseDir, assumeYes: false, requestedVersion: NEW_VERSION },
            (requestedVersion) => Effect.sync(() => void seen.push(requestedVersion)),
            { isRunning: notRunning },
          ).pipe(provideClient(makeReleaseClient({ versions: [], requests })));
          assert.deepStrictEqual(seen, [NEW_VERSION]);
          assert.isFalse(requests.some((url) => url.startsWith("https://api.github.com")));
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        }),
      ),
    );

    it.effect("rejects a version that is not an exact version before anything runs", () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { baseDir, appImagePath } = yield* setup;
          yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
          for (const requestedVersion of ["../x", "1.2", "1.2.3/../../y", "latest"]) {
            let runs = 0;
            const error = yield* runForkUpdateVersioned(
              { baseDir, assumeYes: true, requestedVersion },
              () => Effect.sync(() => void (runs += 1)),
            ).pipe(provideClient(noNetwork), Effect.flip);
            assert.include(error.message, "is not an exact version");
            assert.equal(runs, 0);
          }
        }),
      ),
    );

    it.effect("keeps a newer desktop app unless --allow-downgrade is given", () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, baseDir, appImagePath } = yield* setup;
          yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, NEW_VERSION));
          let runs = 0;
          const input = { baseDir, assumeYes: true, requestedVersion: OLD_VERSION };
          const upstream = () => Effect.sync(() => void (runs += 1));
          const client = makeReleaseClient({ versions: [] });
          yield* runForkUpdateVersioned(input, upstream, { isRunning: notRunning }).pipe(
            provideClient(client),
          );
          assert.equal(runs, 1);
          assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
          assert.include((yield* TestConsole.logLines).join("\n"), `already on ${NEW_VERSION}`);

          yield* runForkUpdateVersioned({ ...input, allowDowngrade: true }, upstream, {
            isRunning: notRunning,
          }).pipe(provideClient(client));
          assert.equal(runs, 2);
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
          assert.equal(
            Option.getOrThrow(yield* readInstallReceipt(baseDir)).installedVersion,
            OLD_VERSION,
          );
        }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
      ),
    );

    it.effect("--channel moves the receipt's channel and the preview channel is refused", () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { baseDir, appImagePath } = yield* setup;
          yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
          yield* runForkUpdateVersioned(
            { baseDir, assumeYes: true, channel: "stable" },
            () => Effect.void,
            { isRunning: notRunning },
          ).pipe(provideClient(makeReleaseClient({ versions: ["v0.2.0"] })));
          const receipt = Option.getOrThrow(yield* readInstallReceipt(baseDir));
          assert.equal(receipt.installedVersion, "0.2.0");
          assert.deepStrictEqual(receipt.source, {
            kind: "release",
            repository: "UMCEKO/umcode",
            channel: "stable",
          });
          const error = yield* runForkUpdateVersioned(
            { baseDir, assumeYes: true, channel: "preview" },
            () => Effect.void,
          ).pipe(provideClient(noNetwork), Effect.flip);
          assert.include(error.message, "no preview channel");
        }),
      ),
    );

    it.effect("points the CLI update at the receipt's base URL or custom repository", () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { baseDir, appImagePath } = yield* setup;
          const readBase = Effect.gen(function* () {
            return (yield* HostProcess.Environment)[CLI_RELEASE_BASE_URL_ENV];
          });
          yield* writeInstallReceipt(baseDir, {
            ...releaseReceipt(appImagePath, NEW_VERSION),
            source: { kind: "release", repository: "Other/fork", channel: "nightly" },
          });
          const bases: Array<string | undefined> = [];
          const run = () =>
            runForkUpdateVersioned(
              { baseDir, assumeYes: true },
              () => readBase.pipe(Effect.map((base) => void bases.push(base))),
              { isRunning: notRunning },
            ).pipe(
              Effect.provideService(HostProcess.Environment, {}),
              provideClient(makeReleaseClient({ versions: [NEW_TAG], repository: "Other/fork" })),
            );
          yield* run();
          yield* writeInstallReceipt(baseDir, {
            ...releaseReceipt(appImagePath, NEW_VERSION),
            source: {
              kind: "release",
              repository: "UMCEKO/umcode",
              channel: "nightly",
              baseUrl: "https://mirror.example/umcode",
            },
          });
          yield* runForkUpdateVersioned(
            { baseDir, assumeYes: true },
            () => readBase.pipe(Effect.map((base) => void bases.push(base))),
            { isRunning: notRunning },
          ).pipe(
            Effect.provideService(HostProcess.Environment, {}),
            provideClient(
              HttpClient.make((request) =>
                Effect.succeed(
                  HttpClientResponse.fromWeb(
                    request,
                    new Response(JSON.stringify([{ tag_name: NEW_TAG }])),
                  ),
                ),
              ),
            ),
          );
          const defaultRepository = CLI_RELEASES_PAGE_URL.replace(
            "https://github.com/",
            "",
          ).replace("/releases", "");
          yield* writeInstallReceipt(baseDir, {
            ...releaseReceipt(appImagePath, NEW_VERSION),
            source: { kind: "release", repository: defaultRepository, channel: "nightly" },
          });
          yield* runForkUpdateVersioned(
            { baseDir, assumeYes: true },
            () => readBase.pipe(Effect.map((base) => void bases.push(base))),
            { isRunning: notRunning },
          ).pipe(
            Effect.provideService(HostProcess.Environment, {}),
            provideClient(
              makeReleaseClient({ versions: [NEW_TAG], repository: defaultRepository }),
            ),
          );
          assert.deepStrictEqual(bases, [
            "https://github.com/Other/fork/releases/download",
            "https://mirror.example/umcode",
            `https://github.com/${defaultRepository}/releases/download`,
          ]);
        }),
      ),
    );

    it.effect("uses the managed update mirror for the version and the AppImage", () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, baseDir, appImagePath } = yield* setup;
          yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
          const requests: Array<string> = [];
          const seen: Array<string | undefined> = [];
          const client = HttpClient.make((request) => {
            requests.push(request.url);
            const url = new URL(request.url);
            assert.equal(url.origin, "https://mirror.example");
            const reply = (body: string) =>
              Effect.succeed(HttpClientResponse.fromWeb(request, new Response(body)));
            if (url.pathname === "/feed/nightly-linux.yml")
              return reply(`version: ${NEW_VERSION}\n`);
            if (url.pathname.endsWith("/SHA256SUMS")) {
              return reply(`${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n`);
            }
            return reply(NEW_BODY);
          });
          yield* asLinux(
            runForkUpdateVersioned(
              { baseDir, assumeYes: true },
              (requestedVersion) => Effect.sync(() => void seen.push(requestedVersion)),
              { isRunning: notRunning },
              { mode: "auto", feedUrl: "https://mirror.example/feed" },
            ),
          ).pipe(provideClient(client));
          assert.deepStrictEqual(seen, [NEW_VERSION]);
          assert.deepStrictEqual(requests, [
            "https://mirror.example/feed/nightly-linux.yml",
            `https://mirror.example/feed/v${NEW_VERSION}/SHA256SUMS`,
            `https://mirror.example/feed/v${NEW_VERSION}/${APPIMAGE_NAME}`,
          ]);
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        }),
      ),
    );
  },
);

it.layer(NodeServices.layer)("umcode update obeys the managed update policy", (it) => {
  const refused = (
    receipt: (appImagePath: string, dir: string) => InstallReceipt,
    updates: ManagedUpdatesPolicy,
    message: string,
  ) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const dir = yield* makeLocalDir({});
        const written = receipt(appImagePath, dir);
        yield* writeInstallReceipt(baseDir, written);
        let runs = 0;
        const error = yield* runForkUpdate(
          { baseDir, assumeYes: true },
          Effect.sync(() => void (runs += 1)),
          { isRunning: notRunning },
          updates,
        ).pipe(provideClient(noNetwork), Effect.flip);
        assert.equal(error.message, message);
        assert.equal(runs, 0);
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), written);
      }),
    );

  it.effect("refuses a release update when updates are off, before any network request", () =>
    refused(
      (appImagePath) => releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
      { mode: "off" },
      managedUpdatesMessage("Example Corp"),
    ),
  );

  it.effect("refuses the nightly channel of a release receipt when nightly is denied", () =>
    refused(
      (appImagePath) => releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
      { mode: "auto", allowNightly: false },
      managedNightlyDeniedMessage("Example Corp"),
    ),
  );

  it.effect("refuses a local build folder when updates are off", () =>
    refused(
      (appImagePath, dir) => localReceipt(appImagePath, dir),
      { mode: "off" },
      managedUpdatesMessage("Example Corp"),
    ),
  );

  it.effect("refuses a nightly local build when nightly is denied", () =>
    refused(
      (appImagePath, dir) => localReceipt(appImagePath, dir),
      { mode: "auto", allowNightly: false },
      managedNightlyDeniedMessage("Example Corp"),
    ),
  );

  it.effect("does not install from a local build folder around a managed mirror", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const dir = yield* makeLocalDir({});
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        yield* runForkUpdate(
          { baseDir, assumeYes: true },
          Effect.void,
          { isRunning: notRunning },
          {
            mode: "auto",
            feedUrl: "https://mirror.example/feed",
          },
        ).pipe(provideClient(noNetwork));
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.include((yield* TestConsole.logLines).join("\n"), "update mirror");
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );
});

it.layer(NodeServices.layer)("umcode update stages safely", (it) => {
  it.effect("accepts only plain versions and asset names", () =>
    Effect.sync(() => {
      for (const good of ["0.1.14", "0.1.14-nightly.20261203.9", "1.0.0-rc.1"]) {
        assert.isTrue(isSafeVersion(good), good);
      }
      for (const bad of ["", "1.2", "../1.2.3", "1.2.3/..", "1.2.3-../x", "v1.2.3", "1.2.3 "]) {
        assert.isFalse(isSafeVersion(bad), bad);
      }
      for (const good of ["Umcode-Nightly-x86_64.AppImage", "umcode-0.1.14-linux-x64.tar.gz"]) {
        assert.isTrue(isSafeAssetName(good), good);
      }
      for (const bad of [
        "",
        "..",
        "a/b",
        "../x.AppImage",
        "Umcode..AppImage",
        "x\\y",
        ".hidden",
        "a b",
      ]) {
        assert.isFalse(isSafeAssetName(bad), bad);
      }
    }),
  );

  it.effect("refuses an unsafe asset name in SHA256SUMS and leaves everything alone", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const receipt = releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1");
        yield* writeInstallReceipt(baseDir, receipt);
        const requests: Array<string> = [];
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(
          provideClient(
            makeReleaseClient({
              versions: [NEW_TAG],
              sums: `${sha256(NEW_BODY)}  Umcode/../evil.AppImage\n`,
              requests,
            }),
          ),
          Effect.flip,
        );
        assert.include(error.message, "unsafe asset");
        assert.isFalse(requests.some((url) => url.includes("evil")));
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
      }),
    ),
  );

  it.effect("replaces the real file behind an aliased AppImage path and keeps the alias", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir } = yield* setup;
        const realDir = path.join(baseDir, "real");
        yield* fs.makeDirectory(realDir);
        const real = path.join(realDir, "Umcode-real.AppImage");
        yield* fs.writeFileString(real, OLD_BODY);
        const alias = path.join(baseDir, "install", "alias.AppImage");
        yield* fs.makeDirectory(path.dirname(alias), { recursive: true });
        yield* fs.symlink(real, alias);
        yield* writeInstallReceipt(baseDir, releaseReceipt(alias, "0.1.13-nightly.20261202.1"));
        const asked: Array<string> = [];
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: (target) => Effect.sync(() => (asked.push(target), false)),
        }).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG] })));
        assert.deepStrictEqual(asked, [yield* fs.realPath(real)]);
        assert.isTrue((yield* fs.readLink(alias)) === real);
        assert.equal(yield* fs.readFileString(real), NEW_BODY);
        assert.deepStrictEqual(yield* leftovers(realDir), ["Umcode-real.AppImage"]);
        const receipt = Option.getOrThrow(yield* readInstallReceipt(baseDir));
        assert.equal(receipt.appImagePath, alias);
        assert.equal(receipt.installedVersion, NEW_VERSION);
      }),
    ),
  );

  it.effect("refuses to replace a directory", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* fs.remove(appImagePath);
        yield* fs.makeDirectory(appImagePath);
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG] })), Effect.flip);
        assert.include(error.message, "is a directory");
        assert.deepStrictEqual(yield* leftovers(appImagePath), []);
      }),
    ),
  );

  it.effect(
    "a live lock holder blocks the update; a dead one is cleared; the lock is released",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, path, baseDir, appImagePath } = yield* setup;
          const receipt = releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1");
          yield* writeInstallReceipt(baseDir, receipt);
          const lock = path.join(baseDir, FORK_UPDATE_LOCK_FILE);
          yield* fs.writeFileString(lock, `${process.pid}\n`);
          let runs = 0;
          const blocked = yield* runForkUpdate(
            { baseDir, assumeYes: true },
            Effect.sync(() => void (runs += 1)),
            { isRunning: notRunning },
          ).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG] })), Effect.flip);
          assert.include(blocked.message, "Another umcode update is running");
          assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
          assert.equal(yield* fs.readFileString(lock), `${process.pid}\n`);

          yield* fs.writeFileString(lock, "99999999\n");
          yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
            isRunning: notRunning,
          }).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG] })));
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
          assert.isFalse(yield* fs.exists(lock));

          yield* writeInstallReceipt(baseDir, receipt);
          yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
            isRunning: notRunning,
          }).pipe(
            provideClient(makeReleaseClient({ versions: [NEW_TAG], appImageBody: "evil" })),
            Effect.flip,
          );
          assert.isFalse(yield* fs.exists(lock));
        }),
      ),
  );

  it.effect(
    "applies a staged update once the app is closed, verifying it against its checksum",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, baseDir, appImagePath } = yield* setup;
          yield* writeInstallReceipt(
            baseDir,
            releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
          );
          yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
            isRunning: running,
            isTty: () => false,
          }).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG] })));
          assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
          assert.equal(yield* fs.readFileString(`${appImagePath}.pending`), NEW_BODY);

          const requests: Array<string> = [];
          yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
            isRunning: notRunning,
          }).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG], requests })));
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
          assert.equal(requests.length, 1);
          assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
          const receipt = Option.getOrThrow(yield* readInstallReceipt(baseDir));
          assert.equal(receipt.installedVersion, NEW_VERSION);
          assert.isFalse(yield* fs.exists(`${baseDir}/${FORK_INSTALL_RECEIPT_FILE}.tmp`));
          const lines = (yield* TestConsole.logLines).join("\n");
          assert.include(lines, "Applied the staged desktop update");
        }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
      ),
  );

  it.effect("keeps a staged update waiting while the app runs and does not download it again", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        const deps = { isRunning: running, isTty: () => false } satisfies ForkUpdateDeps;
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, deps).pipe(
          provideClient(makeReleaseClient({ versions: [NEW_TAG] })),
        );
        const requests: Array<string> = [];
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, deps).pipe(
          provideClient(makeReleaseClient({ versions: [NEW_TAG], requests })),
        );
        assert.equal(requests.length, 1);
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.equal(yield* fs.readFileString(`${appImagePath}.pending`), NEW_BODY);
        assert.include((yield* TestConsole.logLines).join("\n"), "already staged and verified");
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("never applies a staged file whose bytes changed since it was verified", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(
          baseDir,
          releaseReceipt(appImagePath, "0.1.13-nightly.20261202.1"),
        );
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: running,
          isTty: () => false,
        }).pipe(provideClient(makeReleaseClient({ versions: [NEW_TAG] })));
        yield* fs.writeFileString(`${appImagePath}.pending`, "swapped bytes");
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: notRunning,
        }).pipe(provideClient(makeReleaseClient({ versions: ["v0.0.1-nightly.20260101.1"] })));
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
        assert.include(
          (yield* TestConsole.errorLines).join("\n"),
          "does not match its recorded checksum",
        );
        assert.equal(
          Option.getOrThrow(yield* readInstallReceipt(baseDir)).installedVersion,
          "0.1.13-nightly.20261202.1",
        );
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect(
    "finds a running app through an alias of its path, and treats an unreadable /proc as running",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, path, baseDir, appImagePath } = yield* setup;
          const alias = path.join(baseDir, "alias.AppImage");
          yield* fs.symlink(appImagePath, alias);
          const proc = path.join(baseDir, "proc");
          yield* fs.makeDirectory(path.join(proc, "201"), { recursive: true });
          yield* fs.writeFileString(path.join(proc, "201", "environ"), `APPIMAGE=${alias}\0`);
          yield* fs.makeDirectory(path.join(proc, "202"), { recursive: true });
          yield* fs.writeFileString(
            path.join(proc, "202", "environ"),
            `APPIMAGE=${path.join(baseDir, "install", "..", "install", "Other.AppImage")}\0`,
          );
          const check = isAppImageRunning(proc);
          assert.isTrue(yield* check(appImagePath));
          assert.isTrue(yield* check(alias));
          yield* fs.remove(path.join(proc, "201"), { recursive: true });
          assert.isFalse(yield* check(appImagePath));
          yield* fs.writeFileString(
            path.join(proc, "202", "environ"),
            `APPIMAGE=${path.join(baseDir, "install", "..", "install", "Umcode.AppImage")}\0`,
          );
          assert.isTrue(yield* check(appImagePath));
          assert.isTrue(yield* isAppImageRunning(path.join(baseDir, "no-proc"))(appImagePath));
          yield* fs.remove(path.join(proc, "202"), { recursive: true });
          assert.isTrue(yield* check(appImagePath));
        }),
      ),
  );
});

it.layer(NodeServices.layer)("umcode update installs the CLI from a local build folder", (it) => {
  const ENTRY = Effect.gen(function* () {
    const path = yield* Path.Path;
    return path.basename(pinnedRuntimePaths(path, "/x", "1.0.0", "linux").entryPath);
  });

  const makeBuild = (opts: { readonly tamperCli?: boolean; readonly listCli?: boolean } = {}) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const entry = yield* ENTRY;
      const dir = yield* makeLocalDir({});
      const stem = `umcode-${NEW_VERSION}-linux-x64`;
      const source = yield* fs.makeTempDirectoryScoped({ prefix: "umcode-fork-cli-src-" });
      yield* fs.makeDirectory(path.join(source, stem));
      yield* fs.writeFileString(path.join(source, stem, entry), '#!/bin/sh\necho "cli-ok"\n');
      yield* fs.chmod(path.join(source, stem, entry), 0o755);
      const archive = cliArchiveFileName(NEW_VERSION, "linux-x64");
      NodeChildProcess.execFileSync("tar", ["-czf", path.join(dir, archive), "-C", source, stem]);
      const archiveHash = NodeCrypto.createHash("sha256")
        .update(NodeFS.readFileSync(path.join(dir, archive)))
        .digest("hex");
      yield* fs.writeFileString(
        path.join(dir, "SHA256SUMS"),
        `${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n${opts.listCli === false ? "" : `${archiveHash}  ${archive}\n`}`,
      );
      if (opts.tamperCli === true) {
        yield* fs.writeFileString(path.join(dir, archive), "not the archive that was hashed");
      }
      return { dir, archive, entry };
    });

  const hostLayer =
    (baseDir: string) =>
    <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.provideService(HostProcess.Platform, "linux"),
        Effect.provideService(HostProcess.Architecture, "x64"),
        Effect.provideService(HostProcess.HomeDirectory, baseDir),
        Effect.provideService(HostProcess.Environment, {
          T3CODE_INSTALL_BIN_DIR: `${baseDir}/bin`,
        }),
      );

  it.effect("unpacks into runtime/versions, repoints the launcher and records it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        const { dir, entry } = yield* makeBuild();
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: notRunning,
        }).pipe(hostLayer(baseDir), provideClient(noNetwork));
        const versionDir = path.join(baseDir, "runtime/versions", NEW_VERSION);
        assert.equal(
          (yield* fs.readFileString(path.join(versionDir, ".install-complete"))).trim(),
          NEW_VERSION,
        );
        assert.equal((yield* fs.stat(path.join(versionDir, entry))).mode & 0o111, 0o111);
        const launcher = path.join(baseDir, "bin", entry);
        assert.include(yield* fs.readFileString(launcher), path.join(versionDir, entry));
        assert.include(yield* fs.readFileString(path.join(baseDir, "runtime/launchers")), launcher);
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
        assert.deepStrictEqual(
          (yield* leftovers(path.join(baseDir, "runtime/versions"))).filter((n) =>
            n.startsWith("."),
          ),
          [],
        );
        const again = yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: notRunning,
        }).pipe(hostLayer(baseDir), provideClient(noNetwork), Effect.exit);
        assert.isTrue(again._tag === "Success");
      }),
    ),
  );

  it.effect("leaves a launcher it does not own alone", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        const { dir, entry } = yield* makeBuild();
        yield* fs.makeDirectory(path.join(baseDir, "bin"));
        yield* fs.writeFileString(path.join(baseDir, "bin", entry), "#!/bin/sh\necho mine\n");
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: notRunning,
        }).pipe(hostLayer(baseDir), provideClient(noNetwork));
        assert.equal(
          yield* fs.readFileString(path.join(baseDir, "bin", entry)),
          "#!/bin/sh\necho mine\n",
        );
        assert.include((yield* TestConsole.logLines).join("\n"), "is not an Umcode launcher");
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect(
    "a CLI archive that fails SHA256SUMS stops the whole update before anything changes",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, path, baseDir, appImagePath } = yield* setup;
          const { dir } = yield* makeBuild({ tamperCli: true });
          const receipt = localReceipt(appImagePath, dir);
          yield* writeInstallReceipt(baseDir, receipt);
          const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
            isRunning: notRunning,
          }).pipe(hostLayer(baseDir), provideClient(noNetwork), Effect.flip);
          assert.include(error.message, "does not match its SHA256SUMS checksum");
          assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
          assert.isFalse(yield* fs.exists(path.join(baseDir, "runtime/versions", NEW_VERSION)));
          assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
          assert.isFalse(yield* fs.exists(path.join(baseDir, "bin")));
        }),
      ),
  );

  it.effect("a CLI archive missing from SHA256SUMS is refused", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        const { dir } = yield* makeBuild({ listCli: false });
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        const error = yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(hostLayer(baseDir), provideClient(noNetwork), Effect.flip);
        assert.include(
          error.message,
          `does not list ${cliArchiveFileName(NEW_VERSION, "linux-x64")}`,
        );
        assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
      }),
    ),
  );

  it.effect(
    "holds the CLI back with a deferred desktop update, then installs both once applied",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, path, baseDir, appImagePath } = yield* setup;
          const { dir, entry } = yield* makeBuild();
          yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
          yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
            isRunning: running,
            isTty: () => false,
          }).pipe(hostLayer(baseDir), provideClient(noNetwork));
          assert.equal(yield* fs.readFileString(appImagePath), OLD_BODY);
          assert.equal(yield* fs.readFileString(`${appImagePath}.pending`), NEW_BODY);
          assert.isFalse(yield* fs.exists(path.join(baseDir, "runtime/versions", NEW_VERSION)));
          const pendingInode = Option.getOrThrow((yield* fs.stat(`${appImagePath}.pending`)).ino);

          yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
            isRunning: notRunning,
          }).pipe(hostLayer(baseDir), provideClient(noNetwork));
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
          assert.equal(Option.getOrThrow((yield* fs.stat(appImagePath)).ino), pendingInode);
          assert.isTrue(
            yield* fs.exists(path.join(baseDir, "runtime/versions", NEW_VERSION, entry)),
          );
          assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
          assert.equal(
            Option.getOrThrow(yield* readInstallReceipt(baseDir)).installedVersion,
            `local-${sha256(NEW_BODY).slice(0, 12)}`,
          );
        }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
      ),
  );

  it.effect("discards a staged local build once the build folder holds a different one", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        const { dir } = yield* makeBuild();
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: running,
          isTty: () => false,
        }).pipe(hostLayer(baseDir), provideClient(noNetwork));
        assert.equal(yield* fs.readFileString(`${appImagePath}.pending`), NEW_BODY);
        const rebuilt = "rebuilt appimage";
        yield* fs.writeFileString(path.join(dir, APPIMAGE_NAME), rebuilt);
        yield* fs.writeFileString(
          path.join(dir, "SHA256SUMS"),
          (yield* fs.readFileString(path.join(dir, "SHA256SUMS"))).replace(
            sha256(NEW_BODY),
            sha256(rebuilt),
          ),
        );
        yield* runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
          isRunning: notRunning,
        }).pipe(hostLayer(baseDir), provideClient(noNetwork));
        assert.equal(yield* fs.readFileString(appImagePath), rebuilt);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        assert.include(
          (yield* TestConsole.errorLines).join("\n"),
          "is not the update this run resolved",
        );
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect("unpacks a rebuilt archive of the same version again", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        const { dir, archive, entry } = yield* makeBuild();
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        const run = () =>
          runForkUpdate({ baseDir, assumeYes: true }, Effect.void, { isRunning: notRunning }).pipe(
            hostLayer(baseDir),
            provideClient(noNetwork),
          );
        yield* run();
        const versionDir = path.join(baseDir, "runtime/versions", NEW_VERSION);
        const firstSha = (yield* fs.readFileString(
          path.join(versionDir, ".umcode-archive-sha256"),
        )).trim();
        assert.equal(
          (yield* fs.readFileString(path.join(versionDir, ".install-complete"))).trim(),
          NEW_VERSION,
        );

        const stem = `umcode-${NEW_VERSION}-linux-x64`;
        const source = yield* fs.makeTempDirectoryScoped({ prefix: "umcode-fork-cli-rebuilt-" });
        yield* fs.makeDirectory(path.join(source, stem));
        yield* fs.writeFileString(
          path.join(source, stem, entry),
          '#!/bin/sh\necho "cli-rebuilt"\n',
        );
        yield* fs.chmod(path.join(source, stem, entry), 0o755);
        NodeChildProcess.execFileSync("tar", ["-czf", path.join(dir, archive), "-C", source, stem]);
        const rebuiltSha = NodeCrypto.createHash("sha256")
          .update(NodeFS.readFileSync(path.join(dir, archive)))
          .digest("hex");
        yield* fs.writeFileString(
          path.join(dir, "SHA256SUMS"),
          `${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n${rebuiltSha}  ${archive}\n`,
        );
        yield* run();
        assert.include(yield* fs.readFileString(path.join(versionDir, entry)), "cli-rebuilt");
        assert.equal(
          (yield* fs.readFileString(path.join(versionDir, ".umcode-archive-sha256"))).trim(),
          rebuiltSha,
        );
        assert.notEqual(firstSha, rebuiltSha);
        assert.equal(
          (yield* fs.readFileString(path.join(versionDir, ".install-complete"))).trim(),
          NEW_VERSION,
        );
      }),
    ),
  );

  it.effect("repoints a launcher recorded in runtime/launchers outside the default bin dir", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir, appImagePath } = yield* setup;
        const { dir, entry } = yield* makeBuild();
        const elsewhere = path.join(baseDir, "elsewhere");
        const recorded = path.join(elsewhere, entry);
        const versionsDir = path.join(baseDir, "runtime/versions");
        yield* fs.makeDirectory(elsewhere, { recursive: true });
        yield* fs.makeDirectory(versionsDir, { recursive: true });
        yield* fs.writeFileString(
          recorded,
          `#!/bin/sh\nexec '${path.join(versionsDir, "0.0.1", entry)}' "$@"\n`,
        );
        yield* fs.writeFileString(path.join(baseDir, "runtime/launchers"), `\n${recorded}\n`);
        yield* writeInstallReceipt(baseDir, localReceipt(appImagePath, dir));
        yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void, {
          isRunning: notRunning,
        }).pipe(hostLayer(baseDir), provideClient(noNetwork));
        const target = path.join(versionsDir, NEW_VERSION, entry);
        assert.include(yield* fs.readFileString(recorded), target);
        assert.include(yield* fs.readFileString(path.join(baseDir, "bin", entry)), target);
      }),
    ),
  );
});

it.layer(NodeServices.layer)("umcode update locks the whole run", (it) => {
  it.effect(
    "holds the lock before the receipt is read, so a live holder stops even the CLI update",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, path, baseDir } = yield* setup;
          yield* fs.writeFileString(path.join(baseDir, FORK_UPDATE_LOCK_FILE), `${process.pid}\n`);
          let runs = 0;
          const error = yield* runForkUpdate(
            { baseDir, assumeYes: true },
            Effect.sync(() => void (runs += 1)),
          ).pipe(provideClient(noNetwork), Effect.flip);
          assert.include(error.message, "Another umcode update is running");
          assert.equal(runs, 0);
        }),
      ),
  );

  it.effect("keeps the lock held while the CLI update runs and releases it after", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir } = yield* setup;
        const lock = path.join(baseDir, FORK_UPDATE_LOCK_FILE);
        const during: Array<boolean> = [];
        yield* runForkUpdate(
          { baseDir, assumeYes: true },
          fs.exists(lock).pipe(Effect.map((held) => void during.push(held))),
        ).pipe(provideClient(noNetwork));
        assert.deepStrictEqual(during, [true]);
        assert.isFalse(yield* fs.exists(lock));
      }),
    ),
  );

  it.effect("never unlinks a stale lock without holding the reclaim guard", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, path, baseDir } = yield* setup;
        const lock = path.join(baseDir, FORK_UPDATE_LOCK_FILE);
        yield* fs.writeFileString(lock, "99999999\n");
        yield* fs.makeDirectory(`${lock}.reclaim`);
        let runs = 0;
        const error = yield* runForkUpdate(
          { baseDir, assumeYes: true },
          Effect.sync(() => void (runs += 1)),
        ).pipe(provideClient(noNetwork), Effect.flip);
        assert.include(error.message, "Another umcode update is running");
        assert.equal(runs, 0);
        assert.equal(yield* fs.readFileString(lock), "99999999\n");
        yield* fs.remove(`${lock}.reclaim`, { recursive: true });
        yield* runForkUpdate({ baseDir, assumeYes: true }, Effect.void).pipe(
          provideClient(noNetwork),
        );
        assert.isFalse(yield* fs.exists(lock));
        assert.isFalse(yield* fs.exists(`${lock}.reclaim`));
      }),
    ),
  );
});

it.layer(NodeServices.layer)("umcode update stages against the resolved target", (it) => {
  const OLD_VERSION = "0.1.13-nightly.20261202.1";
  const stage = (baseDir: string, client = makeReleaseClient({ versions: [NEW_TAG] })) =>
    runForkUpdate({ baseDir, assumeYes: false }, Effect.void, {
      isRunning: running,
      isTty: () => false,
    }).pipe(provideClient(client));
  const apply = (
    baseDir: string,
    client: HttpClient.HttpClient,
    extra: Partial<ForkUpdateInput> = {},
  ) =>
    runForkUpdate({ baseDir, assumeYes: false, ...extra }, Effect.void, {
      isRunning: notRunning,
    }).pipe(provideClient(client));

  it.effect("applies a verified pending file by renaming it, not by downloading it again", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
        yield* stage(baseDir);
        const pendingInode = Option.getOrThrow((yield* fs.stat(`${appImagePath}.pending`)).ino);
        yield* apply(baseDir, noNetworkAfterIndex);
        assert.equal(Option.getOrThrow((yield* fs.stat(appImagePath)).ino), pendingInode);
        assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect(
    "discards a pending file for another version, channel or source and downloads fresh",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, baseDir, appImagePath } = yield* setup;
          const receipt = releaseReceipt(appImagePath, OLD_VERSION);
          yield* writeInstallReceipt(baseDir, receipt);
          yield* stage(baseDir);
          const newer = "0.1.15-nightly.20261204.1";
          const body = "newer appimage";
          yield* apply(
            baseDir,
            makeReleaseClient({
              versions: [`v${newer}`],
              appImageBody: body,
              sums: `${sha256(body)}  ${APPIMAGE_NAME}\n`,
            }),
          );
          assert.equal(yield* fs.readFileString(appImagePath), body);
          assert.equal(
            Option.getOrThrow(yield* readInstallReceipt(baseDir)).installedVersion,
            newer,
          );
          assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);

          yield* writeInstallReceipt(baseDir, { ...receipt, installedVersion: OLD_VERSION });
          yield* stage(baseDir);
          const discardedBefore = (yield* TestConsole.errorLines).length;
          yield* writeInstallReceipt(baseDir, {
            ...receipt,
            installedVersion: OLD_VERSION,
            source: {
              ...receipt.source,
              baseUrl: "https://mirror.example/umcode",
            } as InstallReceipt["source"],
          });
          const requests: Array<string> = [];
          yield* apply(
            baseDir,
            HttpClient.make((request) => {
              requests.push(request.url);
              const url = new URL(request.url);
              const reply = (text: string) =>
                Effect.succeed(HttpClientResponse.fromWeb(request, new Response(text)));
              if (url.origin === "https://api.github.com") {
                return reply(JSON.stringify([{ tag_name: NEW_TAG }]));
              }
              return reply(
                url.pathname.endsWith("/SHA256SUMS")
                  ? `${sha256(NEW_BODY)}  ${APPIMAGE_NAME}\n`
                  : NEW_BODY,
              );
            }),
          );
          assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
          assert.isTrue(requests.some((url) => url.startsWith("https://mirror.example/umcode/")));
          assert.isAbove((yield* TestConsole.errorLines).length, discardedBefore);
        }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
      ),
  );

  it.effect("a pending file for a managed mirror is not applied once the mirror is gone", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { fs, baseDir, appImagePath } = yield* setup;
        yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
        yield* stage(baseDir);
        yield* fs.writeFileString(
          `${appImagePath}.pending.json`,
          JSON.stringify({
            version: NEW_VERSION,
            sha256: sha256(NEW_BODY),
            channel: "nightly",
            sourceKey: "release:UMCEKO/umcode@https://mirror.example/feed",
          }),
        );
        yield* apply(baseDir, makeReleaseClient({ versions: [NEW_TAG] }));
        assert.include(
          (yield* TestConsole.errorLines).join("\n"),
          "release:UMCEKO/umcode@https://mirror.example/feed",
        );
        assert.equal(yield* fs.readFileString(appImagePath), NEW_BODY);
      }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
    ),
  );

  it.effect(
    "keeps the staged file when the receipt cannot be staged, and applies it next run",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { fs, path, baseDir, appImagePath } = yield* setup;
          yield* writeInstallReceipt(baseDir, releaseReceipt(appImagePath, OLD_VERSION));
          yield* stage(baseDir);
          yield* fs.makeDirectory(path.join(baseDir, `${FORK_INSTALL_RECEIPT_FILE}.tmp`));
          const failed = yield* apply(baseDir, noNetworkAfterIndex).pipe(Effect.flip);
          assert.isDefined(failed);
          assert.equal(yield* fs.readFileString(`${appImagePath}.pending`), NEW_BODY);
          assert.isTrue(yield* fs.exists(`${appImagePath}.pending.json`));
          yield* fs.remove(path.join(baseDir, `${FORK_INSTALL_RECEIPT_FILE}.tmp`), {
            recursive: true,
          });
          yield* apply(baseDir, noNetworkAfterIndex);
          assert.equal(
            Option.getOrThrow(yield* readInstallReceipt(baseDir)).installedVersion,
            NEW_VERSION,
          );
          assert.deepStrictEqual(yield* leftovers(`${baseDir}/install`), ["Umcode.AppImage"]);
        }),
      ),
  );
});

it.layer(NodeServices.layer)("umcode update running-app guard", (it) => {
  const ownUid = process.getuid?.() ?? 0;
  const unreadable = (uid: number | undefined) =>
    Effect.gen(function* () {
      const { fs, path, baseDir, appImagePath } = yield* setup;
      const proc = path.join(baseDir, "proc");
      yield* fs.makeDirectory(path.join(proc, "301"), { recursive: true });
      yield* fs.writeFileString(path.join(proc, "301", "environ"), "HOME=/x\0");
      yield* fs.chmod(path.join(proc, "301", "environ"), 0o000);
      return yield* isAppImageRunning(proc, uid)(appImagePath);
    });

  it.effect("an unreadable environment of one of our own processes counts as unknown", () =>
    Effect.scoped(
      Effect.gen(function* () {
        if (ownUid === 0) return;
        assert.isTrue(yield* unreadable(ownUid));
        assert.isTrue(yield* unreadable(undefined));
      }),
    ),
  );

  it.effect("an unreadable environment of another user's process is ignored", () =>
    Effect.scoped(
      Effect.gen(function* () {
        if (ownUid === 0) return;
        assert.isFalse(yield* unreadable(ownUid + 1));
      }),
    ),
  );
});
