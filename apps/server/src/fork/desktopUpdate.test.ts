// @effect-diagnostics-next-line nodeBuiltinImport:off -- the test hashes fixtures synchronously.
import * as NodeCrypto from "node:crypto";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as TestConsole from "effect/testing/TestConsole";
import { HttpClient, HttpClientResponse } from "effect/http";

import {
  forkUpdate,
  FORK_INSTALL_RECEIPT_FILE,
  isAppImageRunning,
  readInstallReceipt,
  runForkUpdate,
  writeInstallReceipt,
  type ForkUpdateDeps,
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
  source: { kind: "release", repository: "UMCEKO/t3code", channel: "nightly" },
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
}) =>
  HttpClient.make((request) => {
    opts.requests?.push(request.url);
    const url = new URL(request.url);
    const respond = (body: string, status = 200) =>
      Effect.succeed(HttpClientResponse.fromWeb(request, new Response(body, { status })));
    if (url.origin === "https://api.github.com") {
      assert.equal(url.pathname, "/repos/UMCEKO/t3code/releases");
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
          '{"source":{"kind":"release","repository":"UMCEKO/t3code","channel":"nightly","baseUrl":"https://m.example/x"},"appImagePath":"/home/u/.local/share/umcode/Umcode.AppImage","installedVersion":"0.1.14-nightly.20261203.9","updatedAt":"2026-12-02T15:00:35.000Z"}\n',
        );
        const receipt = Option.getOrThrow(yield* readInstallReceipt(baseDir));
        assert.equal(receipt.installedVersion, "0.1.14-nightly.20261203.9");
        assert.deepStrictEqual(receipt.source, {
          kind: "release",
          repository: "UMCEKO/t3code",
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
            repository: "UMCEKO/t3code",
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
        assert.equal(yield* wrapped({ baseDir, assumeYes: true, tag: "abc" }), "ABC");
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
        assert.deepStrictEqual(order, ["upstream after 0 requests"]);
        assert.deepStrictEqual(requests.slice(1), [
          `https://github.com/UMCEKO/t3code/releases/download/${NEW_TAG}/SHA256SUMS`,
          `https://github.com/UMCEKO/t3code/releases/download/${NEW_TAG}/${APPIMAGE_NAME}`,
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
            repository: "UMCEKO/t3code",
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
        assert.include(error.message, "No published nightly release was found on UMCEKO/t3code");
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
        const error = yield* runForkUpdate(
          { baseDir, assumeYes: true },
          Effect.fail("upstream failed" as const),
          { isRunning: notRunning },
        ).pipe(provideClient(noNetwork), Effect.flip);
        assert.equal(error, "upstream failed");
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
          ]);
          assert.deepStrictEqual(Option.getOrThrow(yield* readInstallReceipt(baseDir)), receipt);
          const lines = (yield* TestConsole.logLines).join("\n");
          assert.include(lines, "stops running turns and delegates");
          assert.include(lines, `mv -f '${appImagePath}.pending' '${appImagePath}'`);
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
        assert.isFalse(yield* isAppImageRunning(path.join(baseDir, "missing-proc"))(appImagePath));
      }),
    ),
  );
});
